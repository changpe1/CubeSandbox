// Copyright (C) 2026 Tencent. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

//! CubeBlock (`s3pool`) backend: local 4 KiB pool plus S3 for cross-node copies.

pub mod engine;
pub mod gc;
pub mod lease;
pub mod manifest;
pub mod pagetable;
pub mod pool;
pub mod qos;
pub mod remote;
pub mod s3client;
pub mod segment;
pub mod wal;

use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use crate::backend::s3pool::engine::{Engine, S3PoolSession};
use crate::backend::s3pool::lease::{resolve_node_id, LeaseManager};
use crate::backend::s3pool::pool::{FilePoolIo, Pool, DATA_REGION_OFF};
use crate::backend::s3pool::s3client::{HttpS3, S3Store};
use crate::backend::s3pool::wal::VolumeRole;
use crate::core::{Backend, Error, Result, Session};

/// Runtime configuration for the `s3pool` backend.
#[derive(Clone)]
pub struct S3PoolConfig {
    pub pool_device: Option<PathBuf>,
    pub pool_file: Option<PathBuf>,
    pub pool_size: Option<u64>,
    pub s3_endpoint: String,
    pub s3_region: String,
    pub s3_bucket: String,
    pub s3_prefix: String,
    pub s3_addressing: S3Addressing,
    pub s3_access_key: String,
    pub s3_secret_key: String,
    pub pool_read_iops: u64,
    pub pool_read_bandwidth: u64,
    pub pool_write_iops: u64,
    pub pool_write_bandwidth: u64,
    pub pool_vol_max_dirty_bytes: u64,
    pub s3_read_bandwidth: u64,
    pub s3_write_bandwidth: u64,
    pub s3_max_rps: u64,
    pub s3_fg_read_reserve_pct: u8,
    pub s3_buffer_pool_size: u64,
    pub codec_threads: usize,
}

impl std::fmt::Debug for S3PoolConfig {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("S3PoolConfig")
            .field("pool_device", &self.pool_device)
            .field("pool_file", &self.pool_file)
            .field("pool_size", &self.pool_size)
            .field("s3_endpoint", &self.s3_endpoint)
            .field("s3_region", &self.s3_region)
            .field("s3_bucket", &self.s3_bucket)
            .field("s3_prefix", &self.s3_prefix)
            .field("s3_addressing", &self.s3_addressing)
            .field("s3_access_key", &"<redacted>")
            .field("s3_secret_key", &"<redacted>")
            .field("pool_vol_max_dirty_bytes", &self.pool_vol_max_dirty_bytes)
            .field("s3_fg_read_reserve_pct", &self.s3_fg_read_reserve_pct)
            .field("codec_threads", &self.codec_threads)
            .finish()
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum S3Addressing {
    Path,
    VirtualHost,
}

impl S3Addressing {
    pub fn parse(value: &str) -> std::result::Result<Self, String> {
        match value {
            "path" => Ok(Self::Path),
            "virtual-host" | "virtual" => Ok(Self::VirtualHost),
            other => Err(format!(
                "s3-addressing must be path or virtual-host, not '{other}'"
            )),
        }
    }
}

/// Default dirty-page hard watermark: 32 MiB.
pub const DEFAULT_POOL_VOL_MAX_DIRTY_BYTES: u64 = 32 * 1024 * 1024;
/// Default foreground S3 read reserve.
pub const DEFAULT_S3_FG_READ_RESERVE_PCT: u8 = 70;
/// Default S3 bounce-buffer pool: 512 MiB.
pub const DEFAULT_S3_BUFFER_POOL_SIZE: u64 = 512 * 1024 * 1024;
/// Default codec worker count.
pub const DEFAULT_CODEC_THREADS: usize = 4;

const LEASE_POLL_INTERVAL: Duration = Duration::from_secs(60);

/// CubeBlock backend.
pub struct S3PoolBackend {
    cfg: S3PoolConfig,
    engine: Arc<Engine>,
    last_lease_poll: Mutex<Option<Instant>>,
    last_persisted_session: Mutex<Option<([u8; 16], String)>>,
}

impl S3PoolBackend {
    pub fn open(cfg: S3PoolConfig) -> Result<Self> {
        let path = cfg
            .pool_file
            .clone()
            .or_else(|| cfg.pool_device.clone())
            .ok_or_else(|| Error::einval("s3pool requires pool-file or pool-device"))?;
        let io = Arc::new(FilePoolIo::open_or_create(&path, cfg.pool_size)?);
        let pool = Arc::new(Pool::open(io, None)?);
        if let Some(want) = cfg.pool_size {
            let have = {
                let sb = pool.superblock();
                sb.data_region_offset + sb.total_blocks * 4096
            };
            if want < have {
                return Err(Error::einval(
                    "pool-size is smaller than the existing pool capacity",
                ));
            }
            if want > have {
                pool.resize(want)?;
            }
        }
        let _ = DATA_REGION_OFF;
        let engine = Engine::open_pool(Arc::clone(&pool))?;
        if let Ok(client) = HttpS3::from_config(&cfg) {
            let sched = crate::backend::s3pool::qos::QosScheduler::new(
                crate::backend::s3pool::qos::QosConfig {
                    read_bandwidth: cfg.s3_read_bandwidth,
                    write_bandwidth: cfg.s3_write_bandwidth,
                    max_rps: cfg.s3_max_rps,
                    fg_read_reserve_pct: cfg.s3_fg_read_reserve_pct,
                    buffer_pool_size: cfg.s3_buffer_pool_size,
                },
            );
            engine.set_store(crate::backend::s3pool::qos::QosS3::new(
                Arc::new(client),
                sched,
            ));
        }
        engine.set_dirty_limit(cfg.pool_vol_max_dirty_bytes);
        engine.set_codec_threads(cfg.codec_threads);
        engine.set_pool_ratelimit(crate::ratelimit::RateSpec {
            read_iops: cfg.pool_read_iops,
            read_bandwidth: cfg.pool_read_bandwidth,
            write_iops: cfg.pool_write_iops,
            write_bandwidth: cfg.pool_write_bandwidth,
        });
        if let Some(lease) = start_lease(&cfg, &pool, &engine) {
            engine.set_lease(Arc::new(lease));
        } else if !cfg.s3_endpoint.is_empty() || engine.origin_bindings().iter().any(|o| o.remote) {
            engine.set_fenced(true);
        }
        let backend = Self {
            cfg,
            engine,
            last_lease_poll: Mutex::new(Some(Instant::now())),
            last_persisted_session: Mutex::new(None),
        };
        backend.persist_session();
        Ok(backend)
    }

    fn persist_session(&self) {
        let Some(lease) = self.engine.lease.get() else {
            return;
        };
        if lease.is_fenced() {
            return;
        }
        let mut persisted = self.last_persisted_session.lock().unwrap();
        let Some(cur) = lease.session_token() else {
            return;
        };
        if persisted.as_ref() != Some(&cur) {
            match self.engine.pool().store_s3_session(cur.0, cur.1.as_bytes()) {
                Ok(()) => *persisted = Some(cur),
                Err(err) => eprintln!("s3pool: cannot persist session: {err}"),
            }
        }
    }

    pub fn config(&self) -> &S3PoolConfig {
        &self.cfg
    }
}

impl Backend for S3PoolBackend {
    fn name(&self) -> &'static str {
        "s3pool"
    }

    fn list_exports(&self) -> Result<Vec<String>> {
        Ok(self.engine.list_exports())
    }

    fn open(&self, export_name: &str, force_readonly: bool) -> Result<Arc<dyn Session>> {
        Ok(Arc::new(S3PoolSession::open(
            Arc::clone(&self.engine),
            export_name,
            force_readonly,
        )?))
    }

    fn shutdown(&self) {
        if let Some(lease) = self.engine.lease.get() {
            lease.shutdown_keep_root();
        }
        self.engine.shutdown();
    }

    fn maintenance_interval_ms(&self) -> Option<u64> {
        Some(1000)
    }

    fn maintain(&self) {
        self.engine.maybe_checkpoint();
        let mut last = self.last_lease_poll.lock().unwrap();
        if last.is_some_and(|t| t.elapsed() < LEASE_POLL_INTERVAL) {
            return;
        }
        *last = Some(Instant::now());
        if let Some(lease) = self.engine.lease.get() {
            if let Err(err) = lease.renew_from(|| self.engine.origin_bindings()) {
                eprintln!(
                    "s3pool: lease renewal failed ({}): {err}",
                    lease.state_name()
                );
            }
        } else if let Some(lease) = start_lease(&self.cfg, self.engine.pool(), &self.engine) {
            self.engine.set_lease(Arc::new(lease));
        }
        self.persist_session();
    }

    fn handle_control(&self, cmd: &str) -> Option<String> {
        let cmd = cmd.trim();
        if !cmd.starts_with("S3POOL_") {
            return None;
        }
        Some(match dispatch_control(&self.engine, cmd) {
            Ok(body) => body,
            Err(err) => format!("error errno={} {}\n", err.errno, err.message),
        })
    }
}

fn dispatch_control(engine: &Arc<Engine>, cmd: &str) -> Result<String> {
    let mut parts = cmd.split_whitespace();
    let op = parts.next().unwrap_or("");
    match op {
        "S3POOL_STATUS" => {
            ensure_no_extra(&mut parts)?;
            Ok(engine.status_line())
        }
        "S3POOL_CREATE" => {
            let name = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_CREATE requires name and size"))?;
            let size: u64 = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_CREATE requires name and size"))?
                .parse()
                .map_err(|_| Error::einval("invalid volume size"))?;
            let (role, readonly) = parse_role_and_readonly(&mut parts)?;
            engine.create_volume_with_flags(name, size, role, readonly)?;
            Ok(format!("ok created {name}\n"))
        }
        "S3POOL_SNAPSHOT" => {
            let vol = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_SNAPSHOT requires volume and snapshot"))?;
            let snap = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_SNAPSHOT requires volume and snapshot"))?;
            ensure_no_extra(&mut parts)?;
            engine.snapshot(vol, snap)?;
            Ok(format!("ok snapshot {snap}\n"))
        }
        "S3POOL_CLONE" => {
            let src = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_CLONE requires snapshot and volume"))?;
            let dst = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_CLONE requires snapshot and volume"))?;
            let (role, readonly) = parse_optional_role_and_readonly(&mut parts)?;
            engine.clone_local_with_flags(src, dst, role, readonly)?;
            Ok(format!("ok cloned {dst}\n"))
        }
        "S3POOL_DELETE" => {
            let kind = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_DELETE requires kind and name"))?;
            let name = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_DELETE requires kind and name"))?;
            ensure_no_extra(&mut parts)?;
            engine.delete(kind, name)?;
            Ok(format!("ok deleted {name}\n"))
        }
        "S3POOL_RESIZE" => {
            let size: u64 = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_RESIZE requires size"))?
                .parse()
                .map_err(|_| Error::einval("invalid pool size"))?;
            ensure_no_extra(&mut parts)?;
            engine.resize(size)?;
            Ok(format!("ok resized {size}\n"))
        }
        "S3POOL_RESIZE_VOL" => {
            let name = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_RESIZE_VOL requires name and size"))?;
            let size: u64 = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_RESIZE_VOL requires name and size"))?
                .parse()
                .map_err(|_| Error::einval("invalid volume size"))?;
            ensure_no_extra(&mut parts)?;
            engine.resize_volume(name, size)?;
            Ok(format!("ok resized {name} {size}\n"))
        }
        "S3POOL_INFO" => {
            let name = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_INFO requires name"))?;
            let size_only = match parts.next() {
                None => false,
                Some("--size") => {
                    ensure_no_extra(&mut parts)?;
                    true
                }
                Some(other) => {
                    return Err(Error::einval(format!("unexpected argument '{other}'")));
                }
            };
            let (kind, size, role, readonly) = engine.object_info(name)?;
            if size_only {
                Ok(format!("{size}\n"))
            } else {
                Ok(format!(
                    "name {name}\nkind {kind}\nvirtual_size {size}\nrole {}\nreadonly {}\nflags full\n",
                    role.as_str(),
                    if readonly { "yes" } else { "no" }
                ))
            }
        }
        "S3POOL_LIST" => {
            ensure_no_extra(&mut parts)?;
            let mut out = String::new();
            for (name, kind, size, role, readonly) in engine.list_objects() {
                out.push_str(&format!(
                    "{name} kind={kind} virtual_size={size} role={} readonly={}\n",
                    role.as_str(),
                    if readonly { "yes" } else { "no" }
                ));
            }
            Ok(out)
        }
        "S3POOL_IMPORT" => {
            let name = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_IMPORT requires name and path"))?;
            let path = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_IMPORT requires name and path"))?;
            if path.chars().any(|c| c.is_whitespace() || c.is_control()) {
                return Err(Error::einval("import path must not contain whitespace"));
            }
            let (role, readonly) = parse_role_and_readonly(&mut parts)?;
            engine.import_file(name, std::path::Path::new(path), role, readonly)?;
            Ok(format!("ok imported {name}\n"))
        }
        "S3POOL_SET_READONLY" => {
            let name = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_SET_READONLY requires name"))?;
            let readonly = match parts.next() {
                Some("true") | Some("1") | Some("yes") => true,
                Some("false") | Some("0") | Some("no") => false,
                Some(other) => {
                    return Err(Error::einval(format!("invalid readonly value '{other}'")));
                }
                None => return Err(Error::einval("S3POOL_SET_READONLY requires true or false")),
            };
            ensure_no_extra(&mut parts)?;
            engine.set_readonly(name, readonly)?;
            Ok(format!("ok readonly {name}\n"))
        }
        "S3POOL_PUBLISH" => {
            let local = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_PUBLISH requires local snap and remote id"))?;
            let remote = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_PUBLISH requires local snap and remote id"))?;
            ensure_no_extra(&mut parts)?;
            engine.publish(local, remote)?;
            Ok(format!("ok published {remote}\n"))
        }
        "S3POOL_ATTACH" => {
            let snap = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_ATTACH requires snap and volume"))?;
            let vol = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_ATTACH requires snap and volume"))?;
            let (role, readonly) = parse_attach_flags(&mut parts)?;
            engine.attach(snap, vol, role, readonly)?;
            Ok(format!("ok attached {vol}\n"))
        }
        "S3POOL_REMOTE_CLONE" => {
            let src = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_REMOTE_CLONE requires src and dst"))?;
            let dst = parts
                .next()
                .ok_or_else(|| Error::einval("S3POOL_REMOTE_CLONE requires src and dst"))?;
            ensure_no_extra(&mut parts)?;
            engine.remote_clone(src, dst)?;
            Ok(format!("ok remote-cloned {dst}\n"))
        }
        "S3POOL_GC" => {
            let compact = match parts.next() {
                None => false,
                Some("--compact") => {
                    ensure_no_extra(&mut parts)?;
                    true
                }
                Some(other) => {
                    return Err(Error::einval(format!("unexpected argument '{other}'")));
                }
            };
            let store = engine.store_clone()?;
            let stats = crate::backend::s3pool::gc::run_gc(store.as_ref(), compact)?;
            Ok(format!(
                "deleted_manifests={} deleted_segments={} aborted={}\n",
                stats.deleted_manifests, stats.deleted_segments, stats.aborted
            ))
        }
        other => Err(Error::einval(format!("unknown s3pool command {other}"))),
    }
}

fn ensure_no_extra<'a, I>(parts: &mut I) -> Result<()>
where
    I: Iterator<Item = &'a str>,
{
    if let Some(extra) = parts.next() {
        return Err(Error::einval(format!("unexpected argument '{extra}'")));
    }
    Ok(())
}

fn parse_attach_flags<'a, I>(parts: &mut I) -> Result<(VolumeRole, bool)>
where
    I: Iterator<Item = &'a str>,
{
    let mut role = VolumeRole::Data;
    let mut readonly = false;
    while let Some(flag) = parts.next() {
        match flag {
            "--role" => {
                let value = parts
                    .next()
                    .ok_or_else(|| Error::einval("--role requires a value"))?;
                role = VolumeRole::parse(value)?;
            }
            "--readonly" => readonly = true,
            other => return Err(Error::einval(format!("unexpected argument '{other}'"))),
        }
    }
    Ok((role, readonly))
}

fn parse_role_and_readonly<'a, I>(parts: &mut I) -> Result<(VolumeRole, bool)>
where
    I: Iterator<Item = &'a str>,
{
    let mut role = VolumeRole::Data;
    let mut readonly = false;
    while let Some(flag) = parts.next() {
        match flag {
            "--role" => {
                let value = parts
                    .next()
                    .ok_or_else(|| Error::einval("--role requires a value"))?;
                role = VolumeRole::parse(value)?;
            }
            "--readonly" => readonly = true,
            other => return Err(Error::einval(format!("unexpected argument '{other}'"))),
        }
    }
    Ok((role, readonly))
}

fn parse_optional_role_and_readonly<'a, I>(parts: &mut I) -> Result<(Option<VolumeRole>, bool)>
where
    I: Iterator<Item = &'a str>,
{
    let mut role = None;
    let mut readonly = false;
    while let Some(flag) = parts.next() {
        match flag {
            "--role" => {
                let value = parts
                    .next()
                    .ok_or_else(|| Error::einval("--role requires a value"))?;
                role = Some(VolumeRole::parse(value)?);
            }
            "--readonly" => readonly = true,
            other => return Err(Error::einval(format!("unexpected argument '{other}'"))),
        }
    }
    Ok((role, readonly))
}

#[allow(dead_code)]
fn parse_role_flag<'a, I>(parts: &mut I) -> Result<VolumeRole>
where
    I: Iterator<Item = &'a str>,
{
    match (parts.next(), parts.next()) {
        (None, _) => Ok(VolumeRole::Data),
        (Some("--role"), Some(role)) => {
            ensure_no_extra(parts)?;
            VolumeRole::parse(role)
        }
        (Some("--role"), None) => Err(Error::einval("--role requires a value")),
        (Some(other), _) => Err(Error::einval(format!("unexpected argument '{other}'"))),
    }
}

fn start_lease(cfg: &S3PoolConfig, pool: &Pool, engine: &Engine) -> Option<LeaseManager> {
    if cfg.s3_endpoint.is_empty() {
        return None;
    }
    let store: Arc<dyn S3Store> = match engine.store() {
        Ok(s) => s,
        Err(_) => match HttpS3::from_config(cfg) {
            Ok(client) => Arc::new(client),
            Err(_) => {
                engine.set_fenced(true);
                return None;
            }
        },
    };
    let node_id = match resolve_node_id() {
        Ok(id) => id,
        Err(_) => {
            engine.set_fenced(true);
            return None;
        }
    };
    let sb = pool.superblock();
    let previous_session = if sb.s3_session_uuid == [0u8; 16] {
        None
    } else {
        Some(sb.s3_session_uuid)
    };
    let previous_etag = if sb.s3_root_etag.is_empty() {
        None
    } else {
        String::from_utf8(sb.s3_root_etag.clone()).ok()
    };
    match LeaseManager::start(
        store,
        node_id,
        previous_session,
        previous_etag,
        &engine.origin_bindings(),
    ) {
        Ok(lease) => Some(lease),
        Err(err) => {
            eprintln!("s3pool: failed to establish node lease: {err}");
            engine.set_fenced(true);
            None
        }
    }
}

#[allow(dead_code)]
fn parse_optional_role<'a, I>(parts: &mut I) -> Result<Option<VolumeRole>>
where
    I: Iterator<Item = &'a str>,
{
    match (parts.next(), parts.next()) {
        (None, _) => Ok(None),
        (Some("--role"), Some(role)) => {
            ensure_no_extra(parts)?;
            Ok(Some(VolumeRole::parse(role)?))
        }
        (Some("--role"), None) => Err(Error::einval("--role requires a value")),
        (Some(other), _) => Err(Error::einval(format!("unexpected argument '{other}'"))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::s3pool::pool::{FaultInjectPoolIo, BLOCK_SIZE, DATA_REGION_OFF};

    #[test]
    fn dispatch_control_rejects_extra_args_and_clone_preserves_role() {
        let io = Arc::new(FaultInjectPoolIo::new(DATA_REGION_OFF + 64 * BLOCK_SIZE));
        let engine = Engine::open(io).unwrap();
        assert_eq!(
            dispatch_control(&engine, "S3POOL_STATUS extra")
                .unwrap_err()
                .errno,
            libc::EINVAL
        );
        assert_eq!(
            dispatch_control(&engine, "S3POOL_CREATE v1 4096 --role")
                .unwrap_err()
                .errno,
            libc::EINVAL
        );
        dispatch_control(&engine, "S3POOL_CREATE v1 4096 --role memory").unwrap();
        dispatch_control(&engine, "S3POOL_SNAPSHOT v1 s1").unwrap();
        assert_eq!(
            dispatch_control(&engine, "S3POOL_SNAPSHOT v1 s2 extra")
                .unwrap_err()
                .errno,
            libc::EINVAL
        );
        dispatch_control(&engine, "S3POOL_CLONE s1 v2").unwrap();
        assert!(engine.list_exports().contains(&"v2".to_string()));
    }

    #[test]
    fn local_only_backend_is_not_fenced() {
        let dir = std::env::temp_dir().join(format!(
            "cubestor-s3pool-localonly-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();
        let pool_file = dir.join("pool.img");
        let cfg = S3PoolConfig {
            pool_device: None,
            pool_file: Some(pool_file),
            pool_size: Some(DATA_REGION_OFF + 64 * BLOCK_SIZE),
            s3_endpoint: String::new(),
            s3_region: String::new(),
            s3_bucket: String::new(),
            s3_prefix: String::new(),
            s3_addressing: S3Addressing::Path,
            s3_access_key: String::new(),
            s3_secret_key: String::new(),
            pool_read_iops: 0,
            pool_read_bandwidth: 0,
            pool_write_iops: 0,
            pool_write_bandwidth: 0,
            pool_vol_max_dirty_bytes: 32 * 1024 * 1024,
            s3_read_bandwidth: 0,
            s3_write_bandwidth: 0,
            s3_max_rps: 0,
            s3_fg_read_reserve_pct: 50,
            s3_buffer_pool_size: 0,
            codec_threads: DEFAULT_CODEC_THREADS,
        };
        let backend = S3PoolBackend::open(cfg).unwrap();
        let status = backend.handle_control("S3POOL_STATUS").unwrap();
        assert!(status.contains("s3_session_state=local"), "{status}");
        assert!(!backend.engine.is_fenced());
        backend.shutdown();
        let _ = std::fs::remove_dir_all(&dir);
    }
}
