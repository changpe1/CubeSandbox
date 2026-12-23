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

//! Immutable lease generations on `roots/nodes/<node_id>-<session_uuid>-<seq>.json`.

use std::collections::{BTreeSet, HashMap};
use std::net::UdpSocket;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use serde::{Deserialize, Serialize};

use crate::backend::s3pool::s3client::S3Store;
use crate::core::{Error, Result};

pub const RENEW_INTERVAL_SECS: u64 = 10 * 60;
pub const FENCE_AFTER_SECS: u64 = 90 * 60;
pub const RECENT_TTL_SECS: u64 = 60 * 60;
const RECOVERY_WORKERS: usize = 16;

// Lease and GC deadlines must include time spent suspended. A failed clock
// read expires the deadline instead of extending the lease.
#[derive(Clone, Copy)]
pub(super) struct BootInstant {
    #[cfg(target_os = "linux")]
    start: Option<Duration>,
    #[cfg(not(target_os = "linux"))]
    start: std::time::Instant,
}

impl BootInstant {
    #[cfg(target_os = "linux")]
    fn read() -> Option<Duration> {
        let mut ts = libc::timespec {
            tv_sec: 0,
            tv_nsec: 0,
        };
        // SAFETY: ts is writable for the duration of the call.
        if unsafe { libc::clock_gettime(libc::CLOCK_BOOTTIME, &mut ts) } != 0 {
            return None;
        }
        Some(Duration::new(ts.tv_sec as u64, ts.tv_nsec as u32))
    }

    pub(super) fn now() -> Self {
        Self {
            #[cfg(target_os = "linux")]
            start: Self::read(),
            #[cfg(not(target_os = "linux"))]
            start: std::time::Instant::now(),
        }
    }

    pub(super) fn elapsed(self) -> Duration {
        #[cfg(target_os = "linux")]
        {
            self.start
                .zip(Self::read())
                .and_then(|(a, b)| b.checked_sub(a))
                .unwrap_or(Duration::MAX)
        }
        #[cfg(not(target_os = "linux"))]
        self.start.elapsed()
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct RecentManifest {
    pub manifest_uuid: String,
    pub retired_at_mono_elapsed_sec: u64,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SessionRoot {
    pub node_id: String,
    pub session_uuid: String,
    /// Each sequence has its own create-only key. Only GC reaps expired keys.
    #[serde(default)]
    pub lease_seq: u64,
    pub active_manifests: Vec<String>,
    pub recent_manifests: Vec<RecentManifest>,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Generation {
    #[serde(flatten)]
    pub root: SessionRoot,
    // Inclusive lower bound of consecutive generations whose entire pin
    // sets are contained in this root. Legacy roots only cover themselves.
    #[serde(default)]
    pub covers_from: Option<u64>,
    #[serde(default)]
    partial: bool,
}

#[derive(Clone, Debug)]
pub struct OriginBinding {
    pub name: String,
    pub origin_snap_ids: Vec<String>,
    pub origin_manifest_uuids: Vec<[u8; 16]>,
    pub remote: bool,
}

pub struct LeaseManager {
    store: Arc<dyn S3Store>,
    node_id: String,
    started_mono: BootInstant,
    mono_offset_secs: AtomicU64,
    fence_deadline: AtomicU64,
    fenced: AtomicBool,
    partial: AtomicBool,
    inner: Mutex<LeaseState>,
    root_op_lock: Mutex<()>,
}

struct LeaseState {
    session_uuid: [u8; 16],
    etag: Option<String>,
    lease_seq: u64,
    last_success_date: u64,
    last_origin_refresh: u64,
    last_success_mono_secs: Option<u64>,
    committed_manifests: Vec<String>,
    inflight_pins: HashMap<String, usize>,
    recent_manifests: Vec<(String, u64)>,
    blocked: BTreeSet<String>,
    previous_pins: BTreeSet<String>,
    covers_from: u64,
}

impl LeaseState {
    fn merged_active_manifests(&self, committed: &[String]) -> Vec<String> {
        let mut set: BTreeSet<String> = committed.iter().cloned().collect();
        for (man, count) in &self.inflight_pins {
            if *count > 0 {
                set.insert(man.clone());
            }
        }
        set.into_iter().collect()
    }
}

impl LeaseManager {
    pub fn start(
        store: Arc<dyn S3Store>,
        node_id: String,
        previous_session: Option<[u8; 16]>,
        previous_etag: Option<String>,
        origins: &[OriginBinding],
    ) -> Result<Self> {
        validate_node_id(&node_id)?;
        let session_uuid = new_session();
        let mgr = Self {
            store,
            node_id,
            started_mono: BootInstant::now(),
            mono_offset_secs: AtomicU64::new(0),
            fence_deadline: AtomicU64::new(0),
            fenced: AtomicBool::new(true),
            partial: AtomicBool::new(false),
            inner: Mutex::new(LeaseState {
                session_uuid,
                etag: None,
                lease_seq: 0,
                last_success_date: 0,
                last_origin_refresh: 0,
                last_success_mono_secs: None,
                committed_manifests: collect_manifests(origins),
                inflight_pins: HashMap::new(),
                recent_manifests: Vec::new(),
                blocked: BTreeSet::new(),
                previous_pins: BTreeSet::new(),
                covers_from: 1,
            }),
            root_op_lock: Mutex::new(()),
        };
        let previous = previous_session.zip(previous_etag.as_deref().and_then(parse_root_token));
        mgr.open_or_renew(origins, previous)?;
        Ok(mgr)
    }

    fn now_mono_secs(&self) -> u64 {
        self.started_mono
            .elapsed()
            .as_secs()
            .saturating_add(self.mono_offset_secs.load(Ordering::Acquire))
    }

    pub fn advance_mono_for_test(&self, secs: u64) {
        self.mono_offset_secs.fetch_add(secs, Ordering::AcqRel);
    }

    pub fn pin_active(&self, manifest_uuid: &str) -> Result<()> {
        self.pin_active_at(manifest_uuid, self.session_uuid())
    }

    pub(super) fn pin_active_at(&self, manifest_uuid: &str, epoch: [u8; 16]) -> Result<()> {
        let _op = self.lock_epoch(epoch)?;
        {
            let mut st = self.inner.lock().unwrap();
            *st.inflight_pins
                .entry(manifest_uuid.to_string())
                .or_insert(0) += 1;
        }
        if let Err(err) = self.append_root() {
            let mut st = self.inner.lock().unwrap();
            if let Some(cnt) = st.inflight_pins.get_mut(manifest_uuid) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    st.inflight_pins.remove(manifest_uuid);
                }
            }
            return Err(err);
        }
        Ok(())
    }

    pub fn pin_recent(&self, manifest_uuid: &str) -> Result<()> {
        self.pin_recent_at(manifest_uuid, self.session_uuid())
    }

    pub(super) fn pin_recent_at(&self, manifest_uuid: &str, epoch: [u8; 16]) -> Result<()> {
        let _op = self.lock_epoch(epoch)?;
        let prev = {
            let mut st = self.inner.lock().unwrap();
            let prev = st.recent_manifests.clone();
            let now = self.now_mono_secs();
            st.recent_manifests.retain(|(m, _)| m != manifest_uuid);
            st.recent_manifests.push((manifest_uuid.to_string(), now));
            prev
        };
        if let Err(err) = self.append_root() {
            self.inner.lock().unwrap().recent_manifests = prev;
            return Err(err);
        }
        Ok(())
    }

    pub fn retire_pin(&self, manifest_uuid: &str) -> Result<()> {
        self.retire_pin_at(manifest_uuid, self.session_uuid())
    }

    pub(super) fn retire_pin_at(&self, manifest_uuid: &str, epoch: [u8; 16]) -> Result<()> {
        let _op = self.lock_epoch(epoch)?;
        let (prev_inflight, prev_recent) = {
            let mut st = self.inner.lock().unwrap();
            let prev_inflight = st.inflight_pins.clone();
            let prev_recent = st.recent_manifests.clone();
            let now = self.now_mono_secs();
            if let Some(cnt) = st.inflight_pins.get_mut(manifest_uuid) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    st.inflight_pins.remove(manifest_uuid);
                }
            }
            let still_active = st.inflight_pins.contains_key(manifest_uuid)
                || st.committed_manifests.iter().any(|m| m == manifest_uuid);
            if !still_active {
                st.recent_manifests.retain(|(m, _)| m != manifest_uuid);
                st.recent_manifests.push((manifest_uuid.to_string(), now));
            }
            (prev_inflight, prev_recent)
        };
        if let Err(err) = self.append_root() {
            let mut st = self.inner.lock().unwrap();
            st.inflight_pins = prev_inflight;
            st.recent_manifests = prev_recent;
            return Err(err);
        }
        Ok(())
    }

    pub fn unpin_active(&self, manifest_uuid: &str) {
        self.unpin_active_at(manifest_uuid, self.session_uuid());
    }

    pub(super) fn unpin_active_at(&self, manifest_uuid: &str, epoch: [u8; 16]) {
        let _op = self.root_op_lock.lock().unwrap();
        let mut st = self.inner.lock().unwrap();
        if st.session_uuid != epoch {
            return;
        }
        if let Some(cnt) = st.inflight_pins.get_mut(manifest_uuid) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                st.inflight_pins.remove(manifest_uuid);
            }
        }
    }

    #[cfg(test)]
    pub fn backdate_last_success_mono_for_test(&self, secs: u64) {
        self.advance_mono_for_test(secs);
    }

    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    pub fn session_uuid(&self) -> [u8; 16] {
        self.inner.lock().unwrap().session_uuid
    }

    // A renewal advances lease_seq, not the epoch. Only a discontinuous
    // recovery replaces the UUID and invalidates outstanding operations.
    pub(super) fn check_epoch(&self, epoch: [u8; 16]) -> Result<()> {
        if self.is_fenced() {
            return Err(Error::eio("node lease requires revalidation"));
        }
        if self.session_uuid() != epoch {
            return Err(Error::new(
                libc::ESTALE,
                "lease changed; restart the operation",
            ));
        }
        Ok(())
    }

    pub(super) fn lock_epoch(&self, epoch: [u8; 16]) -> Result<std::sync::MutexGuard<'_, ()>> {
        let guard = self.root_op_lock.lock().unwrap();
        self.check_epoch(epoch)?;
        Ok(guard)
    }

    pub fn current_root_key(&self) -> String {
        let st = self.inner.lock().unwrap();
        root_key(&self.node_id, &st.session_uuid, st.lease_seq)
    }

    pub fn etag(&self) -> Option<String> {
        self.session_token().map(|(_, token)| token)
    }

    pub(super) fn session_token(&self) -> Option<([u8; 16], String)> {
        let st = self.inner.lock().unwrap();
        st.etag
            .as_ref()
            .map(|e| (st.session_uuid, root_token(st.lease_seq, e)))
    }

    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
            || self.now_mono_secs() >= self.fence_deadline.load(Ordering::Acquire)
    }

    pub fn state_name(&self) -> &'static str {
        if self.is_fenced() {
            "fenced"
        } else if self.partial.load(Ordering::Acquire) {
            "degraded"
        } else {
            "leased"
        }
    }

    pub(super) fn blocked(&self, name: &str) -> bool {
        self.partial.load(Ordering::Acquire) && self.inner.lock().unwrap().blocked.contains(name)
    }

    // Called after removing the object, before the DDL lock allows name reuse.
    pub(super) fn forget_origin(&self, name: &str) {
        let _op = self.root_op_lock.lock().unwrap();
        let mut st = self.inner.lock().unwrap();
        st.blocked.remove(name);
        self.partial
            .store(!st.blocked.is_empty(), Ordering::Release);
    }

    pub fn set_active_manifests(&self, origins: &[OriginBinding]) {
        // Publishers can finish out of order. A stale snapshot may promote
        // additional pins but must never drop a later publisher's pin.
        let _op = self.root_op_lock.lock().unwrap();
        self.promote_locked(origins);
    }

    pub(super) fn promote_locked(&self, origins: &[OriginBinding]) {
        let mut st = self.inner.lock().unwrap();
        let valid = collect_healthy(origins, &st.blocked);
        st.committed_manifests.extend(valid);
        st.committed_manifests.sort_unstable();
        st.committed_manifests.dedup();
    }

    pub fn maybe_renew(&self, origins: &[OriginBinding]) -> Result<()> {
        self.renew_from(|| origins.to_vec())
    }

    pub(super) fn renew_from(&self, snapshot: impl FnOnce() -> Vec<OriginBinding>) -> Result<()> {
        let _op = self.root_op_lock.lock().unwrap();
        let now = self.probe_date();
        let (age, refresh_due) = {
            let st = self.inner.lock().unwrap();
            let elapsed = st
                .last_success_mono_secs
                .map(|last| self.now_mono_secs().saturating_sub(last))
                .unwrap_or(u64::MAX);
            (
                elapsed.max(now.saturating_sub(st.last_success_date)),
                now.saturating_sub(st.last_origin_refresh) >= RENEW_INTERVAL_SECS,
            )
        };
        if self.is_fenced() || age >= FENCE_AFTER_SECS {
            self.fenced.store(true, Ordering::Release);
            return self.rebuild_session_locked(&snapshot());
        }
        // Frequent pin writes renew the lease, but cannot postpone dropping
        // deleted volumes from the authoritative origin set forever.
        if refresh_due || age >= RENEW_INTERVAL_SECS {
            let origins = snapshot();
            let current = self.store.get(&self.current_root_key());
            match current {
                Ok(obj) if Some(&obj.etag) == self.inner.lock().unwrap().etag.as_ref() => {}
                Err(err) if err.errno != libc::ENOENT => return Err(err),
                _ => return self.rebuild_session_locked(&origins),
            }
            {
                let mut st = self.inner.lock().unwrap();
                st.committed_manifests = collect_healthy(&origins, &st.blocked);
            }
            match self.append_root() {
                Ok(()) => {
                    self.inner.lock().unwrap().last_origin_refresh = now;
                    if self.partial.load(Ordering::Acquire) {
                        // Healthy pins are already renewed even if GC owns the
                        // lock or a quarantined source is still unavailable.
                        return self.recover_origins(&origins, true);
                    }
                    Ok(())
                }
                Err(err) if matches!(err.errno, libc::ENOENT | libc::EAGAIN) => {
                    self.rebuild_session_locked(&origins)
                }
                result => result,
            }
        } else {
            Ok(())
        }
    }

    pub fn shutdown_keep_root(&self) {
        // Design: graceful stop must not delete roots/nodes/*.
    }

    fn open_or_renew(
        &self,
        origins: &[OriginBinding],
        previous: Option<([u8; 16], (u64, String))>,
    ) -> Result<()> {
        // A persisted token can lag behind a successful publish. It proves
        // continuity only if the live generation covers *all* recovered pins.
        let complete = origins
            .iter()
            .all(|o| !o.remote || !o.origin_manifest_uuids.is_empty());
        if let Some((session, (seq, etag))) = previous.filter(|_| complete) {
            let key = root_key(&self.node_id, &session, seq);
            let fresh = self.store.list_prefix(&key)?.into_iter().any(|item| {
                item.key == key
                    && item.etag == etag
                    && item
                        .server_date_unix
                        .saturating_sub(item.last_modified_unix)
                        < FENCE_AFTER_SECS
            });
            if fresh {
                let obj = self.store.get(&key)?;
                let generation: Generation = serde_json::from_slice(&obj.body)
                    .map_err(|e| Error::eio(format!("invalid session root: {e}")))?;
                let root = generation.root;
                if !generation.partial
                    && obj.etag == etag
                    && root.lease_seq == seq
                    && root.session_uuid == uuid_hex(&session)
                    && root.node_id == self.node_id
                    && collect_manifests(origins)
                        .iter()
                        .all(|m| root.active_manifests.contains(m))
                {
                    // Start a fresh namespace even on the fast path: a later
                    // generation might have reached S3 but not the superblock.
                    return self.put_root(new_session(), 1, None, None);
                }
            }
        }
        self.rebuild_session_locked(origins)
    }

    fn require_live_lease(&self) -> Result<()> {
        if self.is_fenced() {
            self.fenced.store(true, Ordering::Release);
            return Err(Error::eio("node lease requires revalidation"));
        }
        Ok(())
    }

    fn append_root(&self) -> Result<()> {
        let (session, seq) = {
            let st = self.inner.lock().unwrap();
            (st.session_uuid, st.lease_seq)
        };
        let next = seq
            .checked_add(1)
            .ok_or_else(|| Error::eio("lease sequence exhausted"))?;
        let result = self.put_root(session, next, None, None);
        if matches!(&result, Err(e) if e.errno == libc::EAGAIN) {
            self.fenced.store(true, Ordering::Release);
        }
        result
    }

    fn rebuild_session_locked(&self, origins: &[OriginBinding]) -> Result<()> {
        self.fenced.store(true, Ordering::Release);
        // Old ephemeral pins are not proof of liveness after a gap. Their
        // immutable roots keep their original TTL, but cannot be renewed.
        {
            let mut st = self.inner.lock().unwrap();
            st.inflight_pins.clear();
            st.recent_manifests.clear();
        }
        if !origins.iter().any(|o| o.remote) {
            return self.put_root(new_session(), 1, Some((Vec::new(), BTreeSet::new())), None);
        }
        self.recover_origins(origins, false)
    }

    fn recover_origins(&self, origins: &[OriginBinding], retry: bool) -> Result<()> {
        // A GET alone cannot rule out an already running sweep. Serialize the
        // slow recovery path with GC; normal pins/renewals need no global lock.
        super::gc::with_gc_lock(self.store.as_ref(), |now, started, check_lock| {
            let previous = self.inner.lock().unwrap().blocked.clone();
            let mut blocked = BTreeSet::new();
            let mut checked = BTreeSet::new();
            let mut verified = BTreeSet::new();
            let mut healthy = false;
            let mut corruption = None;
            let budget = RecoveryBudget { now, started };
            for origin in origins.iter().filter(|o| o.remote) {
                if retry && !previous.contains(&origin.name) {
                    healthy = true;
                    continue;
                }
                budget.check(now)?;
                match self.validate_origin(origin, &mut checked, &mut verified, &budget) {
                    Ok(()) => healthy = true,
                    Err(e) if matches!(e.errno, libc::ENOENT | libc::EBADMSG) => {
                        if e.errno == libc::EBADMSG {
                            eprintln!("s3pool: quarantining {}: {e}", origin.name);
                            corruption = Some(e);
                        }
                        blocked.insert(origin.name.clone());
                    }
                    // A timeout or transport error is not evidence of corruption.
                    Err(e) => return Err(e),
                }
            }
            if !healthy && !blocked.is_empty() && !retry {
                return corruption.map_or(Ok(()), Err);
            }
            if retry && previous == blocked {
                return Ok(());
            }
            budget.check(self.store.server_date()?)?;
            let (session, next) = if retry {
                // Revalidating quarantined origins does not break continuity
                // for healthy volumes or their outstanding pins.
                let st = self.inner.lock().unwrap();
                (
                    st.session_uuid,
                    st.lease_seq
                        .checked_add(1)
                        .ok_or_else(|| Error::eio("lease sequence exhausted"))?,
                )
            } else {
                (new_session(), 1)
            };
            let committed = collect_healthy(origins, &blocked);
            self.put_root(session, next, Some((committed, blocked)), Some(check_lock))
        })
    }

    fn validate_origin(
        &self,
        origin: &OriginBinding,
        checked: &mut BTreeSet<[u8; 16]>,
        verified: &mut BTreeSet<[u8; 16]>,
        budget: &RecoveryBudget,
    ) -> Result<()> {
        // Attached volumes retain their source ref contract. Locally published
        // segments have no source ref: the persisted manifest is their origin.
        if origin.origin_manifest_uuids.is_empty() {
            return Err(Error::new(libc::ENOENT, "missing manifest binding"));
        }
        for snap in &origin.origin_snap_ids {
            budget.check(budget.now)?;
            let obj = self.store.get(&format!("refs/snapshots/{snap}"))?;
            budget.check(obj.server_date_unix)?;
            let refer: super::manifest::SnapshotRef = serde_json::from_slice(&obj.body)
                .map_err(|e| Error::new(libc::EBADMSG, format!("invalid snapshot ref: {e}")))?;
            if refer.snap_id != *snap
                || !origin
                    .origin_manifest_uuids
                    .iter()
                    .any(|m| uuid_hex(m) == refer.manifest_uuid)
            {
                return Err(Error::new(libc::ENOENT, "snapshot origin changed"));
            }
        }
        for uuid in &origin.origin_manifest_uuids {
            if verified.contains(uuid) {
                continue;
            }
            let id = uuid_hex(uuid);
            budget.check(budget.now)?;
            let obj = self.store.get(&format!("manifests/{id}.zst"))?;
            budget.check(obj.server_date_unix)?;
            let man = super::manifest::decode_manifest(&obj.body)
                .map_err(|e| Error::new(libc::EBADMSG, format!("invalid manifest {id}: {e}")))?;
            if man.manifest_uuid != *uuid {
                return Err(Error::new(
                    libc::EBADMSG,
                    "recovered manifest UUID mismatch",
                ));
            }
            let pending: BTreeSet<_> = man
                .segments
                .iter()
                .map(|s| s.seg_uuid)
                .filter(|seg| !checked.contains(seg))
                .collect();
            let pending: Vec<_> = pending.into_iter().collect();
            probe_segments(&pending, budget, |seg| {
                let key = format!("segments/{}", uuid_hex(seg));
                let obj = self.store.get_range(&key, 0, 1)?;
                budget.check(obj.server_date_unix)?;
                if obj.body.is_empty() {
                    return Err(Error::new(
                        libc::EBADMSG,
                        "empty segment during lease recovery",
                    ));
                }
                Ok(())
            })?;
            checked.extend(pending);
            verified.insert(*uuid);
        }
        Ok(())
    }

    // Never delete the predecessor here: a GC may have listed it but not
    // fetched it yet. Only GC deletes generations older than ROOT_TTL_SECS.
    fn put_root(
        &self,
        session: [u8; 16],
        next_seq: u64,
        recovery: Option<(Vec<String>, BTreeSet<String>)>,
        check_lock: Option<&dyn Fn() -> Result<()>>,
    ) -> Result<()> {
        let now_mono = self.now_mono_secs();
        if now_mono == u64::MAX {
            return Err(Error::eio("cannot read lease clock"));
        }
        let (body, pins, covers_from) = {
            let mut st = self.inner.lock().unwrap();
            st.recent_manifests
                .retain(|(_, retired_at)| now_mono.saturating_sub(*retired_at) < RECENT_TTL_SECS);
            let recent_manifests = st
                .recent_manifests
                .iter()
                .map(|(m, retired_at)| RecentManifest {
                    manifest_uuid: m.clone(),
                    retired_at_mono_elapsed_sec: now_mono.saturating_sub(*retired_at),
                })
                .collect();
            let (committed, blocked) = match &recovery {
                Some((active, blocked)) => (active, blocked),
                None => (&st.committed_manifests, &st.blocked),
            };
            let root = SessionRoot {
                node_id: self.node_id.clone(),
                session_uuid: uuid_hex(&session),
                lease_seq: next_seq,
                active_manifests: st.merged_active_manifests(committed),
                recent_manifests,
            };
            let mut pins: BTreeSet<_> = root.active_manifests.iter().cloned().collect();
            pins.extend(
                root.recent_manifests
                    .iter()
                    .map(|m| m.manifest_uuid.clone()),
            );
            let covers_from = if next_seq > 1 && st.previous_pins.is_subset(&pins) {
                st.covers_from
            } else {
                next_seq
            };
            let generation = Generation {
                root,
                covers_from: Some(covers_from),
                partial: !blocked.is_empty(),
            };
            let body = serde_json::to_vec(&generation)
                .map_err(|e| Error::eio(format!("encode session root: {e}")))?;
            (body, pins, covers_from)
        };
        let new_key = root_key(&self.node_id, &session, next_seq);
        let check = || {
            if let Some(check_lock) = check_lock {
                check_lock()?;
            }
            if next_seq > 1 {
                self.require_live_lease()?;
            }
            Ok(())
        };
        let result = self
            .store
            .put_if_none_match_checked(&new_key, &body, &check)?;
        if let Some(check_lock) = check_lock {
            check_lock()?;
        }
        // A suspend while waiting for the PUT must not turn a discontinuous
        // lease into a fresh token. Leave the immutable key for GC to reap.
        if self.now_mono_secs().saturating_sub(now_mono) >= FENCE_AFTER_SECS
            || (next_seq > 1 && self.is_fenced())
        {
            self.fenced.store(true, Ordering::Release);
            return Err(Error::eio("lease expired during root write"));
        }
        let mut st = self.inner.lock().unwrap();
        if let Some((committed, blocked)) = recovery {
            st.committed_manifests = committed;
            st.blocked = blocked;
        }
        st.previous_pins = pins;
        st.covers_from = covers_from;
        st.session_uuid = session;
        st.lease_seq = next_seq;
        st.etag = Some(result.etag);
        st.last_success_date = result.server_date_unix;
        if next_seq == 1 {
            st.last_origin_refresh = result.server_date_unix;
        }
        st.last_success_mono_secs = Some(now_mono);
        self.fence_deadline
            .store(now_mono.saturating_add(FENCE_AFTER_SECS), Ordering::Release);
        self.partial
            .store(!st.blocked.is_empty(), Ordering::Release);
        self.fenced.store(false, Ordering::Release);
        Ok(())
    }

    fn probe_date(&self) -> u64 {
        self.store.server_date().unwrap_or_else(|_| {
            let st = self.inner.lock().unwrap();
            let last = st.last_success_mono_secs.unwrap_or_default();
            st.last_success_date
                .saturating_add(self.now_mono_secs().saturating_sub(last))
        })
    }
}

struct RecoveryBudget {
    now: u64,
    started: BootInstant,
}

impl RecoveryBudget {
    fn check(&self, server_time: u64) -> Result<()> {
        // Leave time for publishing the new root and releasing the leader lock.
        let elapsed = self
            .started
            .elapsed()
            .as_secs()
            .max(server_time.saturating_sub(self.now));
        if elapsed >= super::gc::DISPATCH_LIMIT_SECS {
            return Err(Error::new(
                libc::ETIMEDOUT,
                "lease recovery exhausted GC lock budget",
            ));
        }
        Ok(())
    }
}

fn probe_segments(
    ids: &[[u8; 16]],
    budget: &RecoveryBudget,
    probe: impl Fn(&[u8; 16]) -> Result<()> + Sync,
) -> Result<()> {
    let next = AtomicUsize::new(0);
    let worker = || -> Result<()> {
        while let Some(id) = ids.get(next.fetch_add(1, Ordering::Relaxed)) {
            if let Err(err) = budget.check(budget.now).and_then(|_| probe(id)) {
                next.store(ids.len(), Ordering::Relaxed);
                return Err(err);
            }
        }
        Ok(())
    };
    if ids.len() <= 1 {
        return worker();
    }
    std::thread::scope(|scope| {
        let workers: Vec<_> = (0..ids.len().min(RECOVERY_WORKERS))
            .map(|_| scope.spawn(worker))
            .collect();
        let mut result = Ok(());
        for handle in workers {
            if let Err(err) = handle
                .join()
                .map_err(|_| Error::eio("segment probe panicked"))?
            {
                if !matches!(err.errno, libc::ENOENT | libc::EBADMSG) {
                    return Err(err);
                }
                result = Err(err);
            }
        }
        result
    })
}

pub fn resolve_node_id() -> Result<String> {
    if let Ok(v) = std::env::var("CUBE_SANDBOX_NODE_ID") {
        return validate_owned(v);
    }
    if let Ok(v) = std::env::var("CUBE_SANDBOX_NODE_IP") {
        return validate_owned(v);
    }
    detect_non_loopback_ipv4()
}

fn validate_owned(value: String) -> Result<String> {
    let value = value.trim().to_string();
    validate_node_id(&value)?;
    Ok(value)
}

pub fn validate_node_id(node_id: &str) -> Result<()> {
    if node_id.is_empty() || node_id.contains('/') {
        return Err(Error::einval(
            "node_id must be non-empty and must not contain '/'",
        ));
    }
    Ok(())
}

fn detect_non_loopback_ipv4() -> Result<String> {
    if let Ok(sock) = UdpSocket::bind("0.0.0.0:0") {
        if sock.connect("1.1.1.1:80").is_ok() {
            if let Ok(addr) = sock.local_addr() {
                let ip = addr.ip();
                if ip.is_ipv4() && !ip.is_loopback() {
                    return Ok(ip.to_string());
                }
            }
        }
    }
    Err(Error::einval(
        "unable to resolve node_id from env or a non-loopback IPv4",
    ))
}

fn new_session() -> [u8; 16] {
    *uuid::Uuid::new_v4().as_bytes()
}

pub fn uuid_hex(id: &[u8; 16]) -> String {
    uuid::Uuid::from_bytes(*id).to_string()
}

pub fn root_key(node_id: &str, session: &[u8; 16], seq: u64) -> String {
    format!(
        "roots/nodes/{}-{}-{:016x}.json",
        node_id,
        uuid_hex(session),
        seq
    )
}

pub fn root_token(seq: u64, etag: &str) -> String {
    format!("{seq:016x}|{etag}")
}

fn parse_root_token(token: &str) -> Option<(u64, String)> {
    let (seq_hex, etag) = token.split_once('|')?;
    let seq = u64::from_str_radix(seq_hex, 16).ok()?;
    if seq == 0 || etag.is_empty() {
        return None;
    }
    Some((seq, etag.to_string()))
}

fn collect_manifests(origins: &[OriginBinding]) -> Vec<String> {
    collect_healthy(origins, &BTreeSet::new())
}

fn collect_healthy(origins: &[OriginBinding], blocked: &BTreeSet<String>) -> Vec<String> {
    origins
        .iter()
        .filter(|o| !blocked.contains(&o.name))
        .flat_map(|o| o.origin_manifest_uuids.iter().map(uuid_hex))
        .collect::<BTreeSet<_>>()
        .into_iter()
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::s3pool::manifest::{encode_manifest, Manifest, SnapshotRef};
    use crate::backend::s3pool::s3client::InMemoryS3;

    fn seed_origin(store: &InMemoryS3, snap_id: &str, id: [u8; 16]) {
        let manifest = Manifest {
            manifest_uuid: id,
            virtual_size: 4096,
            created_unix_sec: store.server_date().unwrap(),
            segments: vec![],
            extents: vec![],
        };
        let refer = SnapshotRef {
            snap_id: snap_id.into(),
            manifest_uuid: uuid_hex(&id),
            virtual_size: manifest.virtual_size,
            updated_at: manifest.created_unix_sec,
        };
        store
            .put(
                &format!("manifests/{}.zst", uuid_hex(&id)),
                &encode_manifest(&manifest).unwrap(),
            )
            .unwrap();
        store
            .put(
                &format!("refs/snapshots/{snap_id}"),
                &serde_json::to_vec(&refer).unwrap(),
            )
            .unwrap();
    }

    fn origins_local() -> Vec<OriginBinding> {
        vec![OriginBinding {
            name: "vol".into(),
            origin_snap_ids: Vec::new(),
            origin_manifest_uuids: Vec::new(),
            remote: false,
        }]
    }

    #[test]
    fn node_id_rejects_slash_and_prefers_env() {
        assert!(validate_node_id("a/b").is_err());
        assert!(validate_node_id("node-a").is_ok());
    }

    #[test]
    fn renew_conflict_rebuilds_and_fence_after_ninety_minutes() {
        let s3 = InMemoryS3::new(1_000);
        let lease =
            LeaseManager::start(s3.clone(), "node-a".into(), None, None, &origins_local()).unwrap();
        let first = lease.session_uuid();
        let key = lease.current_root_key();
        assert!(s3.contains(&key));
        s3.advance(RENEW_INTERVAL_SECS);
        lease.maybe_renew(&origins_local()).unwrap();
        let key = lease.current_root_key();
        s3.put(&key, b"{}").unwrap();
        s3.advance(RENEW_INTERVAL_SECS);
        lease.maybe_renew(&origins_local()).unwrap();
        assert_ne!(lease.session_uuid(), first);
        s3.inject_5xx(100);
        s3.advance(FENCE_AFTER_SECS);
        let _ = lease.maybe_renew(&origins_local());
        assert!(lease.is_fenced());
        lease.shutdown_keep_root();
        assert!(s3.contains(&lease.current_root_key()));
    }

    #[test]
    fn reconnect_repins_live_ref_and_fences_deleted_ref() {
        let s3 = InMemoryS3::new(5_000);
        let manifest = [9u8; 16];
        seed_origin(&s3, "origin", manifest);
        let remote = vec![OriginBinding {
            name: "vol".into(),
            origin_snap_ids: vec!["origin".into()],
            origin_manifest_uuids: vec![manifest],
            remote: true,
        }];
        let lease = LeaseManager::start(s3.clone(), "node-b".into(), None, None, &remote).unwrap();
        s3.inject_5xx(100);
        s3.advance(FENCE_AFTER_SECS);
        let _ = lease.maybe_renew(&remote);
        assert!(lease.is_fenced());
        s3.inject_5xx(0);
        lease.maybe_renew(&remote).unwrap();
        // After a successful rebuild path the live ref restores the lease.
        let rebuilt = LeaseManager::start(
            s3.clone(),
            "node-b".into(),
            Some(lease.session_uuid()),
            Some("\"stale\"".into()),
            &remote,
        )
        .unwrap();
        assert!(!rebuilt.is_fenced());

        s3.delete_objects(&["refs/snapshots/origin".into()])
            .unwrap();
        let fenced = LeaseManager::start(
            s3.clone(),
            "node-c".into(),
            Some([1u8; 16]),
            Some("\"missing\"".into()),
            &remote,
        )
        .unwrap();
        assert!(fenced.is_fenced());
    }

    #[test]
    fn failed_revalidation_never_installs_a_provisional_session() {
        let store = InMemoryS3::new(5000);
        let id = [8; 16];
        seed_origin(&store, "s1", id);
        let origins = [OriginBinding {
            name: "published".into(),
            origin_snap_ids: vec![],
            origin_manifest_uuids: vec![id],
            remote: true,
        }];
        let lease =
            LeaseManager::start(store.clone(), "source".into(), None, None, &origins).unwrap();
        let old = lease.session_token().unwrap();
        let last_success = lease.inner.lock().unwrap().last_success_date;
        store.advance(FENCE_AFTER_SECS);
        let lock = store.put_if_none_match("gc/leader.lock", b"busy").unwrap();
        assert_eq!(lease.maybe_renew(&origins).unwrap_err().errno, libc::EBUSY);
        assert!(lease.is_fenced());
        assert_eq!(lease.session_token().unwrap(), old);
        store.delete_if_match("gc/leader.lock", &lock.etag).unwrap();
        let key = format!("manifests/{}.zst", uuid_hex(&id));
        store.put(&key, b"corrupt").unwrap();
        assert!(lease.maybe_renew(&origins).is_err());
        assert!(lease.is_fenced());
        assert!(lease.pin_active(&uuid_hex(&id)).is_err());
        assert_eq!(lease.session_token().unwrap(), old);
        assert_eq!(lease.inner.lock().unwrap().last_success_date, last_success);
        assert_eq!(store.list_prefix("roots/nodes/").unwrap().len(), 1);
        store.delete_objects(&[key]).unwrap();
        lease.maybe_renew(&origins).unwrap();
        assert!(lease.is_fenced());
        seed_origin(&store, "s1", id);
        lease.maybe_renew(&origins).unwrap();
        assert!(!lease.is_fenced());
        assert_ne!(lease.session_uuid(), old.0);
    }

    #[test]
    fn suspend_expires_pins_before_the_next_maintenance_poll() {
        let store = InMemoryS3::new(12_000);
        let lease = LeaseManager::start(store.clone(), "node".into(), None, None, &[]).unwrap();
        let token = lease.session_token().unwrap();
        lease.advance_mono_for_test(FENCE_AFTER_SECS);
        assert!(lease.pin_active("new").is_err());
        assert!(lease.pin_recent("new").is_err());
        assert_eq!(lease.session_token().unwrap(), token);
        assert_eq!(store.list_prefix("roots/nodes/").unwrap().len(), 1);
        lease.maybe_renew(&[]).unwrap();
        assert_ne!(lease.session_uuid(), token.0);
        assert!(!lease.is_fenced());
    }

    #[test]
    fn rebuild_drops_ephemeral_pins_and_old_cleanup_cannot_unpin_new_owner() {
        let store = InMemoryS3::new(12_000);
        let lease = LeaseManager::start(store.clone(), "node".into(), None, None, &[]).unwrap();
        let old = lease.session_uuid();
        lease.pin_active("shared").unwrap();
        lease.pin_recent("retired").unwrap();
        lease.advance_mono_for_test(FENCE_AFTER_SECS);
        lease.maybe_renew(&[]).unwrap();
        let root = || -> SessionRoot {
            serde_json::from_slice(&store.get(&lease.current_root_key()).unwrap().body).unwrap()
        };
        assert_ne!(lease.session_uuid(), old);
        assert!(root().active_manifests.is_empty());
        assert!(root().recent_manifests.is_empty());
        lease.pin_active("shared").unwrap();
        lease.unpin_active_at("shared", old);
        assert_eq!(
            lease.retire_pin_at("shared", old).unwrap_err().errno,
            libc::ESTALE
        );
        assert_eq!(
            lease.pin_active_at("old", old).unwrap_err().errno,
            libc::ESTALE
        );
        assert_eq!(
            lease.pin_recent_at("old", old).unwrap_err().errno,
            libc::ESTALE
        );
        store.advance(RENEW_INTERVAL_SECS);
        lease.maybe_renew(&[]).unwrap();
        assert_eq!(root().active_manifests, ["shared"]);
        assert!(root().recent_manifests.is_empty());
    }

    #[test]
    fn corrupted_origins_are_isolated_and_repaired_without_rotating_healthy_pins() {
        let store = InMemoryS3::new(12_000);
        let origins = ["ok", "bad-ref", "bad-manifest", "wrong-uuid"]
            .into_iter()
            .enumerate()
            .map(|(i, name)| {
                let id = [i as u8; 16];
                seed_origin(&store, name, id);
                OriginBinding {
                    name: name.into(),
                    origin_snap_ids: vec![name.into()],
                    origin_manifest_uuids: vec![id],
                    remote: true,
                }
            })
            .collect::<Vec<_>>();
        let key = |i| format!("manifests/{}.zst", uuid_hex(&[i; 16]));
        store.put("refs/snapshots/bad-ref", b"{").unwrap();
        store.put(&key(2), b"invalid").unwrap();
        store
            .put(&key(3), &store.get(&key(0)).unwrap().body)
            .unwrap();
        let lease =
            LeaseManager::start(store.clone(), "node".into(), None, None, &origins).unwrap();
        let epoch = lease.session_uuid();
        assert_eq!(lease.state_name(), "degraded");
        assert!(!lease.blocked("ok"));
        let root: SessionRoot =
            serde_json::from_slice(&store.get(&lease.current_root_key()).unwrap().body).unwrap();
        assert_eq!(root.active_manifests, [uuid_hex(&[0; 16])]);
        for origin in &origins[1..] {
            assert!(lease.blocked(&origin.name));
            seed_origin(&store, &origin.name, origin.origin_manifest_uuids[0]);
        }
        lease.pin_active("in-flight").unwrap();
        store.advance(RENEW_INTERVAL_SECS);
        lease.maybe_renew(&origins).unwrap();
        assert_eq!(lease.session_uuid(), epoch);
        assert_eq!(lease.state_name(), "leased");
        let root: SessionRoot =
            serde_json::from_slice(&store.get(&lease.current_root_key()).unwrap().body).unwrap();
        assert!(root.active_manifests.iter().any(|id| id == "in-flight"));
        assert_eq!(root.active_manifests.len(), 5);
    }

    #[test]
    fn segment_probes_are_bounded_and_propagate_transport_errors_and_deadlines() {
        let budget = RecoveryBudget {
            now: 10_000,
            started: BootInstant::now(),
        };
        let ids = vec![[0; 16]; RECOVERY_WORKERS * 4];
        let calls = AtomicUsize::new(0);
        let threads = Mutex::new(std::collections::HashSet::new());
        let barrier = std::sync::Barrier::new(RECOVERY_WORKERS);
        probe_segments(&ids, &budget, |_| {
            threads.lock().unwrap().insert(std::thread::current().id());
            if calls.fetch_add(1, Ordering::Relaxed) < RECOVERY_WORKERS {
                barrier.wait();
            }
            Ok(())
        })
        .unwrap();
        assert_eq!(calls.load(Ordering::Relaxed), ids.len());
        assert_eq!(threads.lock().unwrap().len(), RECOVERY_WORKERS);
        let err = probe_segments(&ids, &budget, |_| Err(Error::eio("transport"))).unwrap_err();
        assert_eq!(err.errno, libc::EIO);
        let err = probe_segments(&ids, &budget, |_| {
            budget.check(budget.now + super::super::gc::DISPATCH_LIMIT_SECS)
        })
        .unwrap_err();
        assert_eq!(err.errno, libc::ETIMEDOUT);
    }

    #[test]
    fn partial_restart_rechecks_shared_manifest_and_retries_only_failed_bindings() {
        let store = InMemoryS3::new(12_000);
        let id = [9; 16];
        seed_origin(&store, "healthy", id);
        let binding = |name: &str| OriginBinding {
            name: name.into(),
            origin_snap_ids: vec![name.into()],
            origin_manifest_uuids: vec![id],
            remote: true,
        };
        let origins = [binding("healthy"), binding("missing")];
        let lease =
            LeaseManager::start(store.clone(), "node".into(), None, None, &origins).unwrap();
        assert_eq!(lease.state_name(), "degraded");
        let (session, token) = lease.session_token().unwrap();
        let recovered = LeaseManager::start(
            store.clone(),
            "node".into(),
            Some(session),
            Some(token),
            &origins,
        )
        .unwrap();
        assert!(recovered.blocked("missing"));
        assert!(!recovered.blocked("healthy"));
        // A valid continuous pin no longer needs its ref. Retrying a failed
        // neighbour must not force this origin through cold recovery again.
        store
            .delete_objects(&["refs/snapshots/healthy".into()])
            .unwrap();
        seed_origin(&store, "missing", id);
        store.advance(RENEW_INTERVAL_SECS);
        recovered.maybe_renew(&origins).unwrap();
        assert_eq!(recovered.state_name(), "leased");
        assert!(!recovered.blocked("missing"));
        assert!(!recovered.blocked("healthy"));
    }

    #[test]
    fn unreachable_s3_fences_via_monotonic_clock_after_ninety_minutes() {
        use std::sync::atomic::{AtomicBool, Ordering};

        struct DisconnectableS3 {
            inner: Arc<InMemoryS3>,
            down: AtomicBool,
        }
        impl S3Store for DisconnectableS3 {
            fn put(
                &self,
                k: &str,
                b: &[u8],
            ) -> Result<crate::backend::s3pool::s3client::S3PutResult> {
                if self.down.load(Ordering::Acquire) {
                    return Err(Error::eio("s3 unreachable"));
                }
                self.inner.put(k, b)
            }
            fn put_if_match(
                &self,
                k: &str,
                b: &[u8],
                e: &str,
            ) -> Result<crate::backend::s3pool::s3client::S3PutResult> {
                if self.down.load(Ordering::Acquire) {
                    return Err(Error::eio("s3 unreachable"));
                }
                self.inner.put_if_match(k, b, e)
            }
            fn put_if_none_match(
                &self,
                k: &str,
                b: &[u8],
            ) -> Result<crate::backend::s3pool::s3client::S3PutResult> {
                if self.down.load(Ordering::Acquire) {
                    return Err(Error::eio("s3 unreachable"));
                }
                self.inner.put_if_none_match(k, b)
            }
            fn get(&self, k: &str) -> Result<crate::backend::s3pool::s3client::S3Object> {
                if self.down.load(Ordering::Acquire) {
                    return Err(Error::eio("s3 unreachable"));
                }
                self.inner.get(k)
            }
            fn get_range(
                &self,
                k: &str,
                s: u64,
                e: u64,
            ) -> Result<crate::backend::s3pool::s3client::S3Object> {
                if self.down.load(Ordering::Acquire) {
                    return Err(Error::eio("s3 unreachable"));
                }
                self.inner.get_range(k, s, e)
            }
            fn delete_if_match(
                &self,
                k: &str,
                e: &str,
            ) -> Result<crate::backend::s3pool::s3client::S3PutResult> {
                if self.down.load(Ordering::Acquire) {
                    return Err(Error::eio("s3 unreachable"));
                }
                self.inner.delete_if_match(k, e)
            }
            fn delete_objects(&self, ks: &[String]) -> Result<()> {
                if self.down.load(Ordering::Acquire) {
                    return Err(Error::eio("s3 unreachable"));
                }
                self.inner.delete_objects(ks)
            }
            fn list_prefix(
                &self,
                p: &str,
            ) -> Result<Vec<crate::backend::s3pool::s3client::S3ListEntry>> {
                if self.down.load(Ordering::Acquire) {
                    return Err(Error::eio("s3 unreachable"));
                }
                self.inner.list_prefix(p)
            }
            fn server_date(&self) -> Result<u64> {
                if self.down.load(Ordering::Acquire) {
                    return Err(Error::eio("s3 unreachable"));
                }
                self.inner.server_date()
            }
        }

        let store = Arc::new(DisconnectableS3 {
            inner: InMemoryS3::new(10_000),
            down: AtomicBool::new(false),
        });
        let lease = LeaseManager::start(
            store.clone(),
            "node-down".into(),
            None,
            None,
            &origins_local(),
        )
        .unwrap();
        assert!(!lease.is_fenced());

        store.down.store(true, Ordering::Release);
        lease.backdate_last_success_mono_for_test(FENCE_AFTER_SECS + 1);
        let _ = lease.maybe_renew(&origins_local());
        assert!(lease.is_fenced());

        // Once S3 recovers and origins revalidate, rebuild_session must unfence the node.
        store.down.store(false, Ordering::Release);
        store.inner.advance(FENCE_AFTER_SECS + RENEW_INTERVAL_SECS);
        lease.maybe_renew(&origins_local()).unwrap();
        assert!(!lease.is_fenced());
    }

    #[test]
    fn put_root_preserves_inflight_pin_and_clears_committed_when_origins_empty() {
        let store = InMemoryS3::new(30_000);
        let m_committed = [5u8; 16];
        seed_origin(&store, "s1", m_committed);
        let m_inflight = uuid_hex(&[6u8; 16]);
        let origins = vec![OriginBinding {
            name: "v1".into(),
            origin_snap_ids: vec!["s1".into()],
            origin_manifest_uuids: vec![m_committed],
            remote: true,
        }];
        let lease =
            LeaseManager::start(store.clone(), "node-pin".into(), None, None, &origins).unwrap();
        lease.pin_active(&m_inflight).unwrap();

        // Background renew with committed origins must NOT wipe out the inflight pin.
        store.advance(RENEW_INTERVAL_SECS + 1);
        lease.maybe_renew(&origins).unwrap();
        let key = lease.current_root_key();
        let root: SessionRoot = serde_json::from_slice(&store.get(&key).unwrap().body).unwrap();
        assert!(root.active_manifests.contains(&uuid_hex(&m_committed)));
        assert!(root.active_manifests.contains(&m_inflight));

        // After unpinning inflight and removing all remote volumes, active_manifests must become empty.
        lease.unpin_active(&m_inflight);
        store.advance(RENEW_INTERVAL_SECS - 1);
        lease.pin_recent(&m_inflight).unwrap();
        store.advance(2);
        lease.maybe_renew(&[]).unwrap();
        let key = lease.current_root_key();
        let root: SessionRoot = serde_json::from_slice(&store.get(&key).unwrap().body).unwrap();
        assert!(root.active_manifests.is_empty());
    }

    #[test]
    fn retire_pin_preserves_committed_and_concurrent_inflight_pins() {
        let store = InMemoryS3::new(35_000);
        let m_shared = [7u8; 16];
        seed_origin(&store, "s1", m_shared);
        let m_shared_hex = uuid_hex(&m_shared);
        let origins = vec![OriginBinding {
            name: "attached-vol".into(),
            origin_snap_ids: vec!["s1".into()],
            origin_manifest_uuids: vec![m_shared],
            remote: true,
        }];
        let lease =
            LeaseManager::start(store.clone(), "node-retire".into(), None, None, &origins).unwrap();
        // Two concurrent inflight operations (e.g. remote_clone) pin the same manifest as an attached volume.
        lease.pin_active(&m_shared_hex).unwrap();
        lease.pin_active(&m_shared_hex).unwrap();
        lease.retire_pin(&m_shared_hex).unwrap();
        let root: SessionRoot =
            serde_json::from_slice(&store.get(&lease.current_root_key()).unwrap().body).unwrap();
        assert!(
            root.active_manifests.contains(&m_shared_hex),
            "retire_pin must not drop committed or sibling inflight pins"
        );
        // Even after retiring the second inflight pin, the committed volume still keeps it active.
        lease.retire_pin(&m_shared_hex).unwrap();
        let root: SessionRoot =
            serde_json::from_slice(&store.get(&lease.current_root_key()).unwrap().body).unwrap();
        assert!(root.active_manifests.contains(&m_shared_hex));
    }

    #[test]
    fn revalidate_origins_checks_all_snaps_and_concurrent_pins_serialize() {
        let store = InMemoryS3::new(40_000);
        let m1 = [1u8; 16];
        let m2 = [2u8; 16];
        seed_origin(&store, "s1", m1);
        seed_origin(&store, "other", m2);
        // s2 is intentionally missing; multi-origin volume must stay fenced!
        let origins = vec![OriginBinding {
            name: "multi".into(),
            origin_snap_ids: vec!["s1".into(), "s2".into()],
            origin_manifest_uuids: vec![m1, m2],
            remote: true,
        }];
        let lease =
            LeaseManager::start(store.clone(), "node-multi".into(), None, None, &origins).unwrap();
        assert!(lease.is_fenced());
        store.advance(RENEW_INTERVAL_SECS + 1);
        lease.maybe_renew(&origins).unwrap();
        assert!(lease.is_fenced());

        // Concurrent pin_active / pin_recent calls must serialize cleanly with zero CAS failures.
        seed_origin(&store, "s2", m2);
        lease.maybe_renew(&origins).unwrap();
        assert!(!lease.is_fenced());
        let lease = Arc::new(lease);
        let mut handles = Vec::new();
        for i in 0..8u8 {
            let l = Arc::clone(&lease);
            handles.push(std::thread::spawn(move || {
                let id = uuid_hex(&[100 + i; 16]);
                l.pin_active(&id).unwrap();
                l.pin_recent(&id).unwrap();
                l.unpin_active(&id);
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
    }
}
