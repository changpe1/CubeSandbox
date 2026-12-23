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

//! Single-node CubeBlock engine: page tables, WAL group commit, snapshots.

use std::collections::{BTreeSet, HashMap, VecDeque};
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, AtomicUsize, Ordering};

use crate::backend::s3pool::lease::{LeaseManager, OriginBinding};
use std::sync::{Arc, Condvar, Mutex, OnceLock, RwLock, Weak};
use std::time::{Duration, Instant};

use crate::backend::overlay::format::{valid_export_name, EXTENT_HOLE, EXTENT_ZERO, IMPORT_PREFIX};
use crate::backend::s3pool::pagetable::{ExtentRun, PageTable, Pte, L2_PAGES, PAGES_PER_L2};
use crate::backend::s3pool::pool::{Pool, PoolIo, BLOCK_SIZE};
use crate::backend::s3pool::segment::{
    CodecPool, LocalSegment, LocalSegmentTable, MAX_PAGES_PER_SEG,
};
use crate::backend::s3pool::wal::{
    decode_checkpoint, decode_clean_cache, decode_records, decode_wal_block, encode_checkpoint,
    encode_clean_cache, encode_records, pack_wal_blocks, pool_uuid_lo, wal_pread_block, wal_pwrite,
    Checkpoint, LocalSnapRecord, NewLocalSeg, PinnedSegmentRecord, RemoteSegRec, VolumeRecord,
    VolumeRole, WalRecord, FLAG_BATCH_BEGIN, FLAG_BATCH_COMMIT, WAL_PAYLOAD_MAX,
};
use crate::core::{Error, Extent, IoFlags, Result, Session, SessionInfo};
use crate::ratelimit::{RateSpec, RwLimit};
use crate::stats::{self, VolumeStats};

const PAGE_LOCKS: usize = 1024;
const IO_CHUNK_PAGES: usize = 32;
// A standalone PutPtes (header, volume, count, page, block) and a ZeroRange
// (header, volume, start, length) both encode to 29 bytes. Coalescing only saves space.
const DIRTY_OP_WAL_BYTES: usize = 5 + 8 + 4 + 8 + 4;
const MAX_DIRTY_OPS: usize = 64 * 1024;
const DIRTY_SYNC_STRIDE_BYTES: u64 = 8 * 1024 * 1024;
const VOL_DELETING_BIT: u64 = 1u64 << 63;

pub(crate) type SegUploadWaiter = Arc<(Mutex<Option<Result<()>>>, Condvar)>;

pub struct Engine {
    pub(crate) pool: Arc<Pool>,
    pub(crate) meta: RwLock<Meta>,
    pub(crate) ddl_lock: Mutex<()>,
    ckpt_lock: Mutex<()>,
    checkpoint_full: AtomicBool,
    wal: WalLog,
    data_sync: DataSync,
    writeback: Writeback,
    fenced: AtomicBool,
    pub(crate) store: Mutex<Option<Arc<dyn crate::backend::s3pool::s3client::S3Store>>>,
    pub(crate) lease: OnceLock<Arc<LeaseManager>>,
    pub(crate) range_gets: AtomicU32,
    dirty_limit: AtomicU64,
    pool_ratelimit_active: AtomicBool,
    pool_ratelimit: RwLock<Arc<RwLimit>>,
    codec_threads: AtomicUsize,
    codec_pool: Mutex<Option<Arc<CodecPool>>>,
    pub(crate) pin: Mutex<SessionPin>,
    publish_pins: Mutex<PublishPins>,
    pub(crate) uploading_segs: Mutex<HashMap<u32, SegUploadWaiter>>,
    pub(crate) prefetch_stop: Arc<AtomicBool>,
    pub(crate) prefetch_threads: Mutex<Vec<std::thread::JoinHandle<()>>>,
    pool_bg: Arc<crate::backend::s3pool::qos::PoolBg>,
    publish_qos_seq: AtomicU64,
    pub(crate) self_weak: OnceLock<Weak<Engine>>,
}

#[derive(Default)]
struct PublishPins {
    snaps: HashMap<String, usize>,
    segs: HashMap<u32, usize>,
}

pub(crate) struct PublishPinGuard<'a> {
    engine: &'a Engine,
    snap_name: String,
    seg_ids: Vec<u32>,
}

impl Drop for PublishPinGuard<'_> {
    fn drop(&mut self) {
        let mut pins = self.engine.publish_pins.lock().unwrap();
        if let Some(cnt) = pins.snaps.get_mut(&self.snap_name) {
            *cnt = cnt.saturating_sub(1);
            if *cnt == 0 {
                pins.snaps.remove(&self.snap_name);
            }
        }
        for id in &self.seg_ids {
            if let Some(cnt) = pins.segs.get_mut(id) {
                *cnt = cnt.saturating_sub(1);
                if *cnt == 0 {
                    pins.segs.remove(id);
                }
            }
        }
    }
}

pub(crate) struct SessionPin {
    pub node_id: String,
    pub session: [u8; 16],
    pub lease_seq: u64,
    pub active: Vec<String>,
    pub recent: Vec<(String, Instant)>,
}

pub(crate) struct Meta {
    pub(crate) volumes: HashMap<String, Arc<Volume>>,
    pub(crate) by_id: HashMap<u64, Arc<Volume>>,
    pub(crate) snaps: HashMap<String, LocalSnap>,
    pub(crate) segs: LocalSegmentTable,
    pub(crate) next_vol_id: u64,
    pub(crate) next_local_seg_id: u32,
}

#[derive(Clone, Default)]
struct AttachedOrigin {
    snap_ids: Vec<String>,
    manifest_uuids: Vec<[u8; 16]>,
    // IDs increase monotonically. A seal can only retain existing segments or
    // allocate newer ones, even when a later publish uploads those new segments.
    // A segment's own manifest is NOT proof of which ref we attached through:
    // attach deduplicates segment UUIDs across manifests.
    max_seg_id: u32,
}

impl AttachedOrigin {
    fn from_checkpoint(
        snap_ids: Vec<String>,
        manifest_uuids: Vec<[u8; 16]>,
        attach_max_seg_id: u32,
        pinned: &[u32],
        segs: &LocalSegmentTable,
    ) -> Self {
        if snap_ids.is_empty() && manifest_uuids.is_empty() {
            return Self::default();
        }
        if attach_max_seg_id != 0 {
            return Self {
                snap_ids,
                manifest_uuids,
                max_seg_id: attach_max_seg_id,
            };
        }
        // Older checkpoints lack the attach boundary. All pins at or
        // beyond the first local-only segment were created after attach.
        // Earlier uploads (including reused or unknown segments) are ambiguous.
        let first_local = pinned
            .iter()
            .copied()
            .filter(|&id| segs.get(id).is_some_and(|seg| !seg.s3_uploaded))
            .min();
        let Some(max_seg_id) = pinned
            .iter()
            .copied()
            .filter(|&id| first_local.is_none_or(|local| id < local))
            .max()
        else {
            return Self::default();
        };
        Self {
            snap_ids,
            manifest_uuids,
            max_seg_id,
        }
    }

    fn binding(
        &self,
        name: &str,
        pinned: &BTreeSet<u32>,
        segs: &LocalSegmentTable,
    ) -> OriginBinding {
        let mut manifests = self.manifest_uuids.clone();
        for man in segs.uploaded_origin_manifests(pinned) {
            if !manifests.contains(&man) {
                manifests.push(man);
            }
        }
        OriginBinding {
            name: name.to_string(),
            origin_snap_ids: self.snap_ids.clone(),
            remote: !manifests.is_empty() || segs.any_uploaded(pinned),
            origin_manifest_uuids: manifests,
        }
    }
}

pub(crate) struct LocalSnap {
    pub(crate) snap_id: String,
    pub(crate) role: VolumeRole,
    pub(crate) virtual_size: u64,
    origin: AttachedOrigin,
    pub(crate) table: PageTable,
    pub(crate) pinned_local_segs: BTreeSet<u32>,
    lifecycle: AtomicU64,
}

impl LocalSnap {
    fn new(
        snap_id: String,
        role: VolumeRole,
        virtual_size: u64,
        origin: AttachedOrigin,
        table: PageTable,
        pinned_local_segs: BTreeSet<u32>,
    ) -> Self {
        Self {
            snap_id,
            role,
            virtual_size,
            origin,
            table,
            pinned_local_segs,
            lifecycle: AtomicU64::new(0),
        }
    }

    fn try_attach(&self) -> Result<()> {
        let mut cur = self.lifecycle.load(Ordering::Acquire);
        loop {
            if (cur & VOL_DELETING_BIT) != 0 {
                return Err(Error::new(
                    libc::ENOENT,
                    format!("{} is being deleted", self.snap_id),
                ));
            }
            let next = cur
                .checked_add(1)
                .ok_or_else(|| Error::ebusy("too many attachments"))?;
            if (next & VOL_DELETING_BIT) != 0 {
                return Err(Error::ebusy("too many attachments"));
            }
            match self.lifecycle.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn detach(&self) {
        self.lifecycle.fetch_sub(1, Ordering::AcqRel);
    }

    fn try_begin_delete(&self) -> Result<()> {
        match self.lifecycle.compare_exchange(
            0,
            VOL_DELETING_BIT,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(()),
            Err(cur) if (cur & VOL_DELETING_BIT) != 0 => Err(Error::new(
                libc::ENOENT,
                format!("{} is being deleted", self.snap_id),
            )),
            Err(_) => Err(Error::ebusy(format!("{} is attached", self.snap_id))),
        }
    }

    fn cancel_delete(&self) {
        self.lifecycle.store(0, Ordering::Release);
    }
}

pub(crate) struct Volume {
    pub(crate) vol_id: u64,
    name: String,
    role: VolumeRole,
    readonly: AtomicBool,
    pub(crate) virtual_size: AtomicU64,
    origin: Mutex<AttachedOrigin>,
    pub(crate) table: RwLock<PageTable>,
    committed_table: Mutex<PageTable>,
    seal: RwLock<()>,
    sealing: AtomicBool,
    seal_wait: (Mutex<bool>, Condvar),
    page_locks: Vec<RwLock<()>>,
    flush_lock: Mutex<()>,
    dirty: Mutex<Dirty>,
    data_dirty: AtomicBool,
    dirty_bytes: AtomicU64,
    pinned_local_segs: Mutex<BTreeSet<u32>>,
    lifecycle: AtomicU64,
    last_sync_dirty: AtomicU64,
    drain_queued: AtomicBool,
    stats: Arc<VolumeStats>,
}

impl Volume {
    fn size(&self) -> u64 {
        self.virtual_size.load(Ordering::Acquire)
    }

    fn is_readonly(&self) -> bool {
        self.readonly.load(Ordering::Acquire)
    }

    fn attached(&self) -> bool {
        self.lifecycle.load(Ordering::Acquire) & !VOL_DELETING_BIT != 0
    }

    fn try_attach(&self) -> Result<()> {
        let mut cur = self.lifecycle.load(Ordering::Acquire);
        loop {
            if (cur & VOL_DELETING_BIT) != 0 {
                return Err(Error::new(
                    libc::ENOENT,
                    format!("{} is being deleted", self.name),
                ));
            }
            let next = cur
                .checked_add(1)
                .ok_or_else(|| Error::ebusy("too many attachments"))?;
            if (next & VOL_DELETING_BIT) != 0 {
                return Err(Error::ebusy("too many attachments"));
            }
            match self.lifecycle.compare_exchange_weak(
                cur,
                next,
                Ordering::AcqRel,
                Ordering::Acquire,
            ) {
                Ok(_) => return Ok(()),
                Err(actual) => cur = actual,
            }
        }
    }

    fn detach(&self) {
        self.lifecycle.fetch_sub(1, Ordering::AcqRel);
    }

    fn try_begin_delete(&self) -> Result<()> {
        match self.lifecycle.compare_exchange(
            0,
            VOL_DELETING_BIT,
            Ordering::AcqRel,
            Ordering::Acquire,
        ) {
            Ok(_) => Ok(()),
            Err(cur) if (cur & VOL_DELETING_BIT) != 0 => Err(Error::new(
                libc::ENOENT,
                format!("{} is being deleted", self.name),
            )),
            Err(_) => Err(Error::ebusy(format!("{} is attached", self.name))),
        }
    }

    fn cancel_delete(&self) {
        self.lifecycle.store(0, Ordering::Release);
    }
}

#[derive(Clone)]
enum DirtyOp {
    PutPte(u64, u32),
    ZeroRange(u64, u64),
}

struct Dirty {
    ops: Vec<DirtyOp>,
    pending_free: Vec<u32>,
}

struct SealingGuard<'a>(&'a Volume);

impl Drop for SealingGuard<'_> {
    fn drop(&mut self) {
        let mut sealing = self.0.seal_wait.0.lock().unwrap();
        *sealing = false;
        self.0.sealing.store(false, Ordering::Release);
        self.0.seal_wait.1.notify_all();
    }
}

struct WalLog {
    state: Mutex<WalState>,
    cv: Condvar,
    used_bytes: AtomicU64,
    wal_bytes: u64,
}

struct Writeback {
    state: Arc<WritebackState>,
    worker: Mutex<Option<std::thread::JoinHandle<()>>>,
}

struct WritebackState {
    started: AtomicBool,
    pending: AtomicBool,
    stop: AtomicBool,
    drain_vols: Mutex<Vec<Arc<Volume>>>,
    cv_lock: Mutex<()>,
    cv: Condvar,
}

impl Writeback {
    fn new() -> Self {
        Self {
            state: Arc::new(WritebackState {
                started: AtomicBool::new(false),
                pending: AtomicBool::new(false),
                stop: AtomicBool::new(false),
                drain_vols: Mutex::new(Vec::new()),
                cv_lock: Mutex::new(()),
                cv: Condvar::new(),
            }),
            worker: Mutex::new(None),
        }
    }

    fn ensure_started(&self, pool: &Arc<Pool>) {
        if self.state.started.load(Ordering::Acquire) {
            return;
        }
        let mut slot = self.worker.lock().unwrap();
        if slot.is_some() {
            return;
        }
        let st = Arc::clone(&self.state);
        let pool = Arc::clone(pool);
        let handle = std::thread::Builder::new()
            .name("s3pool-wb".into())
            .spawn(move || writeback_loop(st, pool))
            .ok();
        *slot = handle;
        self.state.started.store(true, Ordering::Release);
    }

    fn kick(&self, pool: &Arc<Pool>, drain_vol: Option<&Arc<Volume>>) {
        let mut wake = false;
        if let Some(vol) = drain_vol {
            if !vol.drain_queued.swap(true, Ordering::AcqRel) {
                self.state.drain_vols.lock().unwrap().push(Arc::clone(vol));
                wake = true;
            }
        } else if !self.state.pending.swap(true, Ordering::AcqRel) {
            wake = true;
        }
        if wake {
            self.ensure_started(pool);
            let _g = self.state.cv_lock.lock().unwrap();
            self.state.cv.notify_one();
        }
    }
}

impl Drop for Writeback {
    fn drop(&mut self) {
        self.state.stop.store(true, Ordering::Release);
        {
            let _g = self.state.cv_lock.lock().unwrap();
            self.state.cv.notify_all();
        }
        if let Some(handle) = self.worker.lock().unwrap().take() {
            let _ = handle.join();
        }
    }
}

fn sub_dirty_bytes(atom: &AtomicU64, delta: u64) {
    let mut cur = atom.load(Ordering::Acquire);
    loop {
        let next = cur.saturating_sub(delta);
        match atom.compare_exchange_weak(cur, next, Ordering::AcqRel, Ordering::Acquire) {
            Ok(_) => return,
            Err(actual) => cur = actual,
        }
    }
}

fn writeback_loop(state: Arc<WritebackState>, pool: Arc<Pool>) {
    loop {
        let vols: Vec<Arc<Volume>> = {
            let mut list = state.drain_vols.lock().unwrap();
            if list.is_empty() {
                Vec::new()
            } else {
                std::mem::take(&mut *list)
            }
        };
        let do_hint = state.pending.swap(false, Ordering::AcqRel);
        if !vols.is_empty() {
            let snapped: Vec<(Arc<Volume>, u64)> = vols
                .into_iter()
                .map(|v| {
                    let d = v.dirty_bytes.load(Ordering::Acquire);
                    (v, d)
                })
                .collect();
            let ok = pool.fdatasync().is_ok();
            for (v, d) in snapped {
                if ok {
                    sub_dirty_bytes(&v.dirty_bytes, d);
                    v.last_sync_dirty
                        .store(v.dirty_bytes.load(Ordering::Acquire), Ordering::Release);
                }
                v.drain_queued.store(false, Ordering::Release);
            }
            continue;
        }
        if do_hint {
            let _ = pool.io().sync_range(0, 0);
            continue;
        }
        if state.stop.load(Ordering::Acquire) {
            return;
        }
        let guard = state.cv_lock.lock().unwrap();
        if state.stop.load(Ordering::Acquire) {
            return;
        }
        if state.pending.load(Ordering::Acquire) || !state.drain_vols.lock().unwrap().is_empty() {
            continue;
        }
        drop(state.cv.wait(guard).unwrap());
    }
}

struct WalState {
    queue: VecDeque<Arc<CommitReq>>,
    leading: bool,
    next_seq: u64,
    next_batch: u64,
    head_bytes: u64,
    tail_bytes: u64,
    durable_seq: u64,
    wal_off: u64,
    wal_bytes: u64,
    uuid_lo: u32,
    saw_new_wal: bool,
}

struct CommitReq {
    records: Vec<WalRecord>,
    payload: Vec<u8>,
    pending_free: Vec<u32>,
    result: Mutex<Option<CommitOutcome>>,
}

#[derive(Clone)]
enum CommitOutcome {
    Complete(Result<u64>),
    NoRoom,
}

struct DataSync {
    state: Mutex<DataSyncState>,
    cv: Condvar,
}

struct DataSyncState {
    gen: u64,
    syncing: bool,
    last_err: Option<Error>,
}

impl Engine {
    pub fn open(io: Arc<dyn PoolIo>) -> Result<Arc<Self>> {
        let pool = Arc::new(Pool::open(io, None)?);
        Self::recover(pool)
    }

    pub fn open_pool(pool: Arc<Pool>) -> Result<Arc<Self>> {
        Self::recover(pool)
    }

    fn recover(pool: Arc<Pool>) -> Result<Arc<Self>> {
        let sb = pool.superblock();
        let mut meta = Meta {
            volumes: HashMap::new(),
            by_id: HashMap::new(),
            snaps: HashMap::new(),
            segs: LocalSegmentTable::new(),
            next_vol_id: 1,
            next_local_seg_id: 1,
        };
        let ckpt_bytes = pool.read_checkpoint()?;
        if !ckpt_bytes.is_empty() {
            let ckpt = decode_checkpoint(&ckpt_bytes)?;
            load_checkpoint(&mut meta, ckpt, pool.status().1)?;
        }
        let uuid_lo = pool_uuid_lo(&sb.pool_uuid);
        let mut wal = WalState {
            queue: VecDeque::new(),
            leading: false,
            next_seq: sb.ckpt_wal_seq + 1,
            next_batch: 1,
            head_bytes: sb.wal_head_offset,
            tail_bytes: sb.wal_head_offset,
            durable_seq: sb.ckpt_wal_seq,
            wal_off: sb.wal_region_offset,
            wal_bytes: sb.wal_region_bytes,
            uuid_lo,
            saw_new_wal: false,
        };
        replay_wal(pool.io().as_ref(), &mut wal, &mut meta)?;
        meta.segs.clear_uploaded_frames_for_recovery();
        recompute_pins(&mut meta)?;
        rebuild_bitmap(&pool, &meta)?;
        pool.advance_durable(wal.durable_seq);

        if sb.clean_shutdown == 1 {
            if !wal.saw_new_wal {
                if let Err(err) = decode_clean_cache(&pool, sb.sb_gen, |id, frame, blocks| {
                    meta.segs.restore_cached_frame(&pool, id, frame, blocks);
                }) {
                    eprintln!("s3pool: ignoring invalid clean cache: {err}");
                }
            }
            pool.set_clean_shutdown(false)?;
        }

        let initial_wal_used = wal_used(&wal);
        let total_wal_bytes = wal.wal_bytes;
        let engine = Arc::new(Self {
            pool,
            meta: RwLock::new(meta),
            ddl_lock: Mutex::new(()),
            ckpt_lock: Mutex::new(()),
            checkpoint_full: AtomicBool::new(false),
            wal: WalLog {
                state: Mutex::new(wal),
                cv: Condvar::new(),
                used_bytes: AtomicU64::new(initial_wal_used),
                wal_bytes: total_wal_bytes,
            },
            data_sync: DataSync {
                state: Mutex::new(DataSyncState {
                    gen: 0,
                    syncing: false,
                    last_err: None,
                }),
                cv: Condvar::new(),
            },
            writeback: Writeback::new(),
            fenced: AtomicBool::new(false),
            store: Mutex::new(None),
            lease: OnceLock::new(),
            range_gets: AtomicU32::new(0),
            dirty_limit: AtomicU64::new(32 * 1024 * 1024),
            pool_ratelimit_active: AtomicBool::new(false),
            pool_ratelimit: RwLock::new(Arc::new(RateSpec::default().to_limit())),
            codec_threads: AtomicUsize::new(crate::backend::s3pool::DEFAULT_CODEC_THREADS),
            codec_pool: Mutex::new(None),
            pin: Mutex::new(SessionPin {
                node_id: "local".into(),
                session: *uuid::Uuid::new_v4().as_bytes(),
                lease_seq: 0,
                active: Vec::new(),
                recent: Vec::new(),
            }),
            publish_pins: Mutex::new(PublishPins::default()),
            uploading_segs: Mutex::new(HashMap::new()),
            prefetch_stop: Arc::new(AtomicBool::new(false)),
            prefetch_threads: Mutex::new(Vec::new()),
            pool_bg: crate::backend::s3pool::qos::PoolBg::new(),
            publish_qos_seq: AtomicU64::new(1),
            self_weak: OnceLock::new(),
        });
        let _ = engine.self_weak.set(Arc::downgrade(&engine));
        engine.discard_import_stages()?;
        Ok(engine)
    }

    pub(crate) fn acquire_publish_pins(
        &self,
        snap_name: &str,
        seg_ids: &BTreeSet<u32>,
    ) -> PublishPinGuard<'_> {
        let mut pins = self.publish_pins.lock().unwrap();
        *pins.snaps.entry(snap_name.to_string()).or_insert(0) += 1;
        let ids: Vec<u32> = seg_ids.iter().copied().collect();
        for &id in &ids {
            *pins.segs.entry(id).or_insert(0) += 1;
        }
        PublishPinGuard {
            engine: self,
            snap_name: snap_name.to_string(),
            seg_ids: ids,
        }
    }

    pub fn set_pool_ratelimit(&self, spec: RateSpec) {
        let active = spec.read_iops != 0
            || spec.read_bandwidth != 0
            || spec.write_iops != 0
            || spec.write_bandwidth != 0;
        *self.pool_ratelimit.write().unwrap() = Arc::new(spec.to_limit());
        self.pool_ratelimit_active.store(active, Ordering::Release);
    }

    pub fn set_codec_threads(&self, threads: usize) {
        let threads = threads.max(1);
        self.codec_threads.store(threads, Ordering::Release);
        *self.codec_pool.lock().unwrap() = None;
    }

    pub(crate) fn codec(&self) -> Arc<CodecPool> {
        let mut slot = self.codec_pool.lock().unwrap();
        if let Some(pool) = slot.as_ref() {
            return Arc::clone(pool);
        }
        let pool = Arc::new(CodecPool::new(self.codec_threads.load(Ordering::Acquire)));
        *slot = Some(Arc::clone(&pool));
        pool
    }

    #[inline]
    fn check_pool_read_limit(&self, ops: u64, bytes: u64) -> Result<()> {
        if !self.pool_ratelimit_active.load(Ordering::Relaxed) {
            return Ok(());
        }
        let limit = Arc::clone(&self.pool_ratelimit.read().unwrap());
        limit.read.reserve(ops, bytes)
    }

    #[inline]
    fn check_pool_write_limit(&self, ops: u64, bytes: u64) -> Result<()> {
        if !self.pool_ratelimit_active.load(Ordering::Relaxed) {
            return Ok(());
        }
        let limit = Arc::clone(&self.pool_ratelimit.read().unwrap());
        limit.write.reserve(ops, bytes)
    }

    #[inline]
    fn peek_pool_write_defer(&self, ops: u64, bytes: u64) -> Result<()> {
        if !self.pool_ratelimit_active.load(Ordering::Relaxed) {
            return Ok(());
        }
        let limit = Arc::clone(&self.pool_ratelimit.read().unwrap());
        limit.write.peek_defer(ops, bytes)
    }

    pub fn pool(&self) -> &Arc<Pool> {
        &self.pool
    }

    pub fn list_exports(&self) -> Vec<String> {
        let meta = self.meta.read().unwrap();
        let mut names: Vec<_> = meta
            .volumes
            .keys()
            .filter(|name| !is_import_stage(name))
            .cloned()
            .collect();
        names.extend(meta.snaps.keys().cloned());
        names.sort();
        names
    }

    pub fn create_volume(&self, name: &str, size: u64, role: VolumeRole) -> Result<()> {
        self.create_volume_with_flags(name, size, role, false)
    }

    pub fn create_volume_with_flags(
        &self,
        name: &str,
        size: u64,
        role: VolumeRole,
        readonly: bool,
    ) -> Result<()> {
        check_name(name)?;
        self.create_volume_named(name, size, role, readonly)
    }

    fn create_volume_named(
        &self,
        name: &str,
        size: u64,
        role: VolumeRole,
        readonly: bool,
    ) -> Result<()> {
        if size == 0 || size % BLOCK_SIZE != 0 {
            return Err(Error::einval(
                "volume size must be a positive multiple of 4 KiB",
            ));
        }
        self.ensure_wal_room(false)?;
        {
            let _ddl = self.ddl_lock.lock().unwrap();
            let rec = {
                let mut meta = self.meta.write().unwrap();
                if meta.volumes.contains_key(name) || meta.snaps.contains_key(name) {
                    return Err(Error::eexist(format!("{name} already exists")));
                }
                let vol_id = meta.next_vol_id;
                meta.next_vol_id += 1;
                WalRecord::CreateVolume {
                    vol_id,
                    name: name.to_string(),
                    role,
                    virtual_size: size,
                    origin_snap_ids: Vec::new(),
                    origin_manifest_uuids: Vec::new(),
                    extents: Vec::new(),
                    pinned_local_segs: Vec::new(),
                    readonly,
                }
            };
            self.commit_no_ckpt(vec![rec.clone()], Vec::new(), false)?;
            let mut meta = self.meta.write().unwrap();
            apply_record(&mut meta, &rec)?;
        }
        self.maybe_checkpoint();
        Ok(())
    }

    pub fn snapshot(&self, vol_name: &str, snap_name: &str) -> Result<()> {
        check_name(snap_name)?;
        self.ensure_wal_room(false)?;
        let vol = self.volume(vol_name)?;
        self.check_not_fenced(&vol)?;
        let mut release_cached = Vec::new();
        {
            let _sealing = {
                let mut guard = vol.seal_wait.0.lock().unwrap();
                *guard = true;
                vol.sealing.store(true, Ordering::Release);
                SealingGuard(&vol)
            };
            let _seal = vol.seal.write().unwrap();
            self.flush_volume_no_ckpt(&vol)?;
            let _ddl = self.ddl_lock.lock().unwrap();
            let (records, pending, dropped_segs) = {
                let mut meta = self.meta.write().unwrap();
                if !meta.by_id.contains_key(&vol.vol_id) {
                    return Err(Error::new(libc::ENOENT, format!("{vol_name} not found")));
                }
                if meta.snaps.contains_key(snap_name) || meta.volumes.contains_key(snap_name) {
                    return Err(Error::eexist(format!("{snap_name} already exists")));
                }
                let mut table = vol.table.read().unwrap().clone();
                let mutables = table.collect_mutables();
                let mut new_segs = Vec::new();
                let mut idx = 0usize;
                while idx < mutables.len() {
                    let end = (idx + MAX_PAGES_PER_SEG).min(mutables.len());
                    let chunk = &mutables[idx..end];
                    let local_seg_id = meta.next_local_seg_id;
                    meta.next_local_seg_id += 1;
                    let blk_ids: Vec<u32> = chunk.iter().map(|(_, blk)| *blk).collect();
                    for (slot, (page, _)) in chunk.iter().enumerate() {
                        table.flip_mutable(*page, local_seg_id, slot as u32);
                    }
                    new_segs.push(NewLocalSeg {
                        local_seg_id,
                        seg_uuid: *uuid::Uuid::new_v4().as_bytes(),
                        blk_ids,
                    });
                    idx = end;
                }
                table.collapse_all_immutable_l2();
                let sealed_runs = table.extents.as_ref().clone();
                let still_referenced: BTreeSet<u32> =
                    sealed_runs.iter().map(|r| r.seg_idx).collect();
                let old_pinned: Vec<u32> = vol
                    .pinned_local_segs
                    .lock()
                    .unwrap()
                    .iter()
                    .copied()
                    .collect();
                let dropped_segs: Vec<u32> = old_pinned
                    .into_iter()
                    .filter(|id| !still_referenced.contains(id))
                    .collect();
                let rec = WalRecord::SealSnapshot {
                    vol_id: vol.vol_id,
                    snap_id: snap_name.to_string(),
                    new_local_segs: new_segs,
                    sealed_runs,
                };
                let mut records = vec![rec];
                let mut pending = Vec::new();
                let pins = self.publish_pins.lock().unwrap();
                for &id in &dropped_segs {
                    if pins.segs.get(&id).copied().unwrap_or(0) > 0 {
                        continue;
                    }
                    if let Some(seg) = meta.segs.get(id) {
                        if seg.pin_refs <= 1 && !seg.s3_uploaded {
                            records.push(WalRecord::DropLocalSeg { local_seg_id: id });
                            pending.extend(seg.blk_ids.iter().copied());
                        }
                    }
                }
                (records, pending, dropped_segs)
            };
            self.commit_no_ckpt(records.clone(), pending, false)?;
            let mut meta = self.meta.write().unwrap();
            for rec in &records {
                apply_record(&mut meta, rec)?;
            }
            for id in dropped_segs {
                if meta.segs.get(id).map(|s| s.pin_refs == 0).unwrap_or(false) {
                    if let Some(seg) = meta.segs.remove(id) {
                        if seg.s3_uploaded {
                            for frame in &seg.frames {
                                release_cached.extend(frame.resident_blks());
                            }
                        }
                    }
                }
            }
        }
        for blk in release_cached {
            self.pool.release_now(blk);
        }
        self.maybe_checkpoint();
        Ok(())
    }

    pub fn clone_local(
        &self,
        src_snap: &str,
        dst_vol: &str,
        role: Option<VolumeRole>,
    ) -> Result<()> {
        self.clone_local_with_flags(src_snap, dst_vol, role, false)
    }

    pub fn clone_local_with_flags(
        &self,
        src: &str,
        dst_vol: &str,
        role: Option<VolumeRole>,
        readonly: bool,
    ) -> Result<()> {
        check_name(src)?;
        check_name(dst_vol)?;
        self.ensure_wal_room(false)?;
        let src_is_volume = {
            let meta = self.meta.read().unwrap();
            if meta.snaps.contains_key(src) {
                false
            } else if meta.volumes.contains_key(src) {
                true
            } else {
                return Err(Error::new(
                    libc::ENOENT,
                    format!("snapshot or volume {src} not found"),
                ));
            }
        };
        let src_vol = if src_is_volume {
            Some(self.volume(src)?)
        } else {
            None
        };
        let _sealing = src_vol.as_ref().map(|vol| {
            let mut guard = vol.seal_wait.0.lock().unwrap();
            *guard = true;
            vol.sealing.store(true, Ordering::Release);
            SealingGuard(vol.as_ref())
        });
        let _seal = src_vol.as_ref().map(|vol| vol.seal.write().unwrap());
        if let Some(vol) = src_vol.as_ref() {
            self.check_not_fenced(vol)?;
            self.flush_volume_no_ckpt(vol)?;
            self.seal_volume_locked(vol)?;
        }
        {
            let _ddl = self.ddl_lock.lock().unwrap();
            let rec = {
                let mut meta = self.meta.write().unwrap();
                if meta.volumes.contains_key(dst_vol) || meta.snaps.contains_key(dst_vol) {
                    return Err(Error::eexist(format!("{dst_vol} already exists")));
                }
                let (src_role, origin, pinned) = if let Some(snap) = meta.snaps.get(src) {
                    if self.origin_blocked(src)
                        || (self.is_fenced()
                            && (!snap.origin.manifest_uuids.is_empty()
                                || meta.segs.any_uploaded(&snap.pinned_local_segs)))
                    {
                        return Err(Error::eio(format!("{src} is fenced")));
                    }
                    (
                        snap.role,
                        snap.origin.clone(),
                        snap.pinned_local_segs.clone(),
                    )
                } else {
                    let vol = meta.volumes.get(src).cloned().ok_or_else(|| {
                        Error::new(libc::ENOENT, format!("snapshot or volume {src} not found"))
                    })?;
                    if !vol.table.read().unwrap().collect_mutables().is_empty() {
                        return Err(Error::eio(format!(
                            "clone source {src} still has mutable pages"
                        )));
                    }
                    let origin = vol.origin.lock().unwrap().clone();
                    let pinned = vol.pinned_local_segs.lock().unwrap().clone();
                    if self.origin_blocked(src)
                        || (self.is_fenced()
                            && (!origin.manifest_uuids.is_empty()
                                || meta.segs.any_uploaded(&pinned)))
                    {
                        return Err(Error::eio(format!("{src} is fenced")));
                    }
                    (vol.role, origin, pinned)
                };
                let _ = (origin, pinned);
                let role = role.unwrap_or(src_role);
                let vol_id = meta.next_vol_id;
                meta.next_vol_id += 1;
                WalRecord::CloneLocal {
                    src_snap_id: src.to_string(),
                    dst_vol_id: vol_id,
                    dst_name: dst_vol.to_string(),
                    role,
                    readonly,
                }
            };
            self.commit_no_ckpt(vec![rec.clone()], Vec::new(), false)?;
            let mut meta = self.meta.write().unwrap();
            apply_record(&mut meta, &rec)?;
        }
        drop(_seal);
        drop(_sealing);
        self.maybe_checkpoint();
        Ok(())
    }

    fn seal_volume_locked(&self, vol: &Volume) -> Result<()> {
        {
            let table = vol.table.read().unwrap();
            if table.collect_mutables().is_empty() {
                return Ok(());
            }
        }
        let mut release_cached = Vec::new();
        {
            let _ddl = self.ddl_lock.lock().unwrap();
            let (records, pending, dropped_segs) = {
                let mut meta = self.meta.write().unwrap();
                if !meta.by_id.contains_key(&vol.vol_id) {
                    return Err(Error::new(libc::ENOENT, format!("{} not found", vol.name)));
                }
                let mut table = vol.table.read().unwrap().clone();
                let mutables = table.collect_mutables();
                if mutables.is_empty() {
                    return Ok(());
                }
                let mut new_segs = Vec::new();
                let mut idx = 0usize;
                while idx < mutables.len() {
                    let end = (idx + MAX_PAGES_PER_SEG).min(mutables.len());
                    let chunk = &mutables[idx..end];
                    let local_seg_id = meta.next_local_seg_id;
                    meta.next_local_seg_id += 1;
                    let blk_ids: Vec<u32> = chunk.iter().map(|(_, blk)| *blk).collect();
                    for (slot, (page, _)) in chunk.iter().enumerate() {
                        table.flip_mutable(*page, local_seg_id, slot as u32);
                    }
                    new_segs.push(NewLocalSeg {
                        local_seg_id,
                        seg_uuid: *uuid::Uuid::new_v4().as_bytes(),
                        blk_ids,
                    });
                    idx = end;
                }
                table.collapse_all_immutable_l2();
                let sealed_runs = table.extents.as_ref().clone();
                let still_referenced: BTreeSet<u32> =
                    sealed_runs.iter().map(|r| r.seg_idx).collect();
                let old_pinned: Vec<u32> = vol
                    .pinned_local_segs
                    .lock()
                    .unwrap()
                    .iter()
                    .copied()
                    .collect();
                let dropped_segs: Vec<u32> = old_pinned
                    .into_iter()
                    .filter(|id| !still_referenced.contains(id))
                    .collect();
                let rec = WalRecord::SealVolume {
                    vol_id: vol.vol_id,
                    new_local_segs: new_segs,
                    sealed_runs,
                };
                let mut records = vec![rec];
                let mut pending = Vec::new();
                let pins = self.publish_pins.lock().unwrap();
                for &id in &dropped_segs {
                    if pins.segs.get(&id).copied().unwrap_or(0) > 0 {
                        continue;
                    }
                    if let Some(seg) = meta.segs.get(id) {
                        if seg.pin_refs <= 1 && !seg.s3_uploaded {
                            records.push(WalRecord::DropLocalSeg { local_seg_id: id });
                            pending.extend(seg.blk_ids.iter().copied());
                        }
                    }
                }
                (records, pending, dropped_segs)
            };
            self.commit_no_ckpt(records.clone(), pending, false)?;
            let mut meta = self.meta.write().unwrap();
            for rec in &records {
                apply_record(&mut meta, rec)?;
            }
            for id in dropped_segs {
                if meta.segs.get(id).map(|s| s.pin_refs == 0).unwrap_or(false) {
                    if let Some(seg) = meta.segs.remove(id) {
                        if seg.s3_uploaded {
                            for frame in &seg.frames {
                                release_cached.extend(frame.resident_blks());
                            }
                        }
                    }
                }
            }
        }
        for blk in release_cached {
            self.pool.release_now(blk);
        }
        Ok(())
    }

    pub fn delete(&self, kind: &str, name: &str) -> Result<()> {
        match kind {
            "volume" => self.delete_volume(name),
            "snapshot" => self.delete_snapshot(name),
            "remote-snapshot" => self.delete_remote_snapshot(name),
            other => Err(Error::einval(format!(
                "delete kind must be volume, snapshot, or remote-snapshot, not '{other}'"
            ))),
        }
    }

    fn delete_volume(&self, name: &str) -> Result<()> {
        let vol = self.volume(name)?;
        let mut release_cached = Vec::new();
        {
            let _seal = vol.seal.write().unwrap();
            self.flush_volume_no_ckpt(&vol)?;
            let _ddl = self.ddl_lock.lock().unwrap();
            let (rec, records, pending, pinned) = {
                let meta = self.meta.read().unwrap();
                if !meta.by_id.contains_key(&vol.vol_id) {
                    return Err(Error::new(libc::ENOENT, format!("{name} not found")));
                }
                vol.try_begin_delete()?;
                let mut pending = Vec::new();
                {
                    let table = vol.table.read().unwrap();
                    for (_, blk) in table.collect_mutables() {
                        pending.push(blk);
                    }
                }
                let rec = WalRecord::DeleteVolume { vol_id: vol.vol_id };
                let pinned: Vec<u32> = vol
                    .pinned_local_segs
                    .lock()
                    .unwrap()
                    .iter()
                    .copied()
                    .collect();
                let mut records = vec![rec.clone()];
                let pins = self.publish_pins.lock().unwrap();
                for id in &pinned {
                    if let Some(seg) = meta.segs.get(*id) {
                        if seg.pin_refs <= 1 && !seg.s3_uploaded {
                            if pins.segs.get(id).copied().unwrap_or(0) > 0 {
                                vol.cancel_delete();
                                return Err(Error::ebusy(format!(
                                    "{name} shares a segment currently being published"
                                )));
                            }
                            records.push(WalRecord::DropLocalSeg { local_seg_id: *id });
                            pending.extend(seg.blk_ids.iter().copied());
                        }
                    }
                }
                (rec, records, pending, pinned)
            };
            if let Err(err) = self.commit_no_ckpt(records, pending, true) {
                vol.cancel_delete();
                return Err(err);
            }
            let mut meta = self.meta.write().unwrap();
            apply_record(&mut meta, &rec)?;
            for id in pinned {
                if meta.segs.get(id).map(|s| s.pin_refs == 0).unwrap_or(false) {
                    if let Some(seg) = meta.segs.remove(id) {
                        if seg.s3_uploaded {
                            for frame in &seg.frames {
                                release_cached.extend(frame.resident_blks());
                            }
                        }
                    }
                }
            }
            drop(meta);
            if let Some(lease) = self.lease.get() {
                lease.forget_origin(name);
            }
        }
        for blk in release_cached {
            self.pool.release_now(blk);
        }
        self.maybe_checkpoint();
        Ok(())
    }

    fn delete_snapshot(&self, name: &str) -> Result<()> {
        let mut release_cached = Vec::new();
        {
            let _ddl = self.ddl_lock.lock().unwrap();
            let (rec, records, pending, pinned) = {
                let meta = self.meta.read().unwrap();
                let snap = meta.snaps.get(name).ok_or_else(|| {
                    Error::new(libc::ENOENT, format!("snapshot {name} not found"))
                })?;
                let pins = self.publish_pins.lock().unwrap();
                if pins.snaps.get(name).copied().unwrap_or(0) > 0 {
                    return Err(Error::ebusy(format!(
                        "snapshot {name} is currently being published"
                    )));
                }
                snap.try_begin_delete()?;
                let pinned: Vec<u32> = snap.pinned_local_segs.iter().copied().collect();
                let rec = WalRecord::DeleteLocalSnap {
                    snap_id: name.to_string(),
                };
                let mut records = vec![rec.clone()];
                let mut pending = Vec::new();
                for id in &pinned {
                    if let Some(seg) = meta.segs.get(*id) {
                        if seg.pin_refs <= 1 && !seg.s3_uploaded {
                            if pins.segs.get(id).copied().unwrap_or(0) > 0 {
                                snap.cancel_delete();
                                return Err(Error::ebusy(format!(
                                    "snapshot {name} segment is currently being published"
                                )));
                            }
                            records.push(WalRecord::DropLocalSeg { local_seg_id: *id });
                            pending.extend(seg.blk_ids.iter().copied());
                        }
                    }
                }
                (rec, records, pending, pinned)
            };
            if let Err(err) = self.commit_no_ckpt(records, pending, true) {
                if let Some(snap) = self.meta.read().unwrap().snaps.get(name) {
                    snap.cancel_delete();
                }
                return Err(err);
            }
            let mut meta = self.meta.write().unwrap();
            apply_record(&mut meta, &rec)?;
            for id in pinned {
                if meta.segs.get(id).map(|s| s.pin_refs == 0).unwrap_or(false) {
                    if let Some(seg) = meta.segs.remove(id) {
                        if seg.s3_uploaded {
                            for frame in &seg.frames {
                                release_cached.extend(frame.resident_blks());
                            }
                        }
                    }
                }
            }
            drop(meta);
            if let Some(lease) = self.lease.get() {
                lease.forget_origin(name);
            }
        }
        for blk in release_cached {
            self.pool.release_now(blk);
        }
        self.maybe_checkpoint();
        Ok(())
    }

    pub fn resize(&self, new_size: u64) -> Result<()> {
        self.pool.resize(new_size)
    }

    pub fn resize_volume(&self, name: &str, new_size: u64) -> Result<()> {
        check_name(name)?;
        if new_size == 0 || new_size % BLOCK_SIZE != 0 {
            return Err(Error::einval(
                "volume size must be a positive multiple of 4 KiB",
            ));
        }
        let vol = self.volume(name)?;
        self.ensure_wal_room(false)?;
        let _sealing = {
            let mut guard = vol.seal_wait.0.lock().unwrap();
            *guard = true;
            vol.sealing.store(true, Ordering::Release);
            SealingGuard(&vol)
        };
        let _seal = vol.seal.write().unwrap();
        self.flush_volume_no_ckpt(&vol)?;
        let _ddl = self.ddl_lock.lock().unwrap();
        if !self
            .meta
            .read()
            .unwrap()
            .volumes
            .get(name)
            .is_some_and(|current| Arc::ptr_eq(current, &vol))
        {
            return Err(Error::new(libc::ENOENT, format!("{name} not found")));
        }
        if vol.is_readonly() {
            return Err(Error::erofs(format!("{name} is read-only")));
        }
        if vol.attached() {
            return Err(Error::ebusy(format!("{name} is attached")));
        }
        let current = vol.size();
        if new_size < current {
            return Err(Error::einval("s3pool volume resize cannot shrink"));
        }
        if new_size == current {
            return Ok(());
        }
        let rec = WalRecord::ResizeVolume {
            vol_id: vol.vol_id,
            virtual_size: new_size,
        };
        self.commit_no_ckpt(vec![rec.clone()], Vec::new(), false)?;
        let mut meta = self.meta.write().unwrap();
        apply_record(&mut meta, &rec)?;
        drop(meta);
        drop(_ddl);
        self.maybe_checkpoint();
        Ok(())
    }

    pub fn set_readonly(&self, name: &str, readonly: bool) -> Result<()> {
        let vol = self.volume(name)?;
        let _sealing = if readonly {
            let mut guard = vol.seal_wait.0.lock().unwrap();
            *guard = true;
            vol.sealing.store(true, Ordering::Release);
            Some(SealingGuard(&vol))
        } else {
            None
        };
        let _seal = if readonly {
            Some(vol.seal.write().unwrap())
        } else {
            None
        };
        let _ddl = self.ddl_lock.lock().unwrap();
        if !self
            .meta
            .read()
            .unwrap()
            .volumes
            .get(name)
            .is_some_and(|current| Arc::ptr_eq(current, &vol))
        {
            return Err(Error::new(libc::ENOENT, format!("{name} not found")));
        }
        if vol.attached() && readonly {
            return Err(Error::ebusy(format!("{name} is attached")));
        }
        if vol.is_readonly() == readonly {
            return Ok(());
        }
        if readonly {
            // Read-only sessions cannot flush, so persist earlier writes now.
            self.flush_volume_no_ckpt(&vol)?;
        }
        let rec = WalRecord::SetReadonly {
            vol_id: vol.vol_id,
            readonly,
        };
        self.commit_no_ckpt(vec![rec.clone()], Vec::new(), false)?;
        let mut meta = self.meta.write().unwrap();
        apply_record(&mut meta, &rec)?;
        drop(meta);
        drop(_ddl);
        self.maybe_checkpoint();
        Ok(())
    }

    pub fn object_info(&self, name: &str) -> Result<(String, u64, VolumeRole, bool)> {
        if is_import_stage(name) {
            return Err(Error::new(libc::ENOENT, format!("{name} not found")));
        }
        let meta = self.meta.read().unwrap();
        if let Some(vol) = meta.volumes.get(name) {
            return Ok((
                "volume".to_string(),
                vol.size(),
                vol.role,
                vol.is_readonly(),
            ));
        }
        if let Some(snap) = meta.snaps.get(name) {
            return Ok(("snapshot".to_string(), snap.virtual_size, snap.role, true));
        }
        Err(Error::new(libc::ENOENT, format!("{name} not found")))
    }

    pub fn list_objects(&self) -> Vec<(String, String, u64, VolumeRole, bool)> {
        let meta = self.meta.read().unwrap();
        let mut out = Vec::new();
        for vol in meta.volumes.values() {
            let name = vol.name.clone();
            if is_import_stage(&name) {
                continue;
            }
            out.push((
                name,
                "volume".to_string(),
                vol.size(),
                vol.role,
                vol.is_readonly(),
            ));
        }
        for snap in meta.snaps.values() {
            out.push((
                snap.snap_id.clone(),
                "snapshot".to_string(),
                snap.virtual_size,
                snap.role,
                true,
            ));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        out
    }

    pub fn import_file(
        self: &Arc<Self>,
        name: &str,
        path: &std::path::Path,
        role: VolumeRole,
        readonly: bool,
    ) -> Result<()> {
        let path_text = path.to_string_lossy();
        if path_text
            .chars()
            .any(|c| c.is_whitespace() || c.is_control())
        {
            return Err(Error::einval("import path must not contain whitespace"));
        }
        if !path.is_absolute() {
            return Err(Error::einval("import path must be absolute"));
        }
        use std::io::Read;
        let mut file = std::fs::File::open(path)
            .map_err(|e| Error::from_io(&format!("open {}", path.display()), e))?;
        let len = file
            .metadata()
            .map_err(|e| Error::from_io(&format!("stat {}", path.display()), e))?
            .len();
        if len == 0 {
            return Err(Error::einval("import file is empty"));
        }
        let size = len.div_ceil(BLOCK_SIZE) * BLOCK_SIZE;
        check_name(name)?;
        {
            let meta = self.meta.read().unwrap();
            if meta.volumes.contains_key(name) || meta.snaps.contains_key(name) {
                return Err(Error::eexist(format!("{name} already exists")));
            }
        }
        let stage = format!("{IMPORT_PREFIX}{}", uuid::Uuid::new_v4().as_simple());
        self.create_volume_named(&stage, size, role, false)?;
        let write = (|| {
            let sess = S3PoolSession::open_with_stage(Arc::clone(self), &stage, false, true)?;
            let mut off = 0u64;
            let mut page = vec![0u8; BLOCK_SIZE as usize];
            while off < size {
                page.fill(0);
                let want = ((len - off.min(len)) as usize).min(BLOCK_SIZE as usize);
                if want > 0 {
                    file.read_exact(&mut page[..want])
                        .map_err(|e| Error::from_io(&format!("read {}", path.display()), e))?;
                }
                if page.iter().any(|b| *b != 0) {
                    // No frontend retries throttled writes on this path.
                    while let Err(err) = sess.pwrite(&page, off, IoFlags::default()) {
                        if !err.is_throttle() {
                            return Err(err);
                        }
                        sess.flush()?;
                        if self.wal_pct() >= 80 {
                            self.checkpoint()?;
                        }
                    }
                }
                off += BLOCK_SIZE;
            }
            sess.flush()?;
            Ok(())
        })();
        if let Err(err) = write {
            let _ = self.delete("volume", &stage);
            return Err(err);
        }
        if let Err(err) = self.rename_volume(&stage, name, readonly) {
            let _ = self.delete("volume", &stage);
            return Err(err);
        }
        Ok(())
    }

    fn rename_volume(&self, old: &str, new: &str, readonly: bool) -> Result<()> {
        self.ensure_wal_room(false)?;
        {
            let _ddl = self.ddl_lock.lock().unwrap();
            let records = {
                let meta = self.meta.read().unwrap();
                if meta.volumes.contains_key(new) || meta.snaps.contains_key(new) {
                    return Err(Error::eexist(format!("{new} already exists")));
                }
                let vol_id = meta
                    .volumes
                    .get(old)
                    .ok_or_else(|| Error::new(libc::ENOENT, format!("{old} not found")))?
                    .vol_id;
                let mut records = Vec::with_capacity(2);
                if readonly {
                    records.push(WalRecord::SetReadonly { vol_id, readonly });
                }
                records.push(WalRecord::RenameVolume {
                    vol_id,
                    new_name: new.to_string(),
                });
                records
            };
            self.commit_no_ckpt(records.clone(), Vec::new(), false)?;
            let mut meta = self.meta.write().unwrap();
            for rec in &records {
                apply_record(&mut meta, rec)?;
            }
        }
        self.maybe_checkpoint();
        Ok(())
    }

    fn discard_import_stages(&self) -> Result<()> {
        let stages: Vec<String> = self
            .meta
            .read()
            .unwrap()
            .volumes
            .keys()
            .filter(|name| is_import_stage(name))
            .cloned()
            .collect();
        for name in stages {
            // Delete cannot checkpoint by itself, and a crash may leave the WAL full.
            match self.delete_volume(&name) {
                Err(err) if err.errno == libc::ENOSPC => {
                    self.checkpoint()?;
                    self.delete_volume(&name)?;
                }
                result => result?,
            }
        }
        Ok(())
    }

    pub fn status_line(&self) -> String {
        let (uuid, total, used, free) = self.pool.status();
        let wal = self.wal.state.lock().unwrap();
        let used_wal = wal_used(&wal);
        let pct = if wal.wal_bytes == 0 {
            0
        } else {
            used_wal * 100 / wal.wal_bytes
        };
        drop(wal);
        let fenced = self.is_fenced();
        let session_state = if fenced {
            "fenced"
        } else if let Some(lease) = self.lease.get() {
            lease.state_name()
        } else {
            "local"
        };
        let mut fenced_vols = Vec::new();
        if fenced || session_state == "degraded" {
            let meta = self.meta.read().unwrap();
            for vol in meta.volumes.values() {
                if self.origin_blocked(&vol.name) || (fenced && Self::depends_on_s3(&meta, vol)) {
                    fenced_vols.push(vol.name.clone());
                }
            }
            fenced_vols.sort();
        }
        format!(
            "pool_uuid={} total_blocks={total} used_blocks={used} free_blocks={free} wal_usage_pct={pct} s3_session_state={session_state} fenced_volumes={}\n",
            hex_uuid(&uuid),
            fenced_vols.join(",")
        )
    }

    pub fn set_lease(&self, lease: Arc<LeaseManager>) {
        assert!(self.lease.set(lease).is_ok(), "lease already installed");
        self.set_fenced(false);
    }

    pub fn checkpoint(&self) -> Result<()> {
        self.checkpoint_with(encode_checkpoint)
    }

    fn checkpoint_with(&self, encode: impl FnOnce(&Checkpoint) -> Result<Vec<u8>>) -> Result<()> {
        let _ckpt = self.ckpt_lock.lock().unwrap();
        let (ckpt, seq, tail_bytes, head_off) = {
            let _ddl = self.ddl_lock.lock().unwrap();
            let meta = self.meta.read().unwrap();
            let wal = self.wal.state.lock().unwrap();
            let ckpt =
                snapshot_checkpoint(&meta, self.pool.superblock().sb_gen + 1, wal.durable_seq);
            let head_off = if wal.wal_bytes == 0 {
                0
            } else {
                wal.tail_bytes % wal.wal_bytes
            };
            (ckpt, wal.durable_seq, wal.tail_bytes, head_off)
        };
        let result =
            encode(&ckpt).and_then(|payload| self.pool.commit_checkpoint(&payload, seq, head_off));
        if let Err(err) = result {
            if err.errno == libc::ENOSPC {
                self.checkpoint_full.store(true, Ordering::Release);
            }
            return Err(err);
        }
        self.checkpoint_full.store(false, Ordering::Release);
        let mut wal = self.wal.state.lock().unwrap();
        wal.head_bytes = wal.head_bytes.max(tail_bytes);
        self.wal.used_bytes.store(wal_used(&wal), Ordering::Release);
        Ok(())
    }

    pub fn shutdown(&self) {
        self.prefetch_stop.store(true, Ordering::Release);
        self.wait_prefetches();
        let names = self.list_exports();
        for name in names {
            if let Ok(vol) = self.volume(&name) {
                if let Err(err) = self.flush_volume(&vol) {
                    eprintln!("s3pool: shutdown flush failed for {name}: {err}");
                    return;
                }
            }
        }
        if let Err(err) = self.checkpoint() {
            eprintln!("s3pool: shutdown checkpoint failed: {err}");
            return;
        }
        let generation = self.pool.superblock().sb_gen + 1;
        let cache = encode_clean_cache(generation, self.meta.read().unwrap().segs.cached_frames());
        if let Err(err) = self
            .pool
            .write_clean_cache(&cache)
            .and_then(|_| self.pool.set_clean_shutdown(true))
        {
            eprintln!("s3pool: shutdown cache not committed: {err}");
        }
    }

    pub fn origin_bindings(&self) -> Vec<OriginBinding> {
        let meta = self.meta.read().unwrap();
        let mut out = Vec::new();
        for vol in meta.volumes.values() {
            let origin = vol.origin.lock().unwrap();
            let pinned = vol.pinned_local_segs.lock().unwrap();
            out.push(origin.binding(&vol.name, &pinned, &meta.segs));
        }
        for snap in meta.snaps.values() {
            out.push(
                snap.origin
                    .binding(&snap.snap_id, &snap.pinned_local_segs, &meta.segs),
            );
        }
        out
    }

    pub fn set_dirty_limit(&self, bytes: u64) {
        self.dirty_limit.store(bytes, Ordering::Release);
    }

    pub fn store_clone(&self) -> Result<Arc<dyn crate::backend::s3pool::s3client::S3Store>> {
        self.store
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Error::enotsup("s3 store is not configured"))
    }

    pub fn set_fenced(&self, fenced: bool) {
        self.fenced.store(fenced, Ordering::Release);
    }

    pub fn is_fenced(&self) -> bool {
        self.fenced.load(Ordering::Acquire)
            || self.lease.get().is_some_and(|lease| lease.is_fenced())
    }

    // Same order as snapshot/delete: meta before pinned_local_segs.
    fn depends_on_s3(meta: &Meta, vol: &Volume) -> bool {
        !vol.origin.lock().unwrap().manifest_uuids.is_empty()
            || meta
                .segs
                .any_uploaded(&vol.pinned_local_segs.lock().unwrap())
    }

    pub(super) fn origin_blocked(&self, name: &str) -> bool {
        self.lease.get().is_some_and(|lease| lease.blocked(name))
    }

    fn check_not_fenced(&self, vol: &Volume) -> Result<()> {
        if (self.is_fenced() && Self::depends_on_s3(&self.meta.read().unwrap(), vol))
            || self.origin_blocked(&vol.name)
        {
            return Err(Error::eio(format!("{} is fenced", vol.name)));
        }
        Ok(())
    }

    pub fn maybe_checkpoint(&self) {
        if self.wal_pct() >= 50 || self.checkpoint_full.load(Ordering::Acquire) {
            if let Err(err) = self.checkpoint() {
                eprintln!(
                    "s3pool: automatic checkpoint failed (wal_pct={}%): {err}",
                    self.wal_pct()
                );
            }
        }
    }

    fn volume(&self, name: &str) -> Result<Arc<Volume>> {
        self.meta
            .read()
            .unwrap()
            .volumes
            .get(name)
            .cloned()
            .ok_or_else(|| Error::new(libc::ENOENT, format!("{name} not found")))
    }

    pub(super) fn ensure_wal_room(&self, reclaim: bool) -> Result<()> {
        if !reclaim && self.checkpoint_full.load(Ordering::Acquire) {
            return Err(Error::new(
                libc::ENOSPC,
                "checkpoint capacity exhausted; delete volumes or snapshots",
            ));
        }
        let pct = self.wal_pct();
        if pct >= 90 && !reclaim {
            return Err(Error::new(libc::ENOSPC, "wal is above 90%"));
        }
        Ok(())
    }

    #[inline]
    fn wal_pct(&self) -> u64 {
        self.wal.used_bytes.load(Ordering::Relaxed) * 100 / self.wal.wal_bytes.max(1)
    }

    // Caller holds ddl_lock. A lease rebuild must see either the whole
    // committed origin or none of it, never a gap after the pin check.
    pub(super) fn commit_pinned_ddl(
        &self,
        records: Vec<WalRecord>,
        epoch: Option<[u8; 16]>,
    ) -> Result<()> {
        if self.is_fenced() {
            return Err(Error::eio("node is fenced"));
        }
        let _lease_guard = match (self.lease.get(), epoch) {
            (Some(lease), Some(epoch)) => Some(lease.lock_epoch(epoch)?),
            (None, None) => None,
            _ => return Err(Error::new(libc::ESTALE, "node lease changed")),
        };
        self.commit_no_ckpt(records.clone(), Vec::new(), false)?;
        {
            let mut meta = self.meta.write().unwrap();
            for rec in &records {
                apply_record(&mut meta, rec)?;
            }
        }
        if let Some(lease) = self.lease.get() {
            lease.promote_locked(&self.origin_bindings());
        }
        Ok(())
    }

    pub(crate) fn commit_no_ckpt(
        &self,
        records: Vec<WalRecord>,
        pending_free: Vec<u32>,
        _allow_when_full: bool,
    ) -> Result<u64> {
        // Do not reject flushes for already accepted data or reclamation.
        if records.iter().any(|r| {
            matches!(
                r,
                WalRecord::CreateVolume { .. }
                    | WalRecord::CloneLocal { .. }
                    | WalRecord::SealSnapshot { .. }
                    | WalRecord::SealVolume { .. }
                    | WalRecord::ResizeVolume { .. }
                    | WalRecord::SetReadonly { .. }
                    | WalRecord::RenameVolume { .. }
                    | WalRecord::RegisterRemote { .. }
                    | WalRecord::MarkSegUploaded { .. }
            )
        }) {
            self.ensure_wal_room(false)?;
        }
        self.commit_wal(records, pending_free, false)
    }

    fn commit_wal(
        &self,
        records: Vec<WalRecord>,
        pending_free: Vec<u32>,
        can_checkpoint: bool,
    ) -> Result<u64> {
        let req = Arc::new(CommitReq {
            payload: encode_records(&records)?,
            records,
            pending_free,
            result: Mutex::new(None),
        });
        let need = blocks_needed(req.payload.len()) * BLOCK_SIZE;
        if need > self.wal.wal_bytes {
            return Err(Error::new(libc::ENOSPC, "request exceeds WAL capacity"));
        }
        let mut wal = self.wal.state.lock().unwrap();
        wal.queue.push_back(Arc::clone(&req));
        loop {
            let outcome = req.result.lock().unwrap().take();
            match outcome {
                Some(CommitOutcome::Complete(result)) => return result,
                Some(CommitOutcome::NoRoom) => {
                    if !can_checkpoint {
                        return Err(Error::new(libc::ENOSPC, "wal is full"));
                    }
                    // Never checkpoint in the leader: a DDL waiter may own ddl_lock.
                    // Retry only ring contention, not ENOSPC from the underlying I/O.
                    if wal_used(&wal) + need > wal.wal_bytes {
                        drop(wal);
                        self.checkpoint()?;
                        wal = self.wal.state.lock().unwrap();
                    }
                    wal.queue.push_back(Arc::clone(&req));
                }
                None => {}
            }
            if !wal.leading {
                wal.leading = true;
                drop(wal);
                self.lead_commits();
                wal = self.wal.state.lock().unwrap();
            } else {
                wal = self.wal.cv.wait(wal).unwrap();
            }
        }
    }

    fn lead_commits(&self) {
        loop {
            let batch: Vec<Arc<CommitReq>> = {
                let mut wal = self.wal.state.lock().unwrap();
                if wal.queue.is_empty() {
                    wal.leading = false;
                    self.wal.cv.notify_all();
                    return;
                }
                // Take the largest FIFO prefix that fits, without splitting requests.
                let free = wal.wal_bytes.saturating_sub(wal_used(&wal));
                let mut bytes = 0;
                let mut count = 0;
                for req in &wal.queue {
                    bytes += req.payload.len();
                    if blocks_needed(bytes) * BLOCK_SIZE > free {
                        break;
                    }
                    count += 1;
                }
                if count == 0 {
                    let req = wal.queue.pop_front().unwrap();
                    *req.result.lock().unwrap() = Some(CommitOutcome::NoRoom);
                    self.wal.cv.notify_all();
                    continue;
                }
                wal.queue.drain(..count).collect()
            };
            let outcome = CommitOutcome::Complete(self.run_batch(&batch));
            let _wal = self.wal.state.lock().unwrap();
            for req in &batch {
                *req.result.lock().unwrap() = Some(outcome.clone());
            }
            self.wal.cv.notify_all();
        }
    }

    fn run_batch(&self, batch: &[Arc<CommitReq>]) -> Result<u64> {
        let mut combined;
        let payload = if batch.len() == 1 {
            &batch[0].payload
        } else {
            combined = Vec::with_capacity(batch.iter().map(|req| req.payload.len()).sum());
            for req in batch {
                combined.extend_from_slice(&req.payload);
            }
            &combined
        };
        self.pool.fdatasync()?;
        let (max_seq, written_bytes) = {
            let wal = self.wal.state.lock().unwrap();
            // Never overwrite uncheckpointed WAL blocks, even for reclaim records.
            if wal_used(&wal) + blocks_needed(payload.len()) * BLOCK_SIZE > wal.wal_bytes {
                return Err(Error::new(libc::ENOSPC, "wal is full"));
            }
            let packed = pack_wal_blocks(payload, wal.next_seq, wal.next_batch, wal.uuid_lo);
            let max_seq = packed.last().map(|(s, _)| *s).unwrap_or(wal.durable_seq);
            let mut bytes = Vec::with_capacity(packed.len() * 4096);
            for (_, block) in &packed {
                bytes.extend_from_slice(block);
            }
            let tail_off = wal.tail_bytes % wal.wal_bytes;
            wal_pwrite(
                self.pool.io().as_ref(),
                wal.wal_off,
                wal.wal_bytes,
                tail_off,
                &bytes,
            )?;
            (max_seq, bytes.len() as u64)
        };
        if let Err(err) = self.pool.fdatasync() {
            // Advance batch_id so any torn/unflushed WAL blocks from this failed sync
            // can never be mistakenly merged with a subsequent retry batch.
            self.wal.state.lock().unwrap().next_batch += 1;
            return Err(err);
        }
        {
            // Maintain strict lock order (`meta` -> `wal.state`, matching `checkpoint()`):
            // atomically apply committed data-plane records to `committed_table` alongside
            // advancing `wal.durable_seq`, so `checkpoint()` never snapshots unflushed PTEs
            // nor misses a committed WAL record at `durable_seq`.
            let meta = self.meta.read().unwrap();
            let mut wal = self.wal.state.lock().unwrap();
            for rec in batch.iter().flat_map(|req| &req.records) {
                match rec {
                    WalRecord::PutPtes { vol_id, ptes } => {
                        if let Some(vol) = meta.by_id.get(vol_id) {
                            let mut ct = vol.committed_table.lock().unwrap();
                            for (page, blk) in ptes {
                                ct.set_mutable(*page, *blk);
                            }
                        }
                    }
                    WalRecord::ZeroRange {
                        vol_id,
                        start_page,
                        page_len,
                    } => {
                        if let Some(vol) = meta.by_id.get(vol_id) {
                            vol.committed_table
                                .lock()
                                .unwrap()
                                .discard_range(*start_page, *page_len);
                        }
                    }
                    _ => {}
                }
            }
            wal.next_seq = max_seq + 1;
            wal.next_batch += 1;
            wal.tail_bytes += written_bytes;
            wal.durable_seq = max_seq;
            wal.saw_new_wal = true;
            self.wal.used_bytes.store(wal_used(&wal), Ordering::Release);
        }
        for req in batch {
            if !req.pending_free.is_empty() {
                self.pool
                    .queue_pending_free(max_seq, req.pending_free.clone());
            }
        }
        self.pool.advance_durable(max_seq);
        Ok(max_seq)
    }

    fn flush_volume(&self, vol: &Volume) -> Result<()> {
        self.flush_volume_inner(vol, true)?;
        self.maybe_checkpoint();
        Ok(())
    }

    fn flush_volume_no_ckpt(&self, vol: &Volume) -> Result<()> {
        self.flush_volume_inner(vol, false)
    }

    fn dirty_op_budget(&self) -> usize {
        // Leave room for other volumes and DDL between automatic checkpoints.
        let blocks = (self.wal.wal_bytes / BLOCK_SIZE / 4).max(1) as usize;
        MAX_DIRTY_OPS.min(blocks * WAL_PAYLOAD_MAX / DIRTY_OP_WAL_BYTES)
    }

    fn dirty_for_append<'a>(
        &self,
        vol: &'a Volume,
        count: usize,
    ) -> Result<std::sync::MutexGuard<'a, Dirty>> {
        let budget = self.dirty_op_budget();
        debug_assert!(count <= IO_CHUNK_PAGES && count <= budget);
        loop {
            let dirty = vol.dirty.lock().unwrap();
            if dirty.ops.len() + count <= budget {
                return Ok(dirty);
            }
            drop(dirty);
            self.flush_volume(vol)?;
        }
    }

    pub(crate) fn enter_bg_pool(&self) -> crate::backend::s3pool::qos::PoolBgGuard<'_> {
        self.pool_bg.note_wal_pct(self.wal_pct());
        self.pool_bg.enter()
    }

    pub(crate) fn next_publish_qos_task(&self) -> u64 {
        self.publish_qos_seq.fetch_add(1, Ordering::Relaxed)
    }

    fn flush_volume_inner(&self, vol: &Volume, can_checkpoint: bool) -> Result<()> {
        // Keep the in-flight prefix charged to the budget until durable. Concurrent
        // writers may append; on error the original order and frees stay intact.
        let wait_start = Instant::now();
        let _flush = vol.flush_lock.lock().unwrap();
        self.pool_bg.note_flush_wait(wait_start.elapsed());
        self.pool_bg.note_wal_pct(self.wal_pct());
        let dirty = vol.dirty.lock().unwrap();
        let data_dirty = vol.data_dirty.swap(false, Ordering::AcqRel);
        let dirty_bytes = vol.dirty_bytes.load(Ordering::Acquire);
        if dirty.ops.is_empty() {
            debug_assert!(dirty.pending_free.is_empty());
            drop(dirty);
            if data_dirty {
                if let Err(err) = self.flush_data_only() {
                    vol.data_dirty.store(true, Ordering::Release);
                    return Err(err);
                }
                vol.last_sync_dirty.store(0, Ordering::Release);
                sub_dirty_bytes(&vol.dirty_bytes, dirty_bytes);
            }
            return Ok(());
        }
        let mut records = Vec::new();
        let mut batch_ptes: Vec<(u64, u32)> = Vec::new();
        for op in &dirty.ops {
            match *op {
                DirtyOp::PutPte(page, blk) => batch_ptes.push((page, blk)),
                DirtyOp::ZeroRange(start, len) => {
                    if !batch_ptes.is_empty() {
                        records.push(WalRecord::PutPtes {
                            vol_id: vol.vol_id,
                            ptes: std::mem::take(&mut batch_ptes),
                        });
                    }
                    records.push(WalRecord::ZeroRange {
                        vol_id: vol.vol_id,
                        start_page: start,
                        page_len: len,
                    });
                }
            }
        }
        if !batch_ptes.is_empty() {
            records.push(WalRecord::PutPtes {
                vol_id: vol.vol_id,
                ptes: batch_ptes,
            });
        }
        let op_count = dirty.ops.len();
        let free_count = dirty.pending_free.len();
        let pending = dirty.pending_free.clone();
        drop(dirty);
        match self.commit_wal(records, pending, can_checkpoint) {
            Ok(_) => {
                let mut dirty = vol.dirty.lock().unwrap();
                dirty.ops.drain(..op_count);
                dirty.pending_free.drain(..free_count);
                vol.last_sync_dirty.store(0, Ordering::Release);
                sub_dirty_bytes(&vol.dirty_bytes, dirty_bytes);
                Ok(())
            }
            Err(err) => {
                if data_dirty {
                    vol.data_dirty.store(true, Ordering::Release);
                }
                Err(err)
            }
        }
    }

    fn flush_data_only(&self) -> Result<()> {
        let mut st = self.data_sync.state.lock().unwrap();
        // If an fdatasync is already in progress, it may have started before our
        // pwrite finished; wait for it and ensure a subsequent fdatasync completes.
        let want_gen = if st.syncing { st.gen + 2 } else { st.gen + 1 };
        loop {
            if st.gen >= want_gen {
                return match &st.last_err {
                    Some(err) => Err(err.clone()),
                    None => Ok(()),
                };
            }
            if !st.syncing {
                st.syncing = true;
                drop(st);
                let result = self.pool.fdatasync();
                st = self.data_sync.state.lock().unwrap();
                st.syncing = false;
                st.last_err = result.as_ref().err().cloned();
                st.gen += 1;
                self.data_sync.cv.notify_all();
                return result;
            }
            st = self.data_sync.cv.wait(st).unwrap();
        }
    }

    #[inline]
    fn wait_unsealed(vol: &Volume) {
        if !vol.sealing.load(Ordering::Acquire) {
            return;
        }
        let mut sealing = vol.seal_wait.0.lock().unwrap();
        while *sealing {
            sealing = vol.seal_wait.1.wait(sealing).unwrap();
        }
    }

    fn read_page(&self, vol: &Volume, page: u64, out: &mut [u8]) -> Result<()> {
        let lock = &vol.page_locks[(page as usize) % PAGE_LOCKS];
        let _guard = lock.read().unwrap();
        let pte = vol.table.read().unwrap().lookup(page);
        match pte {
            Pte::Zero => {
                out.fill(0);
                Ok(())
            }
            Pte::Mutable(blk) => self
                .pool
                .io()
                .pread_at(out, self.pool.data_offset(blk))
                .map_err(|e| Error::from_io("read mutable page", e)),
            Pte::Immutable { seg, slot } => {
                let resident = {
                    let meta = self.meta.read().unwrap();
                    meta.segs.try_acquire_read(seg, slot)?
                };
                drop(_guard);
                if let Some((blk, _frame_guard)) = resident {
                    self.pool
                        .io()
                        .pread_at(out, self.pool.data_offset(blk))
                        .map_err(|e| Error::from_io("read immutable page", e))
                } else {
                    crate::backend::s3pool::qos::with_vol_role(
                        vol.vol_id,
                        vol.role == VolumeRole::Memory,
                        || self.fill_immutable(seg, slot, out),
                    )
                }
            }
        }
    }

    fn read_pages_range(&self, vol: &Volume, start_page: u64, buf: &mut [u8]) -> Result<()> {
        let total_pages = buf.len() / 4096;
        if total_pages <= 1 {
            return if total_pages == 1 {
                self.read_page(vol, start_page, buf)
            } else {
                Ok(())
            };
        }
        let mut idx = 0usize;
        while idx < total_pages {
            let chunk_pages = (total_pages - idx).min(IO_CHUNK_PAGES);
            let chunk_start = start_page + idx as u64;
            let first_bucket = (chunk_start as usize) % PAGE_LOCKS;
            let mut guards: [Option<std::sync::RwLockReadGuard<'_, ()>>; IO_CHUNK_PAGES] =
                [const { None }; IO_CHUNK_PAGES];
            let mut g_idx = 0usize;
            if first_bucket + chunk_pages <= PAGE_LOCKS {
                for b in first_bucket..first_bucket + chunk_pages {
                    guards[g_idx] = Some(vol.page_locks[b].read().unwrap());
                    g_idx += 1;
                }
            } else {
                let wrap = first_bucket + chunk_pages - PAGE_LOCKS;
                for b in 0..wrap {
                    guards[g_idx] = Some(vol.page_locks[b].read().unwrap());
                    g_idx += 1;
                }
                for b in first_bucket..PAGE_LOCKS {
                    guards[g_idx] = Some(vol.page_locks[b].read().unwrap());
                    g_idx += 1;
                }
            }
            let mut ptes = [Pte::Zero; IO_CHUNK_PAGES];
            {
                let table = vol.table.read().unwrap();
                for j in 0..chunk_pages {
                    ptes[j] = table.lookup(chunk_start + j as u64);
                }
            }
            let mut j = 0usize;
            let mut restarted = false;
            while j < chunk_pages {
                match ptes[j] {
                    Pte::Zero => {
                        let start_j = j;
                        j += 1;
                        while j < chunk_pages && matches!(ptes[j], Pte::Zero) {
                            j += 1;
                        }
                        buf[(idx + start_j) * 4096..(idx + j) * 4096].fill(0);
                    }
                    Pte::Mutable(first_blk) => {
                        let start_j = j;
                        j += 1;
                        while j < chunk_pages {
                            if let Pte::Mutable(b) = ptes[j] {
                                if b == first_blk + (j - start_j) as u32 {
                                    j += 1;
                                    continue;
                                }
                            }
                            break;
                        }
                        self.pool
                            .io()
                            .pread_at(
                                &mut buf[(idx + start_j) * 4096..(idx + j) * 4096],
                                self.pool.data_offset(first_blk),
                            )
                            .map_err(|e| Error::from_io("read mutable range", e))?;
                    }
                    Pte::Immutable { seg, slot } => {
                        let resident = {
                            let meta = self.meta.read().unwrap();
                            meta.segs.try_acquire_contig_run(&ptes[..chunk_pages], j)?
                        };
                        if let Some((first_blk, run_len, _frame_guards)) = resident {
                            self.pool
                                .io()
                                .pread_at(
                                    &mut buf[(idx + j) * 4096..(idx + j + run_len) * 4096],
                                    self.pool.data_offset(first_blk),
                                )
                                .map_err(|e| Error::from_io("read immutable range", e))?;
                            j += run_len;
                        } else {
                            // Release page locks during remote S3 fetch to avoid blocking other pages.
                            drop(guards);
                            let dst = &mut buf[(idx + j) * 4096..(idx + j + 1) * 4096];
                            crate::backend::s3pool::qos::with_vol_role(
                                vol.vol_id,
                                vol.role == VolumeRole::Memory,
                                || self.fill_immutable(seg, slot, dst),
                            )?;
                            idx += j + 1;
                            restarted = true;
                            break;
                        }
                    }
                }
            }
            if !restarted {
                idx += chunk_pages;
            }
        }
        Ok(())
    }

    #[inline]
    fn check_write_pressure(&self, vol: &Arc<Volume>) -> Result<()> {
        self.ensure_wal_room(false)?;
        if self.wal_pct() >= 80 {
            return Err(Error::throttle(Duration::from_millis(2)));
        }
        let dirty = vol.dirty_bytes.load(Ordering::Relaxed);
        let limit = self.dirty_limit.load(Ordering::Relaxed);
        if limit > 0 && dirty >= limit / 2 {
            self.writeback.kick(&self.pool, Some(vol));
        }
        crate::backend::s3pool::qos::dirty_throttle(dirty, limit)?;
        let last_sync = vol.last_sync_dirty.load(Ordering::Relaxed);
        if dirty >= last_sync.saturating_add(DIRTY_SYNC_STRIDE_BYTES)
            && vol
                .last_sync_dirty
                .compare_exchange(last_sync, dirty, Ordering::AcqRel, Ordering::Relaxed)
                .is_ok()
        {
            self.writeback.kick(&self.pool, None);
        }
        Ok(())
    }

    fn alloc_one_reclaiming(&self) -> Result<u32> {
        loop {
            match self.pool.alloc_one() {
                Ok(blk) => return Ok(blk),
                Err(err) if err.errno == libc::ENOSPC => {
                    let freed = self.meta.write().unwrap().segs.evict_one();
                    if freed.is_empty() {
                        return Err(err);
                    }
                    for blk in freed {
                        self.pool.release_now(blk);
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn alloc_up_to_reclaiming(&self, max_blocks: u32) -> Result<(u32, u32)> {
        loop {
            match self.pool.alloc_up_to(max_blocks) {
                Ok(res) => return Ok(res),
                Err(err) if err.errno == libc::ENOSPC => {
                    let freed = self.meta.write().unwrap().segs.evict_one();
                    if freed.is_empty() {
                        return Err(err);
                    }
                    for blk in freed {
                        self.pool.release_now(blk);
                    }
                }
                Err(err) => return Err(err),
            }
        }
    }

    fn install_new_pages(&self, vol: &Volume, page: u64, first: u32, count: u32) -> Result<()> {
        // Page locks protect the new run. Do not publish it until a failed
        // automatic flush can no longer leave an unlogged mapping behind.
        let mut dirty = match self.dirty_for_append(vol, count as usize) {
            Ok(dirty) => dirty,
            Err(err) => {
                for k in 0..count {
                    self.pool.release_now(first + k);
                }
                return Err(err);
            }
        };
        let mut table = vol.table.write().unwrap();
        for k in 0..count {
            let page = page + u64::from(k);
            table.set_mutable(page, first + k);
            dirty.ops.push(DirtyOp::PutPte(page, first + k));
        }
        Ok(())
    }

    fn write_page(&self, vol: &Arc<Volume>, page: u64, data: &[u8]) -> Result<()> {
        let lock = &vol.page_locks[(page as usize) % PAGE_LOCKS];
        let _guard = lock.write().unwrap();
        let pte = vol.table.read().unwrap().lookup(page);
        match pte {
            Pte::Mutable(blk) => {
                self.pool
                    .io()
                    .pwrite_at(data, self.pool.data_offset(blk))
                    .map_err(|e| Error::from_io("overwrite page", e))?;
                if !vol.data_dirty.load(Ordering::Relaxed) {
                    vol.data_dirty.store(true, Ordering::Release);
                }
                vol.dirty_bytes.fetch_add(4096, Ordering::Relaxed);
                Ok(())
            }
            _ => {
                let blk = self.alloc_one_reclaiming()?;
                if let Err(err) = self
                    .pool
                    .io()
                    .pwrite_at(data, self.pool.data_offset(blk))
                    .map_err(|e| Error::from_io("write new page", e))
                {
                    self.pool.release_now(blk);
                    return Err(err);
                }
                self.install_new_pages(vol, page, blk, 1)?;
                if !vol.data_dirty.load(Ordering::Relaxed) {
                    vol.data_dirty.store(true, Ordering::Release);
                }
                vol.dirty_bytes.fetch_add(4096, Ordering::Relaxed);
                Ok(())
            }
        }
    }

    fn write_pages_range(&self, vol: &Arc<Volume>, start_page: u64, data: &[u8]) -> Result<()> {
        let total_pages = data.len() / 4096;
        if total_pages <= 1 {
            return if total_pages == 1 {
                self.write_page(vol, start_page, data)
            } else {
                Ok(())
            };
        }
        let mut idx = 0usize;
        while idx < total_pages {
            let chunk_pages = (total_pages - idx).min(IO_CHUNK_PAGES);
            let chunk_start = start_page + idx as u64;
            let first_bucket = (chunk_start as usize) % PAGE_LOCKS;
            let mut guards: [Option<std::sync::RwLockWriteGuard<'_, ()>>; IO_CHUNK_PAGES] =
                [const { None }; IO_CHUNK_PAGES];
            let mut g_idx = 0usize;
            if first_bucket + chunk_pages <= PAGE_LOCKS {
                for b in first_bucket..first_bucket + chunk_pages {
                    guards[g_idx] = Some(vol.page_locks[b].write().unwrap());
                    g_idx += 1;
                }
            } else {
                let wrap = first_bucket + chunk_pages - PAGE_LOCKS;
                for b in 0..wrap {
                    guards[g_idx] = Some(vol.page_locks[b].write().unwrap());
                    g_idx += 1;
                }
                for b in first_bucket..PAGE_LOCKS {
                    guards[g_idx] = Some(vol.page_locks[b].write().unwrap());
                    g_idx += 1;
                }
            }
            let mut ptes = [Pte::Zero; IO_CHUNK_PAGES];
            {
                let table = vol.table.read().unwrap();
                for j in 0..chunk_pages {
                    ptes[j] = table.lookup(chunk_start + j as u64);
                }
            }
            let mut j = 0usize;
            while j < chunk_pages {
                match ptes[j] {
                    Pte::Mutable(first_blk) => {
                        let start_j = j;
                        j += 1;
                        while j < chunk_pages {
                            if let Pte::Mutable(b) = ptes[j] {
                                if b == first_blk + (j - start_j) as u32 {
                                    j += 1;
                                    continue;
                                }
                            }
                            break;
                        }
                        let run_bytes = (j - start_j) * 4096;
                        self.pool
                            .io()
                            .pwrite_at(
                                &data[(idx + start_j) * 4096..(idx + j) * 4096],
                                self.pool.data_offset(first_blk),
                            )
                            .map_err(|e| Error::from_io("overwrite range", e))?;
                        if !vol.data_dirty.load(Ordering::Relaxed) {
                            vol.data_dirty.store(true, Ordering::Release);
                        }
                        vol.dirty_bytes
                            .fetch_add(run_bytes as u64, Ordering::Relaxed);
                    }
                    _ => {
                        let start_j = j;
                        let mut need = 1usize;
                        while start_j + need < chunk_pages
                            && !matches!(ptes[start_j + need], Pte::Mutable(_))
                        {
                            need += 1;
                        }
                        let (first_blk, got) = self.alloc_up_to_reclaiming(need as u32)?;
                        let got_usize = got as usize;
                        let run_bytes = got_usize * 4096;
                        if let Err(err) = self
                            .pool
                            .io()
                            .pwrite_at(
                                &data[(idx + start_j) * 4096..(idx + start_j + got_usize) * 4096],
                                self.pool.data_offset(first_blk),
                            )
                            .map_err(|e| Error::from_io("write new range", e))
                        {
                            for k in 0..got {
                                self.pool.release_now(first_blk + k);
                            }
                            return Err(err);
                        }
                        self.install_new_pages(vol, chunk_start + start_j as u64, first_blk, got)?;
                        if !vol.data_dirty.load(Ordering::Relaxed) {
                            vol.data_dirty.store(true, Ordering::Release);
                        }
                        vol.dirty_bytes
                            .fetch_add(run_bytes as u64, Ordering::Relaxed);
                        j += got_usize;
                    }
                }
            }
            drop(guards);
            idx += chunk_pages;
        }
        Ok(())
    }

    fn zero_range(&self, vol: &Volume, start_page: u64, page_len: u64) -> Result<()> {
        if page_len == 0 {
            return Ok(());
        }
        let mut buckets = BTreeSet::new();
        for page in start_page..start_page + page_len {
            buckets.insert((page as usize) % PAGE_LOCKS);
        }
        let mut guards = Vec::new();
        for i in buckets {
            guards.push(vol.page_locks[i].write().unwrap());
        }
        let mut dirty = self.dirty_for_append(vol, 1)?;
        let freed = vol
            .table
            .write()
            .unwrap()
            .discard_range(start_page, page_len);
        dirty.pending_free.extend(freed);
        dirty.ops.push(DirtyOp::ZeroRange(start_page, page_len));
        Ok(())
    }
}

pub struct S3PoolSession {
    engine: Arc<Engine>,
    vol: Arc<Volume>,
    writable: bool,
    snapshot: bool,
}

impl S3PoolSession {
    pub fn open(engine: Arc<Engine>, name: &str, force_readonly: bool) -> Result<Self> {
        Self::open_with_stage(engine, name, force_readonly, false)
    }

    fn open_with_stage(
        engine: Arc<Engine>,
        name: &str,
        force_readonly: bool,
        allow_stage: bool,
    ) -> Result<Self> {
        if is_import_stage(name) && !allow_stage {
            return Err(Error::new(libc::ENOENT, format!("{name} not found")));
        }
        let (vol, snapshot) = {
            let meta = engine.meta.read().unwrap();
            if let Some(vol) = meta.volumes.get(name).cloned() {
                drop(meta);
                Engine::wait_unsealed(&vol);
                if !engine
                    .meta
                    .read()
                    .unwrap()
                    .volumes
                    .get(name)
                    .is_some_and(|current| Arc::ptr_eq(current, &vol))
                {
                    return Err(Error::new(libc::ENOENT, format!("{name} not found")));
                }
                vol.try_attach()?;
                (vol, false)
            } else if let Some(snap) = meta.snaps.get(name) {
                snap.try_attach()?;
                let vol = new_volume(
                    0,
                    snap.snap_id.clone(),
                    snap.role,
                    true,
                    snap.virtual_size,
                    snap.origin.clone(),
                    snap.table.clone(),
                    snap.pinned_local_segs.clone(),
                );
                (vol, true)
            } else {
                return Err(Error::new(libc::ENOENT, format!("{name} not found")));
            }
        };
        vol.stats.session_open();
        let writable = !snapshot && !force_readonly && !vol.is_readonly();
        Ok(Self {
            engine,
            vol,
            writable,
            snapshot,
        })
    }
}

impl Drop for S3PoolSession {
    fn drop(&mut self) {
        if self.snapshot {
            if let Some(snap) = self.engine.meta.read().unwrap().snaps.get(&self.vol.name) {
                snap.detach();
            }
        } else {
            self.vol.detach();
        }
        self.vol.stats.session_close();
    }
}

impl Session for S3PoolSession {
    fn info(&self) -> SessionInfo {
        SessionInfo {
            virtual_size: self.vol.size(),
            min_block: 4096,
            preferred_block: 4096,
            max_block: u32::MAX,
            writable: self.writable,
            can_flush: self.writable,
            can_fua: self.writable,
            can_zero: self.writable,
            can_fast_zero: false,
            can_extents: true,
            can_multi_conn: true,
            can_discard: self.writable,
        }
    }

    fn volume_stats(&self) -> &VolumeStats {
        &self.vol.stats
    }

    fn check_write_throttle(&self, bytes: u64) -> Result<()> {
        self.engine.check_write_pressure(&self.vol)?;
        self.engine.peek_pool_write_defer(1, bytes)
    }

    fn pread(&self, buf: &mut [u8], offset: u64, _flags: IoFlags) -> Result<()> {
        check_io(self.vol.size(), offset, buf.len() as u64)?;
        self.engine.check_not_fenced(&self.vol)?;
        self.engine.check_pool_read_limit(1, buf.len() as u64)?;
        Engine::wait_unsealed(&self.vol);
        let _seal = self.vol.seal.read().unwrap();
        self.engine
            .read_pages_range(&self.vol, offset / BLOCK_SIZE, buf)
    }

    fn pwrite(&self, buf: &[u8], offset: u64, flags: IoFlags) -> Result<()> {
        if !self.writable || self.vol.is_readonly() {
            return Err(Error::erofs("volume is read-only"));
        }
        check_io(self.vol.size(), offset, buf.len() as u64)?;
        self.engine.check_not_fenced(&self.vol)?;
        // A throttle retries the entire request. Never re-check after a chunk
        // has been written, even when one request exceeds the dirty watermark.
        self.engine.check_write_pressure(&self.vol)?;
        self.engine.check_pool_write_limit(1, buf.len() as u64)?;
        Engine::wait_unsealed(&self.vol);
        let _seal = self.vol.seal.read().unwrap();
        self.engine
            .write_pages_range(&self.vol, offset / BLOCK_SIZE, buf)?;
        if flags.contains(IoFlags::FUA) {
            self.engine.flush_volume(&self.vol)?;
        }
        Ok(())
    }

    fn flush(&self) -> Result<()> {
        self.engine.check_not_fenced(&self.vol)?;
        if self.snapshot || !self.writable {
            return Ok(());
        }
        Engine::wait_unsealed(&self.vol);
        let _seal = self.vol.seal.read().unwrap();
        self.engine.flush_volume(&self.vol)
    }

    fn flush_cache(&self) -> Result<()> {
        Ok(())
    }

    fn write_zeroes(&self, offset: u64, len: u32, flags: IoFlags) -> Result<()> {
        if !self.writable || self.vol.is_readonly() {
            return Err(Error::erofs("volume is read-only"));
        }
        check_io(self.vol.size(), offset, u64::from(len))?;
        self.engine.check_not_fenced(&self.vol)?;
        self.engine.ensure_wal_room(false)?;
        self.engine.check_pool_write_limit(1, u64::from(len))?;
        Engine::wait_unsealed(&self.vol);
        let _seal = self.vol.seal.read().unwrap();
        self.engine
            .zero_range(&self.vol, offset / BLOCK_SIZE, u64::from(len) / BLOCK_SIZE)?;
        if flags.contains(IoFlags::FUA) {
            self.engine.flush_volume(&self.vol)?;
        }
        Ok(())
    }

    fn extents(&self, offset: u64, len: u32, flags: IoFlags, out: &mut Vec<Extent>) -> Result<()> {
        check_io(self.vol.size(), offset, u64::from(len))?;
        out.clear();
        let req_one = flags.contains(IoFlags::REQ_ONE);
        let _seal = self.vol.seal.read().unwrap();
        let table = self.vol.table.read().unwrap();
        let mut page = offset / BLOCK_SIZE;
        let end_page = (offset + u64::from(len)) / BLOCK_SIZE;
        while page < end_page {
            let (zero, run_end_page) = table.next_extent_class(page, end_page);
            let run_bytes = (run_end_page - page) * BLOCK_SIZE;
            out.push(Extent {
                length: run_bytes as u32,
                flags: if zero { EXTENT_HOLE | EXTENT_ZERO } else { 0 },
            });
            if req_one {
                break;
            }
            page = run_end_page;
        }
        Ok(())
    }
}

pub(crate) fn check_name(name: &str) -> Result<()> {
    if !valid_export_name(name) || name.starts_with('.') {
        return Err(Error::einval(format!("invalid name '{name}'")));
    }
    Ok(())
}

fn is_import_stage(name: &str) -> bool {
    name.starts_with(IMPORT_PREFIX)
}

fn check_io(virtual_size: u64, offset: u64, len: u64) -> Result<()> {
    if offset % BLOCK_SIZE != 0 || len % BLOCK_SIZE != 0 {
        return Err(Error::einval("s3pool I/O must be 4 KiB aligned"));
    }
    if offset
        .checked_add(len)
        .map(|end| end > virtual_size)
        .unwrap_or(true)
    {
        return Err(Error::einval("I/O is past the end of the volume"));
    }
    Ok(())
}

fn wal_used(wal: &WalState) -> u64 {
    wal.tail_bytes.saturating_sub(wal.head_bytes)
}

fn blocks_needed(payload_len: usize) -> u64 {
    if payload_len == 0 {
        1
    } else {
        payload_len.div_ceil(WAL_PAYLOAD_MAX) as u64
    }
}

fn hex_uuid(uuid: &[u8; 16]) -> String {
    uuid.iter().map(|b| format!("{b:02x}")).collect()
}

fn new_volume(
    vol_id: u64,
    name: String,
    role: VolumeRole,
    readonly: bool,
    virtual_size: u64,
    origin: AttachedOrigin,
    table: PageTable,
    pinned: BTreeSet<u32>,
) -> Arc<Volume> {
    let committed = table.clone();
    Arc::new(Volume {
        vol_id,
        stats: stats::volume_stats(&name),
        name,
        role,
        readonly: AtomicBool::new(readonly),
        virtual_size: AtomicU64::new(virtual_size),
        origin: Mutex::new(origin),
        table: RwLock::new(table),
        committed_table: Mutex::new(committed),
        seal: RwLock::new(()),
        sealing: AtomicBool::new(false),
        seal_wait: (Mutex::new(false), Condvar::new()),
        page_locks: (0..PAGE_LOCKS).map(|_| RwLock::new(())).collect(),
        flush_lock: Mutex::new(()),
        dirty: Mutex::new(Dirty {
            ops: Vec::new(),
            pending_free: Vec::new(),
        }),
        data_dirty: AtomicBool::new(false),
        dirty_bytes: AtomicU64::new(0),
        pinned_local_segs: Mutex::new(pinned),
        lifecycle: AtomicU64::new(0),
        last_sync_dirty: AtomicU64::new(0),
        drain_queued: AtomicBool::new(false),
    })
}

fn table_from_record(
    virtual_size: u64,
    extents: Vec<ExtentRun>,
    expanded: &[(u32, Vec<u64>)],
    segs: &crate::backend::s3pool::segment::LocalSegmentTable,
    total_blocks: u64,
) -> Result<PageTable> {
    let mut table = PageTable::from_extents(virtual_size, extents)?;
    table.validate_extents(virtual_size)?;
    validate_extent_segments(&table, segs)?;
    let pages = virtual_size / BLOCK_SIZE;
    for (idx, entries) in expanded {
        if entries.len() != L2_PAGES {
            return Err(Error::eio("checkpoint L2 page has the wrong length"));
        }
        let mut arr = [0u64; L2_PAGES];
        arr.copy_from_slice(entries);
        validate_l2_entries(&arr, *idx, pages, segs, total_blocks)?;
        table.restore_l2(*idx, arr)?;
    }
    Ok(table)
}

fn validate_extent_segments(
    table: &PageTable,
    segs: &crate::backend::s3pool::segment::LocalSegmentTable,
) -> Result<()> {
    for run in table.extents.iter() {
        let seg = segs.get(run.seg_idx).ok_or_else(|| {
            Error::eio(format!(
                "checkpoint extent references missing segment {}",
                run.seg_idx
            ))
        })?;
        if u64::from(run.start_slot) + u64::from(run.page_len) > u64::from(seg.page_count) {
            return Err(Error::eio("checkpoint extent slot range exceeds segment"));
        }
    }
    Ok(())
}

fn validate_l2_entries(
    entries: &[u64; L2_PAGES],
    l1_idx: u32,
    pages: u64,
    segs: &crate::backend::s3pool::segment::LocalSegmentTable,
    total_blocks: u64,
) -> Result<()> {
    let base = u64::from(l1_idx) * PAGES_PER_L2;
    for (slot, raw) in entries.iter().enumerate() {
        let page = base + slot as u64;
        let pte = Pte::decode_checked(*raw)?;
        if page >= pages && !matches!(pte, Pte::Zero) {
            return Err(Error::eio("checkpoint L2 maps a page past virtual_size"));
        }
        match pte {
            Pte::Zero => {}
            Pte::Mutable(blk) => {
                if u64::from(blk) >= total_blocks {
                    return Err(Error::eio("checkpoint mutable block is out of range"));
                }
            }
            Pte::Immutable { seg, slot } => {
                let segment = segs.get(seg).ok_or_else(|| {
                    Error::eio(format!("checkpoint L2 references missing segment {seg}"))
                })?;
                if slot >= segment.page_count {
                    return Err(Error::eio("checkpoint L2 slot is outside segment"));
                }
            }
        }
    }
    Ok(())
}

fn load_checkpoint(meta: &mut Meta, ckpt: Checkpoint, total_blocks: u64) -> Result<()> {
    meta.next_vol_id = ckpt.next_vol_id.max(1);
    meta.next_local_seg_id = ckpt.next_local_seg_id.max(1);
    for seg in ckpt.pinned {
        meta.segs.insert_pinned(LocalSegment::pinned(
            seg.local_seg_id,
            seg.seg_uuid,
            seg.blk_ids,
            seg.pin_refs,
        ))?;
    }
    for seg in ckpt.remote {
        meta.segs.insert_remote(LocalSegment::remote(
            seg.local_seg_id,
            seg.seg_uuid,
            seg.page_count,
            seg.frame_ends,
            seg.origin_manifest_uuid,
        ))?;
        meta.next_local_seg_id = meta.next_local_seg_id.max(seg.local_seg_id + 1);
    }
    for vol in ckpt.volumes {
        let table = table_from_record(
            vol.virtual_size,
            vol.extents,
            &vol.expanded_l2,
            &meta.segs,
            total_blocks,
        )?;
        let volume = new_volume(
            vol.vol_id,
            vol.name.clone(),
            vol.role,
            vol.readonly,
            vol.virtual_size,
            AttachedOrigin::from_checkpoint(
                vol.origin_snap_ids,
                vol.origin_manifest_uuids,
                vol.attach_max_seg_id,
                &vol.pinned_local_segs,
                &meta.segs,
            ),
            table,
            vol.pinned_local_segs.into_iter().collect(),
        );
        meta.by_id.insert(volume.vol_id, Arc::clone(&volume));
        meta.volumes.insert(vol.name, volume);
    }
    for snap in ckpt.snaps {
        let table = table_from_record(
            snap.virtual_size,
            snap.extents,
            &snap.expanded_l2,
            &meta.segs,
            total_blocks,
        )?;
        meta.snaps.insert(
            snap.snap_id.clone(),
            LocalSnap::new(
                snap.snap_id,
                snap.role,
                snap.virtual_size,
                AttachedOrigin::from_checkpoint(
                    snap.origin_snap_ids,
                    snap.origin_manifest_uuids,
                    snap.attach_max_seg_id,
                    &snap.pinned_local_segs,
                    &meta.segs,
                ),
                table,
                snap.pinned_local_segs.into_iter().collect(),
            ),
        );
    }
    Ok(())
}

fn replay_wal(io: &dyn PoolIo, wal: &mut WalState, meta: &mut Meta) -> Result<()> {
    let mut cursor = wal.head_bytes;
    let mut expected = wal.durable_seq + 1;
    let mut batch_payload = Vec::new();
    let mut current_batch_id: Option<u64> = None;
    let max_steps = wal.wal_bytes / BLOCK_SIZE;
    for _ in 0..max_steps {
        let rel = cursor % wal.wal_bytes;
        let block = wal_pread_block(io, wal.wal_off, wal.wal_bytes, rel)?;
        let Some(view) = decode_wal_block(&block, wal.uuid_lo) else {
            break;
        };
        if view.wal_seq != expected {
            break;
        }
        wal.saw_new_wal = true;
        if view.flags & FLAG_BATCH_BEGIN != 0 {
            batch_payload.clear();
            current_batch_id = Some(view.batch_id);
        }
        let Some(bid) = current_batch_id else {
            break;
        };
        if view.batch_id != bid {
            break;
        }
        batch_payload.extend_from_slice(&view.payload);
        cursor += BLOCK_SIZE;
        expected += 1;
        if view.flags & FLAG_BATCH_COMMIT != 0 {
            for rec in decode_records(&batch_payload)? {
                apply_record(meta, &rec)?;
            }
            wal.durable_seq = view.wal_seq;
            wal.next_seq = view.wal_seq + 1;
            wal.next_batch = wal.next_batch.max(bid + 1);
            wal.tail_bytes = cursor;
            batch_payload.clear();
            current_batch_id = None;
        }
    }
    Ok(())
}

fn apply_record(meta: &mut Meta, rec: &WalRecord) -> Result<()> {
    match rec {
        WalRecord::CreateVolume {
            vol_id,
            name,
            role,
            virtual_size,
            origin_snap_ids,
            origin_manifest_uuids,
            extents,
            pinned_local_segs,
            readonly,
        } => {
            let table = PageTable::from_extents(*virtual_size, extents.clone())?;
            let vol = new_volume(
                *vol_id,
                name.clone(),
                *role,
                *readonly,
                *virtual_size,
                AttachedOrigin {
                    snap_ids: origin_snap_ids.clone(),
                    manifest_uuids: origin_manifest_uuids.clone(),
                    max_seg_id: pinned_local_segs.iter().copied().max().unwrap_or_default(),
                },
                table,
                pinned_local_segs.iter().copied().collect(),
            );
            for id in pinned_local_segs {
                let _ = meta.segs.add_pin(*id);
            }
            meta.next_vol_id = meta.next_vol_id.max(vol_id + 1);
            meta.by_id.insert(*vol_id, Arc::clone(&vol));
            meta.volumes.insert(name.clone(), vol);
        }
        WalRecord::PutPtes { vol_id, ptes } => {
            let vol = meta
                .by_id
                .get(vol_id)
                .ok_or_else(|| Error::eio(format!("wal put_ptes for missing volume {vol_id}")))?;
            {
                let mut table = vol.table.write().unwrap();
                for (page, blk) in ptes {
                    table.set_mutable(*page, *blk);
                }
            }
            let mut ct = vol.committed_table.lock().unwrap();
            for (page, blk) in ptes {
                ct.set_mutable(*page, *blk);
            }
        }
        WalRecord::ZeroRange {
            vol_id,
            start_page,
            page_len,
        } => {
            let vol = meta
                .by_id
                .get(vol_id)
                .ok_or_else(|| Error::eio(format!("wal zero for missing volume {vol_id}")))?;
            vol.table
                .write()
                .unwrap()
                .discard_range(*start_page, *page_len);
            vol.committed_table
                .lock()
                .unwrap()
                .discard_range(*start_page, *page_len);
        }
        WalRecord::SealSnapshot {
            vol_id,
            snap_id,
            new_local_segs,
            sealed_runs,
        } => {
            let vol = meta
                .by_id
                .get(vol_id)
                .cloned()
                .ok_or_else(|| Error::eio(format!("wal seal for missing volume {vol_id}")))?;
            let new_ids: BTreeSet<u32> = new_local_segs.iter().map(|s| s.local_seg_id).collect();
            for seg in new_local_segs {
                meta.segs.insert_pinned(LocalSegment::pinned(
                    seg.local_seg_id,
                    seg.seg_uuid,
                    seg.blk_ids.clone(),
                    0,
                ))?;
                meta.next_local_seg_id = meta.next_local_seg_id.max(seg.local_seg_id + 1);
            }
            let table = PageTable::from_extents(vol.size(), sealed_runs.clone())?;
            *vol.table.write().unwrap() = table.clone();
            *vol.committed_table.lock().unwrap() = table.clone();
            let still_referenced: BTreeSet<u32> = sealed_runs.iter().map(|r| r.seg_idx).collect();
            // Update both sides of the seal only after WAL commit. Older
            // snapshots and clones retain their own independent origin.
            let mut origin = vol.origin.lock().unwrap();
            if still_referenced
                .first()
                .is_none_or(|&id| id > origin.max_seg_id)
            {
                *origin = AttachedOrigin::default();
            }
            let old_pinned = {
                let mut vp = vol.pinned_local_segs.lock().unwrap();
                let old = vp.clone();
                *vp = still_referenced.clone();
                old
            };
            // Drop pins for segments no longer referenced by this volume after sealing.
            for id in old_pinned.difference(&still_referenced) {
                let _ = meta.segs.drop_pin(*id);
            }
            // Add volume's pin for newly created segments that are referenced.
            for id in still_referenced.intersection(&new_ids) {
                let _ = meta.segs.add_pin(*id);
            }
            // Add volume's pin for any pre-existing segment not previously in old_pinned (defensive).
            for id in still_referenced.difference(&old_pinned) {
                if !new_ids.contains(id) {
                    let _ = meta.segs.add_pin(*id);
                }
            }
            meta.snaps.insert(
                snap_id.clone(),
                LocalSnap::new(
                    snap_id.clone(),
                    vol.role,
                    vol.size(),
                    origin.clone(),
                    table,
                    still_referenced.clone(),
                ),
            );
            for id in &still_referenced {
                let _ = meta.segs.add_pin(*id);
            }
        }
        WalRecord::CloneLocal {
            src_snap_id,
            dst_vol_id,
            dst_name,
            role,
            readonly,
        } => {
            let (virtual_size, origin, table, pinned) =
                if let Some(snap) = meta.snaps.get(src_snap_id) {
                    (
                        snap.virtual_size,
                        snap.origin.clone(),
                        snap.table.clone(),
                        snap.pinned_local_segs.clone(),
                    )
                } else {
                    let src = meta.volumes.get(src_snap_id).cloned().ok_or_else(|| {
                        Error::eio(format!(
                            "wal clone missing snapshot or volume {src_snap_id}"
                        ))
                    })?;
                    let origin = src.origin.lock().unwrap().clone();
                    let table = src.table.read().unwrap().clone();
                    if !table.collect_mutables().is_empty() {
                        return Err(Error::eio(format!(
                            "wal clone source {src_snap_id} still has mutable pages"
                        )));
                    }
                    let pinned = src.pinned_local_segs.lock().unwrap().clone();
                    (src.size(), origin, table, pinned)
                };
            let vol = new_volume(
                *dst_vol_id,
                dst_name.clone(),
                *role,
                *readonly,
                virtual_size,
                origin,
                table,
                pinned,
            );
            for id in vol.pinned_local_segs.lock().unwrap().iter() {
                let _ = meta.segs.add_pin(*id);
            }
            meta.next_vol_id = meta.next_vol_id.max(dst_vol_id + 1);
            meta.by_id.insert(*dst_vol_id, Arc::clone(&vol));
            meta.volumes.insert(dst_name.clone(), vol);
        }
        WalRecord::ResizeVolume {
            vol_id,
            virtual_size,
        } => {
            let vol = meta
                .by_id
                .get(vol_id)
                .cloned()
                .ok_or_else(|| Error::eio(format!("wal resize missing volume {vol_id}")))?;
            if *virtual_size < vol.size() {
                return Err(Error::eio(format!(
                    "wal resize of volume {vol_id} cannot shrink"
                )));
            }
            vol.table.write().unwrap().grow(*virtual_size)?;
            vol.committed_table.lock().unwrap().grow(*virtual_size)?;
            vol.virtual_size.store(*virtual_size, Ordering::Release);
        }
        WalRecord::SetReadonly { vol_id, readonly } => {
            let vol = meta
                .by_id
                .get(vol_id)
                .ok_or_else(|| Error::eio(format!("wal readonly missing volume {vol_id}")))?;
            vol.readonly.store(*readonly, Ordering::Release);
        }
        WalRecord::RenameVolume { vol_id, new_name } => {
            let vol = meta
                .by_id
                .get(vol_id)
                .cloned()
                .ok_or_else(|| Error::eio(format!("wal rename missing volume {vol_id}")))?;
            if meta.volumes.contains_key(new_name) || meta.snaps.contains_key(new_name) {
                return Err(Error::eio(format!(
                    "wal rename target {new_name} already exists"
                )));
            }
            meta.volumes.remove(&vol.name);
            let table = vol.committed_table.lock().unwrap().clone();
            let origin = vol.origin.lock().unwrap().clone();
            let pinned = vol.pinned_local_segs.lock().unwrap().clone();
            let renamed = new_volume(
                *vol_id,
                new_name.clone(),
                vol.role,
                vol.is_readonly(),
                vol.size(),
                origin,
                table,
                pinned,
            );
            meta.by_id.insert(*vol_id, Arc::clone(&renamed));
            meta.volumes.insert(new_name.clone(), renamed);
        }
        WalRecord::SealVolume {
            vol_id,
            new_local_segs,
            sealed_runs,
        } => {
            let vol = meta
                .by_id
                .get(vol_id)
                .cloned()
                .ok_or_else(|| Error::eio(format!("wal seal volume missing {vol_id}")))?;
            let new_ids: BTreeSet<u32> = new_local_segs.iter().map(|s| s.local_seg_id).collect();
            for seg in new_local_segs {
                meta.segs.insert_pinned(LocalSegment::pinned(
                    seg.local_seg_id,
                    seg.seg_uuid,
                    seg.blk_ids.clone(),
                    0,
                ))?;
                meta.next_local_seg_id = meta.next_local_seg_id.max(seg.local_seg_id + 1);
            }
            let table = PageTable::from_extents(vol.size(), sealed_runs.clone())?;
            *vol.table.write().unwrap() = table.clone();
            *vol.committed_table.lock().unwrap() = table;
            let still_referenced: BTreeSet<u32> = sealed_runs.iter().map(|r| r.seg_idx).collect();
            let mut origin = vol.origin.lock().unwrap();
            if still_referenced
                .first()
                .is_none_or(|&id| id > origin.max_seg_id)
            {
                *origin = AttachedOrigin::default();
            }
            let old_pinned = {
                let mut vp = vol.pinned_local_segs.lock().unwrap();
                let old = vp.clone();
                *vp = still_referenced.clone();
                old
            };
            for id in old_pinned.difference(&still_referenced) {
                let _ = meta.segs.drop_pin(*id);
            }
            for id in still_referenced.intersection(&new_ids) {
                let _ = meta.segs.add_pin(*id);
            }
            for id in still_referenced.difference(&old_pinned) {
                if !new_ids.contains(id) {
                    let _ = meta.segs.add_pin(*id);
                }
            }
        }
        WalRecord::DeleteVolume { vol_id } => {
            if let Some(vol) = meta.by_id.remove(vol_id) {
                meta.volumes.remove(&vol.name);
                for id in vol.pinned_local_segs.lock().unwrap().iter() {
                    let _ = meta.segs.drop_pin(*id);
                }
            }
        }
        WalRecord::DeleteLocalSnap { snap_id } => {
            if let Some(snap) = meta.snaps.remove(snap_id) {
                for id in snap.pinned_local_segs {
                    let _ = meta.segs.drop_pin(id);
                }
            }
        }
        WalRecord::DropLocalSeg { local_seg_id } => {
            meta.segs.remove(*local_seg_id);
        }
        WalRecord::MarkSegUploaded { segs } => {
            for seg in segs {
                meta.segs.mark_uploaded_with_meta(
                    seg.local_seg_id,
                    seg.seg_uuid,
                    seg.frame_ends.clone(),
                    seg.origin_manifest_uuid,
                )?;
            }
        }
        WalRecord::RegisterRemote { segs } => {
            for seg in segs {
                meta.segs.insert_remote(LocalSegment::remote(
                    seg.local_seg_id,
                    seg.seg_uuid,
                    seg.page_count,
                    seg.frame_ends.clone(),
                    seg.origin_manifest_uuid,
                ))?;
                meta.next_local_seg_id = meta.next_local_seg_id.max(seg.local_seg_id + 1);
            }
        }
    }
    Ok(())
}

fn recompute_pins(meta: &mut Meta) -> Result<()> {
    let mut counts: HashMap<u32, u32> = HashMap::new();
    for vol in meta.volumes.values() {
        for id in vol.pinned_local_segs.lock().unwrap().iter() {
            *counts.entry(*id).or_insert(0) += 1;
        }
    }
    for snap in meta.snaps.values() {
        for id in &snap.pinned_local_segs {
            *counts.entry(*id).or_insert(0) += 1;
        }
    }
    meta.segs.recompute_all_pins(&counts);
    Ok(())
}

fn rebuild_bitmap(pool: &Pool, meta: &Meta) -> Result<()> {
    for vol in meta.volumes.values() {
        let table = vol.table.read().unwrap();
        for (_, blk) in table.collect_mutables() {
            pool.claim(blk)?;
        }
    }
    for seg in meta.segs.pinned_records() {
        for blk in seg.blk_ids {
            pool.claim(blk)?;
        }
    }
    Ok(())
}

fn snapshot_checkpoint(meta: &Meta, sb_gen: u64, ckpt_wal_seq: u64) -> Checkpoint {
    let mut volumes = Vec::new();
    for vol in meta.volumes.values() {
        let table = vol.committed_table.lock().unwrap();
        let origin = vol.origin.lock().unwrap();
        volumes.push(VolumeRecord {
            vol_id: vol.vol_id,
            name: vol.name.clone(),
            role: vol.role,
            virtual_size: vol.size(),
            origin_snap_ids: origin.snap_ids.clone(),
            origin_manifest_uuids: origin.manifest_uuids.clone(),
            attach_max_seg_id: origin.max_seg_id,
            extents: table.extents.as_ref().clone(),
            expanded_l2: table
                .expanded_l2()
                .into_iter()
                .map(|(i, e)| (i, e.to_vec()))
                .collect(),
            pinned_local_segs: vol
                .pinned_local_segs
                .lock()
                .unwrap()
                .iter()
                .copied()
                .collect(),
            readonly: vol.is_readonly(),
        });
    }
    let mut snaps = Vec::new();
    for snap in meta.snaps.values() {
        snaps.push(LocalSnapRecord {
            snap_id: snap.snap_id.clone(),
            role: snap.role,
            virtual_size: snap.virtual_size,
            origin_snap_ids: snap.origin.snap_ids.clone(),
            origin_manifest_uuids: snap.origin.manifest_uuids.clone(),
            attach_max_seg_id: snap.origin.max_seg_id,
            extents: snap.table.extents.as_ref().clone(),
            expanded_l2: snap
                .table
                .expanded_l2()
                .into_iter()
                .map(|(i, e)| (i, e.to_vec()))
                .collect(),
            pinned_local_segs: snap.pinned_local_segs.iter().copied().collect(),
        });
    }
    let pinned = meta
        .segs
        .pinned_records()
        .into_iter()
        .map(|seg| PinnedSegmentRecord {
            local_seg_id: seg.local_seg_id,
            seg_uuid: seg.seg_uuid,
            pin_refs: seg.pin_refs,
            blk_ids: seg.blk_ids,
        })
        .collect();
    let remote = meta
        .segs
        .remote_records()
        .into_iter()
        .map(|seg| RemoteSegRec {
            local_seg_id: seg.local_seg_id,
            seg_uuid: seg.seg_uuid,
            page_count: seg.page_count,
            frame_ends: seg.frame_ends,
            origin_manifest_uuid: seg.origin_manifest_uuid,
        })
        .collect();
    Checkpoint {
        sb_gen,
        ckpt_wal_seq,
        next_vol_id: meta.next_vol_id,
        next_local_seg_id: meta.next_local_seg_id,
        volumes,
        snaps,
        pinned,
        remote,
    }
}

impl Engine {
    pub fn volume_bytes(&self, name: &str) -> Result<Vec<u8>> {
        let vol = self.volume(name)?;
        let mut buf = vec![0u8; vol.size() as usize];
        Self::wait_unsealed(&vol);
        let _seal = vol.seal.read().unwrap();
        let mut done = 0usize;
        while done < buf.len() {
            let page = done as u64 / BLOCK_SIZE;
            self.read_page(&vol, page, &mut buf[done..done + 4096])?;
            done += 4096;
        }
        Ok(buf)
    }

    pub fn snap_bytes(&self, name: &str) -> Result<Vec<u8>> {
        let meta = self.meta.read().unwrap();
        let snap = meta
            .snaps
            .get(name)
            .ok_or_else(|| Error::new(libc::ENOENT, format!("snapshot {name} not found")))?;
        let size = snap.virtual_size;
        let table = snap.table.clone();
        drop(meta);
        let mut buf = vec![0u8; size as usize];
        let mut page = 0u64;
        let pages = size / BLOCK_SIZE;
        while page < pages {
            let (is_zero, run_end) = table.next_extent_class(page, pages);
            if is_zero {
                page = run_end;
                continue;
            }
            for p in page..run_end {
                let out = &mut buf[(p as usize) * 4096..(p as usize + 1) * 4096];
                match table.lookup(p) {
                    Pte::Zero => {}
                    Pte::Mutable(blk) => {
                        self.pool
                            .io()
                            .pread_at(out, self.pool.data_offset(blk))
                            .map_err(|e| Error::from_io("read snap mutable", e))?;
                    }
                    Pte::Immutable { seg, slot } => {
                        let resident = {
                            let meta = self.meta.read().unwrap();
                            meta.segs.try_acquire_read(seg, slot)?
                        };
                        if let Some((blk, _frame_guard)) = resident {
                            self.pool
                                .io()
                                .pread_at(out, self.pool.data_offset(blk))
                                .map_err(|e| Error::from_io("read snap immutable", e))?;
                        } else {
                            self.fill_immutable(seg, slot, out)?;
                        }
                    }
                }
            }
            page = run_end;
        }
        Ok(buf)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::s3pool::pool::{FaultInjectPoolIo, Pool, DATA_REGION_OFF};
    use crate::backend::s3pool::s3client::InMemoryS3;
    use crate::core::Session;

    fn test_size(data_blocks: u64) -> u64 {
        DATA_REGION_OFF + data_blocks * BLOCK_SIZE
    }

    fn open_engine(blocks: u64) -> (Arc<FaultInjectPoolIo>, Arc<Engine>) {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(blocks)));
        let engine = Engine::open(io.clone()).unwrap();
        (io, engine)
    }

    fn reopen(io: &Arc<FaultInjectPoolIo>) -> Arc<Engine> {
        io.recover_after_crash();
        Engine::open(io.clone()).unwrap()
    }

    fn fill_page(tag: u8) -> [u8; 4096] {
        [tag; 4096]
    }

    fn published_source() -> (Arc<InMemoryS3>, Arc<Engine>) {
        let store = InMemoryS3::new(20_000);
        let (_, writer) = open_engine(64);
        writer.set_store(store.clone());
        writer.create_volume("src", 8192, VolumeRole::Data).unwrap();
        let sess = S3PoolSession::open(writer.clone(), "src", false).unwrap();
        sess.pwrite(&[1; 8192], 0, IoFlags::default()).unwrap();
        writer.snapshot("src", "base").unwrap();
        writer.publish("base", "remote").unwrap();
        (store, writer)
    }

    fn binding(engine: &Engine, name: &str) -> OriginBinding {
        engine
            .origin_bindings()
            .into_iter()
            .find(|b| b.name == name)
            .unwrap()
    }

    #[test]
    fn seal_releases_replaced_attach_origins_through_replay_checkpoint_and_gc() {
        let (store, _) = published_source();
        let (io, engine) = open_engine(64);
        engine.set_store(store.clone());
        let lease =
            Arc::new(LeaseManager::start(store.clone(), "reader".into(), None, None, &[]).unwrap());
        engine.set_lease(lease.clone());
        for (name, snap) in [("rewrite", "written"), ("zero", "empty")] {
            engine
                .attach("remote", name, VolumeRole::Data, false)
                .unwrap();
            let sess = S3PoolSession::open(engine.clone(), name, false).unwrap();
            if name == "zero" {
                sess.write_zeroes(0, 8192, IoFlags::default()).unwrap();
            } else {
                sess.pwrite(&[2; 8192], 0, IoFlags::default()).unwrap();
            }
            sess.flush().unwrap();
            assert!(binding(&engine, name).remote);
            engine.snapshot(name, snap).unwrap();
        }
        engine.delete("remote-snapshot", "remote").unwrap();
        engine.set_fenced(true);
        engine.clone_local("written", "copy", None).unwrap();
        engine.set_fenced(false);
        let check = |e: &Arc<Engine>| {
            assert_eq!(e.origin_bindings().len(), 5);
            for b in e.origin_bindings() {
                assert!(
                    !b.remote && b.origin_snap_ids.is_empty() && b.origin_manifest_uuids.is_empty(),
                    "{b:?}"
                );
            }
            e.set_fenced(true);
            for name in ["rewrite", "zero", "copy"] {
                let sess = S3PoolSession::open(e.clone(), name, false).unwrap();
                sess.flush().unwrap();
            }
            e.set_fenced(false);
            assert_eq!(e.volume_bytes("copy").unwrap(), [2; 8192]);
            assert_eq!(e.snap_bytes("empty").unwrap(), [0; 8192]);
        };
        check(&engine);
        // Keep the reader alive beyond the root TTL and object protection window.
        for _ in 0..38 {
            store.advance(600);
            lease.advance_mono_for_test(600);
            lease.maybe_renew(&engine.origin_bindings()).unwrap();
        }
        let stats = crate::backend::s3pool::gc::run_gc(store.as_ref(), false).unwrap();
        assert_eq!((stats.deleted_manifests, stats.deleted_segments), (1, 1));
        drop(engine);
        let replayed = reopen(&io);
        check(&replayed);
        replayed
            .checkpoint_with(|ckpt| {
                for v in &ckpt.volumes {
                    assert!(v.origin_snap_ids.is_empty() && v.origin_manifest_uuids.is_empty());
                }
                for s in &ckpt.snaps {
                    assert!(s.origin_snap_ids.is_empty() && s.origin_manifest_uuids.is_empty());
                }
                encode_checkpoint(ckpt)
            })
            .unwrap();
        drop(replayed);
        check(&reopen(&io));
    }

    #[test]
    fn checkpoint_prunes_legacy_local_origins_but_keeps_ambiguous_remote_pins() {
        let (store, _) = published_source();
        let (io, engine) = open_engine(64);
        engine.set_store(store);
        engine
            .attach("remote", "vol", VolumeRole::Data, false)
            .unwrap();
        let original = binding(&engine, "vol");
        engine.snapshot("vol", "before").unwrap();
        let sess = S3PoolSession::open(engine.clone(), "vol", false).unwrap();
        sess.pwrite(&[2; 8192], 0, IoFlags::default()).unwrap();
        engine.snapshot("vol", "after").unwrap();
        engine
            .checkpoint_with(|ckpt| {
                // Simulate a pre-fix checkpoint with a stale source on the
                // rewritten volume/snapshot and no provenance on the old segment.
                let mut old = ckpt.clone();
                old.remote[0].origin_manifest_uuid = None;
                old.volumes[0].origin_snap_ids = original.origin_snap_ids.clone();
                old.volumes[0].origin_manifest_uuids = original.origin_manifest_uuids.clone();
                for s in &mut old.snaps {
                    s.origin_snap_ids = original.origin_snap_ids.clone();
                    s.origin_manifest_uuids = original.origin_manifest_uuids.clone();
                }
                let mut raw = encode_checkpoint(&old)?;
                // This small checkpoint uses the raw codec. Strip the
                // boundary suffix to exercise the prior development layout.
                raw.truncate(raw.len() - 4 * (old.volumes.len() + old.snaps.len()));
                Ok(raw)
            })
            .unwrap();
        drop(sess);
        drop(engine);
        let engine = reopen(&io);
        assert!(!binding(&engine, "vol").remote);
        assert!(!binding(&engine, "after").remote);
        engine.clone_local("before", "branch", None).unwrap();
        engine.snapshot("branch", "unchanged").unwrap();
        for name in ["before", "branch", "unchanged"] {
            let b = binding(&engine, name);
            assert_eq!(b.origin_snap_ids, original.origin_snap_ids);
            assert_eq!(b.origin_manifest_uuids, original.origin_manifest_uuids);
        }
    }

    #[test]
    fn seal_preserves_shared_attach_and_tracks_new_uploads_independently() {
        let (store, writer) = published_source();
        writer.publish("base", "other").unwrap();
        let (io, engine) = open_engine(64);
        engine.set_store(store.clone());
        engine
            .attach("remote", "first", VolumeRole::Data, false)
            .unwrap();
        engine
            .attach("other", "vol", VolumeRole::Data, false)
            .unwrap();
        let original = binding(&engine, "vol");
        // The attached manifest differs from the segment's first manifest.
        assert_eq!(original.origin_manifest_uuids.len(), 2);
        let sess = S3PoolSession::open(engine.clone(), "vol", false).unwrap();
        sess.pwrite(&fill_page(3), 0, IoFlags::default()).unwrap();
        engine.snapshot("vol", "partial").unwrap();
        engine.clone_local("partial", "branch", None).unwrap();
        for name in ["vol", "partial", "branch"] {
            let b = binding(&engine, name);
            assert_eq!(b.origin_snap_ids, ["other"]);
            assert_eq!(b.origin_manifest_uuids, original.origin_manifest_uuids);
        }
        engine.checkpoint().unwrap();
        drop(sess);
        drop(engine);
        let engine = reopen(&io);
        engine.set_store(store.clone());
        engine.publish("partial", "new").unwrap();
        let uploaded = binding(&engine, "partial").origin_manifest_uuids;
        assert_eq!(uploaded.len(), 3);
        // Both the attached segment and the local replacement are remote
        // now. Reopening must not make the replacement depend on "other".
        engine.checkpoint().unwrap();
        drop(engine);
        let engine = reopen(&io);
        engine.set_store(store.clone());
        let branch = S3PoolSession::open(engine.clone(), "branch", false).unwrap();
        branch.write_zeroes(4096, 4096, IoFlags::default()).unwrap();
        engine.snapshot("branch", "independent").unwrap();
        engine.clone_local("independent", "copy", None).unwrap();
        engine.delete("remote-snapshot", "other").unwrap();
        drop(branch);
        drop(engine);
        let engine = reopen(&io);
        engine.set_store(store.clone());
        let lease = LeaseManager::start(
            store,
            "reader".into(),
            None,
            None,
            &engine.origin_bindings(),
        )
        .unwrap();
        assert!(!lease.is_fenced());
        for name in ["vol", "partial"] {
            assert!(lease.blocked(name));
            assert_eq!(binding(&engine, name).origin_manifest_uuids, uploaded);
        }
        for name in ["branch", "independent", "copy"] {
            let b = binding(&engine, name);
            assert!(b.remote && b.origin_snap_ids.is_empty() && !lease.blocked(name));
            assert_eq!(b.origin_manifest_uuids, [uploaded[2]]);
        }
        engine.set_lease(Arc::new(lease));
        assert_eq!(&engine.volume_bytes("copy").unwrap()[..4096], &fill_page(3));
        engine.set_fenced(true);
        let err = engine
            .clone_local("independent", "blocked", None)
            .unwrap_err();
        assert_eq!(err.errno, libc::EIO);
    }

    #[test]
    fn create_write_flush_reopen_keeps_bytes() {
        let (io, engine) = open_engine(64);
        engine
            .create_volume("vol", 16 * 4096, VolumeRole::Data)
            .unwrap();
        let session = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        session
            .pwrite(&fill_page(7), 0, IoFlags::default())
            .unwrap();
        session
            .pwrite(&fill_page(9), 4096, IoFlags::default())
            .unwrap();
        session.flush().unwrap();
        drop(session);
        drop(engine);
        let engine = reopen(&io);
        assert_eq!(&engine.volume_bytes("vol").unwrap()[0..4096], &fill_page(7));
        assert_eq!(
            &engine.volume_bytes("vol").unwrap()[4096..8192],
            &fill_page(9)
        );
    }

    #[test]
    fn unflushed_new_write_disappears_after_crash() {
        let (io, engine) = open_engine(64);
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Data)
            .unwrap();
        let session = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        session
            .pwrite(&fill_page(3), 0, IoFlags::default())
            .unwrap();
        drop(session);
        drop(engine);
        let engine = reopen(&io);
        assert_eq!(&engine.volume_bytes("vol").unwrap()[0..4096], &[0u8; 4096]);
    }

    #[test]
    fn overwrite_discard_snapshot_and_clone() {
        let (_io, engine) = open_engine(128);
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Memory)
            .unwrap();
        let session = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        session
            .pwrite(&fill_page(1), 0, IoFlags::default())
            .unwrap();
        session.flush().unwrap();
        session
            .pwrite(&fill_page(2), 0, IoFlags::default())
            .unwrap();
        session.flush().unwrap();
        engine.snapshot("vol", "snap1").unwrap();
        session.write_zeroes(0, 4096, IoFlags::default()).unwrap();
        session.flush().unwrap();
        assert_eq!(&engine.volume_bytes("vol").unwrap()[0..4096], &[0u8; 4096]);
        assert_eq!(&engine.snap_bytes("snap1").unwrap()[0..4096], &fill_page(2));
        engine.clone_local("snap1", "clone1", None).unwrap();
        assert_eq!(
            &engine.volume_bytes("clone1").unwrap()[0..4096],
            &fill_page(2)
        );
        let clone = S3PoolSession::open(Arc::clone(&engine), "clone1", false).unwrap();
        clone.pwrite(&fill_page(4), 0, IoFlags::default()).unwrap();
        clone.flush().unwrap();
        assert_eq!(&engine.snap_bytes("snap1").unwrap()[0..4096], &fill_page(2));
        assert_eq!(
            &engine.volume_bytes("clone1").unwrap()[0..4096],
            &fill_page(4)
        );
    }

    #[test]
    fn delete_source_and_snapshot_keeps_clone_bytes() {
        let (io, engine) = open_engine(4096);
        engine
            .create_volume("vol", 1024 * 4096, VolumeRole::Data)
            .unwrap();
        let session = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        for page in 0..1024u64 {
            session
                .pwrite(
                    &fill_page((page as u8).wrapping_add(1)),
                    page * 4096,
                    IoFlags::default(),
                )
                .unwrap();
        }
        session.flush().unwrap();
        drop(session);
        engine.snapshot("vol", "snap1").unwrap();
        engine.clone_local("snap1", "clone1", None).unwrap();
        let clone = S3PoolSession::open(Arc::clone(&engine), "clone1", false).unwrap();
        clone.pwrite(&fill_page(9), 0, IoFlags::default()).unwrap();
        clone.flush().unwrap();
        drop(clone);

        engine.delete("volume", "vol").unwrap();
        let clone_bytes = engine.volume_bytes("clone1").unwrap();
        assert_eq!(&clone_bytes[0..4096], &fill_page(9));
        assert_eq!(&clone_bytes[4096..8192], &fill_page(2));
        assert_eq!(&engine.snap_bytes("snap1").unwrap()[0..4096], &fill_page(1));
        engine.clone_local("snap1", "clone2", None).unwrap();
        assert_eq!(
            &engine.volume_bytes("clone2").unwrap()[0..4096],
            &fill_page(1)
        );
        assert_eq!(
            &engine.volume_bytes("clone2").unwrap()[4096..8192],
            &fill_page(2)
        );

        engine.delete("snapshot", "snap1").unwrap();
        assert!(engine.snap_bytes("snap1").is_err());
        assert_eq!(
            &engine.volume_bytes("clone1").unwrap()[0..4096],
            &fill_page(9)
        );
        assert_eq!(
            &engine.volume_bytes("clone1").unwrap()[4096..8192],
            &fill_page(2)
        );
        assert_eq!(
            &engine.volume_bytes("clone2").unwrap()[0..4096],
            &fill_page(1)
        );

        engine.checkpoint().unwrap();
        drop(engine);
        let engine = reopen(&io);
        assert_eq!(
            &engine.volume_bytes("clone1").unwrap()[0..4096],
            &fill_page(9)
        );
        assert_eq!(
            &engine.volume_bytes("clone1").unwrap()[4096..8192],
            &fill_page(2)
        );
        assert_eq!(
            &engine.volume_bytes("clone2").unwrap()[1023 * 4096..],
            &fill_page(0)
        );
    }

    #[test]
    fn delete_attached_volume_returns_ebusy() {
        let (_io, engine) = open_engine(32);
        engine.create_volume("vol", 4096, VolumeRole::Data).unwrap();
        let session = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        let err = engine.delete("volume", "vol").unwrap_err();
        assert_eq!(err.errno, libc::EBUSY);
        drop(session);
        engine.delete("volume", "vol").unwrap();
    }

    #[test]
    fn checkpoint_reopen_and_clean_shutdown_flag() {
        let (io, engine) = open_engine(64);
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Rootfs)
            .unwrap();
        let session = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        session
            .pwrite(&fill_page(5), 8192, IoFlags::default())
            .unwrap();
        session.flush().unwrap();
        drop(session);
        engine.checkpoint().unwrap();
        engine.snapshot("vol", "s").unwrap();
        drop(engine);
        let engine = reopen(&io);
        assert_eq!(
            &engine.volume_bytes("vol").unwrap()[8192..12288],
            &fill_page(5)
        );
        assert_eq!(&engine.snap_bytes("s").unwrap()[8192..12288], &fill_page(5));
        engine.shutdown();
        assert_eq!(engine.pool().superblock().clean_shutdown, 1);
        drop(engine);
        let engine = Engine::open(io.clone()).unwrap();
        assert_eq!(engine.pool().superblock().clean_shutdown, 0);
        assert_eq!(
            &engine.volume_bytes("vol").unwrap()[8192..12288],
            &fill_page(5)
        );
    }

    #[test]
    fn clean_restart_restores_uploaded_frames_but_crash_or_bad_crc_does_not() {
        use crate::backend::s3pool::s3client::InMemoryS3;
        for (clean, corrupt) in [(true, false), (true, true), (false, false)] {
            let (io, engine) = open_engine(64);
            let store = InMemoryS3::new(1_000);
            engine.set_store(store.clone());
            let data = vec![0xa7; 17 * 4096]; // one full frame and a partial last frame
            engine
                .create_volume("v", data.len() as u64, VolumeRole::Memory)
                .unwrap();
            let session = S3PoolSession::open(engine.clone(), "v", false).unwrap();
            session.pwrite(&data, 0, IoFlags::default()).unwrap();
            drop(session);
            engine.snapshot("v", "local").unwrap();
            engine.publish("local", "remote").unwrap();
            if clean {
                engine.shutdown();
            }
            if corrupt {
                let mut bytes = engine.pool.read_clean_cache(24).unwrap();
                bytes[20] ^= 1;
                engine.pool.write_clean_cache(&bytes).unwrap();
            }
            drop(engine);
            let engine = reopen(&io);
            assert_eq!(engine.pool.superblock().clean_shutdown, 0);
            if clean && !corrupt {
                assert_eq!(engine.pool.status().2, 17);
                // No store installed: this read must be served by recovered frames.
                assert_eq!(engine.volume_bytes("v").unwrap(), data);
            } else {
                assert_eq!(engine.pool.status().2, 0);
                engine.set_store(store);
                assert_eq!(engine.volume_bytes("v").unwrap(), data);
            }
            engine.delete("snapshot", "local").unwrap();
            engine.delete("volume", "v").unwrap();
            assert_eq!(engine.pool.status().2, 0);
        }
    }

    #[test]
    fn crash_leaves_clean_shutdown_clear() {
        let (io, engine) = open_engine(32);
        engine.create_volume("vol", 4096, VolumeRole::Data).unwrap();
        drop(engine);
        let engine = reopen(&io);
        assert_eq!(engine.pool().superblock().clean_shutdown, 0);
    }

    #[test]
    fn dirty_limit_admits_a_whole_multi_chunk_write_or_none() {
        let (io, engine) = open_engine(128);
        engine.set_dirty_limit(128 * 1024);
        let data = vec![0x5a; 256 * 1024];
        engine
            .create_volume("v", data.len() as u64, VolumeRole::Data)
            .unwrap();
        let session = S3PoolSession::open(engine.clone(), "v", false).unwrap();
        session.pwrite(&data, 0, IoFlags::default()).unwrap();
        // The first request crossed the watermark. Only the next one may
        // throttle, and it must not overwrite even the first chunk.
        let err = session
            .pwrite(&vec![0x77; data.len()], 0, IoFlags::default())
            .unwrap_err();
        assert!(err.is_throttle());
        session.flush().unwrap();
        assert_eq!(engine.volume_bytes("v").unwrap(), data);
        let overwrite = vec![0x33; data.len()];
        session
            .pwrite(&overwrite, 0, IoFlags(IoFlags::FUA))
            .unwrap();
        drop(session);
        drop(engine);
        assert_eq!(reopen(&io).volume_bytes("v").unwrap(), overwrite);
    }

    fn tiny_wal_engine(blocks: u64) -> (Arc<FaultInjectPoolIo>, Arc<Engine>) {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(blocks)));
        let pool = Arc::new(Pool::open(io.clone(), None).unwrap());
        pool.rewrite_wal_bytes_for_test(2 * BLOCK_SIZE).unwrap();
        (io, Engine::open_pool(pool).unwrap())
    }

    #[test]
    fn dirty_budget_auto_commits_new_pages_and_allows_delete() {
        let (io, engine) = tiny_wal_engine(768);
        // A single PutPtes for 768 pages exceeds both WAL blocks combined.
        let data = vec![0x55; 768 * 4096];
        engine
            .create_volume("v", data.len() as u64, VolumeRole::Data)
            .unwrap();
        let session = S3PoolSession::open(engine.clone(), "v", false).unwrap();
        session.pwrite(&data, 0, IoFlags::default()).unwrap();
        assert!(session.vol.dirty.lock().unwrap().ops.len() <= engine.dirty_op_budget());
        session.flush().unwrap();
        drop(session);
        drop(engine);
        let engine = reopen(&io);
        assert_eq!(engine.volume_bytes("v").unwrap(), data);
        let session = S3PoolSession::open(engine.clone(), "v", false).unwrap();
        for page in 0..768 {
            session
                .write_zeroes(page * BLOCK_SIZE, 4096, IoFlags::default())
                .unwrap();
        }
        drop(session);
        engine.delete("volume", "v").unwrap();
        assert_eq!(engine.pool.status().2, 0);
        drop(engine);
        assert!(reopen(&io).list_exports().is_empty());
    }

    #[test]
    fn dirty_budget_failed_drain_keeps_order_and_pending_frees() {
        let (io, engine) = tiny_wal_engine(4);
        engine.create_volume("v", 8192, VolumeRole::Data).unwrap();
        let session = S3PoolSession::open(engine.clone(), "v", false).unwrap();
        session
            .pwrite(&fill_page(1), 0, IoFlags(IoFlags::FUA))
            .unwrap();
        for _ in 0..engine.dirty_op_budget() {
            session.write_zeroes(0, 4096, IoFlags::default()).unwrap();
        }
        io.crash_on_next_sync();
        let err = session
            .pwrite(&fill_page(2), 0, IoFlags::default())
            .unwrap_err();
        assert_eq!(err.errno, libc::EIO);
        assert_eq!(engine.pool.status().2, 1);
        {
            let dirty = session.vol.dirty.lock().unwrap();
            assert_eq!(dirty.ops.len(), engine.dirty_op_budget());
            assert_eq!(dirty.pending_free.len(), 1);
        }
        io.recover_after_crash();
        session
            .pwrite(&fill_page(3), 0, IoFlags::default())
            .unwrap();
        assert_eq!(engine.pool.status().2, 1);
        session.write_zeroes(0, 4096, IoFlags::default()).unwrap();
        session
            .pwrite(&fill_page(4), 0, IoFlags::default())
            .unwrap();
        session.flush().unwrap();
        assert_eq!(engine.pool.status().2, 1);
        drop(session);
        drop(engine);
        let recovered = reopen(&io);
        assert_eq!(&recovered.volume_bytes("v").unwrap()[..4096], &fill_page(4));
        assert_eq!(recovered.pool.status().2, 1);
    }

    #[test]
    fn dirty_budget_group_commit_splits_at_remaining_wal_capacity() {
        let (io, engine) = tiny_wal_engine(8);
        let mut sessions = Vec::new();
        for name in ["a", "b", "c"] {
            engine.create_volume(name, 4096, VolumeRole::Data).unwrap();
            let session = S3PoolSession::open(engine.clone(), name, false).unwrap();
            session
                .pwrite(&fill_page(1), 0, IoFlags(IoFlags::FUA))
                .unwrap();
            for _ in 0..engine.dirty_op_budget() {
                session.write_zeroes(0, 4096, IoFlags::default()).unwrap();
            }
            sessions.push(session);
        }
        // Stage three almost-full blocks behind one leader in a two-block ring.
        engine.wal.state.lock().unwrap().leading = true;
        let threads: Vec<_> = sessions
            .into_iter()
            .map(|session| std::thread::spawn(move || session.flush()))
            .collect();
        let deadline = Instant::now() + Duration::from_secs(5);
        while engine.wal.state.lock().unwrap().queue.len() < threads.len() {
            assert!(Instant::now() < deadline);
            std::thread::yield_now();
        }
        engine.lead_commits();
        for thread in threads {
            thread.join().unwrap().unwrap();
        }
        assert_eq!(engine.pool.status().2, 0);
        drop(engine);
        let recovered = reopen(&io);
        for name in ["a", "b", "c"] {
            assert_eq!(recovered.volume_bytes(name).unwrap(), fill_page(0));
        }
    }

    #[test]
    fn wal_wrap_survives_reopen() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(256)));
        let pool = Arc::new(Pool::open(io.clone(), None).unwrap());
        pool.rewrite_wal_bytes_for_test(16 * 4096).unwrap();
        let engine = Engine::open_pool(pool).unwrap();
        engine
            .create_volume("vol", 32 * 4096, VolumeRole::Data)
            .unwrap();
        let session = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        for i in 0..40u64 {
            session
                .pwrite(
                    &fill_page((i + 1) as u8),
                    (i % 32) * 4096,
                    IoFlags::default(),
                )
                .unwrap();
            session.flush().unwrap();
            if i == 20 {
                engine.checkpoint().unwrap();
            }
        }
        drop(session);
        drop(engine);
        io.recover_after_crash();
        let pool = Arc::new(Pool::open(io, None).unwrap());
        let engine = Engine::open_pool(pool).unwrap();
        let bytes = engine.volume_bytes("vol").unwrap();
        assert_eq!(&bytes[0..4096], &fill_page(33));
    }

    #[test]
    fn crash_fuzz_preserves_flushed_oracle() {
        let mut seed = 0xC0FFEE_CAFE_BABEu64;
        let mut next = || {
            seed ^= seed << 13;
            seed ^= seed >> 7;
            seed ^= seed << 17;
            seed
        };
        let mut wal_tears = 0usize;
        let mut checkpoint_tears = 0usize;
        let mut unflushed_crash_count = 0usize;
        for round in 0..1000 {
            let io = Arc::new(FaultInjectPoolIo::new(test_size(128)));
            let engine = Engine::open(io.clone()).unwrap();
            engine
                .create_volume("vol", 16 * 4096, VolumeRole::Data)
                .unwrap();
            let mut live = vec![0u8; 16 * 4096];
            let mut flushed = vec![0u8; 16 * 4096];
            let mut snap_oracle: Option<Vec<u8>> = None;
            let mut snapped = false;
            let session = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
            let ops = 8 + (next() % 8) as usize;
            for _ in 0..ops {
                match next() % 6 {
                    0 | 1 => {
                        let page = (next() % 16) as usize;
                        let tag = (next() % 200) as u8 + 1;
                        session
                            .pwrite(&fill_page(tag), (page as u64) * 4096, IoFlags::default())
                            .unwrap();
                        live[page * 4096..(page + 1) * 4096].fill(tag);
                        if next() % 2 == 0 {
                            session.flush().unwrap();
                            flushed = live.clone();
                        }
                    }
                    2 => {
                        let page = (next() % 16) as usize;
                        session
                            .write_zeroes((page as u64) * 4096, 4096, IoFlags::default())
                            .unwrap();
                        live[page * 4096..(page + 1) * 4096].fill(0);
                        session.flush().unwrap();
                        flushed = live.clone();
                    }
                    3 => {
                        session.flush().unwrap();
                        flushed = live.clone();
                        if !snapped {
                            engine.snapshot("vol", "snap").unwrap();
                            snap_oracle = Some(live.clone());
                            snapped = true;
                        }
                    }
                    4 => {
                        session.flush().unwrap();
                        flushed = live.clone();
                        engine.checkpoint().unwrap();
                    }
                    _ => {
                        session.flush().unwrap();
                        flushed = live.clone();
                    }
                }
            }
            let crash = next() % 3 != 0;
            if crash {
                let drop_unflushed = next() % 3 == 0;
                if drop_unflushed {
                    unflushed_crash_count += 1;
                    // Write one more unflushed page and optionally tear a WAL flush or checkpoint.
                    let page = (next() % 16) as usize;
                    session
                        .pwrite(&fill_page(250), (page as u64) * 4096, IoFlags::default())
                        .unwrap();
                    live[page * 4096..(page + 1) * 4096].fill(250);
                    if next() % 2 == 0 {
                        io.tear_next_write();
                        match session.flush() {
                            // A pure overwrite needs only fdatasync, not a WAL write.
                            Ok(()) => flushed = live.clone(),
                            Err(err) => {
                                assert_eq!(err.errno, libc::EIO);
                                wal_tears += 1;
                            }
                        }
                    }
                    drop(session);
                } else {
                    session.flush().unwrap();
                    flushed = live.clone();
                    drop(session);
                    if next() % 2 == 0 {
                        io.tear_next_write();
                        assert_eq!(engine.checkpoint().unwrap_err().errno, libc::EIO);
                        checkpoint_tears += 1;
                    }
                }
                drop(engine);
                io.recover_after_crash();
            } else {
                session.flush().unwrap();
                flushed = live.clone();
                drop(session);
                engine.shutdown();
                drop(engine);
            }
            let recovered = Engine::open(io).unwrap();
            let bytes = recovered.volume_bytes("vol").unwrap();
            if crash && bytes != flushed {
                // Only allowed if an unflushed write actually became durable before crash.
                for p in 0..16 {
                    let got = &bytes[p * 4096..(p + 1) * 4096];
                    let exp_flushed = &flushed[p * 4096..(p + 1) * 4096];
                    let exp_live = &live[p * 4096..(p + 1) * 4096];
                    assert!(
                        got == exp_flushed || got == exp_live,
                        "round {round} page {p} corrupted"
                    );
                }
            } else {
                assert_eq!(bytes, flushed, "round {round} volume mismatch");
            }
            if let Some(expect) = snap_oracle {
                assert_eq!(recovered.snap_bytes("snap").unwrap(), expect);
            }
            let (_, _, used, free) = recovered.pool().status();
            assert_eq!(used + free, recovered.pool().superblock().total_blocks);
        }
        assert!(wal_tears > 0 && checkpoint_tears > 0);
        assert!(wal_tears + checkpoint_tears > 100);
        assert!(
            unflushed_crash_count > 100,
            "expected >100 unflushed crash rounds, got {unflushed_crash_count}"
        );
    }

    #[test]
    fn concurrent_fua_flush_and_delete_open_exclusion() {
        // P0 #2 regression: concurrent FUA write / discard / flush on the same volume
        // must keep WAL order consistent across crash recovery.
        let io = Arc::new(FaultInjectPoolIo::new(test_size(128)));
        let engine = Engine::open(io.clone()).unwrap();
        engine
            .create_volume("v", 16 * 4096, VolumeRole::Data)
            .unwrap();
        let e1 = Arc::clone(&engine);
        let e2 = Arc::clone(&engine);
        let t1 = std::thread::spawn(move || {
            let s = S3PoolSession::open(e1, "v", false).unwrap();
            for i in 0..80u64 {
                let p = i % 16;
                s.pwrite(
                    &fill_page((i % 200 + 1) as u8),
                    p * 4096,
                    IoFlags(IoFlags::FUA),
                )
                .unwrap();
            }
        });
        let t2 = std::thread::spawn(move || {
            let s = S3PoolSession::open(e2, "v", false).unwrap();
            for i in 0..80u64 {
                let p = i % 16;
                if i % 2 == 0 {
                    s.write_zeroes(p * 4096, 4096, IoFlags(IoFlags::FUA))
                        .unwrap();
                } else {
                    s.flush().unwrap();
                }
            }
        });
        t1.join().unwrap();
        t2.join().unwrap();
        let expected = engine.volume_bytes("v").unwrap();
        drop(engine);
        let reopened = Engine::open(io).unwrap();
        assert_eq!(reopened.volume_bytes("v").unwrap(), expected);

        // P0 #3 regression: concurrent open vs delete_volume must be mutually exclusive.
        for round in 0..64 {
            let name = format!("race-{round}");
            reopened
                .create_volume(&name, 4096, VolumeRole::Data)
                .unwrap();
            let ea = Arc::clone(&reopened);
            let eb = Arc::clone(&reopened);
            let na = name.clone();
            let nb = name.clone();
            let barrier = Arc::new(std::sync::Barrier::new(2));
            let ba = Arc::clone(&barrier);
            let bb = Arc::clone(&barrier);
            let ta = std::thread::spawn(move || {
                ba.wait();
                S3PoolSession::open(ea, &na, false)
            });
            let tb = std::thread::spawn(move || {
                bb.wait();
                eb.delete("volume", &nb)
            });
            let open_res = ta.join().unwrap();
            let del_res = tb.join().unwrap();
            assert!(
                !(open_res.is_ok() && del_res.is_ok()),
                "round {round}: both open and delete succeeded concurrently"
            );
            drop(open_res);
            if del_res.is_err() {
                reopened.delete("volume", &name).unwrap();
            }
        }
    }

    #[test]
    fn write_zero_write_same_flush_preserves_order_after_crash() {
        let (io, engine) = open_engine(64);
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Data)
            .unwrap();
        let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        sess.pwrite(&fill_page(0x11), 2 * 4096, IoFlags::default())
            .unwrap();
        sess.write_zeroes(2 * 4096, 4096, IoFlags::default())
            .unwrap();
        sess.pwrite(&fill_page(0x22), 2 * 4096, IoFlags::default())
            .unwrap();
        sess.pwrite(&fill_page(0x33), 3 * 4096, IoFlags::default())
            .unwrap();
        sess.write_zeroes(3 * 4096, 4096, IoFlags::default())
            .unwrap();
        sess.flush().unwrap();
        drop(sess);
        drop(engine);

        let recovered = reopen(&io);
        let bytes = recovered.volume_bytes("vol").unwrap();
        assert_eq!(&bytes[2 * 4096..3 * 4096], &fill_page(0x22));
        assert_eq!(&bytes[3 * 4096..4 * 4096], &[0u8; 4096]);
    }

    #[test]
    fn concurrent_io_and_snapshot_no_deadlock_or_double_claim() {
        let (io, engine) = open_engine(2048);
        engine
            .create_volume("vol", 32 * 4096, VolumeRole::Data)
            .unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
            for p in 0..32u64 {
                sess.pwrite(&fill_page((p as u8) + 1), p * 4096, IoFlags::default())
                    .unwrap();
            }
            sess.flush().unwrap();
        }
        engine.snapshot("vol", "s0").unwrap();

        let stop = Arc::new(AtomicBool::new(false));
        let w_engine = Arc::clone(&engine);
        let w_stop = Arc::clone(&stop);
        let writer = std::thread::spawn(move || {
            let sess = S3PoolSession::open(w_engine, "vol", false).unwrap();
            let mut n = 0u64;
            while !w_stop.load(Ordering::Acquire) {
                let page = n % 32;
                let tag = ((n % 200) + 1) as u8;
                sess.pwrite(&fill_page(tag), page * 4096, IoFlags::default())
                    .unwrap();
                if n % 4 == 0 {
                    sess.flush().unwrap();
                }
                n += 1;
            }
            sess.flush().unwrap();
        });

        let r_engine = Arc::clone(&engine);
        let r_stop = Arc::clone(&stop);
        let reader = std::thread::spawn(move || {
            let sess = S3PoolSession::open(r_engine, "vol", true).unwrap();
            let mut buf = [0u8; 4096];
            let mut n = 0u64;
            while !r_stop.load(Ordering::Acquire) {
                let page = n % 32;
                sess.pread(&mut buf, page * 4096, IoFlags::default())
                    .unwrap();
                n += 1;
            }
        });

        for i in 1..=20 {
            engine.snapshot("vol", &format!("snap-{i}")).unwrap();
            std::thread::sleep(Duration::from_millis(2));
        }
        stop.store(true, Ordering::Release);
        writer.join().unwrap();
        reader.join().unwrap();

        let expected = engine.volume_bytes("vol").unwrap();
        let snap20 = engine.snap_bytes("snap-20").unwrap();
        drop(engine);

        let recovered = reopen(&io);
        assert_eq!(recovered.volume_bytes("vol").unwrap(), expected);
        assert_eq!(recovered.snap_bytes("snap-20").unwrap(), snap20);
        let (_, total, used, free) = recovered.pool().status();
        assert_eq!(used + free, total);
    }

    #[test]
    fn concurrent_ddl_and_checkpoint_never_loses_committed_volumes() {
        let (io, engine) = open_engine(512);
        let stop = Arc::new(AtomicBool::new(false));
        let c_engine = Arc::clone(&engine);
        let c_stop = Arc::clone(&stop);
        let ckpt_thread = std::thread::spawn(move || {
            while !c_stop.load(Ordering::Acquire) {
                let _ = c_engine.checkpoint();
            }
        });

        for i in 0..24 {
            let name = format!("v{i}");
            engine
                .create_volume(&name, 4 * 4096, VolumeRole::Data)
                .unwrap();
            let sess = S3PoolSession::open(Arc::clone(&engine), &name, false).unwrap();
            sess.pwrite(&fill_page((i + 1) as u8), 0, IoFlags::default())
                .unwrap();
            sess.flush().unwrap();
            drop(sess);
            if i % 3 == 0 {
                engine.snapshot(&name, &format!("s{i}")).unwrap();
            }
        }
        for i in (0..24).step_by(4) {
            engine.delete("volume", &format!("v{i}")).unwrap();
        }
        stop.store(true, Ordering::Release);
        ckpt_thread.join().unwrap();
        drop(engine);

        let recovered = reopen(&io);
        for i in 0..24 {
            let name = format!("v{i}");
            if i % 4 == 0 {
                assert!(recovered.volume_bytes(&name).is_err());
            } else {
                let bytes = recovered.volume_bytes(&name).unwrap();
                assert_eq!(&bytes[0..4096], &fill_page((i + 1) as u8));
            }
            if i % 3 == 0 {
                let snap = recovered.snap_bytes(&format!("s{i}")).unwrap();
                assert_eq!(&snap[0..4096], &fill_page((i + 1) as u8));
            }
        }
    }

    #[test]
    fn publish_waits_for_snapshot_delete_already_in_wal_commit() {
        use crate::backend::s3pool::s3client::{InMemoryS3, S3Store};
        use std::sync::mpsc;

        let (io, engine) = open_engine(64);
        let store = InMemoryS3::new(1_000);
        engine.set_store(store.clone());
        engine.create_volume("v", 4096, VolumeRole::Data).unwrap();
        let session = S3PoolSession::open(engine.clone(), "v", false).unwrap();
        session
            .pwrite(&fill_page(42), 0, IoFlags::default())
            .unwrap();
        drop(session);
        engine.snapshot("v", "s").unwrap();
        engine.delete("volume", "v").unwrap();

        // Hold the WAL mutex so delete cannot apply its record. The snapshot
        // is still visible in meta, but delete owns the DDL critical section.
        let wal = engine.wal.state.lock().unwrap();
        let deleting = engine.clone();
        let delete = std::thread::spawn(move || deleting.delete("snapshot", "s"));
        let deadline = std::time::Instant::now() + Duration::from_secs(5);
        while engine.ddl_lock.try_lock().is_ok() {
            assert!(std::time::Instant::now() < deadline);
            std::thread::yield_now();
        }
        let publishing = engine.clone();
        let (tx, rx) = mpsc::channel();
        let publish = std::thread::spawn(move || {
            tx.send(()).unwrap();
            publishing.publish("s", "r")
        });
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        drop(wal);
        delete.join().unwrap().unwrap();
        assert_eq!(publish.join().unwrap().unwrap_err().errno, libc::ENOENT);
        assert!(store.list_prefix("segments/").unwrap().is_empty());
        assert!(!store.contains("refs/snapshots/r"));
        drop(engine);
        assert!(reopen(&io).snap_bytes("s").is_err());
    }

    #[test]
    fn checkpoint_enospc_blocks_growth_but_allows_flush_and_reclaim() {
        let (io, engine) = open_engine(64);
        engine
            .create_volume("keep", 8192, VolumeRole::Data)
            .unwrap();
        engine
            .create_volume("remove", 4096, VolumeRole::Data)
            .unwrap();
        let session = S3PoolSession::open(engine.clone(), "keep", false).unwrap();
        session
            .pwrite(&fill_page(1), 0, IoFlags::default())
            .unwrap();
        let before = engine.pool.superblock();
        let err = engine
            .checkpoint_with(|_| Err(Error::new(libc::ENOSPC, "test capacity")))
            .unwrap_err();
        assert_eq!(err.errno, libc::ENOSPC);
        assert_eq!(engine.pool.superblock().sb_gen, before.sb_gen);
        assert_eq!(
            engine
                .create_volume("new", 4096, VolumeRole::Data)
                .unwrap_err()
                .errno,
            libc::ENOSPC
        );
        assert_eq!(
            session
                .pwrite(&fill_page(2), 4096, IoFlags::default())
                .unwrap_err()
                .errno,
            libc::ENOSPC
        );
        session.flush().unwrap();
        engine.delete("volume", "remove").unwrap();
        session
            .pwrite(&fill_page(2), 4096, IoFlags::default())
            .unwrap();
        session.flush().unwrap();
        drop(session);
        drop(engine);
        let recovered = reopen(&io);
        assert_eq!(recovered.list_exports(), vec!["keep"]);
        assert_eq!(
            recovered.volume_bytes("keep").unwrap(),
            [fill_page(1), fill_page(2)].concat()
        );
    }

    #[test]
    fn wal_full_never_wraps_used_to_zero_and_refuses_overwrite() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(64)));
        let pool = Arc::new(Pool::open(io.clone(), None).unwrap());
        pool.rewrite_wal_bytes_for_test(2 * 4096).unwrap();
        let engine = Engine::open_pool(pool).unwrap();
        engine.create_volume("v1", 4096, VolumeRole::Data).unwrap();
        // create_volume auto-checkpointed at 50%; write two 1-block records directly to fill 100%.
        for (vol_id, name) in [(2u64, "v2"), (3u64, "v3")] {
            let rec = WalRecord::CreateVolume {
                vol_id,
                name: name.into(),
                role: VolumeRole::Data,
                virtual_size: 4096,
                origin_snap_ids: Vec::new(),
                origin_manifest_uuids: Vec::new(),
                extents: Vec::new(),
                pinned_local_segs: Vec::new(),
                readonly: false,
            };
            engine
                .commit_no_ckpt(vec![rec.clone()], Vec::new(), false)
                .unwrap();
            let mut meta = engine.meta.write().unwrap();
            apply_record(&mut meta, &rec).unwrap();
        }
        assert!(
            engine.status_line().contains("wal_usage_pct=100"),
            "{}",
            engine.status_line()
        );
        // Ring is full: even allow_when_full must fail with ENOSPC instead of overwriting head.
        let err = engine
            .commit_no_ckpt(
                vec![WalRecord::DeleteVolume { vol_id: 2 }],
                Vec::new(),
                true,
            )
            .unwrap_err();
        assert_eq!(err.errno, libc::ENOSPC);
        engine.checkpoint().unwrap();
        assert!(
            engine.status_line().contains("wal_usage_pct=0"),
            "{}",
            engine.status_line()
        );
        engine.delete("volume", "v2").unwrap();
    }

    #[test]
    fn flush_data_only_propagates_fdatasync_error() {
        let (io, engine) = open_engine(64);
        engine.create_volume("vol", 4096, VolumeRole::Data).unwrap();
        let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        sess.pwrite(&fill_page(1), 0, IoFlags::default()).unwrap();
        sess.flush().unwrap();
        // Overwrite existing mutable block so flush takes flush_data_only path.
        sess.pwrite(&fill_page(2), 0, IoFlags::default()).unwrap();
        io.crash_on_next_sync();
        let err = sess.flush().unwrap_err();
        assert_eq!(err.errno, libc::EIO);
    }

    #[test]
    fn session_info_capabilities_extents_req_one_and_fenced_flush() {
        let (_io, engine) = open_engine(64);
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Data)
            .unwrap();
        let rw = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        let ro = S3PoolSession::open(Arc::clone(&engine), "vol", true).unwrap();
        assert_eq!(rw.info().max_block, u32::MAX);
        assert!(rw.info().can_flush && rw.info().can_discard);
        assert!(
            !ro.info().can_flush
                && !ro.info().can_fua
                && !ro.info().can_zero
                && !ro.info().can_discard
        );

        rw.pwrite(&fill_page(5), 4 * 4096, IoFlags::default())
            .unwrap();
        let mut exts = Vec::new();
        rw.extents(0, 8 * 4096, IoFlags(IoFlags::REQ_ONE), &mut exts)
            .unwrap();
        assert_eq!(exts.len(), 1);
        assert_eq!(exts[0].length, 4 * 4096);
        assert_ne!(exts[0].flags & EXTENT_ZERO, 0);

        // Mark a remote-origin volume fenced and verify flush() also fails with EIO.
        let rec = WalRecord::CreateVolume {
            vol_id: 99,
            name: "rvol".into(),
            role: VolumeRole::Data,
            virtual_size: 4096,
            origin_snap_ids: vec!["rs".into()],
            origin_manifest_uuids: vec![[7u8; 16]],
            extents: Vec::new(),
            pinned_local_segs: Vec::new(),
            readonly: false,
        };
        {
            let _ddl = engine.ddl_lock.lock().unwrap();
            engine.commit_pinned_ddl(vec![rec], None).unwrap();
        }
        let rsess = S3PoolSession::open(Arc::clone(&engine), "rvol", false).unwrap();
        engine.set_fenced(true);
        assert_eq!(rsess.flush().unwrap_err().errno, libc::EIO);
    }

    #[test]
    fn pool_ratelimit_throttles_write_in_defer_mode() {
        let (_io, engine) = open_engine(64);
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Data)
            .unwrap();
        engine.set_pool_ratelimit(RateSpec {
            read_iops: 0,
            read_bandwidth: 0,
            write_iops: 1,
            write_bandwidth: 0,
        });
        let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        let _defer = crate::ratelimit::DeferGuard::enter();
        sess.pwrite(&fill_page(1), 0, IoFlags::default()).unwrap();
        let err = sess.check_write_throttle(4096).unwrap_err();
        assert!(err.is_throttle());
    }

    #[test]
    fn checkpoint_does_not_persist_unflushed_writes_or_discards() {
        let (io, engine) = open_engine(64);
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Data)
            .unwrap();
        let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        sess.pwrite(&fill_page(0xAA), 0, IoFlags::default())
            .unwrap();
        sess.flush().unwrap();

        // Mutate in-memory table WITHOUT flushing: write page 1 and discard page 0.
        sess.pwrite(&fill_page(0xBB), 4096, IoFlags::default())
            .unwrap();
        sess.write_zeroes(0, 4096, IoFlags::default()).unwrap();

        // Concurrent checkpoint must snapshot ONLY WAL-committed state, NOT unflushed writes/zeros.
        engine.checkpoint().unwrap();
        drop(sess);
        drop(engine);
        io.recover_after_crash();

        let recovered = Engine::open(io).unwrap();
        let bytes = recovered.volume_bytes("vol").unwrap();
        assert_eq!(&bytes[0..4096], &fill_page(0xAA));
        assert_eq!(&bytes[4096..8192], &[0u8; 4096]);
    }

    #[test]
    fn snapshot_prunes_unreferenced_local_segments_and_reclaims_space() {
        let (_io, engine) = open_engine(64);
        engine
            .create_volume("vol", 4 * 4096, VolumeRole::Data)
            .unwrap();
        let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        for p in 0..4u64 {
            sess.pwrite(&fill_page(1), p * 4096, IoFlags::default())
                .unwrap();
        }
        sess.flush().unwrap();
        engine.snapshot("vol", "s1").unwrap();
        // Delete s1 so vol is the sole owner of seg1 (4 blocks).
        engine.delete("snapshot", "s1").unwrap();
        assert_eq!(engine.pool().status().2, 4);

        // Overwrite 100% of vol (allocates 4 new mutable blocks) and take s2.
        for p in 0..4u64 {
            sess.pwrite(&fill_page(2), p * 4096, IoFlags::default())
                .unwrap();
        }
        sess.flush().unwrap();
        assert_eq!(engine.pool().status().2, 8);
        engine.snapshot("vol", "s2").unwrap();
        // Old unreferenced seg1 must have been pruned and reclaimed immediately on s2 seal!
        assert_eq!(engine.pool().status().2, 4);
        assert_eq!(&engine.snap_bytes("s2").unwrap()[0..4096], &fill_page(2));
    }

    #[test]
    fn coalesced_multi_page_io_and_sparse_large_extents() {
        let (io, engine) = open_engine(128);
        // 4 GiB sparse volume: extents & rebuild_bitmap must stay fast via window skipping / collect_mutables.
        let virt = 4u64 * 1024 * 1024 * 1024;
        engine
            .create_volume("sparse", virt, VolumeRole::Data)
            .unwrap();
        let sess = S3PoolSession::open(Arc::clone(&engine), "sparse", false).unwrap();
        let mut write_buf = vec![0u8; 32 * 4096];
        for i in 0..32usize {
            write_buf[i * 4096..(i + 1) * 4096].fill((i + 1) as u8);
        }
        let off = 2u64 * 1024 * 1024 * 1024;
        sess.pwrite(&write_buf, off, IoFlags::default()).unwrap();
        sess.flush().unwrap();

        let mut read_buf = vec![0u8; 32 * 4096];
        sess.pread(&mut read_buf, off, IoFlags::default()).unwrap();
        assert_eq!(read_buf, write_buf);

        let mut exts = Vec::new();
        sess.extents(0, u32::MAX & !4095, IoFlags::default(), &mut exts)
            .unwrap();
        assert_eq!(exts.len(), 3);
        assert_eq!(exts[0].length as u64, off);
        assert_ne!(exts[0].flags & EXTENT_ZERO, 0);
        assert_eq!(exts[1].length as u64, 32 * 4096);
        assert_eq!(exts[1].flags, 0);

        drop(sess);
        engine.shutdown();
        drop(engine);
        let reopened = Engine::open(io).unwrap();
        let rsess = S3PoolSession::open(Arc::clone(&reopened), "sparse", true).unwrap();
        let mut check_buf = vec![0u8; 32 * 4096];
        rsess
            .pread(&mut check_buf, off, IoFlags::default())
            .unwrap();
        assert_eq!(check_buf, write_buf);
    }

    #[test]
    fn volume_resize_grow_clone_readonly_and_import() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(256)));
        let engine = Engine::open(io.clone()).unwrap();
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Rootfs)
            .unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
            sess.pwrite(&fill_page(7), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        engine.resize_volume("vol", 16 * 4096).unwrap();
        assert_eq!(engine.object_info("vol").unwrap().1, 16 * 4096);
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
            let mut buf = [0u8; 4096];
            sess.pread(&mut buf, 0, IoFlags::default()).unwrap();
            assert_eq!(buf, fill_page(7));
            sess.pread(&mut buf, 8 * 4096, IoFlags::default()).unwrap();
            assert_eq!(buf, [0u8; 4096]);
            sess.pwrite(&fill_page(9), 8 * 4096, IoFlags::default())
                .unwrap();
            sess.flush().unwrap();
        }
        engine
            .clone_local_with_flags("vol", "from-vol", None, true)
            .unwrap();
        let info = engine.object_info("from-vol").unwrap();
        assert_eq!(info.0, "volume");
        assert!(info.3);
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "from-vol", false).unwrap();
            assert_eq!(
                sess.pwrite(&fill_page(1), 0, IoFlags::default())
                    .unwrap_err()
                    .errno,
                libc::EROFS
            );
            let mut buf = [0u8; 4096];
            sess.pread(&mut buf, 8 * 4096, IoFlags::default()).unwrap();
            assert_eq!(buf, fill_page(9));
        }
        engine.snapshot("vol", "snap").unwrap();
        engine
            .clone_local_with_flags("snap", "from-snap", None, true)
            .unwrap();
        assert!(engine.object_info("from-snap").unwrap().3);

        let import_path = std::env::temp_dir().join(format!(
            "s3pool-import-{}-{}.img",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let mut payload = vec![0u8; 4096 + 10];
        payload[..4096].copy_from_slice(&fill_page(3));
        std::fs::write(&import_path, &payload).unwrap();
        engine
            .import_file("imported", &import_path, VolumeRole::Data, true)
            .unwrap();
        let _ = std::fs::remove_file(&import_path);
        assert_eq!(engine.object_info("imported").unwrap().1, 8192);
        assert!(engine.object_info("imported").unwrap().3);
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "imported", true).unwrap();
            let mut buf = [0u8; 4096];
            sess.pread(&mut buf, 0, IoFlags::default()).unwrap();
            assert_eq!(buf, fill_page(3));
        }

        drop(engine);
        let reopened = reopen(&io);
        assert_eq!(reopened.object_info("vol").unwrap().1, 16 * 4096);
        assert!(reopened.object_info("from-vol").unwrap().3);
        assert_eq!(reopened.object_info("imported").unwrap().1, 8192);
        let names: Vec<_> = reopened
            .list_objects()
            .into_iter()
            .map(|row| row.0)
            .collect();
        assert!(names.contains(&"vol".to_string()));
        assert!(names.contains(&"snap".to_string()));
    }

    #[test]
    fn local_snapshot_attach_is_readonly_and_blocks_delete() {
        let (_io, engine) = open_engine(64);
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Memory)
            .unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
            sess.pwrite(&fill_page(5), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        engine.snapshot("vol", "snap").unwrap();
        assert!(engine.list_exports().contains(&"snap".to_string()));
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "snap", false).unwrap();
            assert!(!sess.info().writable);
            let mut buf = [0u8; 4096];
            sess.pread(&mut buf, 0, IoFlags::default()).unwrap();
            assert_eq!(buf, fill_page(5));
            assert_eq!(
                sess.pwrite(&fill_page(1), 0, IoFlags::default())
                    .unwrap_err()
                    .errno,
                libc::EROFS
            );
            sess.flush().unwrap();
            let err = engine.delete("snapshot", "snap").unwrap_err();
            assert_eq!(err.errno, libc::EBUSY);
            let sess2 = S3PoolSession::open(Arc::clone(&engine), "snap", true).unwrap();
            sess2.pread(&mut buf, 0, IoFlags::default()).unwrap();
            assert_eq!(buf, fill_page(5));
        }
        engine.delete("snapshot", "snap").unwrap();
        assert!(engine.object_info("snap").is_err());
    }

    #[test]
    fn clone_from_volume_and_readonly_session_survive_followup_writes() {
        let (io, engine) = open_engine(64);
        engine
            .create_volume("src", 8 * 4096, VolumeRole::Data)
            .unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "src", false).unwrap();
            sess.pwrite(&fill_page(4), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        engine.clone_local("src", "dst", None).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "src", false).unwrap();
            sess.pwrite(&fill_page(8), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "dst", true).unwrap();
            let mut buf = [0u8; 4096];
            sess.pread(&mut buf, 0, IoFlags::default()).unwrap();
            assert_eq!(buf, fill_page(4));
        }
        let live = S3PoolSession::open(Arc::clone(&engine), "src", false).unwrap();
        engine.set_readonly("src", true).unwrap_err();
        drop(live);
        engine.set_readonly("src", true).unwrap();
        let stale = S3PoolSession::open(Arc::clone(&engine), "src", false).unwrap();
        assert!(!stale.info().writable);
        assert_eq!(
            stale
                .pwrite(&fill_page(1), 0, IoFlags::default())
                .unwrap_err()
                .errno,
            libc::EROFS
        );
        drop(engine);
        let reopened = reopen(&io);
        let sess = S3PoolSession::open(Arc::clone(&reopened), "dst", true).unwrap();
        let mut buf = [0u8; 4096];
        sess.pread(&mut buf, 0, IoFlags::default()).unwrap();
        assert_eq!(buf, fill_page(4));
        assert!(reopened.object_info("src").unwrap().3);
    }

    #[test]
    fn import_is_hidden_until_rename_and_crash_drops_staging() {
        let (io, engine) = open_engine(64);
        let stage = format!("{IMPORT_PREFIX}leftover");
        engine
            .create_volume_named(&stage, 4096, VolumeRole::Data, false)
            .unwrap();
        assert!(engine.object_info(&stage).is_err());
        assert!(engine.list_objects().is_empty());
        drop(engine);
        let reopened = reopen(&io);
        assert!(reopened.volume(&stage).is_err());
        assert!(reopened.list_exports().is_empty());

        let import_path = std::env::temp_dir().join(format!(
            "s3pool-import-stage-{}-{}.img",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::write(&import_path, fill_page(7)).unwrap();
        reopened
            .import_file("ready", &import_path, VolumeRole::Data, true)
            .unwrap();
        let _ = std::fs::remove_file(&import_path);
        assert_eq!(reopened.object_info("ready").unwrap().1, 4096);
        assert_eq!(reopened.list_objects().len(), 1);
        drop(reopened);
        let again = reopen(&io);
        assert!(again.object_info("ready").unwrap().3);
        assert_eq!(again.volume_bytes("ready").unwrap(), fill_page(7));
    }

    #[test]
    fn import_survives_throttle_and_checkpoint_and_recovery_frees_full_wal() {
        // A two-block WAL makes the rename trigger an automatic checkpoint.
        let (io, engine) = tiny_wal_engine(128);
        engine.set_dirty_limit(4 * BLOCK_SIZE);
        let data = vec![0x5c; 64 * 4096];
        let import_path = std::env::temp_dir().join(format!(
            "s3pool-import-throttle-{}-{}.img",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        std::fs::write(&import_path, &data).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let importer = Arc::clone(&engine);
        let path = import_path.clone();
        std::thread::spawn(move || {
            let _ = tx.send(importer.import_file("big", &path, VolumeRole::Data, false));
        });
        let result = rx.recv_timeout(Duration::from_secs(30));
        let _ = std::fs::remove_file(&import_path);
        result.expect("import deadlocked").unwrap();
        assert_eq!(engine.volume_bytes("big").unwrap(), data);

        let stage = format!("{IMPORT_PREFIX}leftover");
        engine
            .create_volume_named(&stage, 4096, VolumeRole::Data, false)
            .unwrap();
        engine.checkpoint().unwrap();
        let vol_id = engine.volume(&stage).unwrap().vol_id;
        for _ in 0..2 {
            engine
                .commit_wal(
                    vec![WalRecord::SetReadonly {
                        vol_id,
                        readonly: false,
                    }],
                    Vec::new(),
                    false,
                )
                .unwrap();
        }
        assert_eq!(engine.wal_pct(), 100);
        drop(engine);
        let reopened = reopen(&io);
        assert_eq!(reopened.list_exports(), vec!["big"]);
        assert!(reopened.volume(&stage).is_err());
    }

    #[test]
    fn set_readonly_persists_unflushed_writes() {
        let (io, engine) = open_engine(16);
        engine.create_volume("v", 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&engine), "v", false).unwrap();
            sess.pwrite(&fill_page(6), 0, IoFlags::default()).unwrap();
        }
        engine.set_readonly("v", true).unwrap();
        drop(engine);
        let reopened = reopen(&io);
        assert!(reopened.object_info("v").unwrap().3);
        assert_eq!(reopened.volume_bytes("v").unwrap(), fill_page(6));
    }
}
