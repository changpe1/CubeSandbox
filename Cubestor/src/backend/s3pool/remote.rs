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

//! Cross-node Publish / Attach / RemoteClone and cold-frame fetch.

use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, Weak};
use std::time::{Duration, Instant};

use crate::backend::s3pool::engine::{check_name, Engine, SegUploadWaiter};
use crate::backend::s3pool::lease::BootInstant;
use crate::backend::s3pool::manifest::{
    decode_manifest, encode_manifest, frame_range, Manifest, SegEntry, SnapshotRef,
};
use crate::backend::s3pool::pagetable::{ExtentRun, PageTable, Pte};
use crate::backend::s3pool::s3client::S3Store;
use crate::backend::s3pool::segment::{
    decode_frame, decode_segment_footer, FetchClaim, FetchState, LocalSegmentTable,
    PAGES_PER_FRAME, PREFETCH_FRAMES,
};
use crate::backend::s3pool::wal::{RemoteSegRec, UploadedSegRec, VolumeRole, WalRecord};
use crate::core::{Error, Result};

const MAX_PUBLISH: Duration = Duration::from_secs(3600);
const PREFETCH_STOP_FREE_RATIO: f64 = 0.10;
const PUBLISH_CONCURRENCY: usize = 8;
const MEMORY_PREFETCH_FRAMES: usize = 128; // 8 MiB raw per streaming Range GET
const MEMORY_PREFETCH_WORKERS: usize = 16;
const INSTALL_BATCH_FRAMES: usize = 16;

struct PendingInstallGuard<'a> {
    engine: &'a Engine,
    claim: FetchClaim,
    installed: usize,
    batch: Vec<(u32, u32, u8)>,
}

impl<'a> PendingInstallGuard<'a> {
    fn new(engine: &'a Engine, claim: FetchClaim) -> Self {
        Self {
            engine,
            claim,
            installed: 0,
            batch: Vec::with_capacity(INSTALL_BATCH_FRAMES),
        }
    }

    fn commit(&mut self) -> Result<()> {
        if !self.batch.is_empty() {
            self.engine
                .meta
                .write()
                .unwrap()
                .segs
                .finish_fetch_batch(&self.claim, &self.batch)?;
            self.installed += self.batch.len();
            self.batch.clear();
        }
        Ok(())
    }

    fn hand_off_tail(&mut self, start: u32) -> FetchClaim {
        self.installed = (self.claim.end - self.claim.start) as usize;
        FetchClaim {
            seg: self.claim.seg,
            start,
            end: self.claim.end,
            owner: self.claim.owner,
        }
    }
}

impl Drop for PendingInstallGuard<'_> {
    fn drop(&mut self) {
        for &(_, start_blk, n) in &self.batch {
            for k in 0..n as u32 {
                self.engine.pool.release_now(start_blk + k);
            }
        }
        // A committed frame may already have been evicted and claimed by
        // another fetch. Only release slots still owned by this request.
        if self.installed < (self.claim.end - self.claim.start) as usize {
            self.engine
                .meta
                .write()
                .unwrap()
                .segs
                .abort_fetch(&self.claim);
        }
    }
}

// All segments in a publish share one completion signal. Keep the claim until
// MarkSegUploaded has been applied, not just until the segment PUT returns.
struct UploadBatch<'a> {
    engine: &'a Engine,
    ids: Vec<u32>,
    waiter: SegUploadWaiter,
    committed: bool,
}

impl Drop for UploadBatch<'_> {
    fn drop(&mut self) {
        if self.ids.is_empty() {
            return;
        }
        let mut map = self.engine.uploading_segs.lock().unwrap();
        for id in &self.ids {
            map.remove(id);
        }
        *self.waiter.0.lock().unwrap() = Some(if self.committed {
            Ok(())
        } else {
            Err(Error::new(libc::EAGAIN, "overlapping publish aborted"))
        });
        self.waiter.1.notify_all();
    }
}

impl Engine {
    pub fn set_store(&self, store: Arc<dyn S3Store>) {
        *self.store.lock().unwrap() = Some(store);
    }

    pub fn range_get_count(&self) -> u32 {
        self.range_gets.load(std::sync::atomic::Ordering::Acquire)
    }

    pub(crate) fn store(&self) -> Result<Arc<dyn S3Store>> {
        self.store
            .lock()
            .unwrap()
            .clone()
            .ok_or_else(|| Error::enotsup("s3 store is not configured"))
    }

    fn remote_epoch(&self) -> Result<Option<[u8; 16]>> {
        let epoch = self.lease.get().map(|lease| lease.session_uuid());
        self.check_remote_epoch(epoch)?;
        Ok(epoch)
    }

    fn check_remote_epoch(&self, epoch: Option<[u8; 16]>) -> Result<()> {
        if self.is_fenced() {
            return Err(Error::eio("node is fenced"));
        }
        match (self.lease.get(), epoch) {
            (Some(lease), Some(epoch)) => lease.check_epoch(epoch),
            (None, None) => Ok(()),
            _ => Err(Error::new(libc::ESTALE, "node lease changed")),
        }
    }

    pub fn publish(&self, local_snap: &str, snap_id: &str) -> Result<()> {
        check_name(local_snap)?;
        check_name(snap_id)?;
        let epoch = self.remote_epoch()?;
        let started = BootInstant::now();
        let store = self.store()?;
        let (virtual_size, publish_ids, table, _publish_guard) = {
            // Delete checks publish pins before committing its WAL record.
            // Serialize lookup + pin with that entire check/commit/apply window.
            let _ddl = self.ddl_lock.lock().unwrap();
            let meta = self.meta.read().unwrap();
            let snap = meta.snaps.get(local_snap).ok_or_else(|| {
                Error::new(libc::ENOENT, format!("snapshot {local_snap} not found"))
            })?;
            if self.origin_blocked(local_snap) {
                return Err(Error::eio(format!("{local_snap} is fenced")));
            }
            let publish_ids = referenced_segs(&snap.table);
            let guard = self.acquire_publish_pins(local_snap, &publish_ids);
            (snap.virtual_size, publish_ids, snap.table.clone(), guard)
        };
        let mut uploads = self.claim_uploads(&publish_ids, started)?;
        if !uploads.ids.is_empty() {
            self.ensure_wal_room(false)?;
        }
        struct SegPlan {
            local_id: u32,
            uuid: [u8; 16],
            uploaded_already: bool,
            page_count: u32,
            frame_ends: Vec<u32>,
        }
        let plans: Vec<SegPlan> = {
            let meta = self.meta.read().unwrap();
            let mut out = Vec::with_capacity(publish_ids.len());
            for local_id in publish_ids {
                let seg = meta
                    .segs
                    .get(local_id)
                    .ok_or_else(|| Error::eio(format!("missing segment {local_id}")))?;
                out.push(SegPlan {
                    local_id,
                    // A failed publish may have left an unreferenced object old
                    // enough for GC to sweep. Never adopt it on retry.
                    uuid: if seg.s3_uploaded {
                        seg.seg_uuid
                    } else {
                        *uuid::Uuid::new_v4().as_bytes()
                    },
                    uploaded_already: seg.s3_uploaded,
                    page_count: seg.page_count.max(seg.blk_ids.len() as u32),
                    frame_ends: seg.frame_ends.clone(),
                });
            }
            out
        };

        let to_upload: Vec<usize> = plans
            .iter()
            .enumerate()
            .filter_map(|(i, p)| (!p.uploaded_already).then_some(i))
            .collect();
        let results: Mutex<Vec<Option<Result<Vec<u32>>>>> =
            Mutex::new((0..plans.len()).map(|_| None).collect());

        if !to_upload.is_empty() {
            let codec = self.codec();
            let workers = to_upload.len().min(PUBLISH_CONCURRENCY);
            let next = AtomicUsize::new(0);
            let task_id = self.next_publish_qos_task();
            std::thread::scope(|s| {
                for _ in 0..workers {
                    s.spawn(|| {
                        crate::backend::s3pool::qos::with_publish_context(task_id, || loop {
                            let slot = next.fetch_add(1, Ordering::Relaxed);
                            if slot >= to_upload.len() {
                                return;
                            }
                            let plan_idx = to_upload[slot];
                            let plan = &plans[plan_idx];
                            let outcome = if started.elapsed() > MAX_PUBLISH {
                                Err(Error::new(libc::ETIMEDOUT, "publish exceeded 1 hour"))
                            } else {
                                self.upload_segment(
                                    plan.local_id,
                                    &plan.uuid,
                                    store.as_ref(),
                                    &codec,
                                )
                            };
                            results.lock().unwrap()[plan_idx] = Some(outcome);
                        });
                    });
                }
            });
        }

        let manifest_uuid = *uuid::Uuid::new_v4().as_bytes();
        let mut uploaded = Vec::new();
        let mut dir = Vec::with_capacity(plans.len());
        let mut id_to_idx = std::collections::HashMap::with_capacity(plans.len());
        let mut results = results.into_inner().unwrap();
        for (i, plan) in plans.into_iter().enumerate() {
            let ends = if plan.uploaded_already {
                plan.frame_ends
            } else {
                let ends = results[i]
                    .take()
                    .ok_or_else(|| Error::eio("missing segment upload result"))??;
                uploaded.push(UploadedSegRec {
                    local_seg_id: plan.local_id,
                    seg_uuid: plan.uuid,
                    frame_ends: ends.clone(),
                    origin_manifest_uuid: Some(manifest_uuid),
                });
                ends
            };
            id_to_idx.insert(plan.local_id, dir.len() as u32);
            dir.push(SegEntry {
                seg_uuid: plan.uuid,
                page_count: plan.page_count,
                frame_end_offsets: ends,
            });
        }
        let extents = remap_runs(&table, &id_to_idx)?;
        let man = Manifest {
            manifest_uuid,
            virtual_size,
            created_unix_sec: store.server_date()?,
            segments: dir,
            extents,
        };
        let body = encode_manifest(&man)?;
        let man_hex = uuid_hex(&manifest_uuid);
        store.put_if_none_match(&format!("manifests/{man_hex}.zst"), &body)?;
        let refer = SnapshotRef {
            snap_id: snap_id.to_string(),
            manifest_uuid: man_hex.clone(),
            virtual_size,
            updated_at: store.server_date()?,
        };
        // Hold an active pin while publishing and downgrading local segments so GC
        // cannot reclaim the manifest even if the remote ref is deleted right away.
        let pin_guard = if !uploaded.is_empty() {
            Some(self.pin_active(store.as_ref(), &man_hex, epoch)?)
        } else {
            self.pin_recent(store.as_ref(), &man_hex, epoch)?;
            None
        };
        let check = || {
            if started.elapsed() >= MAX_PUBLISH {
                return Err(Error::new(libc::ETIMEDOUT, "publish exceeded 1 hour"));
            }
            if self.origin_blocked(local_snap) {
                return Err(Error::eio(format!("{local_snap} is fenced")));
            }
            self.check_remote_epoch(epoch)
        };
        store.put_checked(
            &format!("refs/snapshots/{snap_id}"),
            &serde_json::to_vec(&refer).map_err(|e| Error::eio(e.to_string()))?,
            &check,
        )?;
        check()?;
        if !uploaded.is_empty() {
            let rec = WalRecord::MarkSegUploaded { segs: uploaded };
            {
                let _ddl = self.ddl_lock.lock().unwrap();
                self.commit_pinned_ddl(vec![rec], epoch)?;
            }
            uploads.committed = true;
            if let (None, Some(mut guard)) = (epoch, pin_guard) {
                guard.disarm();
            }
            self.maybe_checkpoint();
        }
        Ok(())
    }

    pub fn attach(
        self: &Arc<Self>,
        snap_id: &str,
        vol_name: &str,
        role: VolumeRole,
        readonly: bool,
    ) -> Result<()> {
        check_name(snap_id)?;
        check_name(vol_name)?;
        let epoch = self.remote_epoch()?;
        self.ensure_wal_room(false)?;
        let store = self.store()?;
        let mut pin_guard = self.pin_then_recheck(store.as_ref(), snap_id, epoch)?;
        let manifest_uuid = &pin_guard.manifest_uuid;
        let obj = store.get(&format!("manifests/{manifest_uuid}.zst"))?;
        let man = decode_manifest(&obj.body)?;
        if uuid_hex(&man.manifest_uuid) != *manifest_uuid {
            return Err(Error::eio("attached manifest UUID mismatch"));
        }
        self.check_remote_epoch(epoch)?;
        {
            let _ddl = self.ddl_lock.lock().unwrap();
            let records = {
                let mut meta = self.meta.write().unwrap();
                if meta.volumes.contains_key(vol_name) || meta.snaps.contains_key(vol_name) {
                    return Err(Error::eexist(format!("{vol_name} already exists")));
                }
                let mut remote = Vec::new();
                let mut remap = std::collections::HashMap::new();
                for (idx, seg) in man.segments.iter().enumerate() {
                    let local_id = if let Some(id) = meta.segs.find_uuid(&seg.seg_uuid) {
                        id
                    } else {
                        let id = meta.next_local_seg_id;
                        meta.next_local_seg_id += 1;
                        remote.push(RemoteSegRec {
                            local_seg_id: id,
                            seg_uuid: seg.seg_uuid,
                            page_count: seg.page_count,
                            frame_ends: seg.frame_end_offsets.clone(),
                            origin_manifest_uuid: Some(man.manifest_uuid),
                        });
                        id
                    };
                    remap.insert(idx as u32, local_id);
                }
                let extents = man
                    .extents
                    .iter()
                    .map(|run| {
                        let seg_idx = *remap.get(&run.seg_idx).ok_or_else(|| {
                            Error::eio(format!(
                                "manifest {} references missing segment {}",
                                manifest_uuid, run.seg_idx
                            ))
                        })?;
                        Ok(ExtentRun {
                            start_page: run.start_page,
                            page_len: run.page_len,
                            seg_idx,
                            start_slot: run.start_slot,
                        })
                    })
                    .collect::<Result<Vec<_>>>()?;
                let mut man_bytes = [0u8; 16];
                man_bytes.copy_from_slice(&man.manifest_uuid);
                let pinned: Vec<u32> = remap.values().copied().collect();
                let vol_id = meta.next_vol_id;
                meta.next_vol_id += 1;
                let mut records = Vec::new();
                if !remote.is_empty() {
                    records.push(WalRecord::RegisterRemote { segs: remote });
                }
                records.push(WalRecord::CreateVolume {
                    vol_id,
                    name: vol_name.to_string(),
                    role,
                    virtual_size: man.virtual_size,
                    origin_snap_ids: vec![snap_id.to_string()],
                    origin_manifest_uuids: vec![man_bytes],
                    extents,
                    pinned_local_segs: pinned,
                    readonly,
                });
                records
            };
            self.commit_pinned_ddl(records, epoch)?;
        }
        if epoch.is_none() {
            // Fallback SessionPin mode (no LeaseManager): keep the active pin for this attached volume.
            pin_guard.disarm();
        }
        self.maybe_checkpoint();
        if role == VolumeRole::Memory {
            self.spawn_memory_prefetch(vol_name);
        }
        Ok(())
    }

    fn claim_uploads(
        &self,
        publish_ids: &std::collections::BTreeSet<u32>,
        started: BootInstant,
    ) -> Result<UploadBatch<'_>> {
        // Claim the entire unuploaded set or none, so overlapping snapshots
        // cannot deadlock waiting for each other's WAL commit. Never wait with
        // metadata locked. After a wait, use the committed UUID AND offsets.
        loop {
            let meta = self.meta.read().unwrap();
            let mut map = self.uploading_segs.lock().unwrap();
            let mut ids = Vec::new();
            let mut pending = None;
            for &id in publish_ids {
                let seg = meta
                    .segs
                    .get(id)
                    .ok_or_else(|| Error::eio(format!("missing segment {id}")))?;
                if !seg.s3_uploaded {
                    if let Some(waiter) = map.get(&id) {
                        pending = Some(Arc::clone(waiter));
                        break;
                    }
                    ids.push(id);
                }
            }
            let Some(waiter) = pending else {
                let waiter = Arc::new((Mutex::new(None), std::sync::Condvar::new()));
                for &id in &ids {
                    map.insert(id, Arc::clone(&waiter));
                }
                return Ok(UploadBatch {
                    engine: self,
                    ids,
                    waiter,
                    committed: false,
                });
            };
            drop(map);
            drop(meta);
            let (state, _) = waiter
                .1
                .wait_timeout_while(
                    waiter.0.lock().unwrap(),
                    MAX_PUBLISH.saturating_sub(started.elapsed()),
                    |state| state.is_none(),
                )
                .unwrap();
            match state.as_ref() {
                Some(Ok(_)) => continue,
                Some(Err(err)) => return Err(err.clone()),
                None => return Err(Error::new(libc::ETIMEDOUT, "publish exceeded 1 hour")),
            }
        }
    }

    fn upload_segment(
        &self,
        local_id: u32,
        uuid: &[u8; 16],
        store: &dyn S3Store,
        codec: &crate::backend::s3pool::segment::CodecPool,
    ) -> Result<Vec<u32>> {
        // Only this batch can mark the segment uploaded (and thus evictable).
        // The snapshot pin prevents deletion until after every worker joins.
        let blk_ids = {
            let meta = self.meta.read().unwrap();
            let seg = meta
                .segs
                .get(local_id)
                .ok_or_else(|| Error::eio(format!("missing segment {local_id}")))?;
            if seg.s3_uploaded {
                return Err(Error::eio("segment changed during upload"));
            }
            seg.blk_ids.clone()
        };
        let pages = self.read_pinned_segment_pages(&blk_ids)?;
        let (obj, ends) = codec.encode_segment(pages)?;
        store.put_if_none_match(&format!("segments/{}", uuid_hex(uuid)), &obj)?;
        Ok(ends)
    }

    fn read_pinned_segment_pages(&self, blk_ids: &[u32]) -> Result<Vec<u8>> {
        let mut pages = vec![0u8; blk_ids.len() * 4096];
        let mut i = 0usize;
        while i < blk_ids.len() {
            let first_blk = blk_ids[i];
            let mut len = 1usize;
            while i + len < blk_ids.len() && len < 512 && blk_ids[i + len] == first_blk + len as u32
            {
                len += 1;
            }
            let _bg = self.enter_bg_pool();
            self.pool
                .io()
                .pread_at(
                    &mut pages[i * 4096..(i + len) * 4096],
                    self.pool.data_offset(first_blk),
                )
                .map_err(|e| Error::from_io("read pinned segment", e))?;
            i += len;
        }
        Ok(pages)
    }

    pub fn wait_prefetches(&self) {
        let handles: Vec<std::thread::JoinHandle<()>> = {
            let mut list = self.prefetch_threads.lock().unwrap();
            std::mem::take(&mut *list)
        };
        for h in handles {
            let _ = h.join();
        }
    }

    fn spawn_memory_prefetch(self: &Arc<Self>, vol_name: &str) {
        let weak = Arc::downgrade(self);
        let vol = vol_name.to_string();
        if let Ok(handle) = std::thread::Builder::new()
            .name(format!("s3pool-pf-{vol}"))
            .spawn(move || {
                if let Some(engine) = weak.upgrade() {
                    let _ = engine.prefetch_memory_concurrent(&vol);
                }
            })
        {
            let mut list = self.prefetch_threads.lock().unwrap();
            list.retain(|h| !h.is_finished());
            list.push(handle);
        }
    }

    pub fn remote_clone(&self, src: &str, dst: &str) -> Result<()> {
        check_name(src)?;
        check_name(dst)?;
        let epoch = self.remote_epoch()?;
        let store = self.store()?;
        let mut pin_guard = self.pin_then_recheck(store.as_ref(), src, epoch)?;
        let manifest_uuid = &pin_guard.manifest_uuid;
        let first = store.get(&format!("refs/snapshots/{src}"))?;
        let parsed: SnapshotRef = serde_json::from_slice(&first.body)
            .map_err(|e| Error::eio(format!("invalid snapshot ref: {e}")))?;
        if parsed.manifest_uuid != *manifest_uuid {
            return Err(Error::eio("snapshot ref changed during remote clone"));
        }
        let dst_ref = SnapshotRef {
            snap_id: dst.to_string(),
            manifest_uuid: manifest_uuid.clone(),
            virtual_size: parsed.virtual_size,
            updated_at: store.server_date()?,
        };
        store.put_checked(
            &format!("refs/snapshots/{dst}"),
            &serde_json::to_vec(&dst_ref).map_err(|e| Error::eio(e.to_string()))?,
            &|| self.check_remote_epoch(epoch),
        )?;
        self.retire_pin(store.as_ref(), manifest_uuid, epoch)?;
        pin_guard.disarm();
        Ok(())
    }

    /// Delete a remote snapshot ref (`refs/snapshots/<snap_id>`).
    /// Underlying manifests and segments are reclaimed asynchronously by GC once
    /// unreferenced by all refs and active node leases past the protection window.
    pub fn delete_remote_snapshot(&self, snap_id: &str) -> Result<()> {
        check_name(snap_id)?;
        if self.is_fenced() {
            return Err(Error::eio("node is fenced"));
        }
        let store = self.store()?;
        let key = format!("refs/snapshots/{snap_id}");
        let mut expected_manifest: Option<String> = None;
        for _ in 0..4 {
            let obj = store.get(&key)?;
            if let Ok(parsed) = serde_json::from_slice::<SnapshotRef>(&obj.body) {
                if let Some(ref want) = expected_manifest {
                    if &parsed.manifest_uuid != want {
                        return Err(Error::new(
                            libc::EAGAIN,
                            format!("remote snapshot {snap_id} was replaced during delete"),
                        ));
                    }
                } else {
                    expected_manifest = Some(parsed.manifest_uuid);
                }
            }
            match store.delete_if_match(&key, &obj.etag) {
                Ok(_) => return Ok(()),
                Err(err) if err.errno == libc::EAGAIN => continue,
                Err(err) => return Err(err),
            }
        }
        Err(Error::new(
            libc::EAGAIN,
            format!("remote snapshot {snap_id} kept changing during delete"),
        ))
    }

    fn pin_then_recheck(
        &self,
        store: &dyn S3Store,
        snap_id: &str,
        epoch: Option<[u8; 16]>,
    ) -> Result<ActivePinGuard<'_>> {
        let key = format!("refs/snapshots/{snap_id}");
        for _ in 0..8 {
            let first = store.get(&key)?;
            let parsed: SnapshotRef = serde_json::from_slice(&first.body)
                .map_err(|e| Error::eio(format!("invalid snapshot ref: {e}")))?;
            let guard = self.pin_active(store, &parsed.manifest_uuid, epoch)?;
            let second = store.get(&key)?;
            let again: SnapshotRef = serde_json::from_slice(&second.body)
                .map_err(|e| Error::eio(format!("invalid snapshot ref: {e}")))?;
            if again.manifest_uuid == parsed.manifest_uuid {
                self.check_remote_epoch(epoch)?;
                return Ok(guard);
            }
        }
        Err(Error::new(
            libc::EAGAIN,
            format!("snapshot {snap_id} kept changing during attach/clone"),
        ))
    }

    fn pin_active(
        &self,
        store: &dyn S3Store,
        manifest_uuid: &str,
        epoch: Option<[u8; 16]>,
    ) -> Result<ActivePinGuard<'_>> {
        self.check_remote_epoch(epoch)?;
        if let Some(id) = epoch {
            self.lease.get().unwrap().pin_active_at(manifest_uuid, id)?;
            return Ok(ActivePinGuard::new(self, manifest_uuid.to_string(), epoch));
        }
        let guard = ActivePinGuard::new(self, manifest_uuid.to_string(), epoch);
        {
            let mut pin = self.pin.lock().unwrap();
            if !pin.active.iter().any(|m| m == manifest_uuid) {
                pin.active.push(manifest_uuid.to_string());
            }
        }
        self.flush_pin(store)?;
        Ok(guard)
    }

    fn pin_recent(
        &self,
        store: &dyn S3Store,
        manifest_uuid: &str,
        epoch: Option<[u8; 16]>,
    ) -> Result<()> {
        self.check_remote_epoch(epoch)?;
        if let Some(id) = epoch {
            return self.lease.get().unwrap().pin_recent_at(manifest_uuid, id);
        }
        {
            let mut pin = self.pin.lock().unwrap();
            let now = Instant::now();
            pin.recent.retain(|(m, _)| m != manifest_uuid);
            pin.recent.push((manifest_uuid.to_string(), now));
        }
        self.flush_pin(store)
    }

    fn retire_pin(
        &self,
        store: &dyn S3Store,
        manifest_uuid: &str,
        epoch: Option<[u8; 16]>,
    ) -> Result<()> {
        self.check_remote_epoch(epoch)?;
        if let Some(id) = epoch {
            return self.lease.get().unwrap().retire_pin_at(manifest_uuid, id);
        }
        {
            let mut pin = self.pin.lock().unwrap();
            let now = Instant::now();
            pin.active.retain(|m| m != manifest_uuid);
            pin.recent.retain(|(m, _)| m != manifest_uuid);
            pin.recent.push((manifest_uuid.to_string(), now));
        }
        self.flush_pin(store)
    }

    fn unpin_active(&self, manifest_uuid: &str, epoch: Option<[u8; 16]>) {
        if let Some(id) = epoch {
            self.lease.get().unwrap().unpin_active_at(manifest_uuid, id);
            return;
        }
        self.pin
            .lock()
            .unwrap()
            .active
            .retain(|m| m != manifest_uuid);
    }

    fn flush_pin(&self, store: &dyn S3Store) -> Result<()> {
        let mut pin = self.pin.lock().unwrap();
        let now = Instant::now();
        pin.recent.retain(|(_, retired_at)| {
            now.saturating_duration_since(*retired_at).as_secs()
                < crate::backend::s3pool::lease::RECENT_TTL_SECS
        });
        let next_seq = pin
            .lease_seq
            .checked_add(1)
            .ok_or_else(|| Error::eio("lease sequence exhausted"))?;
        let new_key = crate::backend::s3pool::lease::root_key(&pin.node_id, &pin.session, next_seq);
        let root = crate::backend::s3pool::lease::SessionRoot {
            node_id: pin.node_id.clone(),
            session_uuid: uuid::Uuid::from_bytes(pin.session).to_string(),
            lease_seq: next_seq,
            active_manifests: pin.active.clone(),
            recent_manifests: pin
                .recent
                .iter()
                .map(
                    |(m, retired_at)| crate::backend::s3pool::lease::RecentManifest {
                        manifest_uuid: m.clone(),
                        retired_at_mono_elapsed_sec: now
                            .saturating_duration_since(*retired_at)
                            .as_secs(),
                    },
                )
                .collect(),
        };
        let body = serde_json::to_vec(&root).map_err(|e| Error::eio(e.to_string()))?;
        store.put_if_none_match(&new_key, &body)?;
        pin.lease_seq = next_seq;
        Ok(())
    }

    pub(crate) fn fill_immutable(&self, seg: u32, slot: u32, out: &mut [u8]) -> Result<()> {
        loop {
            {
                let mut meta = self.meta.write().unwrap();
                if let Some((blk, _frame_guard)) = meta.segs.try_acquire_read(seg, slot)? {
                    drop(meta);
                    return self
                        .pool
                        .io()
                        .pread_at(out, self.pool.data_offset(blk))
                        .map_err(|e| Error::from_io("read cached page", e));
                }
                let frame = slot / PAGES_PER_FRAME;
                match meta.segs.begin_fetch(seg, frame, PREFETCH_FRAMES)? {
                    FetchState::Resident => continue,
                    FetchState::Busy => {
                        let (notify, seen) = meta.segs.fetch_waiter();
                        drop(meta);
                        LocalSegmentTable::wait_fetch_unlocked(&notify, seen);
                        continue;
                    }
                    FetchState::Claimed(claim) => {
                        drop(meta);
                        if self.fetch_frames_inner(claim, Some((slot, out)))? {
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    fn fetch_frames_inner(
        &self,
        claim: FetchClaim,
        mut want: Option<(u32, &mut [u8])>,
    ) -> Result<bool> {
        let (seg, start, end) = (claim.seg, claim.start, claim.end);
        // Cover early failures too, including metadata lookup and Range GET.
        let mut pending = PendingInstallGuard::new(self, claim);
        let store = self.store()?;
        let (uuid, ends, page_count) = {
            let meta = self.meta.read().unwrap();
            let seg = meta
                .segs
                .get(seg)
                .ok_or_else(|| Error::eio("missing segment during fetch"))?;
            (seg.seg_uuid, seg.frame_ends.clone(), seg.page_count)
        };
        let (range_start, _) = frame_range(&ends, start as usize)?;
        let (_, range_end) = frame_range(&ends, (end - 1) as usize)?;
        self.range_gets
            .fetch_add(1, std::sync::atomic::Ordering::AcqRel);
        let obj = store.get_range(
            &format!("segments/{}", uuid_hex(&uuid)),
            range_start,
            range_end,
        )?;
        let mut served = false;
        let foreground = want.is_some();
        let mut cursor = 0usize;
        for frame in start..end {
            let (fs, fe) = frame_range(&ends, frame as usize)?;
            let len = (fe - fs) as usize;
            if cursor + len > obj.body.len() {
                return Err(Error::eio("short range get"));
            }
            let raw_pages = frame_pages(page_count, frame);
            let payload = obj.body[cursor..cursor + len].to_vec();
            let raw = if foreground && frame == start {
                decode_frame(&payload, raw_pages * 4096)?
            } else {
                self.codec().decode_frame(payload, raw_pages * 4096)?
            };
            cursor += len;
            match self.write_cached_frame(&raw)? {
                Some((start_blk, n)) => {
                    pending.batch.push((frame, start_blk, n));
                    if pending.batch.len() >= INSTALL_BATCH_FRAMES {
                        pending.commit()?;
                    }
                }
                None => {
                    if let Some((want_slot, out)) = want.as_mut() {
                        if !served && *want_slot / PAGES_PER_FRAME == frame {
                            let off = (*want_slot % PAGES_PER_FRAME) as usize;
                            out.copy_from_slice(&raw[off * 4096..(off + 1) * 4096]);
                            served = true;
                        }
                    }
                }
            }
            if foreground && frame == start {
                if let Some((want_slot, out)) = want.as_mut() {
                    if !served && *want_slot / PAGES_PER_FRAME == frame {
                        let off = (*want_slot % PAGES_PER_FRAME) as usize;
                        out.copy_from_slice(&raw[off * 4096..(off + 1) * 4096]);
                        served = true;
                    }
                }
                pending.commit()?;
                if end > start + 1 {
                    let tail = pending.hand_off_tail(start + 1);
                    let engine = self
                        .self_weak
                        .get()
                        .and_then(Weak::upgrade)
                        .ok_or_else(|| Error::eio("engine dropped during fetch"))?;
                    let body = obj.body;
                    std::thread::spawn(move || {
                        let _ = engine.install_fetched_frames(tail, body, cursor, ends, page_count);
                    });
                }
                return Ok(served);
            }
        }
        pending.commit()?;
        Ok(served)
    }

    fn install_fetched_frames(
        &self,
        claim: FetchClaim,
        body: Vec<u8>,
        mut cursor: usize,
        ends: Vec<u32>,
        page_count: u32,
    ) -> Result<()> {
        let mut pending = PendingInstallGuard::new(self, claim);
        for frame in pending.claim.start..pending.claim.end {
            let (fs, fe) = frame_range(&ends, frame as usize)?;
            let len = (fe - fs) as usize;
            if cursor + len > body.len() {
                return Err(Error::eio("short range get"));
            }
            let raw_pages = frame_pages(page_count, frame);
            let raw = self
                .codec()
                .decode_frame(body[cursor..cursor + len].to_vec(), raw_pages * 4096)?;
            cursor += len;
            if let Some((start_blk, n)) = self.write_cached_frame(&raw)? {
                pending.batch.push((frame, start_blk, n));
                if pending.batch.len() >= INSTALL_BATCH_FRAMES {
                    pending.commit()?;
                }
            }
        }
        pending.commit()?;
        Ok(())
    }

    fn write_cached_frame(&self, raw: &[u8]) -> Result<Option<(u32, u8)>> {
        let pages = (raw.len() / 4096) as u32;
        let (start_blk, n) = loop {
            match self.pool.alloc_contig(pages) {
                Ok(v) => break v,
                Err(_) => {
                    let freed = self.meta.write().unwrap().segs.evict_one();
                    if freed.is_empty() {
                        return Ok(None);
                    }
                    for blk in freed {
                        self.pool.release_now(blk);
                    }
                }
            }
        };
        let _bg = if crate::backend::s3pool::qos::in_background_pool() {
            Some(self.enter_bg_pool())
        } else {
            None
        };
        if let Err(err) = self
            .pool
            .io()
            .pwrite_at(&raw[..n as usize * 4096], self.pool.data_offset(start_blk))
            .map_err(|e| Error::from_io("write cached frame", e))
        {
            for j in 0..n {
                self.pool.release_now(start_blk + j);
            }
            return Err(err);
        }
        Ok(Some((start_blk, n as u8)))
    }

    fn prefetch_memory_concurrent(&self, vol_name: &str) -> Result<()> {
        let (vol_id, runs) = {
            let meta = self.meta.read().unwrap();
            let vol = meta
                .volumes
                .get(vol_name)
                .ok_or_else(|| Error::new(libc::ENOENT, "volume missing"))?;
            let table = vol.table.read().unwrap();
            (vol.vol_id, table.extents.as_ref().clone())
        };
        // Collect unique (seg_idx, frame_start, frame_end) ranges and split into
        // MEMORY_PREFETCH_FRAMES (8 MiB raw) streaming windows.
        let mut by_seg: std::collections::BTreeMap<u32, Vec<(u32, u32)>> =
            std::collections::BTreeMap::new();
        for run in &runs {
            if run.page_len == 0 {
                continue;
            }
            let f_start = run.start_slot / PAGES_PER_FRAME;
            let f_end = run
                .start_slot
                .saturating_add(run.page_len)
                .div_ceil(PAGES_PER_FRAME);
            by_seg
                .entry(run.seg_idx)
                .or_default()
                .push((f_start, f_end));
        }
        let mut tasks: Vec<(u32, u32, u32)> = Vec::new();
        for (seg_idx, mut ranges) in by_seg {
            ranges.sort_unstable();
            let mut merged: Vec<(u32, u32)> = Vec::new();
            for (s, e) in ranges {
                if let Some(last) = merged.last_mut() {
                    if s <= last.1 {
                        last.1 = last.1.max(e);
                        continue;
                    }
                }
                merged.push((s, e));
            }
            for (mut cur, end) in merged {
                while cur < end {
                    let chunk_end = (cur + MEMORY_PREFETCH_FRAMES as u32).min(end);
                    tasks.push((seg_idx, cur, chunk_end));
                    cur = chunk_end;
                }
            }
        }
        if tasks.is_empty() {
            return Ok(());
        }
        let total = self.pool.superblock().total_blocks as f64;
        let workers = tasks.len().min(MEMORY_PREFETCH_WORKERS);
        let next = AtomicUsize::new(0);
        std::thread::scope(|s| {
            for _ in 0..workers {
                s.spawn(|| {
                    crate::backend::s3pool::qos::with_prefetch_context(vol_id, || loop {
                        if self.prefetch_stop.load(Ordering::Acquire) {
                            return;
                        }
                        let free = self.pool.free_blocks() as f64;
                        if total > 0.0 && free / total < PREFETCH_STOP_FREE_RATIO {
                            return;
                        }
                        let idx = next.fetch_add(1, Ordering::Relaxed);
                        if idx >= tasks.len() {
                            return;
                        }
                        let (seg, start, end) = tasks[idx];
                        let mut cur = start;
                        while cur < end {
                            if self.prefetch_stop.load(Ordering::Acquire) {
                                return;
                            }
                            let remain = (end - cur) as usize;
                            let claimed = {
                                let mut meta = self.meta.write().unwrap();
                                match meta.segs.begin_fetch(seg, cur, remain) {
                                    Ok(v) => v,
                                    Err(_) => break,
                                }
                            };
                            match claimed {
                                FetchState::Resident | FetchState::Busy => cur += 1,
                                FetchState::Claimed(claim) => {
                                    cur = claim.end;
                                    let _ = self.fetch_frames_inner(claim, None);
                                }
                            }
                        }
                    });
                });
            }
        });
        Ok(())
    }
}

fn referenced_segs(table: &PageTable) -> std::collections::BTreeSet<u32> {
    let mut ids = std::collections::BTreeSet::new();
    for run in table.extents.iter() {
        ids.insert(run.seg_idx);
    }
    for (_, entries) in table.expanded_l2() {
        for raw in entries {
            if let Pte::Immutable { seg, .. } = Pte::decode(raw) {
                ids.insert(seg);
            }
        }
    }
    ids
}

struct ActivePinGuard<'a> {
    engine: &'a Engine,
    manifest_uuid: String,
    epoch: Option<[u8; 16]>,
    armed: bool,
}

impl<'a> ActivePinGuard<'a> {
    fn new(engine: &'a Engine, manifest_uuid: String, epoch: Option<[u8; 16]>) -> Self {
        Self {
            engine,
            manifest_uuid,
            epoch,
            armed: true,
        }
    }

    fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for ActivePinGuard<'_> {
    fn drop(&mut self) {
        if self.armed {
            self.engine.unpin_active(&self.manifest_uuid, self.epoch);
        }
    }
}

fn remap_runs(
    table: &PageTable,
    id_to_idx: &std::collections::HashMap<u32, u32>,
) -> Result<Vec<ExtentRun>> {
    // Fast path: sealed snapshots already collapsed all immutable L2 pages into `table.extents`,
    // avoiding O(virtual_size / 4KiB) scans on sparse multi-GiB volumes.
    let collapsed;
    let source_extents: &[ExtentRun] = if table.expanded_l2().is_empty() {
        table.extents.as_ref()
    } else {
        let mut cloned = table.clone();
        cloned.collapse_all_immutable_l2();
        collapsed = cloned.extents;
        collapsed.as_ref()
    };
    let mut runs = Vec::with_capacity(source_extents.len());
    for run in source_extents {
        let idx = *id_to_idx.get(&run.seg_idx).ok_or_else(|| {
            Error::eio(format!(
                "publish snapshot references missing segment {}",
                run.seg_idx
            ))
        })?;
        runs.push(ExtentRun {
            start_page: run.start_page,
            page_len: run.page_len,
            seg_idx: idx,
            start_slot: run.start_slot,
        });
    }
    Ok(runs)
}

fn uuid_hex(id: &[u8; 16]) -> String {
    uuid::Uuid::from_bytes(*id).to_string()
}

fn frame_pages(page_count: u32, frame: u32) -> usize {
    let start = frame * PAGES_PER_FRAME;
    (page_count.saturating_sub(start)).min(PAGES_PER_FRAME) as usize
}

#[allow(dead_code)]
fn _keep_footer(obj: &[u8]) -> Result<()> {
    decode_segment_footer(obj).map(|_| ())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::s3pool::engine::{Engine, S3PoolSession};
    use crate::backend::s3pool::pool::{FaultInjectPoolIo, DATA_REGION_OFF};
    use crate::backend::s3pool::s3client::InMemoryS3;
    use crate::backend::s3pool::segment::{encode_segment, FrameSlot, LocalSegment};
    use crate::core::{IoFlags, Session};

    fn test_size(blocks: u64) -> u64 {
        DATA_REGION_OFF + blocks * 4096
    }

    fn node(blocks: u64, store: Arc<InMemoryS3>) -> Arc<Engine> {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(blocks)));
        let engine = Engine::open(io).unwrap();
        engine.set_store(store);
        engine
    }

    fn page(tag: u8) -> [u8; 4096] {
        [tag; 4096]
    }

    fn published_manifest(s3: &InMemoryS3, snap: &str) -> Manifest {
        let obj = s3.get(&format!("refs/snapshots/{snap}")).unwrap();
        let refer: SnapshotRef = serde_json::from_slice(&obj.body).unwrap();
        let key = format!("manifests/{}.zst", refer.manifest_uuid);
        decode_manifest(&s3.get(&key).unwrap().body).unwrap()
    }

    fn insert_remote(engine: &Engine, uuid: [u8; 16], ends: Vec<u32>) {
        let pages = ends.len() as u32 * PAGES_PER_FRAME;
        let mut meta = engine.meta.write().unwrap();
        meta.segs
            .insert_remote(LocalSegment::remote(1, uuid, pages, ends, None))
            .unwrap();
    }

    fn claim_frames(engine: &Engine) -> FetchClaim {
        let mut meta = engine.meta.write().unwrap();
        let state = meta.segs.begin_fetch(1, 0, MEMORY_PREFETCH_FRAMES).unwrap();
        let FetchState::Claimed(claim) = state else {
            panic!("expected a fresh fetch claim");
        };
        claim
    }

    #[test]
    fn prefetch_drop_preserves_reclaimed_foreground_frame() {
        let engine = node(32, InMemoryS3::new(10_000));
        insert_remote(&engine, [1; 16], vec![10, 20]);
        let mut prefetch = PendingInstallGuard::new(&engine, claim_frames(&engine));
        let (blk, _) = engine.pool.alloc_contig(16).unwrap();
        prefetch.batch.push((0, blk, 16));
        prefetch.commit().unwrap();

        // Evict an already installed prefix while prefetch still owns its tail.
        let freed = engine.meta.write().unwrap().segs.evict_one();
        assert_eq!(freed.len(), 16);
        for blk in freed {
            engine.pool.release_now(blk);
        }
        let mut foreground = PendingInstallGuard::new(&engine, claim_frames(&engine));
        assert_eq!(foreground.claim.end, 1);
        let (blk, _) = engine.pool.alloc_contig(16).unwrap();
        foreground.batch.push((0, blk, 16));
        let (tail, _) = engine.pool.alloc_contig(16).unwrap();
        prefetch.batch.push((1, tail, 16));
        drop(prefetch);
        assert_eq!(engine.pool.free_blocks(), 16);
        assert!(matches!(
            engine.meta.read().unwrap().segs.frame_state(1, 1).unwrap(),
            FrameSlot::Absent
        ));
        foreground.commit().unwrap();
        drop(foreground);
        assert_eq!(engine.meta.read().unwrap().segs.blk_of(1, 0).unwrap(), blk);
        assert_eq!(engine.pool.free_blocks(), 16);
    }

    #[test]
    fn rejected_fetch_batch_releases_blocks_after_segment_replacement() {
        let engine = node(32, InMemoryS3::new(10_000));
        insert_remote(&engine, [1; 16], vec![10, 20]);
        let mut stale = PendingInstallGuard::new(&engine, claim_frames(&engine));
        for frame in 0..2 {
            let (blk, _) = engine.pool.alloc_contig(16).unwrap();
            stale.batch.push((frame, blk, 16));
        }
        engine.meta.write().unwrap().segs.remove(1);
        assert!(stale.commit().is_err());
        insert_remote(&engine, [2; 16], vec![10, 20]);
        let new = claim_frames(&engine);
        assert!(stale.commit().is_err());
        drop(stale);
        assert_eq!(engine.pool.free_blocks(), 32);
        let mut meta = engine.meta.write().unwrap();
        for frame in 0..2 {
            assert!(matches!(
                meta.segs.begin_fetch(1, frame, 1).unwrap(),
                FetchState::Busy
            ));
        }
        meta.segs.abort_fetch(&new);
    }

    #[test]
    fn fetch_errors_release_claim_and_allow_foreground_retry() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(32)));
        let engine = Engine::open(io.clone()).unwrap();
        let (obj, ends) = encode_segment(&vec![7; 32 * 4096]).unwrap();
        let key = format!("segments/{}", uuid_hex(&[1; 16]));
        insert_remote(&engine, [1; 16], ends.clone());
        let fail_fetch = || {
            let claim = claim_frames(&engine);
            assert_eq!(claim.end, 2);
            assert!(engine.fetch_frames_inner(claim, None).is_err());
            assert_eq!(engine.pool.free_blocks(), 32);
            let meta = engine.meta.read().unwrap();
            let frames = &meta.segs.get(1).unwrap().frames;
            assert!(frames.iter().all(|slot| matches!(slot, FrameSlot::Absent)));
        };
        fail_fetch(); // No store configured.
        let s3 = InMemoryS3::new(10_000);
        engine.set_store(s3.clone());
        fail_fetch(); // Missing Range GET object.
        s3.put(&key, &obj[..ends[0] as usize]).unwrap();
        fail_fetch(); // Short response after allocating the first frame.
        s3.put(&key, &obj).unwrap();
        io.tear_next_write();
        fail_fetch(); // Cache write failed after allocation.
        io.recover_after_crash();
        let mut out = [0; 4096];
        engine.fill_immutable(1, 16, &mut out).unwrap();
        assert_eq!(out, page(7));
        assert_eq!(engine.pool.free_blocks(), 16);
    }

    #[test]
    fn late_prefetch_failure_preserves_committed_batch_and_frees_tail() {
        let s3 = InMemoryS3::new(10_000);
        let frames = INSTALL_BATCH_FRAMES + 2;
        let pages = frames * PAGES_PER_FRAME as usize;
        let engine = node(pages as u64, s3.clone());
        let (mut obj, ends) = encode_segment(&vec![7; pages * 4096]).unwrap();
        obj[ends[frames - 1] as usize - 1] ^= 1; // Corrupt the final frame's CRC.
        s3.put(&format!("segments/{}", uuid_hex(&[1; 16])), &obj)
            .unwrap();
        insert_remote(&engine, [1; 16], ends);

        let claim = claim_frames(&engine);
        assert!(engine.fetch_frames_inner(claim, None).is_err());
        assert_eq!(engine.pool.free_blocks(), 2 * u64::from(PAGES_PER_FRAME));
        let meta = engine.meta.read().unwrap();
        let frames = &meta.segs.get(1).unwrap().frames;
        let (prefix, tail) = frames.split_at(INSTALL_BATCH_FRAMES);
        assert!(prefix.iter().all(FrameSlot::is_resident));
        assert!(tail.iter().all(|slot| matches!(slot, FrameSlot::Absent)));
    }

    #[test]
    fn two_node_publish_attach_incremental_and_remote_clone() {
        let s3 = InMemoryS3::new(10_000);
        let a = node(256, Arc::clone(&s3));
        a.create_volume("vol", 8 * 4096, VolumeRole::Data).unwrap();
        let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
        sess.pwrite(&page(1), 0, IoFlags::default()).unwrap();
        sess.flush().unwrap();
        a.snapshot("vol", "snap1").unwrap();
        a.publish("snap1", "remote1").unwrap();
        assert!(!s3.list_prefix("roots/nodes/").unwrap().is_empty());
        let puts_after_first = s3.list_prefix("segments/").unwrap().len();

        let b = node(256, Arc::clone(&s3));
        b.attach("remote1", "volb", VolumeRole::Data, false)
            .unwrap();
        assert_eq!(&b.volume_bytes("volb").unwrap()[0..4096], &page(1));
        let sessb = S3PoolSession::open(Arc::clone(&b), "volb", false).unwrap();
        sessb.pwrite(&page(2), 4096, IoFlags::default()).unwrap();
        sessb.flush().unwrap();
        b.snapshot("volb", "snap2").unwrap();
        b.publish("snap2", "remote2").unwrap();
        let puts_after_second = s3.list_prefix("segments/").unwrap().len();
        assert!(puts_after_second > puts_after_first);
        assert!(puts_after_second - puts_after_first <= 2);

        a.remote_clone("remote2", "remote2b").unwrap();
        a.attach("remote2b", "vola2", VolumeRole::Data, false)
            .unwrap();
        let bytes = a.volume_bytes("vola2").unwrap();
        assert_eq!(&bytes[0..4096], &page(1));
        assert_eq!(&bytes[4096..8192], &page(2));

        s3.delete_objects(&["refs/snapshots/remote1".into()])
            .unwrap();
        let c = node(256, Arc::clone(&s3));
        c.attach("remote2", "volc", VolumeRole::Data, false)
            .unwrap();
        assert_eq!(&c.volume_bytes("volc").unwrap()[0..4096], &page(1));
        assert_eq!(&c.volume_bytes("volc").unwrap()[4096..8192], &page(2));
    }

    #[test]
    fn concurrent_cold_reads_singleflight_and_full_pool_bypass() {
        let s3 = InMemoryS3::new(11_000);
        let a = node(64, Arc::clone(&s3));
        a.create_volume("vol", 16 * 4096, VolumeRole::Data).unwrap();
        let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
        for i in 0..16u64 {
            sess.pwrite(&page((i + 1) as u8), i * 4096, IoFlags::default())
                .unwrap();
        }
        sess.flush().unwrap();
        a.snapshot("vol", "s").unwrap();
        a.publish("s", "r").unwrap();

        let b = node(64, Arc::clone(&s3));
        b.attach("r", "vb", VolumeRole::Data, false).unwrap();
        let engine = Arc::clone(&b);
        let mut joins = Vec::new();
        for _ in 0..20 {
            let engine = Arc::clone(&engine);
            joins.push(std::thread::spawn(move || {
                let sess = S3PoolSession::open(engine, "vb", true).unwrap();
                let mut buf = [0u8; 4096];
                sess.pread(&mut buf, 0, IoFlags::default()).unwrap();
                assert_eq!(buf, page(1));
            }));
        }
        for j in joins {
            j.join().unwrap();
        }
        assert!(b.range_get_count() <= 2);

        let tiny = node(3, Arc::clone(&s3));
        tiny.attach("r", "full", VolumeRole::Data, false).unwrap();
        // Fill the tiny pool with a local volume so cache installs fail.
        tiny.create_volume("hog", 3 * 4096, VolumeRole::Data).ok();
        if let Ok(hog) = S3PoolSession::open(Arc::clone(&tiny), "hog", false) {
            for i in 0..3u64 {
                let _ = hog.pwrite(&page(9), i * 4096, IoFlags::default());
            }
            let _ = hog.flush();
        }
        let sess = S3PoolSession::open(Arc::clone(&tiny), "full", true).unwrap();
        let mut buf = [0u8; 4096];
        sess.pread(&mut buf, 0, IoFlags::default()).unwrap();
        assert_eq!(buf, page(1));
    }

    #[test]
    fn memory_role_prefetches_and_data_role_does_not() {
        let s3 = InMemoryS3::new(12_000);
        let a = node(128, Arc::clone(&s3));
        a.create_volume("vol", 8 * 4096, VolumeRole::Memory)
            .unwrap();
        let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
        sess.pwrite(&page(3), 0, IoFlags::default()).unwrap();
        sess.flush().unwrap();
        a.snapshot("vol", "ms").unwrap();
        a.publish("ms", "mr").unwrap();

        let mem = node(128, Arc::clone(&s3));
        mem.attach("mr", "mv", VolumeRole::Memory, false).unwrap();
        mem.wait_prefetches();
        let after_mem = mem.range_get_count();
        assert!(after_mem >= 1);

        let data = node(128, Arc::clone(&s3));
        data.attach("mr", "dv", VolumeRole::Data, false).unwrap();
        assert_eq!(data.range_get_count(), 0);
    }

    #[test]
    fn publish_restart_before_checkpoint_preserves_uuid_frame_ends_and_bitmap() {
        let s3 = InMemoryS3::new(13_000);
        let io_a = Arc::new(FaultInjectPoolIo::new(test_size(128)));
        let a = Engine::open(io_a.clone()).unwrap();
        a.set_store(s3.clone());
        a.create_volume("vol", 8 * 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
            for i in 0..4u64 {
                sess.pwrite(&page((i + 10) as u8), i * 4096, IoFlags::default())
                    .unwrap();
            }
            sess.flush().unwrap();
        }
        a.snapshot("vol", "s1").unwrap();
        a.publish("s1", "r1").unwrap();
        // Crash/reopen WITHOUT checkpoint so MarkSegUploaded is replayed from WAL.
        drop(a);
        io_a.recover_after_crash();

        let a = Engine::open(io_a.clone()).unwrap();
        a.set_store(s3.clone());

        // Allocate fresh blocks in another volume to ensure no unclaimed block aliasing.
        a.create_volume("other", 8 * 4096, VolumeRole::Data)
            .unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "other", false).unwrap();
            for i in 0..8u64 {
                sess.pwrite(&page(0xee), i * 4096, IoFlags::default())
                    .unwrap();
            }
            sess.flush().unwrap();
        }

        let vol_bytes = a.volume_bytes("vol").unwrap();
        for i in 0..4usize {
            assert_eq!(&vol_bytes[i * 4096..(i + 1) * 4096], &page((i + 10) as u8));
        }
        let snap_bytes = a.snap_bytes("s1").unwrap();
        assert_eq!(&snap_bytes[0..4 * 4096], &vol_bytes[0..4 * 4096]);

        // Incremental publish after WAL replay must reuse the valid uploaded seg_uuid + frame_ends.
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
            sess.pwrite(&page(0x55), 4 * 4096, IoFlags::default())
                .unwrap();
            sess.flush().unwrap();
        }
        a.snapshot("vol", "s2").unwrap();
        a.publish("s2", "r2").unwrap();

        let b = node(128, Arc::clone(&s3));
        b.attach("r2", "vb", VolumeRole::Data, false).unwrap();
        let b_bytes = b.volume_bytes("vb").unwrap();
        for i in 0..4usize {
            assert_eq!(&b_bytes[i * 4096..(i + 1) * 4096], &page((i + 10) as u8));
        }
        assert_eq!(&b_bytes[4 * 4096..5 * 4096], &page(0x55));
    }

    #[test]
    fn checkpoint_reopen_shared_remote_segment_delete_keeps_sibling_and_frees_cache() {
        let s3 = InMemoryS3::new(14_000);
        let a = node(128, Arc::clone(&s3));
        a.create_volume("src", 16 * 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "src", false).unwrap();
            for i in 0..16u64 {
                sess.pwrite(&page((i + 1) as u8), i * 4096, IoFlags::default())
                    .unwrap();
            }
            sess.flush().unwrap();
        }
        a.snapshot("src", "s1").unwrap();
        a.publish("s1", "r1").unwrap();

        let io_b = Arc::new(FaultInjectPoolIo::new(test_size(128)));
        let b = Engine::open(io_b.clone()).unwrap();
        b.set_store(s3.clone());
        b.attach("r1", "v1", VolumeRole::Data, false).unwrap();
        b.attach("r1", "v2", VolumeRole::Data, false).unwrap();
        assert_eq!(&b.volume_bytes("v1").unwrap()[0..4096], &page(1));
        b.checkpoint().unwrap();
        drop(b);
        io_b.recover_after_crash();

        let b = Engine::open(io_b.clone()).unwrap();
        b.set_store(s3.clone());
        // Deleting v1 must NOT drop the shared remote segment still pinned by v2.
        b.delete("volume", "v1").unwrap();
        let v2_bytes = b.volume_bytes("v2").unwrap();
        assert_eq!(&v2_bytes[0..4096], &page(1));
        assert_eq!(&v2_bytes[15 * 4096..16 * 4096], &page(16));
        let (_, _, used_before, _) = b.pool().status();
        assert!(used_before >= 16);

        // Deleting the last volume referencing the remote segment must release its cached blocks.
        b.delete("volume", "v2").unwrap();
        let (_, _, used_after, _) = b.pool().status();
        assert_eq!(used_after, 0);
    }

    #[test]
    fn partial_prefetch_install_failure_does_not_hang_subsequent_reads() {
        let s3 = InMemoryS3::new(15_000);
        let a = node(128, Arc::clone(&s3));
        a.create_volume("src", 32 * 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "src", false).unwrap();
            for i in 0..32u64 {
                sess.pwrite(&page((i + 1) as u8), i * 4096, IoFlags::default())
                    .unwrap();
            }
            sess.flush().unwrap();
        }
        a.snapshot("src", "s1").unwrap();
        a.publish("s1", "r1").unwrap();

        // Tiny pool with 20 blocks: fits 1 full 16-page frame, cannot fit frame 1 simultaneously.
        let b = node(20, Arc::clone(&s3));
        b.attach("r1", "vb", VolumeRole::Data, false).unwrap();
        let sess = S3PoolSession::open(Arc::clone(&b), "vb", true).unwrap();
        let mut buf = [0u8; 4096];
        // Reading page 0 prefetches frames 0..2: frame 0 installs, frame 1 fails install.
        sess.pread(&mut buf, 0, IoFlags::default()).unwrap();
        assert_eq!(buf, page(1));
        // Reading page 16 (frame 1) must succeed immediately instead of hanging in Fetching.
        sess.pread(&mut buf, 16 * 4096, IoFlags::default()).unwrap();
        assert_eq!(buf, page(17));
    }

    #[test]
    fn old_remote_operations_cannot_publish_or_commit_after_lease_rebuild() {
        use crate::backend::s3pool::lease::{LeaseManager, FENCE_AFTER_SECS};
        use crate::backend::s3pool::s3client::{S3ListEntry, S3Object, S3PutResult};

        // Rotate after the pin, either on manifest fetch, during ref PUT
        // admission, or just after S3 has accepted the ref.
        struct Rotate {
            store: Arc<InMemoryS3>,
            lease: Arc<LeaseManager>,
            after_put: bool,
        }
        impl Rotate {
            fn rebuild(&self) {
                self.lease.advance_mono_for_test(FENCE_AFTER_SECS);
                self.lease.maybe_renew(&[]).unwrap();
            }
        }
        impl S3Store for Rotate {
            fn put_checked(
                &self,
                k: &str,
                b: &[u8],
                check: &dyn Fn() -> Result<()>,
            ) -> Result<S3PutResult> {
                if !self.after_put {
                    self.rebuild();
                }
                let result = self.store.put_checked(k, b, check)?;
                if self.after_put {
                    self.rebuild();
                }
                Ok(result)
            }
            fn get(&self, k: &str) -> Result<S3Object> {
                let obj = self.store.get(k)?;
                if k.starts_with("manifests/") {
                    self.rebuild();
                }
                Ok(obj)
            }
            fn put(&self, k: &str, b: &[u8]) -> Result<S3PutResult> {
                self.store.put(k, b)
            }
            fn put_if_none_match(&self, k: &str, b: &[u8]) -> Result<S3PutResult> {
                self.store.put_if_none_match(k, b)
            }
            fn put_if_match(&self, k: &str, b: &[u8], e: &str) -> Result<S3PutResult> {
                self.store.put_if_match(k, b, e)
            }
            fn get_range(&self, k: &str, s: u64, e: u64) -> Result<S3Object> {
                self.store.get_range(k, s, e)
            }
            fn delete_if_match(&self, k: &str, e: &str) -> Result<S3PutResult> {
                self.store.delete_if_match(k, e)
            }
            fn delete_objects(&self, keys: &[String]) -> Result<()> {
                self.store.delete_objects(keys)
            }
            fn list_prefix(&self, p: &str) -> Result<Vec<S3ListEntry>> {
                self.store.list_prefix(p)
            }
            fn server_date(&self) -> Result<u64> {
                self.store.server_date()
            }
        }
        let s3 = InMemoryS3::new(16_000);
        let install = |engine: &Engine, name: &str| {
            let lease =
                Arc::new(LeaseManager::start(s3.clone(), name.into(), None, None, &[]).unwrap());
            engine.set_lease(lease.clone());
            engine.set_store(Arc::new(Rotate {
                store: s3.clone(),
                lease: lease.clone(),
                after_put: false,
            }));
            lease
        };
        let source = node(128, s3.clone());
        let lease = install(&source, "source");
        source.create_volume("v", 4096, VolumeRole::Data).unwrap();
        {
            let session = S3PoolSession::open(source.clone(), "v", false).unwrap();
            session.pwrite(&page(7), 0, IoFlags::default()).unwrap();
            session.flush().unwrap();
        }
        source.snapshot("v", "s").unwrap();
        assert_eq!(source.publish("s", "r").unwrap_err().errno, libc::ESTALE);
        assert!(!s3.contains("refs/snapshots/r"));
        source.set_store(Arc::new(Rotate {
            store: s3.clone(),
            lease,
            after_put: true,
        }));
        assert_eq!(source.publish("s", "r").unwrap_err().errno, libc::ESTALE);
        assert!(s3.contains("refs/snapshots/r"));
        assert!(source.origin_bindings().iter().all(|o| !o.remote));
        source.set_store(s3.clone());
        source.publish("s", "r").unwrap();
        assert!(source.origin_bindings().iter().any(|o| o.remote));

        let dest = node(128, s3.clone());
        install(&dest, "dest");
        assert_eq!(
            dest.remote_clone("r", "dst").unwrap_err().errno,
            libc::ESTALE
        );
        assert!(!s3.contains("refs/snapshots/dst"));
        assert_eq!(
            dest.attach("r", "v", VolumeRole::Data, false)
                .unwrap_err()
                .errno,
            libc::ESTALE
        );
        assert!(dest.origin_bindings().is_empty());
        dest.set_store(s3);
        dest.remote_clone("r", "dst").unwrap();
        dest.attach("dst", "v", VolumeRole::Data, false).unwrap();
        assert_eq!(dest.volume_bytes("v").unwrap(), page(7));
    }

    #[test]
    fn engine_with_lease_uses_one_session_and_reports_fenced_status() {
        let s3 = InMemoryS3::new(16_000);
        let a = node(128, Arc::clone(&s3));
        let lease_a = Arc::new(
            crate::backend::s3pool::lease::LeaseManager::start(
                s3.clone(),
                "node-a".into(),
                None,
                None,
                &[],
            )
            .unwrap(),
        );
        a.set_lease(Arc::clone(&lease_a));
        a.create_volume("vol", 4 * 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
            sess.pwrite(&page(7), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        a.snapshot("vol", "s1").unwrap();
        a.publish("s1", "r1").unwrap();

        let published_root = lease_a.current_root_key();
        assert!(s3.contains(&published_root));

        a.attach("r1", "volb", VolumeRole::Data, false).unwrap();
        let prefix = format!("roots/nodes/node-a-{}-", uuid_hex(&lease_a.session_uuid()));
        let roots = s3.list_prefix("roots/nodes/").unwrap();
        assert!(roots.iter().all(|root| root.key.starts_with(&prefix)));
        assert_ne!(published_root, lease_a.current_root_key());
        assert!(s3.contains(&published_root));
        assert!(s3.contains(&lease_a.current_root_key()));
        assert!(a.status_line().contains("s3_session_state=leased"));

        a.set_fenced(true);
        let st = a.status_line();
        assert!(st.contains("s3_session_state=fenced"), "{st}");
        assert!(st.contains("fenced_volumes=vol,volb"), "{st}");
    }

    #[test]
    fn remote_ops_reject_path_traversal_snap_id_and_sparse_memory_prefetch() {
        let s3 = InMemoryS3::new(17_000);
        let a = node(256, Arc::clone(&s3));
        a.create_volume("big", 512 * 4096, VolumeRole::Memory)
            .unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "big", false).unwrap();
            sess.pwrite(&page(33), 500 * 4096, IoFlags::default())
                .unwrap();
            sess.flush().unwrap();
        }
        a.snapshot("big", "ms").unwrap();
        assert_eq!(
            a.publish("ms", "../escape").unwrap_err().errno,
            libc::EINVAL
        );
        assert_eq!(
            a.attach("../escape", "v", VolumeRole::Data, false)
                .unwrap_err()
                .errno,
            libc::EINVAL
        );
        assert_eq!(
            a.remote_clone("../escape", "dst").unwrap_err().errno,
            libc::EINVAL
        );

        a.publish("ms", "mr").unwrap();
        let b = node(256, Arc::clone(&s3));
        b.attach("mr", "mv", VolumeRole::Memory, false).unwrap();
        b.wait_prefetches();
        // Only the 1 non-zero frame was fetched despite 512-page sparse virtual size.
        assert_eq!(b.range_get_count(), 1);
        let sess = S3PoolSession::open(Arc::clone(&b), "mv", true).unwrap();
        let mut out = [0u8; 4096];
        sess.pread(&mut out, 500 * 4096, IoFlags::default())
            .unwrap();
        assert_eq!(out, page(33));
        assert_eq!(b.range_get_count(), 1);
    }

    #[test]
    fn publish_blocks_concurrent_delete_snapshot_with_ebusy() {
        let s3 = InMemoryS3::new(18_000);
        let a = node(128, Arc::clone(&s3));
        a.create_volume("vol", 4 * 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
            sess.pwrite(&page(9), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        a.snapshot("vol", "s1").unwrap();
        let segs = {
            let meta = a.meta.read().unwrap();
            referenced_segs(&meta.snaps.get("s1").unwrap().table)
        };
        let guard = a.acquire_publish_pins("s1", &segs);
        // Deleting snapshot while publish pin is held must return EBUSY (preventing UAF / panic).
        assert_eq!(a.delete("snapshot", "s1").unwrap_err().errno, libc::EBUSY);
        drop(guard);
        // Once publish completes, snapshot deletion succeeds cleanly.
        a.delete("snapshot", "s1").unwrap();
    }

    #[test]
    fn publish_rejects_segment_conflict_and_retries_with_fresh_uuid() {
        let s3 = InMemoryS3::new(18_500);
        let io = Arc::new(FaultInjectPoolIo::new(test_size(128)));
        let a = Engine::open(io.clone()).unwrap();
        a.set_store(s3.clone());
        a.create_volume("v", 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "v", false).unwrap();
            sess.pwrite(&page(42), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        a.snapshot("v", "s").unwrap();
        let local_id = a.meta.read().unwrap().segs.pinned_records()[0].local_seg_id;

        // Force a failure after the segment and manifest PUTs but before the ref.
        let root = {
            let pin = a.pin.lock().unwrap();
            crate::backend::s3pool::lease::root_key(&pin.node_id, &pin.session, pin.lease_seq + 1)
        };
        s3.put(&root, b"occupied").unwrap();
        assert_eq!(a.publish("s", "r").unwrap_err().errno, libc::EAGAIN);
        s3.delete_objects(&[root]).unwrap();
        assert!(!s3.contains("refs/snapshots/r"));
        assert!(a.uploading_segs.lock().unwrap().is_empty());
        let orphan = s3.list_prefix("segments/").unwrap()[0].key.clone();
        let old_uuid = uuid::Uuid::parse_str(orphan.strip_prefix("segments/").unwrap()).unwrap();

        // A conflicting conditional PUT (409/412) proves neither identity nor
        // freshness, even if the stored bytes happen to be identical.
        let err = a
            .upload_segment(local_id, old_uuid.as_bytes(), s3.as_ref(), &a.codec())
            .unwrap_err();
        assert_eq!(err.errno, libc::EAGAIN);
        assert!(
            !a.meta
                .read()
                .unwrap()
                .segs
                .get(local_id)
                .unwrap()
                .s3_uploaded
        );

        s3.advance(6 * 3600 + 1);
        a.publish("s", "r").unwrap();
        let man = published_manifest(&s3, "r");
        let published = &man.segments[0];
        assert_ne!(&published.seg_uuid, old_uuid.as_bytes());
        let stats = crate::backend::s3pool::gc::run_gc(s3.as_ref(), false).unwrap();
        assert_eq!(stats.deleted_segments, 1);
        assert!(!s3.contains(&orphan));

        drop(a);
        io.recover_after_crash();
        let reopened = Engine::open(io).unwrap();
        reopened.set_store(s3);
        {
            let meta = reopened.meta.read().unwrap();
            let seg = meta.segs.get(local_id).unwrap();
            assert_eq!(seg.seg_uuid, published.seg_uuid);
            assert_eq!(seg.frame_ends, published.frame_end_offsets);
            assert_eq!(seg.origin_manifest_uuid, Some(man.manifest_uuid));
        }
        assert_eq!(reopened.volume_bytes("v").unwrap(), page(42));
    }

    #[test]
    fn delete_remote_snapshot_removes_ref_and_enables_gc_reclaim() {
        let s3 = InMemoryS3::new(19_000);
        let a = node(128, Arc::clone(&s3));
        a.create_volume("vol", 4 * 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
            sess.pwrite(&page(55), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        a.snapshot("vol", "s1").unwrap();
        a.publish("s1", "rem-del-1").unwrap();
        assert!(s3.contains("refs/snapshots/rem-del-1"));

        // Invalid path traversal rejected.
        assert_eq!(
            a.delete("remote-snapshot", "../escape").unwrap_err().errno,
            libc::EINVAL
        );
        // Deleting existing remote snapshot succeeds; second delete returns ENOENT.
        a.delete("remote-snapshot", "rem-del-1").unwrap();
        assert!(!s3.contains("refs/snapshots/rem-del-1"));
        assert_eq!(
            a.delete("remote-snapshot", "rem-del-1").unwrap_err().errno,
            libc::ENOENT
        );

        // Once protection window + root TTL elapse, GC reclaims the unreferenced manifest and segment.
        s3.advance(6 * 3600 + 1);
        let stats = crate::backend::s3pool::gc::run_gc(s3.as_ref(), false).unwrap();
        assert_eq!(stats.deleted_manifests, 1);
        assert_eq!(stats.deleted_segments, 1);
        assert!(s3.list_prefix("manifests/").unwrap().is_empty());
        assert!(s3.list_prefix("segments/").unwrap().is_empty());
    }

    #[test]
    fn published_local_volume_stays_pinned_after_remote_ref_deleted_until_local_deleted() {
        use crate::backend::s3pool::lease::LeaseManager;

        // P0 #1 regression: deleting the remote snapshot ref while the local volume/snapshot
        // still exists on an active leased node must NOT let GC reclaim the remote segment.
        let s3 = InMemoryS3::new(20_000);
        let io = Arc::new(FaultInjectPoolIo::new(
            DATA_REGION_OFF + 128 * crate::backend::s3pool::pool::BLOCK_SIZE,
        ));
        let a = Engine::open(io.clone()).unwrap();
        a.set_store(s3.clone());
        let lease = Arc::new(
            LeaseManager::start(
                s3.clone(),
                "node-pub".into(),
                None,
                None,
                &a.origin_bindings(),
            )
            .unwrap(),
        );
        a.set_lease(Arc::clone(&lease));
        // Persist only the generation before publish, as if the process crashed
        // after the WAL commit but before the next session-token update.
        let old_token = lease.etag().unwrap();
        a.pool()
            .store_s3_session(lease.session_uuid(), old_token.as_bytes())
            .unwrap();

        a.create_volume("vol", 4 * 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
            sess.pwrite(&page(77), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        a.snapshot("vol", "s1").unwrap();
        a.publish("s1", "rem-pin-1").unwrap();
        a.delete("remote-snapshot", "rem-pin-1").unwrap();
        assert_ne!(old_token, lease.etag().unwrap());

        drop(a);
        drop(lease);
        io.recover_after_crash();
        let reopened = Engine::open(io).unwrap();
        reopened.set_store(s3.clone());
        let sb = reopened.pool().superblock();
        assert_eq!(sb.s3_root_etag, old_token.as_bytes());
        let lease = Arc::new(
            LeaseManager::start(
                s3.clone(),
                "node-pub".into(),
                Some(sb.s3_session_uuid),
                Some(String::from_utf8(sb.s3_root_etag).unwrap()),
                &reopened.origin_bindings(),
            )
            .unwrap(),
        );
        assert!(!lease.is_fenced());
        reopened.set_fenced(lease.is_fenced());
        reopened.set_lease(Arc::clone(&lease));

        // Advance well past both 1h recent TTL and 6h GC protection window while renewing lease.
        for _ in 0..48 {
            s3.advance(600);
            lease.advance_mono_for_test(600);
            lease.maybe_renew(&reopened.origin_bindings()).unwrap();
            let stats = crate::backend::s3pool::gc::run_gc(s3.as_ref(), false).unwrap();
            assert!(!stats.aborted);
            assert_eq!(stats.deleted_manifests, 0);
            assert_eq!(stats.deleted_segments, 0);
        }

        assert_eq!(reopened.range_get_count(), 0);
        {
            let sess = S3PoolSession::open(Arc::clone(&reopened), "vol", true).unwrap();
            let mut buf = [0u8; 4096];
            sess.pread(&mut buf, 0, IoFlags::default()).unwrap();
            assert_eq!(buf, page(77));
        }
        assert!(reopened.range_get_count() > 0);
        assert_eq!(&reopened.snap_bytes("s1").unwrap()[0..4096], &page(77));

        // Keep renewing without any origins until even the last generation
        // carrying the deleted pin has exceeded the two-hour root TTL.
        reopened.delete("volume", "vol").unwrap();
        reopened.delete("snapshot", "s1").unwrap();
        assert!(reopened.origin_bindings().is_empty());
        let last_pinned_root = lease.current_root_key();
        for _ in 0..13 {
            s3.advance(600);
            lease.advance_mono_for_test(600);
            lease.maybe_renew(&reopened.origin_bindings()).unwrap();
        }
        assert_ne!(last_pinned_root, lease.current_root_key());
        let stats = crate::backend::s3pool::gc::run_gc(s3.as_ref(), false).unwrap();
        assert!(!s3.contains(&last_pinned_root));
        assert!(s3.contains(&lease.current_root_key()));
        assert_eq!(stats.deleted_manifests, 1);
        assert_eq!(stats.deleted_segments, 1);
    }

    #[test]
    fn concurrent_publish_and_foreground_write_evicts_cached_frames() {
        // P0 #4 regression: concurrent publish of snapshots sharing an unuploaded segment.
        let s3 = InMemoryS3::new(25_000);
        let a = node(128, Arc::clone(&s3));
        a.create_volume("v", 16 * 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "v", false).unwrap();
            for p in 0..16u64 {
                sess.pwrite(&page((p + 10) as u8), p * 4096, IoFlags::default())
                    .unwrap();
            }
            sess.flush().unwrap();
        }
        a.snapshot("v", "s1").unwrap();
        a.snapshot("v", "s2").unwrap();
        let a1 = Arc::clone(&a);
        let a2 = Arc::clone(&a);
        // Pause the owner after the segment PUT but before MarkSegUploaded.
        // A late publisher must join the same flight in this exact window.
        let pin = a.pin.lock().unwrap();
        let deadline = Instant::now() + Duration::from_secs(10);
        let t1 = std::thread::spawn(move || a1.publish("s1", "r1"));
        while s3.list_prefix("manifests/").unwrap().is_empty() {
            assert!(
                Instant::now() < deadline,
                "owner did not reach manifest PUT"
            );
            std::thread::yield_now();
        }
        assert_eq!(a.delete("snapshot", "s1").unwrap_err().errno, libc::EBUSY);
        let flight = a
            .uploading_segs
            .lock()
            .unwrap()
            .values()
            .next()
            .unwrap()
            .clone();
        let owners = Arc::strong_count(&flight);
        let t2 = std::thread::spawn(move || a2.publish("s2", "r2"));
        while Arc::strong_count(&flight) == owners {
            assert!(Instant::now() < deadline, "second publisher did not join");
            std::thread::yield_now();
        }
        drop(pin);
        t1.join().unwrap().unwrap();
        t2.join().unwrap().unwrap();
        assert_eq!(s3.list_prefix("segments/").unwrap().len(), 1);
        let first = published_manifest(&s3, "r1");
        let second = published_manifest(&s3, "r2");
        assert_eq!(first.segments, second.segments);
        let seg = &a.meta.read().unwrap().segs.remote_records()[0];
        assert_eq!(seg.seg_uuid, first.segments[0].seg_uuid);
        assert_eq!(seg.frame_ends, first.segments[0].frame_end_offsets);
        assert_eq!(seg.origin_manifest_uuid, Some(first.manifest_uuid));

        // P1 #9 regression: a tiny pool filled with CACHED_EVICTABLE frames must evict
        // cache on foreground writes instead of returning ENOSPC.
        let small = node(20, Arc::clone(&s3));
        small
            .attach("r1", "cached", VolumeRole::Data, false)
            .unwrap();
        // Cold-read all 16 pages to fill cache frames (16 of 20 blocks used).
        let bytes = small.volume_bytes("cached").unwrap();
        assert_eq!(&bytes[0..4096], &page(10));
        small
            .create_volume("local", 12 * 4096, VolumeRole::Data)
            .unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&small), "local", false).unwrap();
            for p in 0..12u64 {
                sess.pwrite(&page(99), p * 4096, IoFlags::default())
                    .unwrap();
            }
            sess.flush().unwrap();
        }
        assert_eq!(&small.volume_bytes("local").unwrap()[0..4096], &page(99));
    }

    #[test]
    fn failed_fetch_releases_uncommitted_cached_blocks() {
        // P1 #8 regression: corrupting frame 1 of a multi-frame segment must not leak
        // blocks allocated for frame 0 when fetch_frames_inner returns an error.
        let s3 = InMemoryS3::new(28_000);
        let a = node(128, Arc::clone(&s3));
        a.create_volume("v", 32 * 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "v", false).unwrap();
            for p in 0..32u64 {
                sess.pwrite(&page((p + 1) as u8), p * 4096, IoFlags::default())
                    .unwrap();
            }
            sess.flush().unwrap();
        }
        a.snapshot("v", "s").unwrap();
        a.publish("s", "r-corrupt").unwrap();

        // Corrupt the last byte of frame 1's CRC32C (immediately before the 8-byte
        // frame_ends directory + 32-byte footer) so frame 0 succeeds and frame 1 fails.
        let seg_key = s3.list_prefix("segments/").unwrap()[0].key.clone();
        let mut obj = s3.get(&seg_key).unwrap().body;
        let len = obj.len();
        obj[len - 41] ^= 0xff;
        s3.put(&seg_key, &obj).unwrap();

        let b = node(64, Arc::clone(&s3));
        b.attach("r-corrupt", "vb", VolumeRole::Data, false)
            .unwrap();
        let free_before = b.pool().free_blocks();
        assert!(b.volume_bytes("vb").is_err());
        let deadline = Instant::now() + Duration::from_secs(2);
        loop {
            let fetching = {
                let meta = b.meta.read().unwrap();
                meta.segs
                    .get(1)
                    .unwrap()
                    .frames
                    .iter()
                    .any(|slot| matches!(slot, FrameSlot::Fetching { .. }))
            };
            if !fetching || Instant::now() >= deadline {
                break;
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        let free_after = b.pool().free_blocks();
        let resident_pages = {
            let meta = b.meta.read().unwrap();
            meta.segs
                .get(1)
                .unwrap()
                .frames
                .iter()
                .filter(|slot| slot.is_resident())
                .count() as u64
                * u64::from(PAGES_PER_FRAME)
        };
        assert_eq!(
            free_before.saturating_sub(free_after),
            resident_pages,
            "failed cold fetch leaked uncommitted blocks"
        );
        assert!(b.meta.read().unwrap().segs.get(1).unwrap().frames[1..]
            .iter()
            .all(|slot| matches!(slot, FrameSlot::Absent)));
    }

    #[test]
    fn readonly_remote_attach_rejects_writes() {
        let s3 = InMemoryS3::new(29_000);
        let a = node(128, Arc::clone(&s3));
        a.create_volume("v", 4096, VolumeRole::Data).unwrap();
        {
            let sess = S3PoolSession::open(Arc::clone(&a), "v", false).unwrap();
            sess.pwrite(&page(3), 0, IoFlags::default()).unwrap();
            sess.flush().unwrap();
        }
        a.snapshot("v", "s").unwrap();
        a.publish("s", "r-ro").unwrap();
        let b = node(64, Arc::clone(&s3));
        b.attach("r-ro", "vb", VolumeRole::Data, true).unwrap();
        let sess = S3PoolSession::open(Arc::clone(&b), "vb", false).unwrap();
        assert_eq!(
            sess.pwrite(&page(4), 0, IoFlags::default())
                .unwrap_err()
                .errno,
            libc::EROFS
        );
        let mut out = [0u8; 4096];
        sess.pread(&mut out, 0, IoFlags::default()).unwrap();
        assert_eq!(out, page(3));
    }
}
