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

//! Pure S3 mark-and-sweep GC and optional segment compaction.

use std::cell::Cell;
use std::collections::{HashMap, HashSet};
use std::sync::Arc;

use crate::backend::s3pool::lease::{root_key, BootInstant, Generation};
use crate::backend::s3pool::manifest::{
    decode_manifest, encode_manifest, frame_range, Manifest, SegEntry, SnapshotRef,
};
use crate::backend::s3pool::s3client::{S3Store, CHECKED_TIMEOUT_SECS, GC_LOCK_KEY};
use crate::backend::s3pool::segment::{decode_frame, decode_segment, encode_segment};
use crate::core::{Error, Result};

const PROTECT_SECS: u64 = 6 * 3600;
const ROOT_TTL_SECS: u64 = 2 * 3600;
pub(super) const MARK_TIMEOUT_SECS: u64 = 30 * 60;
// Leave one full HTTP attempt plus slack for clock granularity, scheduling
// and remote processing before another node can reclaim the lock.
pub(super) const DISPATCH_LIMIT_SECS: u64 = MARK_TIMEOUT_SECS - CHECKED_TIMEOUT_SECS - 30;

struct GcLock<'a> {
    store: &'a dyn S3Store,
    now: u64,
    started: BootInstant,
    etag: String,
    uncertain: Cell<bool>,
}

impl GcLock<'_> {
    fn expired(&self) -> bool {
        self.started.elapsed().as_secs() >= DISPATCH_LIMIT_SECS
    }

    fn check(&self) -> Result<()> {
        if self.expired() {
            return Err(Error::new(libc::ETIMEDOUT, "gc dispatch deadline reached"));
        }
        // A failed GET must not look like a benign ref/root CAS conflict.
        let lock = self
            .store
            .get_gc_lock()
            .map_err(|err| Error::eio(format!("cannot verify gc leader lock: {err}")))?;
        if lock.etag != self.etag {
            return Err(Error::new(libc::ESTALE, "gc leader lock changed"));
        }
        // Check BOOTTIME again: even the verification GET can stall or retry.
        if lock.server_date_unix < self.now
            || lock.server_date_unix - self.now >= DISPATCH_LIMIT_SECS
            || self.expired()
        {
            return Err(Error::new(libc::ETIMEDOUT, "gc dispatch deadline reached"));
        }
        Ok(())
    }

    fn mutate<T>(&self, op: impl FnOnce(&dyn Fn() -> Result<()>) -> Result<T>) -> Result<T> {
        let result = op(&|| {
            self.check()?;
            self.uncertain.set(true);
            Ok(())
        });
        // A transport timeout does not cancel a request at S3. Do not
        // release the lock early if an admitted write might still land.
        if result.is_ok()
            || matches!(&result, Err(e) if matches!(e.errno, libc::ENOENT | libc::EAGAIN))
        {
            self.uncertain.set(false);
        }
        result
    }
}

#[derive(Clone, Debug, Default)]
pub struct GcStats {
    pub deleted_manifests: u64,
    pub deleted_segments: u64,
    pub aborted: bool,
}

pub fn run_gc(store: &dyn S3Store, compact: bool) -> Result<GcStats> {
    crate::backend::s3pool::qos::with_maint_context(|| {
        if compact && !store.supports_put_if_match() {
            return Err(Error::enotsup(
                "gc --compact requires S3 PUT If-Match CAS, which is not supported by this endpoint",
            ));
        }
        with_leader(store, |lock| mark_and_sweep(lock, compact))
    })
}

// Rejoining nodes without a continuous lease must exclude a sweep that
// already marked their old objects dead, until the new root is visible.
pub(super) fn with_gc_lock<T>(
    store: &dyn S3Store,
    work: impl FnOnce(u64, BootInstant, &dyn Fn() -> Result<()>) -> Result<T>,
) -> Result<T> {
    with_leader(store, |lock| work(lock.now, lock.started, &|| lock.check()))
}

fn with_leader<T>(store: &dyn S3Store, work: impl FnOnce(&GcLock<'_>) -> Result<T>) -> Result<T> {
    let started = BootInstant::now();
    let now = store.server_date()?;
    let lock_body = format!("gc-{now}-{}", uuid::Uuid::new_v4());
    let my_etag = match store.put_if_none_match(GC_LOCK_KEY, lock_body.as_bytes()) {
        Ok(res) => res.etag,
        Err(err) if err.errno == libc::EAGAIN => {
            // Stale lock older than 30 minutes can be replaced.
            let obj = store.get_gc_lock()?;
            validate_lock_etag(&obj.etag)?;
            let lock_ts = parse_lock_timestamp(&obj.body)
                .or_else(|| {
                    store
                        .list_prefix(GC_LOCK_KEY)
                        .ok()
                        .and_then(|v| v.into_iter().find(|e| e.key == GC_LOCK_KEY))
                        .map(|e| e.last_modified_unix)
                })
                .unwrap_or(now);
            if now.saturating_sub(lock_ts) < MARK_TIMEOUT_SECS {
                return Err(Error::ebusy("gc leader lock is held"));
            }
            store.delete_if_match(GC_LOCK_KEY, &obj.etag)?;
            store
                .put_if_none_match(GC_LOCK_KEY, lock_body.as_bytes())?
                .etag
        }
        Err(err) => return Err(err),
    };
    validate_lock_etag(&my_etag)?;
    let lock = GcLock {
        store,
        now,
        started,
        etag: my_etag,
        uncertain: Cell::new(false),
    };
    let result = lock.check().and_then(|()| work(&lock));
    if !lock.uncertain.get() {
        let _ = store.delete_if_match(GC_LOCK_KEY, &lock.etag);
    }
    result
}

fn validate_lock_etag(etag: &str) -> Result<()> {
    if matches!(etag.trim(), "" | "*") {
        return Err(Error::eio("missing or invalid gc leader lock ETag"));
    }
    Ok(())
}

fn parse_lock_timestamp(body: &[u8]) -> Option<u64> {
    std::str::from_utf8(body)
        .ok()?
        .trim()
        .strip_prefix("gc-")?
        .split('-')
        .next()?
        .parse::<u64>()
        .ok()
}

fn mark_and_sweep(lock: &GcLock<'_>, compact: bool) -> Result<GcStats> {
    let store = lock.store;
    let now = lock.now;
    let segs = store.list_prefix("segments/")?;
    let mans = store.list_prefix("manifests/")?;
    let mut cand_segs = Vec::new();
    let mut cand_mans = Vec::new();
    for item in &segs {
        if item.last_modified_unix + PROTECT_SECS <= now {
            cand_segs.push(item.clone());
        }
    }
    for item in &mans {
        if item.last_modified_unix + PROTECT_SECS <= now {
            cand_mans.push(item.clone());
        }
    }

    let r1 = live_refs(store)?;
    let mut pinned = HashSet::new();
    // Newer generations can certify a contiguous range of *supersets*.
    // Never just take the newest root: a dropped pin still protects data
    // for the full TTL of the last generation that included it.
    let mut roots = store.list_prefix("roots/nodes/")?;
    roots.sort_unstable_by(|a, b| b.key.cmp(&a.key));
    let mut covered: Option<(String, u64)> = None;
    for root in roots {
        if lock.expired() {
            return Ok(GcStats {
                aborted: true,
                ..GcStats::default()
            });
        }
        if root.last_modified_unix.saturating_add(ROOT_TTL_SECS) > now {
            if let Some((prefix, first)) = &covered {
                if let Some(seq) = root
                    .key
                    .strip_prefix(prefix)
                    .and_then(|s| s.strip_suffix(".json"))
                {
                    if seq.len() == 16
                        && seq
                            .bytes()
                            .all(|c| c.is_ascii_digit() || (b'a'..=b'f').contains(&c))
                        && u64::from_str_radix(seq, 16).is_ok_and(|n| n >= *first)
                    {
                        continue;
                    }
                }
            }
            covered = merge_root(store, &root.key, &mut pinned)?;
        } else {
            match lock.mutate(|check| store.delete_if_match_checked(&root.key, &root.etag, check)) {
                Ok(_) => {}
                Err(err) if err.errno == libc::EAGAIN => {
                    merge_root(store, &root.key, &mut pinned)?;
                }
                Err(_) => {
                    return Ok(GcStats {
                        aborted: true,
                        ..GcStats::default()
                    });
                }
            }
        }
    }
    let r2 = live_refs(store)?;
    if lock.expired() {
        return Ok(GcStats {
            aborted: true,
            ..GcStats::default()
        });
    }

    let mut live_mans = r1;
    live_mans.extend(r2);
    live_mans.extend(pinned.iter().cloned());

    let mut live_segs = HashSet::new();
    let mut seg_ref_counts: HashMap<String, usize> = HashMap::new();
    let mut summaries: HashMap<String, Vec<String>> = HashMap::new();
    if let Ok(cache) = store.get("gc/manifest_summary_cache.zst") {
        let decoded = zstd::decode_all(cache.body.as_slice()).unwrap_or(cache.body);
        if let Ok(map) = serde_json::from_slice::<HashMap<String, Vec<String>>>(&decoded) {
            summaries = map;
        }
    }
    for man in &live_mans {
        let segs = if let Some(hit) = summaries.get(man) {
            hit.clone()
        } else {
            match store.get(&format!("manifests/{man}.zst")) {
                Ok(obj) => {
                    let decoded = decode_manifest(&obj.body)?;
                    let ids: Vec<String> = decoded
                        .segments
                        .iter()
                        .map(|s| uuid_hex(&s.seg_uuid))
                        .collect();
                    summaries.insert(man.clone(), ids.clone());
                    ids
                }
                Err(_) => {
                    return Ok(GcStats {
                        aborted: true,
                        ..GcStats::default()
                    });
                }
            }
        };
        for seg_id in &segs {
            *seg_ref_counts.entry(seg_id.clone()).or_insert(0) += 1;
        }
        live_segs.extend(segs);
    }
    // Prune deleted manifests so manifest_summary_cache does not grow unboundedly.
    summaries.retain(|k, _| live_mans.contains(k));
    if let Ok(json) = serde_json::to_vec(&summaries) {
        if let Ok(compressed) = zstd::encode_all(json.as_slice(), 3) {
            lock.mutate(|check| {
                store.put_checked("gc/manifest_summary_cache.zst", &compressed, check)
            })?;
        }
    }

    if lock.expired() {
        return Ok(GcStats {
            aborted: true,
            ..GcStats::default()
        });
    }

    if compact {
        compact_cold_segments(lock, &live_mans, &pinned, &seg_ref_counts)?;
    }

    if lock.expired() {
        return Ok(GcStats {
            aborted: true,
            ..GcStats::default()
        });
    }

    let mut stats = GcStats::default();
    let mut del_mans = Vec::new();
    for item in cand_mans {
        let uuid = item
            .key
            .trim_start_matches("manifests/")
            .trim_end_matches(".zst")
            .to_string();
        if !live_mans.contains(&uuid) {
            del_mans.push(item.key);
        }
    }
    for chunk in del_mans.chunks(1000) {
        if lock.expired() {
            stats.aborted = true;
            return Ok(stats);
        }
        lock.mutate(|check| store.delete_objects_checked(chunk, check))?;
        stats.deleted_manifests += chunk.len() as u64;
    }
    let mut del_segs = Vec::new();
    for item in cand_segs {
        let uuid = item.key.trim_start_matches("segments/").to_string();
        if !live_segs.contains(&uuid) {
            del_segs.push(item.key);
        }
    }
    for chunk in del_segs.chunks(1000) {
        if lock.expired() {
            stats.aborted = true;
            return Ok(stats);
        }
        lock.mutate(|check| store.delete_objects_checked(chunk, check))?;
        stats.deleted_segments += chunk.len() as u64;
    }
    Ok(stats)
}

fn live_refs(store: &dyn S3Store) -> Result<HashSet<String>> {
    let mut out = HashSet::new();
    for item in store.list_prefix("refs/snapshots/")? {
        let obj = match store.get(&item.key) {
            Ok(obj) => obj,
            Err(err) if err.errno == libc::ENOENT => continue,
            Err(err) => return Err(err),
        };
        let parsed: SnapshotRef = serde_json::from_slice(&obj.body)
            .map_err(|e| Error::eio(format!("invalid snapshot ref: {e}")))?;
        out.insert(parsed.manifest_uuid);
    }
    Ok(out)
}

fn merge_root(
    store: &dyn S3Store,
    key: &str,
    pinned: &mut HashSet<String>,
) -> Result<Option<(String, u64)>> {
    // Only GC removes immutable roots. A missing listed root (e.g. during
    // a mixed-version rollout) invalidates the mark, never assume no pins.
    let obj = store.get(key)?;
    let generation: Generation = serde_json::from_slice(&obj.body)
        .map_err(|e| Error::eio(format!("invalid session root: {e}")))?;
    let root = generation.root;
    pinned.extend(root.active_manifests);
    for recent in root.recent_manifests {
        pinned.insert(recent.manifest_uuid);
    }
    let Some(first) = generation.covers_from else {
        return Ok(None);
    };
    let session = uuid::Uuid::parse_str(&root.session_uuid)
        .map_err(|_| Error::eio("invalid root session UUID"))?;
    if first == 0
        || first > root.lease_seq
        || root_key(&root.node_id, session.as_bytes(), root.lease_seq) != key
    {
        return Err(Error::eio("invalid session root coverage"));
    }
    let prefix = format!("roots/nodes/{}-{}-", root.node_id, session);
    Ok(Some((prefix, first)))
}

fn compact_cold_segments(
    lock: &GcLock<'_>,
    live_mans: &HashSet<String>,
    active: &HashSet<String>,
    seg_ref_counts: &HashMap<String, usize>,
) -> Result<()> {
    let store = lock.store;
    let refs = store.list_prefix("refs/snapshots/")?;
    for man_id in live_mans {
        if active.contains(man_id) {
            continue;
        }
        let obj = store.get(&format!("manifests/{man_id}.zst"))?;
        let man = decode_manifest(&obj.body)?;
        let Some(compacted) = rewrite_manifest(lock, &man, seg_ref_counts)? else {
            continue;
        };
        let new_id = uuid_hex(&compacted.manifest_uuid);
        let encoded = encode_manifest(&compacted)?;
        lock.mutate(|check| {
            store.put_if_none_match_checked(&format!("manifests/{new_id}.zst"), &encoded, check)
        })?;
        for item in &refs {
            let current = match store.get(&item.key) {
                Ok(v) => v,
                Err(e) if e.errno == libc::ENOENT => continue,
                Err(e) => return Err(e),
            };
            let parsed: SnapshotRef = serde_json::from_slice(&current.body)
                .map_err(|e| Error::eio(format!("invalid snapshot ref: {e}")))?;
            if parsed.manifest_uuid != *man_id {
                continue;
            }
            let next = SnapshotRef {
                snap_id: parsed.snap_id,
                manifest_uuid: new_id.clone(),
                virtual_size: parsed.virtual_size,
                updated_at: current.server_date_unix,
            };
            let body = serde_json::to_vec(&next).map_err(|e| Error::eio(e.to_string()))?;
            match lock
                .mutate(|check| store.put_if_match_checked(&item.key, &body, &current.etag, check))
            {
                Ok(_) => {}
                Err(e) if matches!(e.errno, libc::EAGAIN | libc::ENOENT) => {}
                Err(e) => return Err(e),
            }
        }
    }
    Ok(())
}

fn rewrite_manifest(
    lock: &GcLock<'_>,
    man: &Manifest,
    seg_ref_counts: &HashMap<String, usize>,
) -> Result<Option<Manifest>> {
    let store = lock.store;
    let mut changed = false;
    let mut segments = man.segments.clone();
    let mut extents = man.extents.clone();
    let mut dead_indices: Vec<usize> = Vec::new();
    for (idx, seg) in man.segments.iter().enumerate() {
        // Do not rewrite segments shared across multiple live manifests.
        if seg_ref_counts
            .get(&uuid_hex(&seg.seg_uuid))
            .copied()
            .unwrap_or(0)
            > 1
        {
            continue;
        }
        let mut live_slots = vec![false; seg.page_count as usize];
        for run in &man.extents {
            if run.seg_idx != idx as u32 {
                continue;
            }
            for slot in run.start_slot..run.start_slot + run.page_len {
                if let Some(flag) = live_slots.get_mut(slot as usize) {
                    *flag = true;
                }
            }
        }
        let live = live_slots.iter().filter(|v| **v).count() as u32;
        if seg.page_count == 0 || (live as f64) / (seg.page_count as f64) >= 0.25 {
            continue;
        }
        if live == 0 {
            // Segment has zero live pages: mark it for removal from `segments`.
            dead_indices.push(idx);
            changed = true;
            continue;
        }
        let pages = if seg.frame_end_offsets.is_empty() {
            let obj = store.get(&format!("segments/{}", uuid_hex(&seg.seg_uuid)))?;
            decode_segment(&obj.body)?
        } else {
            read_live_pages(store, seg, &live_slots)?
        };
        let mut packed = Vec::new();
        let mut slot_map = vec![0u32; seg.page_count as usize];
        let mut next_slot = 0u32;
        for (slot, keep) in live_slots.iter().enumerate() {
            if *keep {
                let start = slot * 4096;
                packed.extend_from_slice(&pages[start..start + 4096]);
                slot_map[slot] = next_slot;
                next_slot += 1;
            }
        }
        if packed.is_empty() {
            dead_indices.push(idx);
            changed = true;
            continue;
        }
        let new_uuid = *uuid::Uuid::new_v4().as_bytes();
        let (encoded, ends) = encode_segment(&packed)?;
        lock.mutate(|check| {
            store.put_if_none_match_checked(
                &format!("segments/{}", uuid_hex(&new_uuid)),
                &encoded,
                check,
            )
        })?;
        segments[idx] = SegEntry {
            seg_uuid: new_uuid,
            page_count: next_slot,
            frame_end_offsets: ends,
        };
        let mut rebuilt = Vec::new();
        for run in &extents {
            if run.seg_idx != idx as u32 {
                rebuilt.push(*run);
                continue;
            }
            let mut slot = run.start_slot;
            let end = run.start_slot + run.page_len;
            while slot < end {
                if !live_slots.get(slot as usize).copied().unwrap_or(false) {
                    slot += 1;
                    continue;
                }
                let new_start = slot_map[slot as usize];
                let page = run.start_page + u64::from(slot - run.start_slot);
                let mut len = 1u32;
                while slot + len < end
                    && live_slots
                        .get((slot + len) as usize)
                        .copied()
                        .unwrap_or(false)
                    && slot_map[(slot + len) as usize] == new_start + len
                {
                    len += 1;
                }
                rebuilt.push(crate::backend::s3pool::pagetable::ExtentRun {
                    start_page: page,
                    page_len: len,
                    seg_idx: idx as u32,
                    start_slot: new_start,
                });
                slot += len;
            }
        }
        extents = rebuilt;
        changed = true;
    }
    if !changed {
        return Ok(None);
    }
    if !dead_indices.is_empty() {
        let dead_set: HashSet<usize> = dead_indices.into_iter().collect();
        let mut new_segments = Vec::with_capacity(segments.len().saturating_sub(dead_set.len()));
        let mut old_to_new: HashMap<u32, u32> = HashMap::new();
        for (old_idx, seg) in segments.into_iter().enumerate() {
            if !dead_set.contains(&old_idx) {
                old_to_new.insert(old_idx as u32, new_segments.len() as u32);
                new_segments.push(seg);
            }
        }
        segments = new_segments;
        extents.retain_mut(|run| {
            if let Some(&new_idx) = old_to_new.get(&run.seg_idx) {
                run.seg_idx = new_idx;
                true
            } else {
                false
            }
        });
    }
    Ok(Some(Manifest {
        manifest_uuid: *uuid::Uuid::new_v4().as_bytes(),
        virtual_size: man.virtual_size,
        created_unix_sec: store.server_date()?,
        segments,
        extents,
    }))
}

fn read_live_pages(store: &dyn S3Store, seg: &SegEntry, live: &[bool]) -> Result<Vec<u8>> {
    let mut pages = vec![0u8; seg.page_count as usize * 4096];
    let mut frame = 0usize;
    while frame < seg.frame_end_offsets.len() {
        let start_slot = frame * 16;
        let end_slot = ((frame + 1) * 16).min(seg.page_count as usize);
        let needed = live[start_slot..end_slot].iter().any(|v| *v);
        if needed {
            let (start, end) = frame_range(&seg.frame_end_offsets, frame)?;
            let obj =
                store.get_range(&format!("segments/{}", uuid_hex(&seg.seg_uuid)), start, end)?;
            let raw_len = (end_slot - start_slot) * 4096;
            let raw = decode_frame(&obj.body, raw_len)?;
            pages[start_slot * 4096..end_slot * 4096].copy_from_slice(&raw);
        }
        frame += 1;
    }
    Ok(pages)
}

fn uuid_hex(id: &[u8; 16]) -> String {
    uuid::Uuid::from_bytes(*id).to_string()
}

pub fn run_gc_arc(store: Arc<dyn S3Store>, compact: bool) -> Result<GcStats> {
    run_gc(store.as_ref(), compact)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::s3pool::s3client::InMemoryS3;

    #[test]
    fn orphan_objects_are_kept_during_protection_and_deleted_after() {
        let s3 = InMemoryS3::new(1_000);
        s3.put("segments/orphan", b"abc").unwrap();
        s3.put("manifests/orphan.zst", b"abc").unwrap();
        let early = run_gc(s3.as_ref(), false).unwrap();
        assert_eq!(early.deleted_segments, 0);
        assert!(s3.contains("segments/orphan"));
        s3.advance(PROTECT_SECS + 1);
        let later = run_gc(s3.as_ref(), false).unwrap();
        assert_eq!(later.deleted_manifests, 1);
        assert_eq!(later.deleted_segments, 1);
        assert!(!s3.contains("segments/orphan"));
    }

    #[test]
    fn live_snapshot_ref_keeps_manifest_and_fail_closed_on_5xx() {
        let s3 = InMemoryS3::new(10_000);
        let man = crate::backend::s3pool::manifest::Manifest {
            manifest_uuid: [1u8; 16],
            virtual_size: 4096,
            created_unix_sec: 10_000,
            segments: Vec::new(),
            extents: Vec::new(),
        };
        let body = encode_manifest(&man).unwrap();
        let id = uuid_hex(&man.manifest_uuid);
        s3.put(&format!("manifests/{id}.zst"), &body).unwrap();
        let refer = SnapshotRef {
            snap_id: "live".into(),
            manifest_uuid: id.clone(),
            virtual_size: 4096,
            updated_at: 10_000,
        };
        s3.put("refs/snapshots/live", &serde_json::to_vec(&refer).unwrap())
            .unwrap();
        s3.advance(PROTECT_SECS + 1);
        let stats = run_gc(s3.as_ref(), false).unwrap();
        assert_eq!(stats.deleted_manifests, 0);
        assert!(s3.contains(&format!("manifests/{id}.zst")));

        s3.put("segments/gone", b"x").unwrap();
        s3.advance(PROTECT_SECS + 1);
        s3.inject_5xx(100);
        let aborted = run_gc(s3.as_ref(), false);
        assert!(aborted.is_err() || aborted.unwrap().aborted);
        s3.inject_5xx(0);
        assert!(s3.contains("segments/gone"));
    }

    #[test]
    fn compaction_rewrites_sparse_segment_and_switches_ref() {
        let s3 = InMemoryS3::new(20_000);
        let mut pages = vec![0u8; 16 * 4096];
        pages[0] = 1;
        pages[4096] = 2;
        let (obj, ends) = encode_segment(&pages).unwrap();
        let seg_uuid = [7u8; 16];
        s3.put(&format!("segments/{}", uuid_hex(&seg_uuid)), &obj)
            .unwrap();
        let man = Manifest {
            manifest_uuid: [8u8; 16],
            virtual_size: 16 * 4096,
            created_unix_sec: 20_000,
            segments: vec![SegEntry {
                seg_uuid,
                page_count: 16,
                frame_end_offsets: ends,
            }],
            extents: vec![crate::backend::s3pool::pagetable::ExtentRun {
                start_page: 0,
                page_len: 2,
                seg_idx: 0,
                start_slot: 0,
            }],
        };
        let man_id = uuid_hex(&man.manifest_uuid);
        s3.put(
            &format!("manifests/{man_id}.zst"),
            &encode_manifest(&man).unwrap(),
        )
        .unwrap();
        let refer = SnapshotRef {
            snap_id: "cold".into(),
            manifest_uuid: man_id.clone(),
            virtual_size: 16 * 4096,
            updated_at: 20_000,
        };
        s3.put("refs/snapshots/cold", &serde_json::to_vec(&refer).unwrap())
            .unwrap();
        run_gc(s3.as_ref(), true).unwrap();
        let updated: SnapshotRef =
            serde_json::from_slice(&s3.get("refs/snapshots/cold").unwrap().body).unwrap();
        assert_ne!(updated.manifest_uuid, man_id);
        let new_man = decode_manifest(
            &s3.get(&format!("manifests/{}.zst", updated.manifest_uuid))
                .unwrap()
                .body,
        )
        .unwrap();
        assert_eq!(new_man.segments[0].page_count, 2);
        let packed = decode_segment(
            &s3.get(&format!(
                "segments/{}",
                uuid_hex(&new_man.segments[0].seg_uuid)
            ))
            .unwrap()
            .body,
        )
        .unwrap();
        assert_eq!(packed[0], 1);
        assert_eq!(packed[4096], 2);
    }

    #[test]
    fn dispatch_closes_before_takeover_even_if_etag_is_unchanged() {
        let s3 = InMemoryS3::new(30_000);
        s3.put("segments/orphan", b"data").unwrap();
        let err = with_leader(s3.as_ref(), |lock| {
            s3.advance(DISPATCH_LIMIT_SECS - 1);
            lock.check()?;
            s3.advance(1);
            lock.mutate(|check| s3.delete_objects_checked(&["segments/orphan".into()], check))
        })
        .unwrap_err();
        assert_eq!(err.errno, libc::ETIMEDOUT);
        assert!(s3.contains("segments/orphan"));
        assert!(!s3.contains(GC_LOCK_KEY));
    }

    #[test]
    fn indeterminate_write_keeps_lock_until_takeover_deadline() {
        let s3 = InMemoryS3::new(30_000);
        let err = with_leader(s3.as_ref(), |lock| {
            lock.mutate(|check| {
                check()?;
                Err::<(), _>(Error::new(
                    libc::ETIMEDOUT,
                    "request timed out after dispatch",
                ))
            })
        })
        .unwrap_err();
        assert_eq!(err.errno, libc::ETIMEDOUT);
        assert_eq!(run_gc(s3.as_ref(), false).unwrap_err().errno, libc::EBUSY);
        s3.advance(MARK_TIMEOUT_SECS);
        assert!(!run_gc(s3.as_ref(), false).unwrap().aborted);
    }

    #[test]
    fn stale_leader_lock_is_reclaimed_after_timeout_and_fresh_lock_is_busy() {
        let s3 = InMemoryS3::new(30_000);
        s3.put("gc/leader.lock", b"gc-30000").unwrap();
        let err = run_gc(s3.as_ref(), false).unwrap_err();
        assert_eq!(err.errno, libc::EBUSY);

        s3.advance(MARK_TIMEOUT_SECS + 1);
        let stats = run_gc(s3.as_ref(), false).unwrap();
        assert!(!stats.aborted);
        assert!(!s3.contains("gc/leader.lock"));
    }

    #[test]
    fn compaction_skips_segment_shared_by_multiple_live_manifests() {
        let s3 = InMemoryS3::new(40_000);
        let mut pages = vec![0u8; 16 * 4096];
        pages[0] = 1;
        pages[4096] = 2;
        let (obj, ends) = encode_segment(&pages).unwrap();
        let seg_uuid = [11u8; 16];
        s3.put(&format!("segments/{}", uuid_hex(&seg_uuid)), &obj)
            .unwrap();
        for (idx, snap_name) in [(12u8, "snap-a"), (13u8, "snap-b")] {
            let man = Manifest {
                manifest_uuid: [idx; 16],
                virtual_size: 16 * 4096,
                created_unix_sec: 40_000,
                segments: vec![SegEntry {
                    seg_uuid,
                    page_count: 16,
                    frame_end_offsets: ends.clone(),
                }],
                extents: vec![crate::backend::s3pool::pagetable::ExtentRun {
                    start_page: 0,
                    page_len: 1,
                    seg_idx: 0,
                    start_slot: u32::from(idx - 12),
                }],
            };
            let id = uuid_hex(&man.manifest_uuid);
            s3.put(
                &format!("manifests/{id}.zst"),
                &encode_manifest(&man).unwrap(),
            )
            .unwrap();
            let refer = SnapshotRef {
                snap_id: snap_name.into(),
                manifest_uuid: id,
                virtual_size: 16 * 4096,
                updated_at: 40_000,
            };
            s3.put(
                &format!("refs/snapshots/{snap_name}"),
                &serde_json::to_vec(&refer).unwrap(),
            )
            .unwrap();
        }
        run_gc(s3.as_ref(), true).unwrap();
        assert_eq!(s3.list_prefix("segments/").unwrap().len(), 1);
    }

    #[test]
    fn compaction_removes_zero_live_segment_and_prunes_summary_cache() {
        let s3 = InMemoryS3::new(50_000);
        let mut live_pages = vec![0u8; 4 * 4096];
        live_pages[0] = 0x55;
        let (live_obj, live_ends) = encode_segment(&live_pages).unwrap();
        let live_seg = [21u8; 16];
        let dead_seg = [22u8; 16];
        s3.put(&format!("segments/{}", uuid_hex(&live_seg)), &live_obj)
            .unwrap();
        s3.put(&format!("segments/{}", uuid_hex(&dead_seg)), &live_obj)
            .unwrap();

        // Manifest lists dead_seg at idx 0 (0 extents reference it) and live_seg at idx 1 (100% live).
        let man = Manifest {
            manifest_uuid: [23u8; 16],
            virtual_size: 4 * 4096,
            created_unix_sec: 50_000,
            segments: vec![
                SegEntry {
                    seg_uuid: dead_seg,
                    page_count: 4,
                    frame_end_offsets: live_ends.clone(),
                },
                SegEntry {
                    seg_uuid: live_seg,
                    page_count: 4,
                    frame_end_offsets: live_ends,
                },
            ],
            extents: vec![crate::backend::s3pool::pagetable::ExtentRun {
                start_page: 0,
                page_len: 4,
                seg_idx: 1,
                start_slot: 0,
            }],
        };
        let old_id = uuid_hex(&man.manifest_uuid);
        s3.put(
            &format!("manifests/{old_id}.zst"),
            &encode_manifest(&man).unwrap(),
        )
        .unwrap();
        let refer = SnapshotRef {
            snap_id: "snap-dead".into(),
            manifest_uuid: old_id.clone(),
            virtual_size: 4 * 4096,
            updated_at: 50_000,
        };
        s3.put(
            "refs/snapshots/snap-dead",
            &serde_json::to_vec(&refer).unwrap(),
        )
        .unwrap();
        // Seed a stale manifest entry in summary cache to verify pruning.
        let mut stale_cache = HashMap::new();
        stale_cache.insert(
            "stale-deleted-manifest".to_string(),
            vec!["stale-seg".to_string()],
        );
        let compressed =
            zstd::encode_all(serde_json::to_vec(&stale_cache).unwrap().as_slice(), 3).unwrap();
        s3.put("gc/manifest_summary_cache.zst", &compressed)
            .unwrap();

        run_gc(s3.as_ref(), true).unwrap();

        // Snapshot ref must now point to a compacted manifest with only 1 segment (dead_seg dropped)
        // and extent remapped to seg_idx 0.
        let updated: SnapshotRef =
            serde_json::from_slice(&s3.get("refs/snapshots/snap-dead").unwrap().body).unwrap();
        assert_ne!(updated.manifest_uuid, old_id);
        let new_man = decode_manifest(
            &s3.get(&format!("manifests/{}.zst", updated.manifest_uuid))
                .unwrap()
                .body,
        )
        .unwrap();
        assert_eq!(new_man.segments.len(), 1);
        assert_eq!(new_man.segments[0].seg_uuid, live_seg);
        assert_eq!(new_man.extents.len(), 1);
        assert_eq!(new_man.extents[0].seg_idx, 0);

        // Summary cache must have pruned the stale deleted manifest.
        let cache_raw = zstd::decode_all(
            s3.get("gc/manifest_summary_cache.zst")
                .unwrap()
                .body
                .as_slice(),
        )
        .unwrap();
        let cache: HashMap<String, Vec<String>> = serde_json::from_slice(&cache_raw).unwrap();
        assert!(!cache.contains_key("stale-deleted-manifest"));
    }

    #[test]
    fn compact_is_rejected_on_stores_without_put_if_match() {
        struct CosNoPutIfMatch(Arc<InMemoryS3>);
        impl S3Store for CosNoPutIfMatch {
            fn put(
                &self,
                k: &str,
                b: &[u8],
            ) -> Result<crate::backend::s3pool::s3client::S3PutResult> {
                self.0.put(k, b)
            }
            fn put_if_match(
                &self,
                k: &str,
                b: &[u8],
                _e: &str,
            ) -> Result<crate::backend::s3pool::s3client::S3PutResult> {
                self.0.put(k, b)
            }
            fn put_if_none_match(
                &self,
                k: &str,
                b: &[u8],
            ) -> Result<crate::backend::s3pool::s3client::S3PutResult> {
                self.0.put_if_none_match(k, b)
            }
            fn get(&self, k: &str) -> Result<crate::backend::s3pool::s3client::S3Object> {
                self.0.get(k)
            }
            fn get_range(
                &self,
                k: &str,
                s: u64,
                e: u64,
            ) -> Result<crate::backend::s3pool::s3client::S3Object> {
                self.0.get_range(k, s, e)
            }
            fn delete_if_match(
                &self,
                k: &str,
                e: &str,
            ) -> Result<crate::backend::s3pool::s3client::S3PutResult> {
                self.0.delete_if_match(k, e)
            }
            fn delete_objects(&self, ks: &[String]) -> Result<()> {
                self.0.delete_objects(ks)
            }
            fn list_prefix(
                &self,
                p: &str,
            ) -> Result<Vec<crate::backend::s3pool::s3client::S3ListEntry>> {
                self.0.list_prefix(p)
            }
            fn server_date(&self) -> Result<u64> {
                self.0.server_date()
            }
            fn supports_put_if_match(&self) -> bool {
                false
            }
        }

        let cos = CosNoPutIfMatch(InMemoryS3::new(60_000));
        let err = run_gc(&cos, true).unwrap_err();
        assert_eq!(err.errno, libc::ENOTSUP);
        // Non-compacting GC must still succeed on COS.
        run_gc(&cos, false).unwrap();
    }
}
