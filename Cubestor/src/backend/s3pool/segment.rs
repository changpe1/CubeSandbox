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

//! Local segment table: `LOCAL_PINNED` sealed segments and `CACHED_EVICTABLE` frames.

use std::collections::HashMap;
use std::sync::atomic::{AtomicBool, AtomicU32, Ordering};
use std::sync::{Arc, Condvar, Mutex};

use crate::backend::s3pool::pagetable::Pte;
use crate::core::{Error, Result};

pub const PAGES_PER_FRAME: u32 = 16;
pub const MAX_PAGES_PER_SEG: usize = 16384;
pub const PREFETCH_FRAMES: usize = 8;

#[derive(Clone, Debug)]
pub enum FrameSlot {
    Absent,
    Fetching {
        owner: u64,
    },
    ResidentSparse {
        blk_ids: Vec<u32>,
        clock: bool,
    },
    ResidentContig {
        start_blk: u32,
        page_len: u8,
        clock: bool,
    },
}

#[derive(Debug)]
pub struct FetchClaim {
    pub seg: u32,
    pub start: u32,
    pub end: u32,
    pub(crate) owner: u64,
}

#[derive(Debug)]
pub enum FetchState {
    Resident,
    Busy,
    Claimed(FetchClaim),
}

impl FrameSlot {
    pub fn blk_at(&self, off: usize) -> Option<u32> {
        match self {
            FrameSlot::ResidentSparse { blk_ids, .. } => blk_ids.get(off).copied(),
            FrameSlot::ResidentContig {
                start_blk,
                page_len,
                ..
            } if off < *page_len as usize => Some(start_blk + off as u32),
            _ => None,
        }
    }

    pub fn resident_blks(&self) -> Vec<u32> {
        match self {
            FrameSlot::ResidentSparse { blk_ids, .. } => blk_ids.clone(),
            FrameSlot::ResidentContig {
                start_blk,
                page_len,
                ..
            } => (0..*page_len as u32).map(|i| start_blk + i).collect(),
            _ => Vec::new(),
        }
    }

    pub fn is_resident(&self) -> bool {
        matches!(
            self,
            FrameSlot::ResidentSparse { .. } | FrameSlot::ResidentContig { .. }
        )
    }
}

pub struct FrameReadGuard {
    readers: Arc<Vec<AtomicU32>>,
    frame: usize,
}

impl Drop for FrameReadGuard {
    fn drop(&mut self) {
        self.readers[self.frame].fetch_sub(1, Ordering::AcqRel);
    }
}

fn new_frame_readers(count: usize) -> Arc<Vec<AtomicU32>> {
    Arc::new((0..count).map(|_| AtomicU32::new(0)).collect())
}

fn new_frame_clock(count: usize, init: bool) -> Arc<Vec<AtomicBool>> {
    Arc::new((0..count).map(|_| AtomicBool::new(init)).collect())
}

#[derive(Clone, Debug)]
pub struct LocalSegment {
    pub local_seg_id: u32,
    pub seg_uuid: [u8; 16],
    pub s3_uploaded: bool,
    pub origin_manifest_uuid: Option<[u8; 16]>,
    pub blk_ids: Vec<u32>,
    pub pin_refs: u32,
    pub page_count: u32,
    pub frame_ends: Vec<u32>,
    pub frames: Vec<FrameSlot>,
    pub frame_readers: Arc<Vec<AtomicU32>>,
    pub frame_clock: Arc<Vec<AtomicBool>>,
}

impl LocalSegment {
    pub fn pinned(local_seg_id: u32, seg_uuid: [u8; 16], blk_ids: Vec<u32>, pin_refs: u32) -> Self {
        let page_count = blk_ids.len() as u32;
        let frames = frames_from_blk_ids(&blk_ids);
        let frame_count = frames.len();
        Self {
            local_seg_id,
            seg_uuid,
            s3_uploaded: false,
            origin_manifest_uuid: None,
            blk_ids,
            pin_refs,
            page_count,
            frame_ends: Vec::new(),
            frames,
            frame_readers: new_frame_readers(frame_count),
            frame_clock: new_frame_clock(frame_count, true),
        }
    }

    pub fn remote(
        local_seg_id: u32,
        seg_uuid: [u8; 16],
        page_count: u32,
        frame_ends: Vec<u32>,
        origin_manifest_uuid: Option<[u8; 16]>,
    ) -> Self {
        let frame_count = page_count.div_ceil(PAGES_PER_FRAME) as usize;
        Self {
            local_seg_id,
            seg_uuid,
            s3_uploaded: true,
            origin_manifest_uuid,
            blk_ids: Vec::new(),
            pin_refs: 0,
            page_count,
            frame_ends,
            frames: vec![FrameSlot::Absent; frame_count],
            frame_readers: new_frame_readers(frame_count),
            frame_clock: new_frame_clock(frame_count, false),
        }
    }
}

fn frames_from_blk_ids(blk_ids: &[u32]) -> Vec<FrameSlot> {
    blk_ids
        .chunks(PAGES_PER_FRAME as usize)
        .map(|chunk| {
            if !chunk.is_empty() && chunk.windows(2).all(|w| w[1] == w[0].wrapping_add(1)) {
                FrameSlot::ResidentContig {
                    start_blk: chunk[0],
                    page_len: chunk.len() as u8,
                    clock: true,
                }
            } else {
                FrameSlot::ResidentSparse {
                    blk_ids: chunk.to_vec(),
                    clock: true,
                }
            }
        })
        .collect()
}

pub struct LocalSegmentTable {
    segs: HashMap<u32, LocalSegment>,
    last_fetch_owner: u64,
    fetch_notify: Arc<(Mutex<u64>, Condvar)>,
    clock_hand: usize,
}

impl LocalSegmentTable {
    pub fn new() -> Self {
        Self {
            segs: HashMap::new(),
            last_fetch_owner: 0,
            fetch_notify: Arc::new((Mutex::new(0), Condvar::new())),
            clock_hand: 0,
        }
    }

    pub fn insert_pinned(&mut self, seg: LocalSegment) -> Result<()> {
        if self.segs.contains_key(&seg.local_seg_id) {
            return Err(Error::eio(format!(
                "local_seg_id {} already exists",
                seg.local_seg_id
            )));
        }
        self.segs.insert(seg.local_seg_id, seg);
        Ok(())
    }

    pub fn get(&self, id: u32) -> Option<&LocalSegment> {
        self.segs.get(&id)
    }

    pub fn blk_of(&self, seg: u32, slot: u32) -> Result<u32> {
        self.try_blk(seg, slot)?
            .ok_or_else(|| Error::eio(format!("slot {slot} is not resident")))
    }

    pub fn try_blk(&self, seg: u32, slot: u32) -> Result<Option<u32>> {
        let seg = self
            .segs
            .get(&seg)
            .ok_or_else(|| Error::eio(format!("missing local segment {seg}")))?;
        if slot >= seg.page_count.max(seg.blk_ids.len() as u32) {
            return Err(Error::eio(format!("slot {slot} is outside segment")));
        }
        let frame = (slot / PAGES_PER_FRAME) as usize;
        let off = (slot % PAGES_PER_FRAME) as usize;
        Ok(seg.frames.get(frame).and_then(|f| f.blk_at(off)))
    }

    /// Lock-free (shared `&self`) read pin for a single immutable page.
    /// Dropping the returned `FrameReadGuard` releases the pin without acquiring any lock.
    pub fn try_acquire_read(
        &self,
        seg_id: u32,
        slot: u32,
    ) -> Result<Option<(u32, FrameReadGuard)>> {
        let seg = self
            .segs
            .get(&seg_id)
            .ok_or_else(|| Error::eio(format!("missing local segment {seg_id}")))?;
        if slot >= seg.page_count.max(seg.blk_ids.len() as u32) {
            return Err(Error::eio(format!("slot {slot} is outside segment")));
        }
        let frame = (slot / PAGES_PER_FRAME) as usize;
        let off = (slot % PAGES_PER_FRAME) as usize;
        let Some(blk) = seg.frames.get(frame).and_then(|f| f.blk_at(off)) else {
            return Ok(None);
        };
        if let Some(c) = seg.frame_clock.get(frame) {
            if !c.load(Ordering::Relaxed) {
                c.store(true, Ordering::Relaxed);
            }
        }
        seg.frame_readers[frame].fetch_add(1, Ordering::AcqRel);
        Ok(Some((
            blk,
            FrameReadGuard {
                readers: Arc::clone(&seg.frame_readers),
                frame,
            },
        )))
    }

    /// Pin a contiguous physical run of resident `Pte::Immutable` pages starting at `start`
    /// under a shared `&self` borrow. Returns `(first_blk, page_len, frame_guards)` or `None`
    /// if the starting page is not resident.
    pub fn try_acquire_contig_run(
        &self,
        ptes: &[Pte],
        start: usize,
    ) -> Result<Option<(u32, usize, [Option<FrameReadGuard>; 3])>> {
        let Pte::Immutable {
            seg: first_seg_id,
            slot: first_slot,
        } = ptes[start]
        else {
            return Ok(None);
        };
        let first_seg = self
            .segs
            .get(&first_seg_id)
            .ok_or_else(|| Error::eio(format!("missing local segment {first_seg_id}")))?;
        if first_slot >= first_seg.page_count.max(first_seg.blk_ids.len() as u32) {
            return Err(Error::eio(format!("slot {first_slot} is outside segment")));
        }
        let first_frame = (first_slot / PAGES_PER_FRAME) as usize;
        let first_off = (first_slot % PAGES_PER_FRAME) as usize;
        let Some(first_blk) = first_seg
            .frames
            .get(first_frame)
            .and_then(|f| f.blk_at(first_off))
        else {
            return Ok(None);
        };
        if let Some(c) = first_seg.frame_clock.get(first_frame) {
            if !c.load(Ordering::Relaxed) {
                c.store(true, Ordering::Relaxed);
            }
        }
        first_seg.frame_readers[first_frame].fetch_add(1, Ordering::AcqRel);
        let mut guards: [Option<FrameReadGuard>; 3] = [const { None }; 3];
        guards[0] = Some(FrameReadGuard {
            readers: Arc::clone(&first_seg.frame_readers),
            frame: first_frame,
        });
        let mut guard_count = 1usize;
        let mut last_seg_id = first_seg_id;
        let mut last_seg = first_seg;
        let mut last_frame = first_frame;
        let mut run_len = 1usize;

        while start + run_len < ptes.len() {
            let Pte::Immutable {
                seg: next_seg_id,
                slot: next_slot,
            } = ptes[start + run_len]
            else {
                break;
            };
            let seg = if next_seg_id == last_seg_id {
                last_seg
            } else {
                let Some(s) = self.segs.get(&next_seg_id) else {
                    break;
                };
                s
            };
            if next_slot >= seg.page_count.max(seg.blk_ids.len() as u32) {
                break;
            }
            let frame = (next_slot / PAGES_PER_FRAME) as usize;
            let off = (next_slot % PAGES_PER_FRAME) as usize;
            let Some(blk) = seg.frames.get(frame).and_then(|f| f.blk_at(off)) else {
                break;
            };
            if blk != first_blk + run_len as u32 {
                break;
            }
            if next_seg_id != last_seg_id || frame != last_frame {
                if guard_count >= guards.len() {
                    break;
                }
                if let Some(c) = seg.frame_clock.get(frame) {
                    if !c.load(Ordering::Relaxed) {
                        c.store(true, Ordering::Relaxed);
                    }
                }
                seg.frame_readers[frame].fetch_add(1, Ordering::AcqRel);
                guards[guard_count] = Some(FrameReadGuard {
                    readers: Arc::clone(&seg.frame_readers),
                    frame,
                });
                guard_count += 1;
                last_seg_id = next_seg_id;
                last_seg = seg;
                last_frame = frame;
            }
            run_len += 1;
        }
        Ok(Some((first_blk, run_len, guards)))
    }

    pub fn acquire_read(&self, seg_id: u32, slot: u32) -> Result<u32> {
        let seg = self
            .segs
            .get(&seg_id)
            .ok_or_else(|| Error::eio(format!("missing local segment {seg_id}")))?;
        let blk = self.blk_of(seg_id, slot)?;
        let frame = (slot / PAGES_PER_FRAME) as usize;
        seg.frame_readers[frame].fetch_add(1, Ordering::AcqRel);
        Ok(blk)
    }

    pub fn release_read(&self, seg_id: u32, slot: u32) {
        let frame = (slot / PAGES_PER_FRAME) as usize;
        if let Some(seg) = self.segs.get(&seg_id) {
            if let Some(count) = seg.frame_readers.get(frame) {
                count.fetch_sub(1, Ordering::AcqRel);
            }
        }
    }

    pub fn add_pin(&mut self, id: u32) -> Result<()> {
        let seg = self
            .segs
            .get_mut(&id)
            .ok_or_else(|| Error::eio(format!("missing local segment {id}")))?;
        seg.pin_refs = seg.pin_refs.saturating_add(1);
        Ok(())
    }

    pub fn drop_pin(&mut self, id: u32) -> Result<u32> {
        let seg = self
            .segs
            .get_mut(&id)
            .ok_or_else(|| Error::eio(format!("missing local segment {id}")))?;
        if seg.pin_refs == 0 {
            return Err(Error::eio(format!("local segment {id} pin underflow")));
        }
        seg.pin_refs -= 1;
        Ok(seg.pin_refs)
    }

    pub fn remove(&mut self, id: u32) -> Option<LocalSegment> {
        self.segs.remove(&id)
    }

    pub fn pinned_records(&self) -> Vec<LocalSegment> {
        let mut out: Vec<_> = self
            .segs
            .values()
            .filter(|s| !s.s3_uploaded)
            .cloned()
            .collect();
        out.sort_by_key(|s| s.local_seg_id);
        out
    }

    pub fn mark_uploaded_with_meta(
        &mut self,
        id: u32,
        seg_uuid: [u8; 16],
        frame_ends: Vec<u32>,
        origin_manifest_uuid: Option<[u8; 16]>,
    ) -> Result<()> {
        let seg = self
            .segs
            .get_mut(&id)
            .ok_or_else(|| Error::eio(format!("missing local segment {id}")))?;
        seg.s3_uploaded = true;
        seg.seg_uuid = seg_uuid;
        seg.frame_ends = frame_ends;
        if let Some(man) = origin_manifest_uuid {
            seg.origin_manifest_uuid = Some(man);
        }
        seg.blk_ids.clear();
        Ok(())
    }

    pub fn uploaded_origin_manifests(
        &self,
        ids: &std::collections::BTreeSet<u32>,
    ) -> Vec<[u8; 16]> {
        let mut out = Vec::new();
        for id in ids {
            if let Some(seg) = self.segs.get(id) {
                if seg.s3_uploaded {
                    if let Some(man) = seg.origin_manifest_uuid {
                        if !out.contains(&man) {
                            out.push(man);
                        }
                    }
                }
            }
        }
        out
    }

    pub fn any_uploaded(&self, ids: &std::collections::BTreeSet<u32>) -> bool {
        ids.iter()
            .any(|id| self.segs.get(id).map(|s| s.s3_uploaded).unwrap_or(false))
    }

    pub fn clear_uploaded_frames_for_recovery(&mut self) {
        for seg in self.segs.values_mut() {
            if seg.s3_uploaded {
                seg.blk_ids.clear();
                let frame_count = seg.page_count.div_ceil(PAGES_PER_FRAME) as usize;
                seg.frames = vec![FrameSlot::Absent; frame_count];
                seg.frame_readers = new_frame_readers(frame_count);
                seg.frame_clock = new_frame_clock(frame_count, false);
            }
        }
    }

    pub fn recompute_all_pins(&mut self, counts: &HashMap<u32, u32>) {
        let ids: Vec<u32> = self.segs.keys().copied().collect();
        for id in ids {
            let refs = counts.get(&id).copied().unwrap_or(0);
            if refs == 0 {
                self.remove(id);
            } else if let Some(seg) = self.segs.get_mut(&id) {
                seg.pin_refs = refs;
            }
        }
    }

    pub fn set_frame_ends(&mut self, id: u32, ends: Vec<u32>) -> Result<()> {
        let seg = self
            .segs
            .get_mut(&id)
            .ok_or_else(|| Error::eio(format!("missing local segment {id}")))?;
        seg.frame_ends = ends;
        Ok(())
    }

    pub fn insert_remote(&mut self, seg: LocalSegment) -> Result<()> {
        if self.segs.contains_key(&seg.local_seg_id) {
            return Ok(());
        }
        self.segs.insert(seg.local_seg_id, seg);
        Ok(())
    }

    pub fn remote_records(&self) -> Vec<LocalSegment> {
        let mut out: Vec<_> = self
            .segs
            .values()
            .filter(|s| s.s3_uploaded)
            .cloned()
            .collect();
        out.sort_by_key(|s| s.local_seg_id);
        out
    }

    pub fn find_uuid(&self, uuid: &[u8; 16]) -> Option<u32> {
        self.segs
            .values()
            .find(|s| &s.seg_uuid == uuid)
            .map(|s| s.local_seg_id)
    }

    pub fn frame_state(&self, seg: u32, frame: u32) -> Result<FrameSlot> {
        let seg = self
            .segs
            .get(&seg)
            .ok_or_else(|| Error::eio(format!("missing local segment {seg}")))?;
        seg.frames
            .get(frame as usize)
            .cloned()
            .ok_or_else(|| Error::eio("frame index out of range"))
    }

    pub fn begin_fetch(
        &mut self,
        seg: u32,
        start_frame: u32,
        max_frames: usize,
    ) -> Result<FetchState> {
        let entry = self
            .segs
            .get_mut(&seg)
            .ok_or_else(|| Error::eio(format!("missing local segment {seg}")))?;
        let start = start_frame as usize;
        if start >= entry.frames.len() {
            return Err(Error::eio("frame index out of range"));
        }
        match entry.frames[start] {
            FrameSlot::ResidentSparse { .. } | FrameSlot::ResidentContig { .. } => {
                return Ok(FetchState::Resident);
            }
            FrameSlot::Fetching { .. } => return Ok(FetchState::Busy),
            FrameSlot::Absent => {}
        }
        let mut end = start + 1;
        while end < entry.frames.len()
            && end < start + max_frames
            && matches!(entry.frames[end], FrameSlot::Absent)
        {
            end += 1;
        }
        // Table-wide to avoid reusing an in-flight owner's ID after segment removal.
        let owner = self
            .last_fetch_owner
            .checked_add(1)
            .ok_or_else(|| Error::eio("fetch owner IDs exhausted"))?;
        self.last_fetch_owner = owner;
        for frame in &mut entry.frames[start..end] {
            *frame = FrameSlot::Fetching { owner };
        }
        Ok(FetchState::Claimed(FetchClaim {
            seg,
            start: start_frame,
            end: end as u32,
            owner,
        }))
    }

    pub fn finish_fetch_contig(
        &mut self,
        claim: &FetchClaim,
        frame: u32,
        start_blk: u32,
        page_len: u8,
    ) -> Result<()> {
        self.finish_fetch_batch(claim, &[(frame, start_blk, page_len)])
    }

    pub fn finish_fetch_batch(
        &mut self,
        claim: &FetchClaim,
        installed: &[(u32, u32, u8)],
    ) -> Result<()> {
        if installed.is_empty() {
            return Ok(());
        }
        let entry = self
            .segs
            .get_mut(&claim.seg)
            .ok_or_else(|| Error::eio(format!("missing local segment {}", claim.seg)))?;
        // Validate the entire ordered batch before publishing any blocks: on
        // error the caller still owns (and releases) every allocation in it.
        let mut next = claim.start;
        for &(frame, _, _) in installed {
            if frame < next || frame >= claim.end {
                return Err(Error::eio("invalid fetch batch frame order or range"));
            }
            if !matches!(
                entry.frames.get(frame as usize),
                Some(FrameSlot::Fetching { owner }) if *owner == claim.owner
            ) {
                return Err(Error::eio("lost frame fetch ownership"));
            }
            next = frame + 1;
        }
        for &(frame, start_blk, page_len) in installed {
            entry.frames[frame as usize] = FrameSlot::ResidentContig {
                start_blk,
                page_len,
                clock: true,
            };
            if let Some(c) = entry.frame_clock.get(frame as usize) {
                c.store(true, Ordering::Relaxed);
            }
        }
        self.notify_fetch();
        Ok(())
    }

    pub fn abort_fetch(&mut self, claim: &FetchClaim) {
        let mut changed = false;
        if let Some(entry) = self.segs.get_mut(&claim.seg) {
            for frame in claim.start..claim.end {
                if let Some(slot) = entry.frames.get_mut(frame as usize) {
                    if matches!(slot, FrameSlot::Fetching { owner } if *owner == claim.owner) {
                        *slot = FrameSlot::Absent;
                        changed = true;
                    }
                }
            }
        }
        if changed {
            self.notify_fetch();
        }
    }

    pub fn fetch_waiter(&self) -> (Arc<(Mutex<u64>, Condvar)>, u64) {
        let gen = *self.fetch_notify.0.lock().unwrap();
        (Arc::clone(&self.fetch_notify), gen)
    }

    fn notify_fetch(&self) {
        let mut gen = self.fetch_notify.0.lock().unwrap();
        *gen = gen.wrapping_add(1);
        self.fetch_notify.1.notify_all();
    }

    pub fn wait_fetch_unlocked(notify: &(Mutex<u64>, Condvar), seen: u64) {
        let guard = notify.0.lock().unwrap();
        if *guard == seen {
            let _ = notify
                .1
                .wait_timeout(guard, std::time::Duration::from_millis(20))
                .unwrap();
        }
    }

    pub fn touch(&self, seg: u32, slot: u32) {
        if let Some(entry) = self.segs.get(&seg) {
            let frame = (slot / PAGES_PER_FRAME) as usize;
            if let Some(c) = entry.frame_clock.get(frame) {
                if !c.load(Ordering::Relaxed) {
                    c.store(true, Ordering::Relaxed);
                }
            }
        }
    }

    pub fn evict_one(&mut self) -> Vec<u32> {
        let mut ids: Vec<u32> = self.segs.keys().copied().collect();
        if ids.is_empty() {
            return Vec::new();
        }
        ids.sort_unstable();
        for _ in 0..ids.len() * 4 {
            self.clock_hand = (self.clock_hand + 1) % ids.len();
            let id = ids[self.clock_hand];
            let Some(seg) = self.segs.get_mut(&id) else {
                continue;
            };
            if !seg.s3_uploaded {
                continue;
            }
            for (frame_idx, frame) in seg.frames.iter_mut().enumerate() {
                let busy = seg
                    .frame_readers
                    .get(frame_idx)
                    .map(|c| c.load(Ordering::Acquire) > 0)
                    .unwrap_or(false);
                if busy {
                    continue;
                }
                let hot = seg
                    .frame_clock
                    .get(frame_idx)
                    .map(|c| c.load(Ordering::Relaxed))
                    .unwrap_or(false);
                match frame {
                    FrameSlot::ResidentSparse { blk_ids, .. } if !hot => {
                        let freed = blk_ids.clone();
                        *frame = FrameSlot::Absent;
                        return freed;
                    }
                    FrameSlot::ResidentContig {
                        start_blk,
                        page_len,
                        ..
                    } if !hot => {
                        let freed = (0..*page_len as u32).map(|i| *start_blk + i).collect();
                        *frame = FrameSlot::Absent;
                        return freed;
                    }
                    FrameSlot::ResidentSparse { .. } | FrameSlot::ResidentContig { .. } => {
                        if let Some(c) = seg.frame_clock.get(frame_idx) {
                            c.store(false, Ordering::Relaxed);
                        }
                    }
                    _ => {}
                }
            }
        }
        Vec::new()
    }

    pub(super) fn cached_frames(&self) -> impl Iterator<Item = (u32, u32, Vec<u32>)> + '_ {
        self.segs
            .values()
            .filter(|seg| seg.s3_uploaded && seg.pin_refs > 0)
            .flat_map(|seg| {
                seg.frames.iter().enumerate().filter_map(move |(i, frame)| {
                    frame
                        .is_resident()
                        .then(|| (seg.local_seg_id, i as u32, frame.resident_blks()))
                })
            })
    }

    // Never let an optional cache record steal a mutable or pinned block.
    // The authoritative bitmap has already been rebuilt before this call.
    pub(super) fn restore_cached_frame(
        &mut self,
        pool: &super::pool::Pool,
        id: u32,
        frame: u32,
        blocks: &[u32],
    ) {
        let Some(seg) = self.segs.get_mut(&id).filter(|s| s.s3_uploaded) else {
            return;
        };
        let Some(slot @ FrameSlot::Absent) = seg.frames.get_mut(frame as usize) else {
            return;
        };
        let pages = (seg.page_count - frame * PAGES_PER_FRAME).min(PAGES_PER_FRAME);
        if blocks.len() != pages as usize {
            return;
        }
        for (idx, &blk) in blocks.iter().enumerate() {
            if pool.claim(blk).is_err() {
                for &claimed in &blocks[..idx] {
                    pool.release_now(claimed);
                }
                return;
            }
        }
        *slot = frames_from_blk_ids(blocks).pop().unwrap();
        seg.frame_clock[frame as usize].store(true, Ordering::Relaxed);
    }
}

pub const SEG_MAGIC: &[u8; 8] = b"CBSEG001";
pub const SEG_FOOTER_LEN: usize = 32;
pub const FRAME_RAW_BYTES: usize = 16 * 4096;

/// Encode raw pages into a `CBSEG001` object. Each 16-page frame is independently
/// zstd-compressed and followed by the CRC32C of the uncompressed bytes.
pub fn encode_segment(pages: &[u8]) -> Result<(Vec<u8>, Vec<u32>)> {
    if pages.is_empty() || pages.len() % 4096 != 0 {
        return Err(Error::einval(
            "segment payload must be a positive multiple of 4 KiB",
        ));
    }
    let page_count = pages.len() / 4096;
    if page_count > MAX_PAGES_PER_SEG {
        return Err(Error::einval("segment exceeds 16384 pages"));
    }
    let frame_count = page_count.div_ceil(16);
    let mut compressor = zstd::bulk::Compressor::new(1)
        .map_err(|e| Error::eio(format!("zstd init compressor: {e}")))?;
    let mut scratch = vec![0u8; FRAME_RAW_BYTES + (FRAME_RAW_BYTES / 4) + 1024];
    let mut out = Vec::with_capacity(pages.len() / 2 + frame_count * 8 + SEG_FOOTER_LEN);
    let mut ends = Vec::with_capacity(frame_count);
    for frame in 0..frame_count {
        let start = frame * FRAME_RAW_BYTES;
        let end = (start + FRAME_RAW_BYTES).min(pages.len());
        let raw = &pages[start..end];
        let n = compressor
            .compress_to_buffer(raw, &mut scratch)
            .map_err(|e| Error::eio(format!("zstd compress frame: {e}")))?;
        out.extend_from_slice(&scratch[..n]);
        out.extend_from_slice(&crate::backend::overlay::format::crc32c(raw).to_le_bytes());
        ends.push(out.len() as u32);
    }
    let dir_offset = out.len() as u64;
    for end in &ends {
        out.extend_from_slice(&end.to_le_bytes());
    }
    let dir_crc = crate::backend::overlay::format::crc32c(&out[dir_offset as usize..]);
    let mut footer = [0u8; SEG_FOOTER_LEN];
    footer[0..8].copy_from_slice(&dir_offset.to_le_bytes());
    footer[8..12].copy_from_slice(&(page_count as u32).to_le_bytes());
    footer[12..16].copy_from_slice(&(frame_count as u32).to_le_bytes());
    footer[16..20].copy_from_slice(&dir_crc.to_le_bytes());
    footer[20..28].copy_from_slice(SEG_MAGIC);
    let footer_crc = crate::backend::overlay::format::crc32c(&footer[..28]);
    footer[28..32].copy_from_slice(&footer_crc.to_le_bytes());
    out.extend_from_slice(&footer);
    Ok((out, ends))
}

pub fn decode_segment_footer(obj: &[u8]) -> Result<(u64, u32, u32, u32)> {
    if obj.len() < SEG_FOOTER_LEN {
        return Err(Error::eio("segment shorter than footer"));
    }
    let footer = &obj[obj.len() - SEG_FOOTER_LEN..];
    if &footer[20..28] != SEG_MAGIC {
        return Err(Error::eio("bad segment magic"));
    }
    let stored = u32::from_le_bytes(footer[28..32].try_into().unwrap());
    if crate::backend::overlay::format::crc32c(&footer[..28]) != stored {
        return Err(Error::eio("segment footer crc mismatch"));
    }
    let dir_offset = u64::from_le_bytes(footer[0..8].try_into().unwrap());
    let page_count = u32::from_le_bytes(footer[8..12].try_into().unwrap());
    let frame_count = u32::from_le_bytes(footer[12..16].try_into().unwrap());
    let dir_crc = u32::from_le_bytes(footer[16..20].try_into().unwrap());
    if page_count == 0 || page_count as usize > MAX_PAGES_PER_SEG {
        return Err(Error::eio("invalid segment page_count"));
    }
    if frame_count != page_count.div_ceil(16) {
        return Err(Error::eio("invalid segment frame_count"));
    }
    let dir_end = obj.len() - SEG_FOOTER_LEN;
    if dir_offset as usize + frame_count as usize * 4 != dir_end {
        return Err(Error::eio("segment directory offset mismatch"));
    }
    if crate::backend::overlay::format::crc32c(&obj[dir_offset as usize..dir_end]) != dir_crc {
        return Err(Error::eio("segment directory crc mismatch"));
    }
    Ok((dir_offset, page_count, frame_count, dir_crc))
}

thread_local! {
    static TLS_DECOMPRESSOR: std::cell::RefCell<Option<zstd::bulk::Decompressor<'static>>> =
        const { std::cell::RefCell::new(None) };
}

pub fn decode_frame(compressed_with_crc: &[u8], raw_len: usize) -> Result<Vec<u8>> {
    if compressed_with_crc.len() < 4 {
        return Err(Error::eio("truncated segment frame"));
    }
    let (payload, crc_bytes) = compressed_with_crc.split_at(compressed_with_crc.len() - 4);
    let stored = u32::from_le_bytes(crc_bytes.try_into().unwrap());
    let mut raw = vec![0u8; raw_len];
    let n = TLS_DECOMPRESSOR.with(|cell| -> Result<usize> {
        let mut opt = cell.borrow_mut();
        if opt.is_none() {
            *opt = Some(
                zstd::bulk::Decompressor::new()
                    .map_err(|e| Error::eio(format!("zstd init decompressor: {e}")))?,
            );
        }
        opt.as_mut()
            .unwrap()
            .decompress_to_buffer(payload, &mut raw)
            .map_err(|e| Error::eio(format!("zstd decompress: {e}")))
    })?;
    if n != raw_len {
        return Err(Error::eio("segment frame length mismatch"));
    }
    if crate::backend::overlay::format::crc32c(&raw) != stored {
        return Err(Error::eio("segment frame crc mismatch"));
    }
    Ok(raw)
}

pub fn decode_segment(obj: &[u8]) -> Result<Vec<u8>> {
    let (dir_offset, page_count, frame_count, _) = decode_segment_footer(obj)?;
    let mut ends = Vec::with_capacity(frame_count as usize);
    for i in 0..frame_count as usize {
        let off = dir_offset as usize + i * 4;
        ends.push(u32::from_le_bytes(obj[off..off + 4].try_into().unwrap()));
    }
    let mut pages = Vec::with_capacity(page_count as usize * 4096);
    let mut start = 0usize;
    for (i, end) in ends.iter().enumerate() {
        let end = *end as usize;
        if end > dir_offset as usize || end < start + 4 {
            return Err(Error::eio("segment frame offset is invalid"));
        }
        let remain_pages = page_count as usize - i * 16;
        let raw_len = remain_pages.min(16) * 4096;
        pages.extend(decode_frame(&obj[start..end], raw_len)?);
        start = end;
    }
    Ok(pages)
}

enum CodecJob {
    Encode {
        pages: Vec<u8>,
        reply: std::sync::mpsc::SyncSender<Result<(Vec<u8>, Vec<u32>)>>,
    },
    DecodeFrame {
        payload: Vec<u8>,
        raw_len: usize,
        reply: std::sync::mpsc::SyncSender<Result<Vec<u8>>>,
    },
}

/// Bounded worker pool for segment zstd compression and frame decompression.
pub struct CodecPool {
    tx: Option<std::sync::mpsc::Sender<CodecJob>>,
    workers: Vec<std::thread::JoinHandle<()>>,
    threads: usize,
}

impl CodecPool {
    pub fn new(threads: usize) -> Self {
        let threads = threads.max(1);
        let (tx, rx) = std::sync::mpsc::channel::<CodecJob>();
        let rx = Arc::new(Mutex::new(rx));
        let mut workers = Vec::with_capacity(threads);
        for idx in 0..threads {
            let rx = Arc::clone(&rx);
            let handle = std::thread::Builder::new()
                .name(format!("s3pool-codec-{idx}"))
                .spawn(move || loop {
                    let job = {
                        let guard = rx.lock().unwrap();
                        guard.recv()
                    };
                    match job {
                        Ok(CodecJob::Encode { pages, reply }) => {
                            let _ = reply.send(encode_segment(&pages));
                        }
                        Ok(CodecJob::DecodeFrame {
                            payload,
                            raw_len,
                            reply,
                        }) => {
                            let _ = reply.send(decode_frame(&payload, raw_len));
                        }
                        Err(_) => break,
                    }
                })
                .expect("spawn s3pool codec worker");
            workers.push(handle);
        }
        Self {
            tx: Some(tx),
            workers,
            threads,
        }
    }

    pub fn thread_count(&self) -> usize {
        self.threads
    }

    pub fn encode_segment(&self, pages: Vec<u8>) -> Result<(Vec<u8>, Vec<u32>)> {
        let Some(tx) = self.tx.as_ref() else {
            return Err(Error::eio("codec pool is shut down"));
        };
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        tx.send(CodecJob::Encode {
            pages,
            reply: reply_tx,
        })
        .map_err(|_| Error::eio("codec pool worker exited"))?;
        reply_rx
            .recv()
            .map_err(|_| Error::eio("codec pool worker panicked"))?
    }

    pub fn decode_frame(&self, payload: Vec<u8>, raw_len: usize) -> Result<Vec<u8>> {
        let Some(tx) = self.tx.as_ref() else {
            return Err(Error::eio("codec pool is shut down"));
        };
        let (reply_tx, reply_rx) = std::sync::mpsc::sync_channel(1);
        tx.send(CodecJob::DecodeFrame {
            payload,
            raw_len,
            reply: reply_tx,
        })
        .map_err(|_| Error::eio("codec pool worker exited"))?;
        reply_rx
            .recv()
            .map_err(|_| Error::eio("codec pool worker panicked"))?
    }
}

impl Drop for CodecPool {
    fn drop(&mut self) {
        self.tx.take();
        for handle in self.workers.drain(..) {
            let _ = handle.join();
        }
    }
}

#[cfg(test)]
mod codec_tests {
    use super::*;

    #[test]
    fn segment_roundtrip_and_detects_corruption() {
        let mut pages = vec![0u8; 20 * 4096];
        pages[0] = 7;
        pages[19 * 4096] = 9;
        let (mut obj, ends) = encode_segment(&pages).unwrap();
        assert_eq!(ends.len(), 2);
        assert_eq!(decode_segment(&obj).unwrap(), pages);
        obj[3] ^= 0xff;
        assert!(decode_segment(&obj).is_err());
        let (mut obj, _) = encode_segment(&pages).unwrap();
        let last = obj.len() - 1;
        obj[last] ^= 0xff;
        assert!(decode_segment_footer(&obj).is_err());
    }

    #[test]
    fn codec_pool_roundtrips_encode_and_decode_on_bounded_workers() {
        let pool = CodecPool::new(2);
        assert_eq!(pool.thread_count(), 2);
        let mut pages = vec![0u8; 20 * 4096];
        pages[0] = 42;
        pages[16 * 4096] = 99;
        let (obj, ends) = pool.encode_segment(pages.clone()).unwrap();
        assert_eq!(ends.len(), 2);
        let f0 = pool
            .decode_frame(obj[0..ends[0] as usize].to_vec(), 16 * 4096)
            .unwrap();
        let f1 = pool
            .decode_frame(obj[ends[0] as usize..ends[1] as usize].to_vec(), 4 * 4096)
            .unwrap();
        assert_eq!(f0, pages[..16 * 4096]);
        assert_eq!(f1, pages[16 * 4096..]);
    }

    #[test]
    fn stale_fetch_cannot_publish_or_abort_a_reclaimed_frame() {
        let mut tbl = LocalSegmentTable::new();
        tbl.insert_remote(LocalSegment::remote(1, [1; 16], 32, vec![10, 20], None))
            .unwrap();
        let old = claim(&mut tbl, 0);
        tbl.finish_fetch_contig(&old, 1, 100, 16).unwrap();
        assert!(tbl.finish_fetch_contig(&old, 1, 200, 16).is_err());
        assert_eq!(tbl.blk_of(1, 16).unwrap(), 100);
        assert_eq!(tbl.evict_one(), (100..116).collect::<Vec<_>>());
        assert!(tbl.finish_fetch_contig(&old, 1, 200, 16).is_err());

        let new = claim(&mut tbl, 1);
        let (_, seen) = tbl.fetch_waiter();
        // The first slot is still ours, but the invalid second slot must
        // reject the entire batch, including its otherwise valid prefix.
        for second in [0, 1, 2] {
            assert!(tbl
                .finish_fetch_batch(&old, &[(0, 300, 16), (second, 400, 16)])
                .is_err());
            assert!(matches!(
                tbl.begin_fetch(1, 0, 1).unwrap(),
                FetchState::Busy
            ));
        }
        assert_eq!(tbl.fetch_waiter().1, seen);
        tbl.abort_fetch(&old);
        assert_ne!(tbl.fetch_waiter().1, seen);
        assert!(matches!(tbl.frame_state(1, 0).unwrap(), FrameSlot::Absent));
        assert!(matches!(
            tbl.begin_fetch(1, 1, 1).unwrap(),
            FetchState::Busy
        ));
        tbl.finish_fetch_contig(&new, 1, 500, 16).unwrap();
        tbl.abort_fetch(&old);
        assert_eq!(tbl.blk_of(1, 16).unwrap(), 500);
    }

    fn claim(tbl: &mut LocalSegmentTable, start: u32) -> FetchClaim {
        let FetchState::Claimed(claim) = tbl.begin_fetch(1, start, 2).unwrap() else {
            panic!("expected a fetch claim");
        };
        claim
    }

    #[test]
    fn evict_one_only_skips_pinned_frame_and_evicts_sibling_frame() {
        let mut tbl = LocalSegmentTable::new();
        tbl.insert_remote(LocalSegment::remote(1, [1u8; 16], 32, vec![10, 20], None))
            .unwrap();
        let fetch = claim(&mut tbl, 0);
        tbl.finish_fetch_batch(&fetch, &[(0, 100, 16), (1, 200, 16)])
            .unwrap();
        // Pin only frame 0 via an active reader; frame 1 must still be evictable.
        assert_eq!(tbl.acquire_read(1, 0).unwrap(), 100);
        let freed = tbl.evict_one();
        assert_eq!(freed, (200..216).collect::<Vec<u32>>());
        assert!(tbl.try_blk(1, 0).unwrap().is_some());
        assert!(tbl.try_blk(1, 16).unwrap().is_none());
        // Release reader on frame 0; frame_readers returns to 0 and frame 0 becomes evictable.
        tbl.release_read(1, 0);
        assert_eq!(
            tbl.get(1).unwrap().frame_readers[0].load(Ordering::Acquire),
            0
        );
        let freed0 = tbl.evict_one();
        assert_eq!(freed0, (100..116).collect::<Vec<u32>>());
    }

    #[test]
    fn try_acquire_contig_run_coalesces_across_frames_and_releases_on_drop() {
        let mut tbl = LocalSegmentTable::new();
        tbl.insert_remote(LocalSegment::remote(1, [2u8; 16], 32, vec![10, 20], None))
            .unwrap();
        let fetch = claim(&mut tbl, 0);
        tbl.finish_fetch_batch(&fetch, &[(0, 100, 16), (1, 116, 16)])
            .unwrap();
        let ptes: Vec<Pte> = (10..22)
            .map(|slot| Pte::Immutable { seg: 1, slot })
            .collect();
        let (first_blk, run_len, guards) = tbl.try_acquire_contig_run(&ptes, 0).unwrap().unwrap();
        assert_eq!(first_blk, 110);
        assert_eq!(run_len, 12);
        assert_eq!(
            tbl.get(1).unwrap().frame_readers[0].load(Ordering::Acquire),
            1
        );
        assert_eq!(
            tbl.get(1).unwrap().frame_readers[1].load(Ordering::Acquire),
            1
        );
        // Both frames are pinned while guards are alive.
        assert!(tbl.evict_one().is_empty());
        drop(guards);
        assert_eq!(
            tbl.get(1).unwrap().frame_readers[0].load(Ordering::Acquire),
            0
        );
        assert_eq!(
            tbl.get(1).unwrap().frame_readers[1].load(Ordering::Acquire),
            0
        );
    }
}
