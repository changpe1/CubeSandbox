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

//! Two-level CoW page table and lazy ExtentRun materialization.

use std::sync::Arc;

use crate::core::{Error, Result};

pub const L2_PAGES: usize = 512;
pub const PAGES_PER_L2: u64 = 512;

const TAG_SHIFT: u32 = 62;
const TAG_ZERO: u64 = 0;
const TAG_MUTABLE: u64 = 1;
const TAG_IMMUTABLE: u64 = 2;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Pte {
    Zero,
    Mutable(u32),
    Immutable { seg: u32, slot: u32 },
}

impl Pte {
    pub fn encode(self) -> u64 {
        match self {
            Pte::Zero => 0,
            Pte::Mutable(blk) => (TAG_MUTABLE << TAG_SHIFT) | u64::from(blk),
            Pte::Immutable { seg, slot } => {
                (TAG_IMMUTABLE << TAG_SHIFT)
                    | (u64::from(seg) << 30)
                    | u64::from(slot & 0x3fff_ffff)
            }
        }
    }

    pub fn decode(raw: u64) -> Self {
        Self::decode_checked(raw).unwrap_or(Pte::Zero)
    }

    pub fn decode_checked(raw: u64) -> Result<Self> {
        match raw >> TAG_SHIFT {
            TAG_ZERO if raw == 0 => Ok(Pte::Zero),
            TAG_ZERO => Err(Error::eio("zero pte has a non-zero payload")),
            TAG_MUTABLE => {
                let payload = raw & 0xffff_ffff_ffff;
                if payload > u64::from(u32::MAX) {
                    return Err(Error::eio("mutable pte block id is out of range"));
                }
                Ok(Pte::Mutable(payload as u32))
            }
            TAG_IMMUTABLE => Ok(Pte::Immutable {
                seg: ((raw >> 30) & 0xffff_ffff) as u32,
                slot: (raw & 0x3fff_ffff) as u32,
            }),
            _ => Err(Error::eio("unknown pte tag")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct L2Page {
    pub entries: [u64; L2_PAGES],
}

impl L2Page {
    pub fn zeroed() -> Self {
        Self {
            entries: [0; L2_PAGES],
        }
    }

    pub fn get(&self, idx: usize) -> Pte {
        Pte::decode(self.entries[idx])
    }

    pub fn set(&mut self, idx: usize, pte: Pte) {
        self.entries[idx] = pte.encode();
    }

    pub fn all_zero(&self) -> bool {
        self.entries.iter().all(|e| *e == 0)
    }

    pub fn has_mutable(&self) -> bool {
        self.entries
            .iter()
            .any(|e| matches!(Pte::decode(*e), Pte::Mutable(_)))
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ExtentRun {
    pub start_page: u64,
    pub page_len: u32,
    pub seg_idx: u32,
    pub start_slot: u32,
}

impl ExtentRun {
    pub fn contains(&self, page: u64) -> bool {
        page >= self.start_page && page < self.start_page + u64::from(self.page_len)
    }

    pub fn slot_of(&self, page: u64) -> u32 {
        self.start_slot + (page - self.start_page) as u32
    }
}

pub fn lookup_run(runs: &[ExtentRun], page: u64) -> Option<ExtentRun> {
    let mut lo = 0usize;
    let mut hi = runs.len();
    while lo < hi {
        let mid = (lo + hi) / 2;
        let run = runs[mid];
        if page < run.start_page {
            hi = mid;
        } else if page >= run.start_page + u64::from(run.page_len) {
            lo = mid + 1;
        } else {
            return Some(run);
        }
    }
    None
}

pub fn punch_runs(runs: &[ExtentRun], start: u64, len: u64) -> Vec<ExtentRun> {
    if len == 0 {
        return runs.to_vec();
    }
    let end = start + len;
    let mut out = Vec::with_capacity(runs.len() + 1);
    for run in runs {
        let run_end = run.start_page + u64::from(run.page_len);
        if run_end <= start || run.start_page >= end {
            out.push(*run);
            continue;
        }
        if run.start_page < start {
            out.push(ExtentRun {
                start_page: run.start_page,
                page_len: (start - run.start_page) as u32,
                seg_idx: run.seg_idx,
                start_slot: run.start_slot,
            });
        }
        if run_end > end {
            let skip = (end - run.start_page) as u32;
            out.push(ExtentRun {
                start_page: end,
                page_len: run.page_len - skip,
                seg_idx: run.seg_idx,
                start_slot: run.start_slot + skip,
            });
        }
    }
    out
}

pub fn window_covered_by_run(runs: &[ExtentRun], l1_idx: u64) -> bool {
    let start = l1_idx * PAGES_PER_L2;
    let end = start + PAGES_PER_L2;
    let idx = runs.partition_point(|run| run.start_page + u64::from(run.page_len) <= start);
    idx < runs.len() && runs[idx].start_page < end
}

pub fn fill_l2_from_runs(runs: &[ExtentRun], l1_idx: u64) -> L2Page {
    let mut page = L2Page::zeroed();
    let base = l1_idx * PAGES_PER_L2;
    for i in 0..L2_PAGES {
        let logical = base + i as u64;
        if let Some(run) = lookup_run(runs, logical) {
            page.set(
                i,
                Pte::Immutable {
                    seg: run.seg_idx,
                    slot: run.slot_of(logical),
                },
            );
        }
    }
    page
}

pub fn collapse_l2(l1_idx: u64, page: &L2Page) -> Vec<ExtentRun> {
    let mut runs = Vec::new();
    let base = l1_idx * PAGES_PER_L2;
    let mut i = 0usize;
    while i < L2_PAGES {
        match page.get(i) {
            Pte::Immutable { seg, slot } => {
                let start_i = i;
                let start_slot = slot;
                i += 1;
                while i < L2_PAGES {
                    match page.get(i) {
                        Pte::Immutable { seg: s, slot: sl }
                            if s == seg && sl == start_slot + (i - start_i) as u32 =>
                        {
                            i += 1;
                        }
                        _ => break,
                    }
                }
                runs.push(ExtentRun {
                    start_page: base + start_i as u64,
                    page_len: (i - start_i) as u32,
                    seg_idx: seg,
                    start_slot,
                });
            }
            _ => i += 1,
        }
    }
    runs
}

#[derive(Clone)]
pub struct PageTable {
    pub l1: Vec<Option<Arc<L2Page>>>,
    pub extents: Arc<Vec<ExtentRun>>,
    pub mutable_l1_bits: Vec<u64>,
}

impl PageTable {
    pub fn new(virtual_size: u64) -> Result<Self> {
        if virtual_size == 0 || virtual_size % 4096 != 0 {
            return Err(Error::einval(
                "volume size must be a positive multiple of 4 KiB",
            ));
        }
        let pages = virtual_size / 4096;
        let l1_len = pages.div_ceil(PAGES_PER_L2) as usize;
        let bits = l1_len.div_ceil(64);
        Ok(Self {
            l1: vec![None; l1_len],
            extents: Arc::new(Vec::new()),
            mutable_l1_bits: vec![0; bits],
        })
    }

    pub fn from_extents(virtual_size: u64, extents: Vec<ExtentRun>) -> Result<Self> {
        let mut table = Self::new(virtual_size)?;
        table.extents = Arc::new(extents);
        Ok(table)
    }

    pub fn grow(&mut self, virtual_size: u64) -> Result<()> {
        if virtual_size == 0 || virtual_size % 4096 != 0 {
            return Err(Error::einval(
                "volume size must be a positive multiple of 4 KiB",
            ));
        }
        let pages = virtual_size / 4096;
        let l1_len = pages.div_ceil(PAGES_PER_L2) as usize;
        if l1_len < self.l1.len() {
            return Err(Error::einval("s3pool volume resize cannot shrink"));
        }
        if l1_len > self.l1.len() {
            self.l1.resize(l1_len, None);
            let bits = l1_len.div_ceil(64);
            self.mutable_l1_bits.resize(bits, 0);
        }
        Ok(())
    }

    pub fn lookup(&self, page: u64) -> Pte {
        let l1_idx = (page / PAGES_PER_L2) as usize;
        if let Some(l2) = self.l1.get(l1_idx).and_then(|p| p.as_ref()) {
            return l2.get((page % PAGES_PER_L2) as usize);
        }
        match lookup_run(&self.extents, page) {
            Some(run) => Pte::Immutable {
                seg: run.seg_idx,
                slot: run.slot_of(page),
            },
            None => Pte::Zero,
        }
    }

    pub fn ensure_l2(&mut self, page: u64) -> &mut L2Page {
        let l1_idx = (page / PAGES_PER_L2) as usize;
        if self.l1[l1_idx].is_none() {
            let filled = fill_l2_from_runs(&self.extents, l1_idx as u64);
            self.l1[l1_idx] = Some(Arc::new(filled));
        }
        Arc::make_mut(self.l1[l1_idx].as_mut().unwrap())
    }

    pub fn set_mutable(&mut self, page: u64, blk: u32) {
        let l1_idx = page / PAGES_PER_L2;
        self.ensure_l2(page)
            .set((page % PAGES_PER_L2) as usize, Pte::Mutable(blk));
        self.set_mutable_bit(l1_idx, true);
    }

    pub fn discard_range(&mut self, start_page: u64, page_len: u64) -> Vec<u32> {
        if page_len == 0 {
            return Vec::new();
        }
        let mut freed = Vec::new();
        let punched = punch_runs(&self.extents, start_page, page_len);
        self.extents = Arc::new(punched);
        let end = start_page + page_len;
        let mut page = start_page;
        while page < end {
            let l1_idx = (page / PAGES_PER_L2) as usize;
            if l1_idx >= self.l1.len() {
                break;
            }
            if self.l1[l1_idx].is_some() {
                let l2 = Arc::make_mut(self.l1[l1_idx].as_mut().unwrap());
                let window_end = ((l1_idx as u64) + 1) * PAGES_PER_L2;
                let stop = end.min(window_end);
                while page < stop {
                    if let Pte::Mutable(blk) = l2.get((page % PAGES_PER_L2) as usize) {
                        freed.push(blk);
                    }
                    l2.set((page % PAGES_PER_L2) as usize, Pte::Zero);
                    page += 1;
                }
                let still_mutable = l2.has_mutable();
                let drop_l2 = l2.all_zero() && !window_covered_by_run(&self.extents, l1_idx as u64);
                self.set_mutable_bit(l1_idx as u64, still_mutable);
                if drop_l2 {
                    self.l1[l1_idx] = None;
                }
            } else {
                let window_end = ((l1_idx as u64) + 1) * PAGES_PER_L2;
                page = end.min(window_end);
            }
        }
        freed
    }

    pub fn collect_mutables(&self) -> Vec<(u64, u32)> {
        let mut out = Vec::new();
        for (word_idx, word) in self.mutable_l1_bits.iter().enumerate() {
            let mut bits = *word;
            while bits != 0 {
                let bit = bits.trailing_zeros() as usize;
                bits &= bits - 1;
                let l1_idx = word_idx * 64 + bit;
                if l1_idx >= self.l1.len() {
                    break;
                }
                if let Some(l2) = self.l1[l1_idx].as_ref() {
                    for i in 0..L2_PAGES {
                        if let Pte::Mutable(blk) = l2.get(i) {
                            out.push((l1_idx as u64 * PAGES_PER_L2 + i as u64, blk));
                        }
                    }
                }
            }
        }
        out
    }

    pub fn flip_mutable(&mut self, page: u64, seg: u32, slot: u32) {
        let l1_idx = (page / PAGES_PER_L2) as usize;
        if let Some(l2) = self.l1.get_mut(l1_idx).and_then(|p| p.as_mut()) {
            let page_ref = Arc::make_mut(l2);
            page_ref.set((page % PAGES_PER_L2) as usize, Pte::Immutable { seg, slot });
            let still = page_ref.has_mutable();
            self.set_mutable_bit(l1_idx as u64, still);
        }
    }

    pub fn collapse_unique_l2(&mut self) {
        self.collapse_l2_pages(true);
    }

    pub fn collapse_all_immutable_l2(&mut self) {
        self.collapse_l2_pages(false);
    }

    fn collapse_l2_pages(&mut self, require_unique: bool) {
        let mut collapsed_windows: Vec<(u64, u64)> = Vec::new();
        let mut new_runs: Vec<ExtentRun> = Vec::new();
        for l1_idx in 0..self.l1.len() {
            let Some(l2) = self.l1[l1_idx].as_ref() else {
                continue;
            };
            if l2.has_mutable() {
                continue;
            }
            if require_unique && Arc::strong_count(l2) != 1 {
                continue;
            }
            let start = l1_idx as u64 * PAGES_PER_L2;
            let end = start + PAGES_PER_L2;
            collapsed_windows.push((start, end));
            new_runs.extend(collapse_l2(l1_idx as u64, l2));
            self.l1[l1_idx] = None;
        }
        if collapsed_windows.is_empty() {
            return;
        }
        let mut runs = clip_runs_outside_windows(&self.extents, &collapsed_windows);
        runs.extend(new_runs);
        runs.sort_by_key(|r| r.start_page);
        self.extents = Arc::new(merge_runs(runs));
    }

    /// Returns `(is_zero, run_end_page)` for the contiguous zero/non-zero extent starting at `page`,
    /// bounded by `end_page`. Skips whole unexpanded 2 MiB L1 windows when possible.
    pub fn next_extent_class(&self, page: u64, end_page: u64) -> (bool, u64) {
        let is_zero = matches!(self.lookup(page), Pte::Zero);
        let mut cur = page;
        while cur < end_page {
            let l1_idx = (cur / PAGES_PER_L2) as usize;
            let win_end = ((l1_idx as u64 + 1) * PAGES_PER_L2).min(end_page);
            if l1_idx < self.l1.len() {
                if let Some(l2) = &self.l1[l1_idx] {
                    let mut slot = (cur % PAGES_PER_L2) as usize;
                    let limit = slot + (win_end - cur) as usize;
                    while slot < limit {
                        if matches!(l2.get(slot), Pte::Zero) != is_zero {
                            return (is_zero, (l1_idx as u64) * PAGES_PER_L2 + slot as u64);
                        }
                        slot += 1;
                    }
                    cur = win_end;
                    continue;
                }
            }
            // No expanded L2 in this window: consult sorted `extents` directly.
            let idx = self
                .extents
                .partition_point(|r| r.start_page + u64::from(r.page_len) <= cur);
            if let Some(run) = self.extents.get(idx) {
                if run.start_page <= cur {
                    // Currently inside an immutable ExtentRun (non-zero).
                    if is_zero {
                        return (true, cur);
                    }
                    let run_end = (run.start_page + u64::from(run.page_len)).min(win_end);
                    cur = run_end;
                } else {
                    // Currently in a hole before `run.start_page`.
                    if !is_zero {
                        return (false, cur);
                    }
                    let hole_end = run.start_page.min(win_end);
                    cur = hole_end;
                }
            } else {
                // Entire remaining range has no extents -> all zero.
                if !is_zero {
                    return (false, cur);
                }
                cur = win_end;
            }
        }
        (is_zero, end_page)
    }

    pub fn expanded_l2(&self) -> Vec<(u32, [u64; L2_PAGES])> {
        let mut out = Vec::new();
        for (idx, page) in self.l1.iter().enumerate() {
            if let Some(l2) = page {
                out.push((idx as u32, l2.entries));
            }
        }
        out
    }

    pub fn restore_l2(&mut self, l1_idx: u32, entries: [u64; L2_PAGES]) -> Result<()> {
        let idx = l1_idx as usize;
        if idx >= self.l1.len() {
            return Err(Error::eio(format!(
                "checkpoint L2 index {l1_idx} is outside the volume"
            )));
        }
        if self.l1[idx].is_some() {
            return Err(Error::eio(format!(
                "checkpoint L2 index {l1_idx} is duplicated"
            )));
        }
        let page = L2Page { entries };
        let mutable = page.has_mutable();
        self.l1[idx] = Some(Arc::new(page));
        self.set_mutable_bit(u64::from(l1_idx), mutable);
        Ok(())
    }

    pub fn validate_extents(&self, virtual_size: u64) -> Result<()> {
        let pages = virtual_size / 4096;
        let mut prev_end = 0u64;
        for run in self.extents.iter() {
            if run.page_len == 0 {
                return Err(Error::eio("checkpoint extent has zero length"));
            }
            let end = run
                .start_page
                .checked_add(u64::from(run.page_len))
                .ok_or_else(|| Error::eio("checkpoint extent overflows"))?;
            if run.start_page < prev_end {
                return Err(Error::eio("checkpoint extents overlap or are unsorted"));
            }
            if end > pages {
                return Err(Error::eio("checkpoint extent exceeds virtual_size"));
            }
            prev_end = end;
        }
        Ok(())
    }

    pub fn page_count(&self) -> u64 {
        (self.l1.len() as u64) * PAGES_PER_L2
    }

    fn set_mutable_bit(&mut self, l1_idx: u64, on: bool) {
        let word = (l1_idx / 64) as usize;
        let bit = l1_idx % 64;
        if on {
            self.mutable_l1_bits[word] |= 1u64 << bit;
        } else {
            self.mutable_l1_bits[word] &= !(1u64 << bit);
        }
    }
}

fn clip_runs_outside_windows(runs: &[ExtentRun], windows: &[(u64, u64)]) -> Vec<ExtentRun> {
    let mut out = Vec::with_capacity(runs.len());
    let mut w = 0usize;
    for &run in runs {
        let mut cur_start = run.start_page;
        let run_end = run.start_page + u64::from(run.page_len);
        let mut cur_slot = run.start_slot;
        while w < windows.len() && windows[w].1 <= cur_start {
            w += 1;
        }
        let mut wi = w;
        while wi < windows.len() && windows[wi].0 < run_end {
            let (ws, we) = windows[wi];
            if cur_start < ws {
                let len = (ws - cur_start) as u32;
                out.push(ExtentRun {
                    start_page: cur_start,
                    page_len: len,
                    seg_idx: run.seg_idx,
                    start_slot: cur_slot,
                });
            }
            if we >= run_end {
                cur_start = run_end;
                break;
            }
            let advance = (we - cur_start) as u32;
            cur_slot += advance;
            cur_start = we;
            wi += 1;
        }
        if cur_start < run_end {
            out.push(ExtentRun {
                start_page: cur_start,
                page_len: (run_end - cur_start) as u32,
                seg_idx: run.seg_idx,
                start_slot: cur_slot,
            });
        }
    }
    out
}

pub fn merge_runs(runs: Vec<ExtentRun>) -> Vec<ExtentRun> {
    let mut out: Vec<ExtentRun> = Vec::new();
    for run in runs {
        if run.page_len == 0 {
            continue;
        }
        if let Some(last) = out.last_mut() {
            let last_end = last.start_page + u64::from(last.page_len);
            if last.seg_idx == run.seg_idx
                && last_end == run.start_page
                && last.start_slot + last.page_len == run.start_slot
            {
                last.page_len += run.page_len;
                continue;
            }
        }
        out.push(run);
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pte_roundtrip() {
        assert_eq!(Pte::decode(Pte::Zero.encode()), Pte::Zero);
        assert_eq!(Pte::decode(Pte::Mutable(42).encode()), Pte::Mutable(42));
        let imm = Pte::Immutable { seg: 7, slot: 19 };
        assert_eq!(Pte::decode(imm.encode()), imm);
        assert!(Pte::decode_checked(3 << TAG_SHIFT).is_err());
        assert!(Pte::decode_checked(1).is_err());
    }

    #[test]
    fn restore_l2_rejects_out_of_range_and_duplicate_indexes() {
        let mut table = PageTable::new(4096).unwrap();
        let entries = [0u64; L2_PAGES];
        table.restore_l2(0, entries).unwrap();
        assert!(table.restore_l2(0, entries).is_err());
        assert!(table.restore_l2(1, entries).is_err());
    }

    #[test]
    fn lookup_uses_extent_until_l2_is_materialized() {
        let mut table = PageTable::from_extents(
            4 * 1024 * 1024,
            vec![ExtentRun {
                start_page: 10,
                page_len: 4,
                seg_idx: 3,
                start_slot: 8,
            }],
        )
        .unwrap();
        assert_eq!(table.lookup(11), Pte::Immutable { seg: 3, slot: 9 });
        assert_eq!(table.lookup(0), Pte::Zero);
        table.set_mutable(11, 5);
        assert_eq!(table.lookup(11), Pte::Mutable(5));
        assert_eq!(table.lookup(12), Pte::Immutable { seg: 3, slot: 10 });
    }

    #[test]
    fn discard_punches_runs_and_keeps_l2_while_run_covers_window() {
        let mut table = PageTable::from_extents(
            4 * 1024 * 1024,
            vec![ExtentRun {
                start_page: 0,
                page_len: 8,
                seg_idx: 1,
                start_slot: 0,
            }],
        )
        .unwrap();
        table.set_mutable(1, 9);
        let freed = table.discard_range(1, 1);
        assert_eq!(freed, vec![9]);
        assert_eq!(table.lookup(1), Pte::Zero);
        assert_eq!(table.lookup(2), Pte::Immutable { seg: 1, slot: 2 });
        assert!(table.l1[0].is_some());
    }

    #[test]
    fn collapse_keeps_runs_that_span_other_l2_windows() {
        let pages = PAGES_PER_L2 * 2;
        let mut table = PageTable::from_extents(
            pages * 4096,
            vec![ExtentRun {
                start_page: 0,
                page_len: pages as u32,
                seg_idx: 4,
                start_slot: 0,
            }],
        )
        .unwrap();
        table.set_mutable(PAGES_PER_L2, 11);
        table.flip_mutable(PAGES_PER_L2, 9, 0);
        table.collapse_unique_l2();
        assert_eq!(table.lookup(0), Pte::Immutable { seg: 4, slot: 0 });
        assert_eq!(
            table.lookup(PAGES_PER_L2 - 1),
            Pte::Immutable {
                seg: 4,
                slot: (PAGES_PER_L2 - 1) as u32
            }
        );
        assert_eq!(
            table.lookup(PAGES_PER_L2),
            Pte::Immutable { seg: 9, slot: 0 }
        );
    }

    #[test]
    fn collapse_all_immutable_l2_collapses_shared_l2_pages() {
        let mut table = PageTable::new(PAGES_PER_L2 * 4096).unwrap();
        table.set_mutable(0, 7);
        table.flip_mutable(0, 3, 5);
        // Cloning keeps Arc::strong_count == 2 on l1[0].
        let mut cloned = table.clone();
        cloned.collapse_unique_l2();
        assert!(cloned.extents.is_empty());
        cloned.collapse_all_immutable_l2();
        assert!(cloned.l1[0].is_none());
        assert_eq!(cloned.lookup(0), Pte::Immutable { seg: 3, slot: 5 });
    }
}
