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

//! Flat snapshot manifest `CBMAN001`.

use serde::{Deserialize, Serialize};

use crate::backend::overlay::format::crc32c;
use crate::backend::s3pool::pagetable::ExtentRun;
use crate::core::{Error, Result};

pub const MAN_MAGIC: &[u8; 8] = b"CBMAN001";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SegEntry {
    pub seg_uuid: [u8; 16],
    pub page_count: u32,
    pub frame_end_offsets: Vec<u32>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Manifest {
    pub manifest_uuid: [u8; 16],
    pub virtual_size: u64,
    pub created_unix_sec: u64,
    pub segments: Vec<SegEntry>,
    pub extents: Vec<ExtentRun>,
}

#[derive(Clone, Debug, Serialize, Deserialize, PartialEq, Eq)]
pub struct SnapshotRef {
    pub snap_id: String,
    pub manifest_uuid: String,
    pub virtual_size: u64,
    pub updated_at: u64,
}

pub fn encode_manifest(man: &Manifest) -> Result<Vec<u8>> {
    if man.virtual_size == 0 || man.virtual_size % 4096 != 0 {
        return Err(Error::einval(
            "manifest virtual_size must be a multiple of 4 KiB",
        ));
    }
    let mut raw = Vec::new();
    raw.extend_from_slice(MAN_MAGIC);
    raw.extend_from_slice(&man.manifest_uuid);
    raw.extend_from_slice(&man.virtual_size.to_le_bytes());
    raw.extend_from_slice(&4096u32.to_le_bytes());
    raw.extend_from_slice(&man.created_unix_sec.to_le_bytes());
    raw.extend_from_slice(&(man.segments.len() as u32).to_le_bytes());
    for seg in &man.segments {
        raw.extend_from_slice(&seg.seg_uuid);
        raw.extend_from_slice(&seg.page_count.to_le_bytes());
        raw.extend_from_slice(&(seg.frame_end_offsets.len() as u32).to_le_bytes());
        for off in &seg.frame_end_offsets {
            raw.extend_from_slice(&off.to_le_bytes());
        }
    }
    raw.extend_from_slice(&(man.extents.len() as u32).to_le_bytes());
    for run in &man.extents {
        raw.extend_from_slice(&run.start_page.to_le_bytes());
        raw.extend_from_slice(&run.page_len.to_le_bytes());
        raw.extend_from_slice(&run.seg_idx.to_le_bytes());
        raw.extend_from_slice(&run.start_slot.to_le_bytes());
    }
    let crc = crc32c(&raw);
    raw.extend_from_slice(&crc.to_le_bytes());
    zstd::encode_all(raw.as_slice(), 3).map_err(|e| Error::eio(format!("zstd manifest: {e}")))
}

pub fn decode_manifest(obj: &[u8]) -> Result<Manifest> {
    let raw = zstd::decode_all(obj).map_err(|e| Error::eio(format!("zstd manifest: {e}")))?;
    if raw.len() < 8 + 16 + 8 + 4 + 8 + 4 + 4 + 4 {
        return Err(Error::eio("truncated manifest"));
    }
    let stored = u32::from_le_bytes(raw[raw.len() - 4..].try_into().unwrap());
    if crc32c(&raw[..raw.len() - 4]) != stored {
        return Err(Error::eio("manifest crc mismatch"));
    }
    if &raw[0..8] != MAN_MAGIC {
        return Err(Error::eio("bad manifest magic"));
    }
    let mut off = 8;
    let mut manifest_uuid = [0u8; 16];
    manifest_uuid.copy_from_slice(&raw[off..off + 16]);
    off += 16;
    let virtual_size = u64::from_le_bytes(raw[off..off + 8].try_into().unwrap());
    off += 8;
    if virtual_size == 0 || virtual_size % 4096 != 0 {
        return Err(Error::eio(
            "manifest virtual_size must be a positive multiple of 4 KiB",
        ));
    }
    let block_size = u32::from_le_bytes(raw[off..off + 4].try_into().unwrap());
    off += 4;
    if block_size != 4096 {
        return Err(Error::eio("manifest block_size must be 4096"));
    }
    let created_unix_sec = u64::from_le_bytes(raw[off..off + 8].try_into().unwrap());
    off += 8;
    let seg_n = read_u32(&raw, &mut off)? as usize;
    let payload_end = raw.len() - 4;
    if seg_n > (payload_end.saturating_sub(off)) / (16 + 4 + 4) {
        return Err(Error::eio("manifest segment count exceeds payload size"));
    }
    let mut segments = Vec::with_capacity(seg_n);
    for _ in 0..seg_n {
        need(&raw, off, 16 + 4 + 4)?;
        let mut seg_uuid = [0u8; 16];
        seg_uuid.copy_from_slice(&raw[off..off + 16]);
        off += 16;
        let page_count = read_u32(&raw, &mut off)?;
        if page_count == 0
            || page_count as usize > crate::backend::s3pool::segment::MAX_PAGES_PER_SEG
        {
            return Err(Error::eio("manifest segment page_count out of range"));
        }
        let frame_n = read_u32(&raw, &mut off)? as usize;
        if frame_n > (payload_end.saturating_sub(off)) / 4 {
            return Err(Error::eio("manifest frame_end count exceeds payload size"));
        }
        let expected_frames = page_count.div_ceil(16) as usize;
        if frame_n != 0 && frame_n != expected_frames {
            return Err(Error::eio("manifest frame_end_offsets length mismatch"));
        }
        let mut frame_end_offsets = Vec::with_capacity(frame_n);
        let mut prev_end = 0u32;
        for _ in 0..frame_n {
            let end = read_u32(&raw, &mut off)?;
            if end <= prev_end {
                return Err(Error::eio(
                    "manifest frame_end_offsets must strictly increase",
                ));
            }
            prev_end = end;
            frame_end_offsets.push(end);
        }
        segments.push(SegEntry {
            seg_uuid,
            page_count,
            frame_end_offsets,
        });
    }
    let run_n = read_u32(&raw, &mut off)? as usize;
    if run_n > (payload_end.saturating_sub(off)) / 20 {
        return Err(Error::eio("manifest extent count exceeds payload size"));
    }
    let mut extents = Vec::with_capacity(run_n);
    for _ in 0..run_n {
        need(&raw, off, 20)?;
        let run = ExtentRun {
            start_page: u64::from_le_bytes(raw[off..off + 8].try_into().unwrap()),
            page_len: u32::from_le_bytes(raw[off + 8..off + 12].try_into().unwrap()),
            seg_idx: u32::from_le_bytes(raw[off + 12..off + 16].try_into().unwrap()),
            start_slot: u32::from_le_bytes(raw[off + 16..off + 20].try_into().unwrap()),
        };
        off += 20;
        let seg = segments
            .get(run.seg_idx as usize)
            .ok_or_else(|| Error::eio("manifest extent references unknown segment"))?;
        if run.page_len == 0
            || u64::from(run.start_slot) + u64::from(run.page_len) > u64::from(seg.page_count)
        {
            return Err(Error::eio("manifest extent slot range exceeds segment"));
        }
        if run
            .start_page
            .checked_add(u64::from(run.page_len))
            .map(|end| end > virtual_size / 4096)
            .unwrap_or(true)
        {
            return Err(Error::eio("manifest extent exceeds virtual_size"));
        }
        extents.push(run);
    }
    if off + 4 != raw.len() {
        return Err(Error::eio("manifest has trailing bytes"));
    }
    Ok(Manifest {
        manifest_uuid,
        virtual_size,
        created_unix_sec,
        segments,
        extents,
    })
}

pub fn frame_range(ends: &[u32], frame_idx: usize) -> Result<(u64, u64)> {
    if frame_idx >= ends.len() {
        return Err(Error::eio("frame index out of range"));
    }
    let start = if frame_idx == 0 {
        0
    } else {
        u64::from(ends[frame_idx - 1])
    };
    Ok((start, u64::from(ends[frame_idx])))
}

fn need(raw: &[u8], off: usize, n: usize) -> Result<()> {
    if off + n > raw.len().saturating_sub(4) {
        Err(Error::eio("truncated manifest field"))
    } else {
        Ok(())
    }
}

fn read_u32(raw: &[u8], off: &mut usize) -> Result<u32> {
    need(raw, *off, 4)?;
    let v = u32::from_le_bytes(raw[*off..*off + 4].try_into().unwrap());
    *off += 4;
    Ok(v)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn manifest_roundtrip_and_crc_detects_corruption() {
        let man = Manifest {
            manifest_uuid: [3u8; 16],
            virtual_size: 8192,
            created_unix_sec: 11,
            segments: vec![SegEntry {
                seg_uuid: [4u8; 16],
                page_count: 2,
                frame_end_offsets: vec![100],
            }],
            extents: vec![ExtentRun {
                start_page: 0,
                page_len: 2,
                seg_idx: 0,
                start_slot: 0,
            }],
        };
        let obj = encode_manifest(&man).unwrap();
        assert_eq!(decode_manifest(&obj).unwrap(), man);
        let mut raw = zstd::decode_all(obj.as_slice()).unwrap();
        let last = raw.len() - 1;
        raw[last] ^= 1;
        let broken = zstd::encode_all(raw.as_slice(), 3).unwrap();
        assert!(decode_manifest(&broken).is_err());
        assert_eq!(frame_range(&[40, 90], 1).unwrap(), (40, 90));
    }

    #[test]
    fn decode_manifest_rejects_out_of_bounds_extents_and_bad_frame_ends() {
        let bad_seg_idx = Manifest {
            manifest_uuid: [1u8; 16],
            virtual_size: 8192,
            created_unix_sec: 1,
            segments: vec![SegEntry {
                seg_uuid: [2u8; 16],
                page_count: 2,
                frame_end_offsets: vec![50],
            }],
            extents: vec![ExtentRun {
                start_page: 0,
                page_len: 1,
                seg_idx: 3,
                start_slot: 0,
            }],
        };
        assert!(decode_manifest(&encode_manifest(&bad_seg_idx).unwrap()).is_err());

        let bad_frames = Manifest {
            manifest_uuid: [1u8; 16],
            virtual_size: 8192,
            created_unix_sec: 1,
            segments: vec![SegEntry {
                seg_uuid: [2u8; 16],
                page_count: 20,
                frame_end_offsets: vec![100, 90],
            }],
            extents: Vec::new(),
        };
        assert!(decode_manifest(&encode_manifest(&bad_frames).unwrap()).is_err());
    }
}
