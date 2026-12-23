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

//! 4 KiB WAL blocks, record codec, group-commit packing, and Checkpoint payload.

use std::io::Read;

use crate::backend::overlay::format::crc32c;
use crate::backend::s3pool::pagetable::{ExtentRun, L2_PAGES};
use crate::backend::s3pool::pool::{PoolIo, BLOCK_SIZE, CHECKPOINT_BYTES};
use crate::core::{Error, Result};

pub const WAL_MAGIC: u32 = 0x4342_574C;
pub const WAL_HEADER_LEN: usize = 32;
pub const WAL_PAYLOAD_MAX: usize = 4064;
pub const FLAG_BATCH_BEGIN: u16 = 1;
pub const FLAG_BATCH_COMMIT: u16 = 2;
pub const CKPT_MAGIC: &[u8; 8] = b"CBCKPT01";
pub const CLEAN_MAGIC: &[u8; 8] = b"CBCLEAN1";
pub const CKPT_VERSION: u32 = 2;
const CKPT_CODEC_RAW: u8 = 0;
const CKPT_CODEC_ZSTD: u8 = 1;
const CKPT_HEADER_LEN: usize = 8 + 4 + 1;
const MAX_CKPT_UNCOMPRESSED: usize = 256 * 1024 * 1024;
const L2_BYTES: usize = L2_PAGES * 8;
const MIN_VOL_RECORD_BYTES: usize = 8 + 2 + 1 + 8 + 5 * 4 + 1; // 40 (41 for 1-char name)
const MIN_SNAP_RECORD_BYTES: usize = 2 + 1 + 8 + 5 * 4; // 31 (32 for 1-char name)
const MIN_PINNED_SEG_BYTES: usize = 4 + 16 + 4 + 4; // 28
const MIN_REMOTE_SEG_BYTES: usize = 4 + 16 + 4 + 4 + 1; // 29

pub const TAG_CREATE_VOLUME: u8 = 0x01;
pub const TAG_DELETE_VOLUME: u8 = 0x02;
pub const TAG_PUT_PTES: u8 = 0x03;
pub const TAG_ZERO_RANGE: u8 = 0x04;
pub const TAG_SEAL_SNAPSHOT: u8 = 0x05;
pub const TAG_CLONE_LOCAL: u8 = 0x06;
pub const TAG_DELETE_LOCAL_SNAP: u8 = 0x07;
pub const TAG_MARK_SEG_UPLOADED: u8 = 0x08;
pub const TAG_DROP_LOCAL_SEG: u8 = 0x09;
pub const TAG_REGISTER_REMOTE: u8 = 0x0A;
pub const TAG_RESIZE_VOLUME: u8 = 0x0B;
pub const TAG_SEAL_VOLUME: u8 = 0x0C;
pub const TAG_SET_READONLY: u8 = 0x0D;
pub const TAG_RENAME_VOLUME: u8 = 0x0E;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum VolumeRole {
    Data = 0,
    Rootfs = 1,
    Memory = 2,
}

impl VolumeRole {
    pub fn parse(value: &str) -> Result<Self> {
        match value {
            "data" => Ok(Self::Data),
            "rootfs" => Ok(Self::Rootfs),
            "memory" => Ok(Self::Memory),
            other => Err(Error::einval(format!(
                "role must be rootfs, memory, or data, not '{other}'"
            ))),
        }
    }

    pub fn as_str(self) -> &'static str {
        match self {
            Self::Data => "data",
            Self::Rootfs => "rootfs",
            Self::Memory => "memory",
        }
    }

    pub fn from_u8(v: u8) -> Result<Self> {
        match v {
            0 => Ok(Self::Data),
            1 => Ok(Self::Rootfs),
            2 => Ok(Self::Memory),
            _ => Err(Error::eio("invalid volume role")),
        }
    }
}

#[derive(Clone, Debug)]
pub struct NewLocalSeg {
    pub local_seg_id: u32,
    pub seg_uuid: [u8; 16],
    pub blk_ids: Vec<u32>,
}

#[derive(Clone, Debug)]
pub struct UploadedSegRec {
    pub local_seg_id: u32,
    pub seg_uuid: [u8; 16],
    pub frame_ends: Vec<u32>,
    pub origin_manifest_uuid: Option<[u8; 16]>,
}

#[derive(Clone, Debug)]
pub enum WalRecord {
    CreateVolume {
        vol_id: u64,
        name: String,
        role: VolumeRole,
        virtual_size: u64,
        origin_snap_ids: Vec<String>,
        origin_manifest_uuids: Vec<[u8; 16]>,
        extents: Vec<ExtentRun>,
        pinned_local_segs: Vec<u32>,
        readonly: bool,
    },
    DeleteVolume {
        vol_id: u64,
    },
    PutPtes {
        vol_id: u64,
        ptes: Vec<(u64, u32)>,
    },
    ZeroRange {
        vol_id: u64,
        start_page: u64,
        page_len: u64,
    },
    SealSnapshot {
        vol_id: u64,
        snap_id: String,
        new_local_segs: Vec<NewLocalSeg>,
        sealed_runs: Vec<ExtentRun>,
    },
    CloneLocal {
        src_snap_id: String,
        dst_vol_id: u64,
        dst_name: String,
        role: VolumeRole,
        readonly: bool,
    },
    DeleteLocalSnap {
        snap_id: String,
    },
    MarkSegUploaded {
        segs: Vec<UploadedSegRec>,
    },
    DropLocalSeg {
        local_seg_id: u32,
    },
    RegisterRemote {
        segs: Vec<RemoteSegRec>,
    },
    ResizeVolume {
        vol_id: u64,
        virtual_size: u64,
    },
    SealVolume {
        vol_id: u64,
        new_local_segs: Vec<NewLocalSeg>,
        sealed_runs: Vec<ExtentRun>,
    },
    SetReadonly {
        vol_id: u64,
        readonly: bool,
    },
    RenameVolume {
        vol_id: u64,
        new_name: String,
    },
}

#[derive(Clone, Debug)]
pub struct RemoteSegRec {
    pub local_seg_id: u32,
    pub seg_uuid: [u8; 16],
    pub page_count: u32,
    pub frame_ends: Vec<u32>,
    pub origin_manifest_uuid: Option<[u8; 16]>,
}

#[derive(Clone, Debug)]
pub struct VolumeRecord {
    pub vol_id: u64,
    pub name: String,
    pub role: VolumeRole,
    pub virtual_size: u64,
    pub origin_snap_ids: Vec<String>,
    pub origin_manifest_uuids: Vec<[u8; 16]>,
    pub attach_max_seg_id: u32,
    pub extents: Vec<ExtentRun>,
    pub expanded_l2: Vec<(u32, Vec<u64>)>,
    pub pinned_local_segs: Vec<u32>,
    pub readonly: bool,
}

#[derive(Clone, Debug)]
pub struct LocalSnapRecord {
    pub snap_id: String,
    pub role: VolumeRole,
    pub virtual_size: u64,
    pub origin_snap_ids: Vec<String>,
    pub origin_manifest_uuids: Vec<[u8; 16]>,
    pub attach_max_seg_id: u32,
    pub extents: Vec<ExtentRun>,
    pub expanded_l2: Vec<(u32, Vec<u64>)>,
    pub pinned_local_segs: Vec<u32>,
}

#[derive(Clone, Debug)]
pub struct PinnedSegmentRecord {
    pub local_seg_id: u32,
    pub seg_uuid: [u8; 16],
    pub pin_refs: u32,
    pub blk_ids: Vec<u32>,
}

#[derive(Clone, Debug)]
pub struct Checkpoint {
    pub sb_gen: u64,
    pub ckpt_wal_seq: u64,
    pub next_vol_id: u64,
    pub next_local_seg_id: u32,
    pub volumes: Vec<VolumeRecord>,
    pub snaps: Vec<LocalSnapRecord>,
    pub pinned: Vec<PinnedSegmentRecord>,
    pub remote: Vec<RemoteSegRec>,
}

pub struct Enc {
    pub buf: Vec<u8>,
}

impl Enc {
    pub fn new() -> Self {
        Self { buf: Vec::new() }
    }

    pub fn u8(&mut self, v: u8) {
        self.buf.push(v);
    }

    pub fn u16(&mut self, v: u16) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn u32(&mut self, v: u32) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn u64(&mut self, v: u64) {
        self.buf.extend_from_slice(&v.to_le_bytes());
    }

    pub fn bytes(&mut self, v: &[u8]) {
        self.buf.extend_from_slice(v);
    }

    pub fn str(&mut self, v: &str) -> Result<()> {
        if v.len() > u16::MAX as usize {
            return Err(Error::einval("string is too long"));
        }
        self.u16(v.len() as u16);
        self.bytes(v.as_bytes());
        Ok(())
    }
}

pub struct Dec<'a> {
    buf: &'a [u8],
    off: usize,
}

impl<'a> Dec<'a> {
    pub fn new(buf: &'a [u8]) -> Self {
        Self { buf, off: 0 }
    }

    fn need(&self, n: usize) -> Result<()> {
        if self.off + n > self.buf.len() {
            Err(Error::eio("truncated wal/checkpoint payload"))
        } else {
            Ok(())
        }
    }

    pub fn u8(&mut self) -> Result<u8> {
        self.need(1)?;
        let v = self.buf[self.off];
        self.off += 1;
        Ok(v)
    }

    pub fn u16(&mut self) -> Result<u16> {
        self.need(2)?;
        let v = u16::from_le_bytes(self.buf[self.off..self.off + 2].try_into().unwrap());
        self.off += 2;
        Ok(v)
    }

    pub fn u32(&mut self) -> Result<u32> {
        self.need(4)?;
        let v = u32::from_le_bytes(self.buf[self.off..self.off + 4].try_into().unwrap());
        self.off += 4;
        Ok(v)
    }

    pub fn u64(&mut self) -> Result<u64> {
        self.need(8)?;
        let v = u64::from_le_bytes(self.buf[self.off..self.off + 8].try_into().unwrap());
        self.off += 8;
        Ok(v)
    }

    pub fn arr16(&mut self) -> Result<[u8; 16]> {
        self.need(16)?;
        let v = self.buf[self.off..self.off + 16].try_into().unwrap();
        self.off += 16;
        Ok(v)
    }

    pub fn str(&mut self) -> Result<String> {
        let n = self.u16()? as usize;
        self.need(n)?;
        let s = std::str::from_utf8(&self.buf[self.off..self.off + n])
            .map_err(|_| Error::eio("invalid utf8 in wal/checkpoint"))?
            .to_string();
        self.off += n;
        Ok(s)
    }

    pub fn remaining(&self) -> usize {
        self.buf.len().saturating_sub(self.off)
    }

    pub fn skip(&mut self, n: usize) -> Result<()> {
        self.need(n)?;
        self.off += n;
        Ok(())
    }
}

fn encode_runs(enc: &mut Enc, runs: &[ExtentRun]) {
    enc.u32(runs.len() as u32);
    for run in runs {
        enc.u64(run.start_page);
        enc.u32(run.page_len);
        enc.u32(run.seg_idx);
        enc.u32(run.start_slot);
    }
}

fn read_checked_count(dec: &mut Dec<'_>, min_elem_bytes: usize, label: &str) -> Result<usize> {
    let n = dec.u32()? as usize;
    let need = n
        .checked_mul(min_elem_bytes)
        .ok_or_else(|| Error::eio(format!("{label} count overflow")))?;
    if need > dec.remaining() {
        return Err(Error::eio(format!("{label} count exceeds payload size")));
    }
    Ok(n)
}

fn decode_runs(dec: &mut Dec<'_>) -> Result<Vec<ExtentRun>> {
    let n = read_checked_count(dec, 20, "extent runs")?;
    let mut runs = Vec::with_capacity(n);
    for _ in 0..n {
        runs.push(ExtentRun {
            start_page: dec.u64()?,
            page_len: dec.u32()?,
            seg_idx: dec.u32()?,
            start_slot: dec.u32()?,
        });
    }
    Ok(runs)
}

fn encode_strings(enc: &mut Enc, items: &[String]) -> Result<()> {
    enc.u32(items.len() as u32);
    for item in items {
        enc.str(item)?;
    }
    Ok(())
}

fn decode_strings(dec: &mut Dec<'_>) -> Result<Vec<String>> {
    let n = read_checked_count(dec, 4, "strings")?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(dec.str()?);
    }
    Ok(out)
}

fn encode_uuids(enc: &mut Enc, items: &[[u8; 16]]) {
    enc.u32(items.len() as u32);
    for item in items {
        enc.bytes(item);
    }
}

fn decode_uuids(dec: &mut Dec<'_>) -> Result<Vec<[u8; 16]>> {
    let n = read_checked_count(dec, 16, "uuids")?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(dec.arr16()?);
    }
    Ok(out)
}

fn encode_u32s(enc: &mut Enc, items: &[u32]) {
    enc.u32(items.len() as u32);
    for item in items {
        enc.u32(*item);
    }
}

fn decode_u32s(dec: &mut Dec<'_>) -> Result<Vec<u32>> {
    let n = read_checked_count(dec, 4, "u32s")?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        out.push(dec.u32()?);
    }
    Ok(out)
}

fn encode_opt_uuid(enc: &mut Enc, v: Option<[u8; 16]>) {
    match v {
        Some(id) => {
            enc.u8(1);
            enc.bytes(&id);
        }
        None => enc.u8(0),
    }
}

fn decode_opt_uuid(dec: &mut Dec<'_>) -> Result<Option<[u8; 16]>> {
    match dec.u8()? {
        0 => Ok(None),
        1 => Ok(Some(dec.arr16()?)),
        other => Err(Error::eio(format!("invalid optional uuid tag {other}"))),
    }
}

fn encode_l2(enc: &mut Enc, pages: &[(u32, Vec<u64>)], budget: &mut usize) -> Result<()> {
    enc.u32(pages.len() as u32);
    for (idx, entries) in pages {
        if entries.len() != L2_PAGES {
            return Err(Error::einval("invalid checkpoint l2 page length"));
        }
        let non_zero = entries.iter().filter(|&&e| e != 0).count();
        // Sparse entry is (slot: u16, pte: u64) = 10 bytes + 2-byte count.
        // Use sparse encoding whenever it beats the 4096-byte dense array.
        let sparse_bytes = non_zero * 10 + 2;
        *budget = budget
            .checked_sub(5 + sparse_bytes.min(L2_BYTES))
            .ok_or_else(checkpoint_too_large)?;
        enc.u32(*idx);
        if sparse_bytes < L2_BYTES {
            enc.u8(0); // sparse
            enc.u16(non_zero as u16);
            for (slot, &e) in entries.iter().enumerate() {
                if e != 0 {
                    enc.u16(slot as u16);
                    enc.u64(e);
                }
            }
        } else {
            enc.u8(1); // dense
            for e in entries {
                enc.u64(*e);
            }
        }
    }
    Ok(())
}

fn decode_l2(dec: &mut Dec<'_>, pages_left: &mut usize) -> Result<Vec<(u32, Vec<u64>)>> {
    let n = read_checked_count(dec, 7, "l2 pages")?;
    // Seven bytes can expand to a whole 4 KiB page. Check the aggregate
    // across all volumes and snapshots before reserving even the outer Vec.
    *pages_left = pages_left
        .checked_sub(n)
        .ok_or_else(|| Error::eio("expanded checkpoint l2 pages exceed limit"))?;
    let mut out = Vec::with_capacity(n);
    for _ in 0..n {
        let idx = dec.u32()?;
        let mode = dec.u8()?;
        let mut entries = vec![0u64; L2_PAGES];
        match mode {
            0 => {
                let count = dec.u16()? as usize;
                if count > L2_PAGES {
                    return Err(Error::eio("sparse l2 count exceeds 512"));
                }
                if count * 10 > dec.remaining() {
                    return Err(Error::eio("sparse l2 entries exceed payload size"));
                }
                for _ in 0..count {
                    let slot = dec.u16()? as usize;
                    if slot >= L2_PAGES {
                        return Err(Error::eio("sparse l2 slot out of range"));
                    }
                    entries[slot] = dec.u64()?;
                }
            }
            1 => {
                if L2_BYTES > dec.remaining() {
                    return Err(Error::eio("dense l2 entries exceed payload size"));
                }
                for entry in &mut entries {
                    *entry = dec.u64()?;
                }
            }
            other => return Err(Error::eio(format!("unknown l2 encoding mode {other}"))),
        }
        out.push((idx, entries));
    }
    Ok(out)
}

pub fn encode_record(rec: &WalRecord) -> Result<Vec<u8>> {
    let mut payload = Enc::new();
    let tag = match rec {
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
            payload.u64(*vol_id);
            payload.str(name)?;
            payload.u8(*role as u8);
            payload.u64(*virtual_size);
            encode_strings(&mut payload, origin_snap_ids)?;
            encode_uuids(&mut payload, origin_manifest_uuids);
            encode_runs(&mut payload, extents);
            encode_u32s(&mut payload, pinned_local_segs);
            payload.u8(u8::from(*readonly));
            TAG_CREATE_VOLUME
        }
        WalRecord::DeleteVolume { vol_id } => {
            payload.u64(*vol_id);
            TAG_DELETE_VOLUME
        }
        WalRecord::PutPtes { vol_id, ptes } => {
            payload.u64(*vol_id);
            payload.u32(ptes.len() as u32);
            for (page, blk) in ptes {
                payload.u64(*page);
                payload.u32(*blk);
            }
            TAG_PUT_PTES
        }
        WalRecord::ZeroRange {
            vol_id,
            start_page,
            page_len,
        } => {
            payload.u64(*vol_id);
            payload.u64(*start_page);
            payload.u64(*page_len);
            TAG_ZERO_RANGE
        }
        WalRecord::SealSnapshot {
            vol_id,
            snap_id,
            new_local_segs,
            sealed_runs,
        } => {
            payload.u64(*vol_id);
            payload.str(snap_id)?;
            payload.u32(new_local_segs.len() as u32);
            for seg in new_local_segs {
                payload.u32(seg.local_seg_id);
                payload.bytes(&seg.seg_uuid);
                encode_u32s(&mut payload, &seg.blk_ids);
            }
            encode_runs(&mut payload, sealed_runs);
            TAG_SEAL_SNAPSHOT
        }
        WalRecord::CloneLocal {
            src_snap_id,
            dst_vol_id,
            dst_name,
            role,
            readonly,
        } => {
            payload.str(src_snap_id)?;
            payload.u64(*dst_vol_id);
            payload.str(dst_name)?;
            payload.u8(*role as u8);
            payload.u8(u8::from(*readonly));
            TAG_CLONE_LOCAL
        }
        WalRecord::DeleteLocalSnap { snap_id } => {
            payload.str(snap_id)?;
            TAG_DELETE_LOCAL_SNAP
        }
        WalRecord::MarkSegUploaded { segs } => {
            payload.u32(segs.len() as u32);
            for seg in segs {
                payload.u32(seg.local_seg_id);
                payload.bytes(&seg.seg_uuid);
                encode_u32s(&mut payload, &seg.frame_ends);
                encode_opt_uuid(&mut payload, seg.origin_manifest_uuid);
            }
            TAG_MARK_SEG_UPLOADED
        }
        WalRecord::DropLocalSeg { local_seg_id } => {
            payload.u32(*local_seg_id);
            TAG_DROP_LOCAL_SEG
        }
        WalRecord::RegisterRemote { segs } => {
            payload.u32(segs.len() as u32);
            for seg in segs {
                payload.u32(seg.local_seg_id);
                payload.bytes(&seg.seg_uuid);
                payload.u32(seg.page_count);
                encode_u32s(&mut payload, &seg.frame_ends);
                encode_opt_uuid(&mut payload, seg.origin_manifest_uuid);
            }
            TAG_REGISTER_REMOTE
        }
        WalRecord::ResizeVolume {
            vol_id,
            virtual_size,
        } => {
            payload.u64(*vol_id);
            payload.u64(*virtual_size);
            TAG_RESIZE_VOLUME
        }
        WalRecord::SealVolume {
            vol_id,
            new_local_segs,
            sealed_runs,
        } => {
            payload.u64(*vol_id);
            payload.u32(new_local_segs.len() as u32);
            for seg in new_local_segs {
                payload.u32(seg.local_seg_id);
                payload.bytes(&seg.seg_uuid);
                encode_u32s(&mut payload, &seg.blk_ids);
            }
            encode_runs(&mut payload, sealed_runs);
            TAG_SEAL_VOLUME
        }
        WalRecord::SetReadonly { vol_id, readonly } => {
            payload.u64(*vol_id);
            payload.u8(u8::from(*readonly));
            TAG_SET_READONLY
        }
        WalRecord::RenameVolume { vol_id, new_name } => {
            payload.u64(*vol_id);
            payload.str(new_name)?;
            TAG_RENAME_VOLUME
        }
    };
    let mut out = Enc::new();
    out.u8(tag);
    out.u32(payload.buf.len() as u32);
    out.bytes(&payload.buf);
    Ok(out.buf)
}

pub fn decode_record(buf: &[u8]) -> Result<(WalRecord, usize)> {
    let mut dec = Dec::new(buf);
    let tag = dec.u8()?;
    let len = dec.u32()? as usize;
    if dec.remaining() < len {
        return Err(Error::eio("truncated wal record"));
    }
    let payload = &buf[5..5 + len];
    let mut p = Dec::new(payload);
    let rec = match tag {
        TAG_CREATE_VOLUME => WalRecord::CreateVolume {
            vol_id: p.u64()?,
            name: p.str()?,
            role: VolumeRole::from_u8(p.u8()?)?,
            virtual_size: p.u64()?,
            origin_snap_ids: decode_strings(&mut p)?,
            origin_manifest_uuids: decode_uuids(&mut p)?,
            extents: decode_runs(&mut p)?,
            pinned_local_segs: decode_u32s(&mut p)?,
            readonly: if p.remaining() == 0 {
                false
            } else {
                p.u8()? != 0
            },
        },
        TAG_DELETE_VOLUME => WalRecord::DeleteVolume { vol_id: p.u64()? },
        TAG_PUT_PTES => {
            let vol_id = p.u64()?;
            let n = read_checked_count(&mut p, 12, "put_ptes")?;
            let mut ptes = Vec::with_capacity(n);
            for _ in 0..n {
                ptes.push((p.u64()?, p.u32()?));
            }
            WalRecord::PutPtes { vol_id, ptes }
        }
        TAG_ZERO_RANGE => WalRecord::ZeroRange {
            vol_id: p.u64()?,
            start_page: p.u64()?,
            page_len: p.u64()?,
        },
        TAG_SEAL_SNAPSHOT => {
            let vol_id = p.u64()?;
            let snap_id = p.str()?;
            let n = read_checked_count(&mut p, 24, "seal_snapshot segs")?;
            let mut new_local_segs = Vec::with_capacity(n);
            for _ in 0..n {
                new_local_segs.push(NewLocalSeg {
                    local_seg_id: p.u32()?,
                    seg_uuid: p.arr16()?,
                    blk_ids: decode_u32s(&mut p)?,
                });
            }
            WalRecord::SealSnapshot {
                vol_id,
                snap_id,
                new_local_segs,
                sealed_runs: decode_runs(&mut p)?,
            }
        }
        TAG_CLONE_LOCAL => WalRecord::CloneLocal {
            src_snap_id: p.str()?,
            dst_vol_id: p.u64()?,
            dst_name: p.str()?,
            role: VolumeRole::from_u8(p.u8()?)?,
            readonly: if p.remaining() == 0 {
                false
            } else {
                p.u8()? != 0
            },
        },
        TAG_DELETE_LOCAL_SNAP => WalRecord::DeleteLocalSnap { snap_id: p.str()? },
        TAG_MARK_SEG_UPLOADED => {
            let n = read_checked_count(&mut p, 25, "mark_seg_uploaded")?;
            let mut segs = Vec::with_capacity(n);
            for _ in 0..n {
                segs.push(UploadedSegRec {
                    local_seg_id: p.u32()?,
                    seg_uuid: p.arr16()?,
                    frame_ends: decode_u32s(&mut p)?,
                    origin_manifest_uuid: decode_opt_uuid(&mut p)?,
                });
            }
            WalRecord::MarkSegUploaded { segs }
        }
        TAG_DROP_LOCAL_SEG => WalRecord::DropLocalSeg {
            local_seg_id: p.u32()?,
        },
        TAG_REGISTER_REMOTE => {
            let n = read_checked_count(&mut p, MIN_REMOTE_SEG_BYTES, "register_remote")?;
            let mut segs = Vec::with_capacity(n);
            for _ in 0..n {
                segs.push(RemoteSegRec {
                    local_seg_id: p.u32()?,
                    seg_uuid: p.arr16()?,
                    page_count: p.u32()?,
                    frame_ends: decode_u32s(&mut p)?,
                    origin_manifest_uuid: decode_opt_uuid(&mut p)?,
                });
            }
            WalRecord::RegisterRemote { segs }
        }
        TAG_RESIZE_VOLUME => WalRecord::ResizeVolume {
            vol_id: p.u64()?,
            virtual_size: p.u64()?,
        },
        TAG_SEAL_VOLUME => {
            let vol_id = p.u64()?;
            let n = read_checked_count(&mut p, 24, "seal_volume segs")?;
            let mut new_local_segs = Vec::with_capacity(n);
            for _ in 0..n {
                new_local_segs.push(NewLocalSeg {
                    local_seg_id: p.u32()?,
                    seg_uuid: p.arr16()?,
                    blk_ids: decode_u32s(&mut p)?,
                });
            }
            WalRecord::SealVolume {
                vol_id,
                new_local_segs,
                sealed_runs: decode_runs(&mut p)?,
            }
        }
        TAG_SET_READONLY => WalRecord::SetReadonly {
            vol_id: p.u64()?,
            readonly: p.u8()? != 0,
        },
        TAG_RENAME_VOLUME => WalRecord::RenameVolume {
            vol_id: p.u64()?,
            new_name: p.str()?,
        },
        _ => return Err(Error::eio(format!("unknown wal tag {tag}"))),
    };
    if p.remaining() != 0 {
        return Err(Error::eio("trailing bytes in wal record"));
    }
    Ok((rec, 5 + len))
}

pub fn encode_records(records: &[WalRecord]) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    for rec in records {
        out.extend_from_slice(&encode_record(rec)?);
    }
    Ok(out)
}

pub fn decode_records(buf: &[u8]) -> Result<Vec<WalRecord>> {
    let mut off = 0;
    let mut out = Vec::new();
    while off < buf.len() {
        let (rec, n) = decode_record(&buf[off..])?;
        out.push(rec);
        off += n;
    }
    Ok(out)
}

pub fn pack_wal_blocks(
    payload: &[u8],
    mut wal_seq: u64,
    batch_id: u64,
    pool_uuid_lo: u32,
) -> Vec<(u64, [u8; 4096])> {
    let mut blocks = Vec::new();
    let mut off = 0;
    if payload.is_empty() {
        let mut block = [0u8; 4096];
        write_header(
            &mut block,
            wal_seq,
            batch_id,
            FLAG_BATCH_BEGIN | FLAG_BATCH_COMMIT,
            0,
            pool_uuid_lo,
        );
        blocks.push((wal_seq, block));
        return blocks;
    }
    while off < payload.len() {
        let chunk = (payload.len() - off).min(WAL_PAYLOAD_MAX);
        let mut flags = 0u16;
        if off == 0 {
            flags |= FLAG_BATCH_BEGIN;
        }
        if off + chunk == payload.len() {
            flags |= FLAG_BATCH_COMMIT;
        }
        let mut block = [0u8; 4096];
        block[WAL_HEADER_LEN..WAL_HEADER_LEN + chunk].copy_from_slice(&payload[off..off + chunk]);
        write_header(
            &mut block,
            wal_seq,
            batch_id,
            flags,
            chunk as u16,
            pool_uuid_lo,
        );
        blocks.push((wal_seq, block));
        wal_seq += 1;
        off += chunk;
    }
    blocks
}

fn write_header(
    block: &mut [u8; 4096],
    wal_seq: u64,
    batch_id: u64,
    flags: u16,
    payload_len: u16,
    pool_uuid_lo: u32,
) {
    block[0..4].copy_from_slice(&WAL_MAGIC.to_le_bytes());
    block[4..8].copy_from_slice(&0u32.to_le_bytes());
    block[8..16].copy_from_slice(&wal_seq.to_le_bytes());
    block[16..24].copy_from_slice(&batch_id.to_le_bytes());
    block[24..26].copy_from_slice(&flags.to_le_bytes());
    block[26..28].copy_from_slice(&payload_len.to_le_bytes());
    block[28..32].copy_from_slice(&pool_uuid_lo.to_le_bytes());
    let crc = crc32c(block);
    block[4..8].copy_from_slice(&crc.to_le_bytes());
}

#[derive(Clone, Debug)]
pub struct WalBlockView {
    pub wal_seq: u64,
    pub batch_id: u64,
    pub flags: u16,
    pub payload: Vec<u8>,
}

pub fn decode_wal_block(block: &[u8; 4096], pool_uuid_lo: u32) -> Option<WalBlockView> {
    let magic = u32::from_le_bytes(block[0..4].try_into().ok()?);
    if magic != WAL_MAGIC {
        return None;
    }
    let stored = u32::from_le_bytes(block[4..8].try_into().ok()?);
    let mut copy = *block;
    copy[4..8].copy_from_slice(&0u32.to_le_bytes());
    if crc32c(&copy) != stored {
        return None;
    }
    let uuid_lo = u32::from_le_bytes(block[28..32].try_into().ok()?);
    if uuid_lo != pool_uuid_lo {
        return None;
    }
    let payload_len = u16::from_le_bytes(block[26..28].try_into().ok()?) as usize;
    if payload_len > WAL_PAYLOAD_MAX {
        return None;
    }
    Some(WalBlockView {
        wal_seq: u64::from_le_bytes(block[8..16].try_into().ok()?),
        batch_id: u64::from_le_bytes(block[16..24].try_into().ok()?),
        flags: u16::from_le_bytes(block[24..26].try_into().ok()?),
        payload: block[WAL_HEADER_LEN..WAL_HEADER_LEN + payload_len].to_vec(),
    })
}

pub fn wal_pwrite(
    io: &dyn PoolIo,
    wal_off: u64,
    wal_bytes: u64,
    mut rel: u64,
    data: &[u8],
) -> Result<()> {
    let mut written = 0usize;
    while written < data.len() {
        let pos = rel % wal_bytes;
        let chunk = ((wal_bytes - pos) as usize).min(data.len() - written);
        io.pwrite_at(&data[written..written + chunk], wal_off + pos)
            .map_err(|e| Error::from_io("write wal", e))?;
        written += chunk;
        rel += chunk as u64;
    }
    Ok(())
}

pub fn wal_pread_block(
    io: &dyn PoolIo,
    wal_off: u64,
    wal_bytes: u64,
    rel: u64,
) -> Result<[u8; 4096]> {
    let pos = rel % wal_bytes;
    let mut block = [0u8; 4096];
    io.pread_at(&mut block, wal_off + pos)
        .map_err(|e| Error::from_io("read wal", e))?;
    Ok(block)
}

fn checkpoint_too_large() -> Error {
    Error::new(
        libc::ENOSPC,
        "uncompressed checkpoint exceeds 256 MiB limit",
    )
}

// Charge all fixed-width fields and variable-length arrays by length before
// allocating a body or scanning any PTEs. Only the sparse/dense L2 encoding
// is data-dependent; encode_l2 charges that as it chooses each page's mode.
fn checkpoint_l2_budget(ckpt: &Checkpoint, max_body: usize) -> Result<usize> {
    let mut remaining = max_body;
    let mut charge = |count: usize, width: usize| -> Result<()> {
        remaining = remaining
            .checked_sub(count.saturating_mul(width))
            .ok_or_else(checkpoint_too_large)?;
        Ok(())
    };
    charge(1, 3 * 8 + 4 + 4 * 4)?; // counters and four top-level Vec lengths
    charge(ckpt.volumes.len(), MIN_VOL_RECORD_BYTES)?;
    charge(ckpt.snaps.len(), MIN_SNAP_RECORD_BYTES)?;
    charge(ckpt.pinned.len(), MIN_PINNED_SEG_BYTES)?;
    charge(ckpt.remote.len(), MIN_REMOTE_SEG_BYTES)?;
    let mut pages_left = max_body / L2_BYTES;
    let mut table = |name: &str, ids: &[String], uuids, runs, pages, pins| -> Result<()> {
        pages_left = pages_left
            .checked_sub(pages)
            .ok_or_else(|| Error::new(libc::ENOSPC, "expanded checkpoint l2 pages exceed limit"))?;
        charge(name.len(), 1)?;
        for id in ids {
            charge(1, 2 + id.len())?;
        }
        charge(usize::from(!ids.is_empty()), 4)?; // attached segment boundary
        charge(uuids, 16)?;
        charge(runs, 20)?;
        charge(pins, 4)
    };
    for v in &ckpt.volumes {
        table(
            &v.name,
            &v.origin_snap_ids,
            v.origin_manifest_uuids.len(),
            v.extents.len(),
            v.expanded_l2.len(),
            v.pinned_local_segs.len(),
        )?;
    }
    for s in &ckpt.snaps {
        table(
            &s.snap_id,
            &s.origin_snap_ids,
            s.origin_manifest_uuids.len(),
            s.extents.len(),
            s.expanded_l2.len(),
            s.pinned_local_segs.len(),
        )?;
    }
    for seg in &ckpt.pinned {
        charge(seg.blk_ids.len(), 4)?;
    }
    for seg in &ckpt.remote {
        charge(seg.frame_ends.len(), 4)?;
        charge(usize::from(seg.origin_manifest_uuid.is_some()), 16)?;
    }
    Ok(remaining)
}

pub fn encode_checkpoint(ckpt: &Checkpoint) -> Result<Vec<u8>> {
    encode_checkpoint_with_limits(ckpt, MAX_CKPT_UNCOMPRESSED, CHECKPOINT_BYTES as usize)
}

fn encode_checkpoint_with_limits(
    ckpt: &Checkpoint,
    max_body: usize,
    slot: usize,
) -> Result<Vec<u8>> {
    let mut l2_budget = checkpoint_l2_budget(ckpt, max_body)?;
    let mut body = Enc::new();
    body.u64(ckpt.sb_gen);
    body.u64(ckpt.ckpt_wal_seq);
    body.u64(ckpt.next_vol_id);
    body.u32(ckpt.next_local_seg_id);
    body.u32(ckpt.volumes.len() as u32);
    for vol in &ckpt.volumes {
        body.u64(vol.vol_id);
        body.str(&vol.name)?;
        body.u8(vol.role as u8);
        body.u64(vol.virtual_size);
        encode_strings(&mut body, &vol.origin_snap_ids)?;
        encode_uuids(&mut body, &vol.origin_manifest_uuids);
        encode_runs(&mut body, &vol.extents);
        encode_l2(&mut body, &vol.expanded_l2, &mut l2_budget)?;
        encode_u32s(&mut body, &vol.pinned_local_segs);
        body.u8(u8::from(vol.readonly));
    }
    body.u32(ckpt.snaps.len() as u32);
    for snap in &ckpt.snaps {
        body.str(&snap.snap_id)?;
        body.u8(snap.role as u8);
        body.u64(snap.virtual_size);
        encode_strings(&mut body, &snap.origin_snap_ids)?;
        encode_uuids(&mut body, &snap.origin_manifest_uuids);
        encode_runs(&mut body, &snap.extents);
        encode_l2(&mut body, &snap.expanded_l2, &mut l2_budget)?;
        encode_u32s(&mut body, &snap.pinned_local_segs);
    }
    body.u32(ckpt.pinned.len() as u32);
    for seg in &ckpt.pinned {
        body.u32(seg.local_seg_id);
        body.bytes(&seg.seg_uuid);
        body.u32(seg.pin_refs);
        encode_u32s(&mut body, &seg.blk_ids);
    }
    body.u32(ckpt.remote.len() as u32);
    for seg in &ckpt.remote {
        body.u32(seg.local_seg_id);
        body.bytes(&seg.seg_uuid);
        body.u32(seg.page_count);
        encode_u32s(&mut body, &seg.frame_ends);
        encode_opt_uuid(&mut body, seg.origin_manifest_uuid);
    }

    // Only attached objects need a boundary. Keep the original record layout
    // so development checkpoints without this suffix can still be read.
    for vol in &ckpt.volumes {
        if !vol.origin_snap_ids.is_empty() {
            body.u32(vol.attach_max_seg_id);
        }
    }
    for snap in &ckpt.snaps {
        if !snap.origin_snap_ids.is_empty() {
            body.u32(snap.attach_max_seg_id);
        }
    }

    // Keep an exact guard even if a future field is missed in the preflight.
    if body.buf.len() > max_body {
        return Err(checkpoint_too_large());
    }
    debug_assert_eq!(body.buf.len(), max_body - l2_budget);
    let slot_error = || Error::new(libc::ENOSPC, "checkpoint exceeds 64 MiB slot");
    let max_payload = slot.checked_sub(CKPT_HEADER_LEN).ok_or_else(slot_error)?;
    let mut out = Enc::new();
    out.bytes(CKPT_MAGIC);
    out.u32(CKPT_VERSION);
    if body.buf.len() > 4096 {
        out.u8(CKPT_CODEC_ZSTD);
        // Stop as soon as compression cannot fit the slot or beat raw.
        let limit = (max_payload + 1).min(body.buf.len());
        let written = zstd::stream::read::Encoder::new(body.buf.as_slice(), 1)
            .map_err(|e| Error::eio(format!("zstd encode checkpoint: {e}")))?
            .take(limit as u64)
            .read_to_end(&mut out.buf)
            .map_err(|e| Error::eio(format!("zstd encode checkpoint: {e}")))?;
        if written < limit {
            return Ok(out.buf);
        }
        out.buf.truncate(CKPT_HEADER_LEN - 1);
    }
    if body.buf.len() > max_payload {
        return Err(slot_error());
    }
    out.u8(CKPT_CODEC_RAW);
    out.bytes(&body.buf);
    Ok(out.buf)
}

pub fn decode_checkpoint(buf: &[u8]) -> Result<Checkpoint> {
    decode_checkpoint_with_limits(buf, MAX_CKPT_UNCOMPRESSED, CHECKPOINT_BYTES as usize)
}

fn decode_checkpoint_with_limits(buf: &[u8], max_body: usize, slot: usize) -> Result<Checkpoint> {
    if buf.len() > slot {
        return Err(Error::eio("checkpoint exceeds slot"));
    }
    if buf.len() < CKPT_HEADER_LEN || &buf[0..8] != CKPT_MAGIC {
        return Err(Error::eio("bad checkpoint magic"));
    }
    let version = u32::from_le_bytes(buf[8..12].try_into().unwrap());
    if version != CKPT_VERSION {
        return Err(Error::eio("unsupported checkpoint version"));
    }
    let codec = buf[CKPT_HEADER_LEN - 1];
    let owned_body: Vec<u8>;
    let body_slice: &[u8] = match codec {
        CKPT_CODEC_RAW => &buf[CKPT_HEADER_LEN..],
        CKPT_CODEC_ZSTD => {
            let mut decoder = zstd::stream::Decoder::new(&buf[CKPT_HEADER_LEN..])
                .map_err(|e| Error::eio(format!("zstd decode checkpoint: {e}")))?;
            let read_error = |e| Error::eio(format!("zstd read checkpoint: {e}"));
            let mut raw = Vec::new();
            decoder
                .by_ref()
                .take(max_body as u64)
                .read_to_end(&mut raw)
                .map_err(read_error)?;
            // Probe separately: growing a full 256 MiB Vec by one byte may
            // otherwise double its allocation just to report overflow.
            if raw.len() == max_body && decoder.read(&mut [0]).map_err(read_error)? != 0 {
                return Err(Error::eio("decompressed checkpoint exceeds limit"));
            }
            owned_body = raw;
            &owned_body
        }
        other => return Err(Error::eio(format!("unsupported checkpoint codec {other}"))),
    };
    if body_slice.len() > max_body {
        return Err(Error::eio("uncompressed checkpoint exceeds limit"));
    }
    let mut pages_left = max_body / L2_BYTES;
    let mut dec = Dec::new(body_slice);
    let sb_gen = dec.u64()?;
    let ckpt_wal_seq = dec.u64()?;
    let next_vol_id = dec.u64()?;
    let next_local_seg_id = dec.u32()?;
    let vol_n = read_checked_count(&mut dec, MIN_VOL_RECORD_BYTES, "checkpoint volumes")?;
    let mut volumes = Vec::with_capacity(vol_n);
    for _ in 0..vol_n {
        volumes.push(VolumeRecord {
            vol_id: dec.u64()?,
            name: dec.str()?,
            role: VolumeRole::from_u8(dec.u8()?)?,
            virtual_size: dec.u64()?,
            origin_snap_ids: decode_strings(&mut dec)?,
            origin_manifest_uuids: decode_uuids(&mut dec)?,
            attach_max_seg_id: 0,
            extents: decode_runs(&mut dec)?,
            expanded_l2: decode_l2(&mut dec, &mut pages_left)?,
            pinned_local_segs: decode_u32s(&mut dec)?,
            readonly: dec.u8()? != 0,
        });
    }
    let snap_n = read_checked_count(&mut dec, MIN_SNAP_RECORD_BYTES, "checkpoint snaps")?;
    let mut snaps = Vec::with_capacity(snap_n);
    for _ in 0..snap_n {
        snaps.push(LocalSnapRecord {
            snap_id: dec.str()?,
            role: VolumeRole::from_u8(dec.u8()?)?,
            virtual_size: dec.u64()?,
            origin_snap_ids: decode_strings(&mut dec)?,
            origin_manifest_uuids: decode_uuids(&mut dec)?,
            attach_max_seg_id: 0,
            extents: decode_runs(&mut dec)?,
            expanded_l2: decode_l2(&mut dec, &mut pages_left)?,
            pinned_local_segs: decode_u32s(&mut dec)?,
        });
    }
    let pin_n = read_checked_count(&mut dec, MIN_PINNED_SEG_BYTES, "checkpoint pinned segs")?;
    let mut pinned = Vec::with_capacity(pin_n);
    for _ in 0..pin_n {
        pinned.push(PinnedSegmentRecord {
            local_seg_id: dec.u32()?,
            seg_uuid: dec.arr16()?,
            pin_refs: dec.u32()?,
            blk_ids: decode_u32s(&mut dec)?,
        });
    }
    let n = read_checked_count(&mut dec, MIN_REMOTE_SEG_BYTES, "checkpoint remote segs")?;
    let mut remote = Vec::with_capacity(n);
    for _ in 0..n {
        remote.push(RemoteSegRec {
            local_seg_id: dec.u32()?,
            seg_uuid: dec.arr16()?,
            page_count: dec.u32()?,
            frame_ends: decode_u32s(&mut dec)?,
            origin_manifest_uuid: decode_opt_uuid(&mut dec)?,
        });
    }
    if dec.remaining() != 0 {
        for vol in &mut volumes {
            if !vol.origin_snap_ids.is_empty() {
                vol.attach_max_seg_id = dec.u32()?;
            }
        }
        for snap in &mut snaps {
            if !snap.origin_snap_ids.is_empty() {
                snap.attach_max_seg_id = dec.u32()?;
            }
        }
    }
    if dec.remaining() != 0 {
        return Err(Error::eio("trailing bytes in checkpoint"));
    }
    Ok(Checkpoint {
        sb_gen,
        ckpt_wal_seq,
        next_vol_id,
        next_local_seg_id,
        volumes,
        snaps,
        pinned,
        remote,
    })
}

pub(super) fn encode_clean_cache(
    sb_gen: u64,
    frames: impl Iterator<Item = (u32, u32, Vec<u32>)>,
) -> Vec<u8> {
    let mut enc = Enc::new();
    enc.bytes(CLEAN_MAGIC);
    enc.u64(sb_gen);
    enc.u32(0); // payload bytes; an empty cache remains a 24-byte record
    for (seg, frame, blocks) in frames {
        if enc.buf.len() + 9 + blocks.len() * 4 + 4 > super::pool::CLEAN_SHUTDOWN_BYTES as usize {
            break;
        }
        enc.u32(seg);
        enc.u32(frame);
        enc.u8(blocks.len() as u8);
        for blk in blocks {
            enc.u32(blk);
        }
    }
    let payload_len = (enc.buf.len() - 20) as u32;
    enc.buf[16..20].copy_from_slice(&payload_len.to_le_bytes());
    let crc = crc32c(&enc.buf);
    enc.u32(crc);
    enc.buf
}

pub(super) fn decode_clean_cache(
    pool: &super::pool::Pool,
    sb_gen: u64,
    mut restore: impl FnMut(u32, u32, &[u32]),
) -> Result<()> {
    let header = pool.read_clean_cache(20)?;
    if &header[..8] != CLEAN_MAGIC || header[8..16] != sb_gen.to_le_bytes() {
        return Err(Error::eio("stale clean cache"));
    }
    let len = u32::from_le_bytes(header[16..20].try_into().unwrap()) as usize;
    let buf = pool.read_clean_cache(
        len.checked_add(24)
            .ok_or_else(|| Error::eio("cache size overflow"))?,
    )?;
    if buf[..20] != header || crc32c(&buf[..20 + len]).to_le_bytes() != buf[20 + len..] {
        return Err(Error::eio("invalid clean cache checksum"));
    }
    let mut dec = Dec::new(&buf[20..20 + len]);
    let mut blocks = [0u32; super::segment::PAGES_PER_FRAME as usize];
    while dec.remaining() > 0 {
        let seg = dec.u32()?;
        let frame = dec.u32()?;
        let count = dec.u8()? as usize;
        if count == 0 || count > blocks.len() {
            return Err(Error::eio("invalid clean cache frame size"));
        }
        for blk in &mut blocks[..count] {
            *blk = dec.u32()?;
        }
        restore(seg, frame, &blocks[..count]);
    }
    Ok(())
}

pub fn pool_uuid_lo(uuid: &[u8; 16]) -> u32 {
    u32::from_le_bytes(uuid[0..4].try_into().unwrap())
}

pub fn wal_block_count(wal_bytes: u64) -> u64 {
    wal_bytes / BLOCK_SIZE
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn record_and_block_roundtrip() {
        let rec = WalRecord::RenameVolume {
            vol_id: 9,
            new_name: "imported".into(),
        };
        let bytes = encode_record(&rec).unwrap();
        let (decoded, n) = decode_record(&bytes).unwrap();
        assert_eq!(n, bytes.len());
        match decoded {
            WalRecord::RenameVolume { vol_id, new_name } => {
                assert_eq!(vol_id, 9);
                assert_eq!(new_name, "imported");
            }
            other => panic!("unexpected {other:?}"),
        }
        let rec = WalRecord::PutPtes {
            vol_id: 9,
            ptes: vec![(3, 11), (4, 12)],
        };
        let bytes = encode_record(&rec).unwrap();
        let (decoded, n) = decode_record(&bytes).unwrap();
        assert_eq!(n, bytes.len());
        match decoded {
            WalRecord::PutPtes { vol_id, ptes } => {
                assert_eq!(vol_id, 9);
                assert_eq!(ptes, vec![(3, 11), (4, 12)]);
            }
            other => panic!("unexpected {other:?}"),
        }
        let packed = pack_wal_blocks(&bytes, 1, 7, 0xAABBCCDD);
        assert_eq!(packed.len(), 1);
        let view = decode_wal_block(&packed[0].1, 0xAABBCCDD).unwrap();
        assert_eq!(view.wal_seq, 1);
        assert_eq!(view.flags, FLAG_BATCH_BEGIN | FLAG_BATCH_COMMIT);
        let recs = decode_records(&view.payload).unwrap();
        assert_eq!(recs.len(), 1);
    }

    #[test]
    fn unknown_tags_and_extra_record_fields_are_rejected() {
        let mut bytes = encode_record(&WalRecord::MarkSegUploaded { segs: vec![] }).unwrap();
        assert_eq!(bytes[0], 0x08);
        assert!(decode_record(&bytes).is_ok());
        bytes[0] = u8::MAX;
        let err = decode_record(&bytes).unwrap_err();
        assert!(err.message.contains("unknown wal tag"));
        bytes[0] = TAG_MARK_SEG_UPLOADED;
        bytes[1..5].copy_from_slice(&5u32.to_le_bytes());
        bytes.push(0);
        assert!(decode_record(&bytes)
            .unwrap_err()
            .message
            .contains("trailing"));
    }

    #[test]
    fn torn_or_stale_block_is_rejected() {
        let packed = pack_wal_blocks(&[1, 2, 3], 4, 1, 1);
        let mut torn = packed[0].1;
        torn[100] ^= 0xff;
        assert!(decode_wal_block(&torn, 1).is_none());
        assert!(decode_wal_block(&packed[0].1, 2).is_none());
    }

    #[test]
    fn decode_checkpoint_rejects_inflated_counts_without_oom() {
        let mut enc = Enc::new();
        enc.bytes(CKPT_MAGIC);
        enc.u32(CKPT_VERSION);
        enc.u8(CKPT_CODEC_RAW);
        enc.u64(1); // sb_gen
        enc.u64(0); // ckpt_wal_seq
        enc.u64(1); // next_vol_id
        enc.u32(1); // next_local_seg_id
        enc.u32(u32::MAX); // absurd vol_n
        let err = decode_checkpoint(&enc.buf)
            .err()
            .expect("must reject inflated vol_n");
        assert_eq!(err.errno, libc::EIO);

        // Also test inflated PutPtes count in WAL record.
        let mut bad_rec = Enc::new();
        bad_rec.u8(TAG_PUT_PTES);
        bad_rec.u32(12); // payload len
        bad_rec.u64(1); // vol_id
        bad_rec.u32(u32::MAX); // absurd pte count
        let err = decode_record(&bad_rec.buf)
            .err()
            .expect("must reject inflated ptes");
        assert_eq!(err.errno, libc::EIO);
    }

    #[test]
    fn checkpoint_limits_include_header_and_apply_before_compression() {
        // Small limits exercise both sides of each boundary without allocating
        // hundreds of MiB. The larger case compresses to well below its slot.
        for (count, codec) in [(1, CKPT_CODEC_RAW), (4096, CKPT_CODEC_ZSTD)] {
            let ckpt = Checkpoint {
                sb_gen: 1,
                ckpt_wal_seq: 1,
                next_vol_id: 1,
                next_local_seg_id: 3,
                volumes: vec![],
                snaps: vec![],
                pinned: vec![PinnedSegmentRecord {
                    local_seg_id: 1,
                    seg_uuid: [1; 16],
                    pin_refs: 1,
                    blk_ids: vec![7; count],
                }],
                remote: vec![RemoteSegRec {
                    local_seg_id: 2,
                    seg_uuid: [2; 16],
                    page_count: 1,
                    frame_ends: vec![42],
                    origin_manifest_uuid: Some([3; 16]),
                }],
            };
            let mut encoded = encode_checkpoint(&ckpt).unwrap();
            assert_eq!(encoded[CKPT_HEADER_LEN - 1], codec);
            let slot = encoded.len();
            let body = 44 + 28 + 4 * count + 29 + 4 + 16;
            assert_eq!(
                encode_checkpoint_with_limits(&ckpt, body, slot).unwrap(),
                encoded
            );
            decode_checkpoint_with_limits(&encoded, body, slot).unwrap();
            let err = checkpoint_l2_budget(&ckpt, body - 1).unwrap_err();
            assert_eq!(err.errno, libc::ENOSPC);
            for (max_body, max_slot) in [(body - 1, slot), (body, slot - 1)] {
                let err = encode_checkpoint_with_limits(&ckpt, max_body, max_slot).unwrap_err();
                assert_eq!(err.errno, libc::ENOSPC);
                let err = decode_checkpoint_with_limits(&encoded, max_body, max_slot).unwrap_err();
                assert_eq!(err.errno, libc::EIO);
            }
            encoded[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
            let err = decode_checkpoint(&encoded).unwrap_err();
            assert!(err.message.contains("version"));
        }
    }

    #[test]
    fn checkpoint_l2_limit_is_shared_across_volumes_and_snapshots() {
        let mut ckpt = Checkpoint {
            sb_gen: 1,
            ckpt_wal_seq: 1,
            next_vol_id: 2,
            next_local_seg_id: 1,
            volumes: vec![VolumeRecord {
                vol_id: 1,
                name: "v".into(),
                role: VolumeRole::Data,
                virtual_size: 4096,
                origin_snap_ids: vec![],
                origin_manifest_uuids: vec![],
                attach_max_seg_id: 0,
                extents: vec![],
                expanded_l2: vec![(0, vec![0; L2_PAGES])],
                pinned_local_segs: vec![],
                readonly: false,
            }],
            snaps: vec![LocalSnapRecord {
                snap_id: "s".into(),
                role: VolumeRole::Data,
                virtual_size: 4096,
                origin_snap_ids: vec![],
                origin_manifest_uuids: vec![],
                attach_max_seg_id: 0,
                extents: vec![],
                expanded_l2: vec![(0, vec![0; L2_PAGES])],
                pinned_local_segs: vec![],
            }],
            pinned: vec![],
            remote: vec![],
        };
        let encoded = encode_checkpoint_with_limits(&ckpt, 2 * L2_BYTES, 1024).unwrap();
        decode_checkpoint_with_limits(&encoded, 2 * L2_BYTES, 1024).unwrap();
        let err = encode_checkpoint_with_limits(&ckpt, L2_BYTES, 1024).unwrap_err();
        assert_eq!(err.errno, libc::ENOSPC);
        let err = decode_checkpoint_with_limits(&encoded, L2_BYTES, 1024).unwrap_err();
        assert!(err.message.contains("expanded"));

        // The expanded page fits, but its dense encoding plus metadata does not.
        ckpt.snaps.clear();
        ckpt.volumes[0].expanded_l2[0].1.fill(1);
        let err = encode_checkpoint_with_limits(&ckpt, L2_BYTES, 1024).unwrap_err();
        assert_eq!(err.errno, libc::ENOSPC);
        assert!(err.message.contains("uncompressed"));
    }

    #[test]
    fn checkpoint_roundtrips_single_char_names_and_sparse_l2_pages() {
        // P1 #6 regression: 16 single-character empty volumes and snapshots must decode cleanly.
        let volumes: Vec<VolumeRecord> = (0..16u64)
            .map(|i| VolumeRecord {
                vol_id: i + 1,
                name: ((b'a' + i as u8) as char).to_string(),
                role: VolumeRole::Data,
                virtual_size: 4096,
                origin_snap_ids: Vec::new(),
                origin_manifest_uuids: Vec::new(),
                attach_max_seg_id: 0,
                extents: Vec::new(),
                expanded_l2: Vec::new(),
                pinned_local_segs: Vec::new(),
                readonly: false,
            })
            .collect();
        let snaps: Vec<LocalSnapRecord> = (0..16u8)
            .map(|i| LocalSnapRecord {
                snap_id: ((b'A' + i) as char).to_string(),
                role: VolumeRole::Data,
                virtual_size: 4096,
                origin_snap_ids: Vec::new(),
                origin_manifest_uuids: Vec::new(),
                attach_max_seg_id: 0,
                extents: Vec::new(),
                expanded_l2: Vec::new(),
                pinned_local_segs: Vec::new(),
            })
            .collect();
        let ckpt = Checkpoint {
            sb_gen: 1,
            ckpt_wal_seq: 10,
            next_vol_id: 17,
            next_local_seg_id: 1,
            volumes,
            snaps,
            pinned: Vec::new(),
            remote: Vec::new(),
        };
        let encoded = encode_checkpoint(&ckpt).unwrap();
        let decoded = decode_checkpoint(&encoded).unwrap();
        assert_eq!(decoded.volumes.len(), 16);
        assert_eq!(decoded.snaps.len(), 16);

        // P1 #7 regression: 16,384 sparse L2 pages (32 GiB virtual span, 1 page per 2 MiB)
        // previously exceeded the 64 MiB slot; with sparse L2 + zstd it must fit well under 1 MiB.
        let sparse_l2: Vec<(u32, Vec<u64>)> = (0..16_384u32)
            .map(|idx| {
                let mut entries = vec![0u64; 512];
                entries[0] = (idx as u64 + 1) | (1u64 << 62);
                (idx, entries)
            })
            .collect();
        let big_ckpt = Checkpoint {
            sb_gen: 2,
            ckpt_wal_seq: 20,
            next_vol_id: 2,
            next_local_seg_id: 1,
            volumes: vec![VolumeRecord {
                vol_id: 1,
                name: "mem-sparse".into(),
                role: VolumeRole::Memory,
                virtual_size: 32 * 1024 * 1024 * 1024,
                origin_snap_ids: Vec::new(),
                origin_manifest_uuids: Vec::new(),
                attach_max_seg_id: 0,
                extents: Vec::new(),
                expanded_l2: sparse_l2,
                pinned_local_segs: Vec::new(),
                readonly: false,
            }],
            snaps: Vec::new(),
            pinned: Vec::new(),
            remote: Vec::new(),
        };
        let big_encoded = encode_checkpoint(&big_ckpt).unwrap();
        assert!(
            big_encoded.len() < 1024 * 1024,
            "sparse 32 GiB checkpoint unexpectedly large: {} bytes",
            big_encoded.len()
        );
        let big_decoded = decode_checkpoint(&big_encoded).unwrap();
        assert_eq!(big_decoded.volumes[0].expanded_l2.len(), 16_384);
        assert_eq!(
            big_decoded.volumes[0].expanded_l2[16_383].1[0],
            16_384 | (1u64 << 62)
        );
    }
}
