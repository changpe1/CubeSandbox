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

//! Local 4 KiB block pool: Superblock A/B, allocator, pending-free, resize.

use std::collections::{HashMap, VecDeque};
use std::fs::{self, OpenOptions};
use std::io;
use std::os::fd::{AsRawFd, OwnedFd, RawFd};
use std::os::unix::fs::{FileTypeExt, OpenOptionsExt};
use std::path::Path;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

use crate::backend::overlay::format::crc32c;
use crate::core::{Error, Result};
use crate::io_util::{fdatasync_fd, pread_full, pwrite_full};

pub const BLOCK_SIZE: u64 = 4096;
pub const SUPERBLOCK_A: u64 = 0;
pub const SUPERBLOCK_B: u64 = 4096;
pub const CHECKPOINT_A: u64 = 64 * 1024;
pub const CHECKPOINT_BYTES: u64 = 64 * 1024 * 1024;
pub const CHECKPOINT_B: u64 = CHECKPOINT_A + CHECKPOINT_BYTES;
pub const CLEAN_SHUTDOWN_OFF: u64 = CHECKPOINT_B + CHECKPOINT_BYTES;
pub const CLEAN_SHUTDOWN_BYTES: u64 = 32 * 1024 * 1024;
pub const WAL_OFF: u64 = CLEAN_SHUTDOWN_OFF + CLEAN_SHUTDOWN_BYTES;
pub const WAL_BYTES: u64 = 256 * 1024 * 1024;
pub const DATA_REGION_OFF: u64 = WAL_OFF + WAL_BYTES;
pub const SB_MAGIC: &[u8; 8] = b"CBPOOL01";
pub const SB_VERSION: u32 = 1;
const GROUP_BLOCKS: u64 = 512; // 2 MiB / 4 KiB
const BLKGETSIZE64: libc::c_ulong = 0x8008_1272;

/// Byte-addressable pool backing store. Production uses buffered `pread`/`pwrite`.
pub trait PoolIo: Send + Sync {
    fn pread_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()>;
    fn pwrite_at(&self, buf: &[u8], offset: u64) -> io::Result<()>;
    fn fdatasync(&self) -> io::Result<()>;
    fn size_bytes(&self) -> u64;
    fn fallocate_extend(&self, new_size: u64) -> io::Result<()>;
    fn is_block_device(&self) -> bool;
    fn sync_range(&self, _offset: u64, _len: u64) -> io::Result<()> {
        self.fdatasync()
    }
}

/// Real file or block-device pool. Never opened with `O_DIRECT`.
pub struct FilePoolIo {
    fd: OwnedFd,
    size: AtomicU64,
    block_device: bool,
}

impl FilePoolIo {
    pub fn open_or_create(path: &Path, create_size: Option<u64>) -> Result<Self> {
        let exists = path.exists();
        let meta = if exists {
            Some(fs::metadata(path).map_err(|e| Error::from_io("stat pool", e))?)
        } else {
            None
        };
        let block_device = meta
            .as_ref()
            .map(|m| m.file_type().is_block_device())
            .unwrap_or(false)
            || path_is_block_device(path);
        if !exists {
            if block_device {
                return Err(Error::einval(format!(
                    "pool-device {} does not exist",
                    path.display()
                )));
            }
            let size = create_size.ok_or_else(|| {
                Error::einval("pool-file does not exist; pool-size is required to create it")
            })?;
            if size < DATA_REGION_OFF + BLOCK_SIZE || size % BLOCK_SIZE != 0 {
                return Err(Error::einval(format!(
                    "pool-size must be a 4 KiB multiple of at least {} bytes",
                    DATA_REGION_OFF + BLOCK_SIZE
                )));
            }
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .map_err(|e| Error::from_io("create pool-file", e))?;
            let fd = OwnedFd::from(file);
            lock_pool_fd(fd.as_raw_fd(), path)?;
            fallocate_full(fd.as_raw_fd(), size)?;
            fdatasync_fd(fd.as_raw_fd()).map_err(|e| Error::from_io("fdatasync pool-file", e))?;
            return Ok(Self {
                fd,
                size: AtomicU64::new(size),
                block_device: false,
            });
        }

        let file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(path)
            .map_err(|e| Error::from_io("open pool", e))?;
        let fd = OwnedFd::from(file);
        lock_pool_fd(fd.as_raw_fd(), path)?;
        let size = if block_device {
            blkgetsize64(fd.as_raw_fd())?
        } else {
            meta.unwrap().len()
        };
        if size < DATA_REGION_OFF + BLOCK_SIZE {
            return Err(Error::einval(format!(
                "pool {} is smaller than the metadata region",
                path.display()
            )));
        }
        Ok(Self {
            fd,
            size: AtomicU64::new(size),
            block_device,
        })
    }
}

impl PoolIo for FilePoolIo {
    fn pread_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        pread_full(self.fd.as_raw_fd(), buf, offset)
    }

    fn pwrite_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        pwrite_full(self.fd.as_raw_fd(), buf, offset)
    }

    fn fdatasync(&self) -> io::Result<()> {
        fdatasync_fd(self.fd.as_raw_fd())
    }

    fn size_bytes(&self) -> u64 {
        self.size.load(Ordering::Acquire)
    }

    fn fallocate_extend(&self, new_size: u64) -> io::Result<()> {
        if self.block_device {
            let actual = blkgetsize64(self.fd.as_raw_fd()).map_err(io_from_core)?;
            if actual < new_size {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "block device is smaller than requested pool size",
                ));
            }
            self.size.store(actual, Ordering::Release);
            return Ok(());
        }
        let cur = self.size.load(Ordering::Acquire);
        if new_size > cur {
            fallocate_range(self.fd.as_raw_fd(), cur, new_size - cur).map_err(io_from_core)?;
            self.size.store(new_size, Ordering::Release);
        }
        Ok(())
    }

    fn is_block_device(&self) -> bool {
        self.block_device
    }

    fn sync_range(&self, offset: u64, len: u64) -> io::Result<()> {
        let rc = unsafe {
            libc::sync_file_range(
                self.fd.as_raw_fd(),
                offset as libc::off64_t,
                len as libc::off64_t,
                libc::SYNC_FILE_RANGE_WRITE,
            )
        };
        if rc != 0 {
            return Err(io::Error::last_os_error());
        }
        Ok(())
    }
}

fn io_from_core(err: Error) -> io::Error {
    io::Error::new(io::ErrorKind::Other, err.message)
}

fn path_is_block_device(path: &Path) -> bool {
    fs::metadata(path)
        .map(|m| m.file_type().is_block_device())
        .unwrap_or(false)
}

fn lock_pool_fd(fd: RawFd, path: &Path) -> Result<()> {
    let rc = unsafe { libc::flock(fd, libc::LOCK_EX | libc::LOCK_NB) };
    if rc != 0 {
        let err = io::Error::last_os_error();
        if err.raw_os_error() == Some(libc::EWOULDBLOCK) || err.raw_os_error() == Some(libc::EAGAIN)
        {
            return Err(Error::new(
                libc::EAGAIN,
                format!(
                    "pool {} is already locked by another instance",
                    path.display()
                ),
            ));
        }
        return Err(Error::from_io("flock pool", err));
    }
    Ok(())
}

fn blkgetsize64(fd: RawFd) -> Result<u64> {
    let mut size = 0u64;
    let rc = unsafe { libc::ioctl(fd, BLKGETSIZE64 as _, &mut size) };
    if rc != 0 {
        return Err(Error::from_io("BLKGETSIZE64", io::Error::last_os_error()));
    }
    Ok(size)
}

fn fallocate_full(fd: RawFd, size: u64) -> Result<()> {
    fallocate_range(fd, 0, size)
}

fn fallocate_range(fd: RawFd, offset: u64, len: u64) -> Result<()> {
    if len == 0 {
        return Ok(());
    }
    loop {
        let rc = unsafe { libc::fallocate(fd, 0, offset as libc::off_t, len as libc::off_t) };
        if rc == 0 {
            return Ok(());
        }
        let err = io::Error::last_os_error();
        if err.kind() == io::ErrorKind::Interrupted {
            continue;
        }
        let raw = err.raw_os_error();
        if raw == Some(libc::EOPNOTSUPP) || raw == Some(libc::ENOSYS) {
            let end = offset
                .checked_add(len)
                .ok_or_else(|| Error::einval("pool file size overflow"))?;
            let rc = unsafe { libc::ftruncate(fd, end as libc::off_t) };
            if rc != 0 {
                return Err(Error::from_io(
                    "ftruncate pool-file",
                    io::Error::last_os_error(),
                ));
            }
            return Ok(());
        }
        return Err(Error::from_io("fallocate pool-file", err));
    }
}

/// In-memory pool with crash injection for recovery tests.
pub struct FaultInjectPoolIo {
    inner: Mutex<FaultState>,
}

struct FaultState {
    size: u64,
    durable: HashMap<u64, Box<[u8; 4096]>>,
    dirty: HashMap<u64, Box<[u8; 4096]>>,
    pwrite_count: u64,
    sync_count: u64,
    crash_on_pwrite: Option<u64>,
    crash_on_sync: Option<u64>,
    torn_next: bool,
    crashed: bool,
}

impl FaultInjectPoolIo {
    pub fn new(size: u64) -> Self {
        Self {
            inner: Mutex::new(FaultState {
                size,
                durable: HashMap::new(),
                dirty: HashMap::new(),
                pwrite_count: 0,
                sync_count: 0,
                crash_on_pwrite: None,
                crash_on_sync: None,
                torn_next: false,
                crashed: false,
            }),
        }
    }

    pub fn crash_on_pwrite(&self, n: u64) {
        self.inner.lock().unwrap().crash_on_pwrite = Some(n);
    }

    pub fn crash_on_sync(&self, n: u64) {
        self.inner.lock().unwrap().crash_on_sync = Some(n);
    }

    pub fn crash_on_next_sync(&self) {
        let mut st = self.inner.lock().unwrap();
        st.crash_on_sync = Some(st.sync_count + 1);
    }

    pub fn tear_next_write(&self) {
        self.inner.lock().unwrap().torn_next = true;
    }

    pub fn recover_after_crash(&self) {
        let mut st = self.inner.lock().unwrap();
        st.dirty.clear();
        st.crashed = false;
        st.crash_on_pwrite = None;
        st.crash_on_sync = None;
        st.torn_next = false;
        st.pwrite_count = 0;
        st.sync_count = 0;
    }

    fn page_index(offset: u64) -> u64 {
        offset / BLOCK_SIZE
    }
}

impl PoolIo for FaultInjectPoolIo {
    fn pread_at(&self, buf: &mut [u8], offset: u64) -> io::Result<()> {
        let st = self.inner.lock().unwrap();
        if st.crashed {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        if offset + buf.len() as u64 > st.size {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        for (i, slot) in buf.iter_mut().enumerate() {
            let off = offset + i as u64;
            let page = Self::page_index(off);
            let idx = (off % BLOCK_SIZE) as usize;
            let src = st.dirty.get(&page).or_else(|| st.durable.get(&page));
            *slot = src.map(|p| p[idx]).unwrap_or(0);
        }
        Ok(())
    }

    fn pwrite_at(&self, buf: &[u8], offset: u64) -> io::Result<()> {
        let mut st = self.inner.lock().unwrap();
        if st.crashed {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        if offset + buf.len() as u64 > st.size {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        st.pwrite_count += 1;
        let crash = st.crash_on_pwrite == Some(st.pwrite_count);
        let torn = st.torn_next;
        st.torn_next = false;
        if torn {
            // Simulate power loss mid-write: only the first half hits durable media
            // and the process dies immediately (never returning Ok to the caller).
            let write_len = buf.len() / 2;
            for i in 0..write_len {
                let off = offset + i as u64;
                let page = Self::page_index(off);
                let idx = (off % BLOCK_SIZE) as usize;
                let base = st
                    .durable
                    .entry(page)
                    .or_insert_with(|| Box::new([0u8; 4096]));
                base[idx] = buf[i];
            }
            st.crashed = true;
            st.dirty.clear();
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        for i in 0..buf.len() {
            let off = offset + i as u64;
            let page = Self::page_index(off);
            let idx = (off % BLOCK_SIZE) as usize;
            if !st.dirty.contains_key(&page) {
                let base = st
                    .durable
                    .get(&page)
                    .cloned()
                    .unwrap_or_else(|| Box::new([0u8; 4096]));
                st.dirty.insert(page, base);
            }
            st.dirty.get_mut(&page).unwrap()[idx] = buf[i];
        }
        if crash {
            st.crashed = true;
            st.dirty.clear();
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        Ok(())
    }

    fn fdatasync(&self) -> io::Result<()> {
        let mut st = self.inner.lock().unwrap();
        if st.crashed {
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        st.sync_count += 1;
        if st.crash_on_sync == Some(st.sync_count) {
            st.crashed = true;
            st.dirty.clear();
            return Err(io::Error::from_raw_os_error(libc::EIO));
        }
        let dirty = std::mem::take(&mut st.dirty);
        for (page, data) in dirty {
            st.durable.insert(page, data);
        }
        Ok(())
    }

    fn size_bytes(&self) -> u64 {
        self.inner.lock().unwrap().size
    }

    fn fallocate_extend(&self, new_size: u64) -> io::Result<()> {
        let mut st = self.inner.lock().unwrap();
        if new_size < st.size {
            return Err(io::Error::from_raw_os_error(libc::EINVAL));
        }
        st.size = new_size;
        Ok(())
    }

    fn is_block_device(&self) -> bool {
        false
    }
}

#[derive(Clone, Debug)]
pub struct Superblock {
    pub pool_uuid: [u8; 16],
    pub sb_gen: u64,
    pub total_blocks: u64,
    pub data_region_offset: u64,
    pub ckpt_slot: u8,
    pub clean_shutdown: u8,
    pub ckpt_offset: u64,
    pub ckpt_byte_len: u64,
    pub ckpt_crc32c: u32,
    pub ckpt_wal_seq: u64,
    pub wal_region_offset: u64,
    pub wal_region_bytes: u64,
    pub wal_head_offset: u64,
    pub s3_session_uuid: [u8; 16],
    pub s3_root_etag: Vec<u8>,
}

impl Superblock {
    pub fn fresh(pool_uuid: [u8; 16], total_blocks: u64) -> Self {
        Self {
            pool_uuid,
            sb_gen: 1,
            total_blocks,
            data_region_offset: DATA_REGION_OFF,
            ckpt_slot: 0,
            clean_shutdown: 0,
            ckpt_offset: CHECKPOINT_A,
            ckpt_byte_len: 0,
            ckpt_crc32c: 0,
            ckpt_wal_seq: 0,
            wal_region_offset: WAL_OFF,
            wal_region_bytes: WAL_BYTES,
            wal_head_offset: 0,
            s3_session_uuid: [0u8; 16],
            s3_root_etag: Vec::new(),
        }
    }

    pub fn encode(&self) -> [u8; 4096] {
        let mut buf = [0u8; 4096];
        buf[0..8].copy_from_slice(SB_MAGIC);
        buf[8..12].copy_from_slice(&SB_VERSION.to_le_bytes());
        buf[12..16].copy_from_slice(&(BLOCK_SIZE as u32).to_le_bytes());
        buf[16..32].copy_from_slice(&self.pool_uuid);
        buf[32..40].copy_from_slice(&self.sb_gen.to_le_bytes());
        buf[40..48].copy_from_slice(&self.total_blocks.to_le_bytes());
        buf[48..56].copy_from_slice(&self.data_region_offset.to_le_bytes());
        buf[56] = self.ckpt_slot;
        buf[57] = self.clean_shutdown;
        buf[64..72].copy_from_slice(&self.ckpt_offset.to_le_bytes());
        buf[72..80].copy_from_slice(&self.ckpt_byte_len.to_le_bytes());
        buf[80..84].copy_from_slice(&self.ckpt_crc32c.to_le_bytes());
        buf[88..96].copy_from_slice(&self.ckpt_wal_seq.to_le_bytes());
        buf[96..104].copy_from_slice(&self.wal_region_offset.to_le_bytes());
        buf[104..112].copy_from_slice(&self.wal_region_bytes.to_le_bytes());
        buf[112..120].copy_from_slice(&self.wal_head_offset.to_le_bytes());
        buf[120..136].copy_from_slice(&self.s3_session_uuid);
        let etag_len = self.s3_root_etag.len().min(126) as u16;
        buf[136..138].copy_from_slice(&etag_len.to_le_bytes());
        buf[138..138 + etag_len as usize].copy_from_slice(&self.s3_root_etag[..etag_len as usize]);
        let crc = crc32c(&buf[..4092]);
        buf[4092..4096].copy_from_slice(&crc.to_le_bytes());
        buf
    }

    pub fn decode(buf: &[u8; 4096]) -> Option<Self> {
        if &buf[0..8] != SB_MAGIC {
            return None;
        }
        let version = u32::from_le_bytes(buf[8..12].try_into().ok()?);
        let block_size = u32::from_le_bytes(buf[12..16].try_into().ok()?);
        if version != SB_VERSION || block_size != BLOCK_SIZE as u32 {
            return None;
        }
        let stored = u32::from_le_bytes(buf[4092..4096].try_into().ok()?);
        if crc32c(&buf[..4092]) != stored {
            return None;
        }
        let etag_len = u16::from_le_bytes(buf[136..138].try_into().ok()?) as usize;
        if etag_len > 126 {
            return None;
        }
        Some(Self {
            pool_uuid: buf[16..32].try_into().ok()?,
            sb_gen: u64::from_le_bytes(buf[32..40].try_into().ok()?),
            total_blocks: u64::from_le_bytes(buf[40..48].try_into().ok()?),
            data_region_offset: u64::from_le_bytes(buf[48..56].try_into().ok()?),
            ckpt_slot: buf[56],
            clean_shutdown: buf[57],
            ckpt_offset: u64::from_le_bytes(buf[64..72].try_into().ok()?),
            ckpt_byte_len: u64::from_le_bytes(buf[72..80].try_into().ok()?),
            ckpt_crc32c: u32::from_le_bytes(buf[80..84].try_into().ok()?),
            ckpt_wal_seq: u64::from_le_bytes(buf[88..96].try_into().ok()?),
            wal_region_offset: u64::from_le_bytes(buf[96..104].try_into().ok()?),
            wal_region_bytes: u64::from_le_bytes(buf[104..112].try_into().ok()?),
            wal_head_offset: u64::from_le_bytes(buf[112..120].try_into().ok()?),
            s3_session_uuid: buf[120..136].try_into().ok()?,
            s3_root_etag: buf[138..138 + etag_len].to_vec(),
        })
    }
}

pub struct Allocator {
    bits: Vec<AtomicU64>,
    group_free: Vec<u32>,
    next_group: usize,
    total_blocks: u64,
    pending_free: VecDeque<(u64, Vec<u32>)>,
    durable_wal_seq: u64,
}

impl Allocator {
    pub fn new(total_blocks: u64) -> Self {
        let words = total_blocks.div_ceil(64) as usize;
        let groups = total_blocks.div_ceil(GROUP_BLOCKS) as usize;
        let mut group_free = vec![GROUP_BLOCKS as u32; groups];
        if let Some(last) = group_free.last_mut() {
            let rem = (total_blocks % GROUP_BLOCKS) as u32;
            if rem != 0 {
                *last = rem;
            }
        }
        Self {
            bits: (0..words).map(|_| AtomicU64::new(0)).collect(),
            group_free,
            next_group: 0,
            total_blocks,
            pending_free: VecDeque::new(),
            durable_wal_seq: 0,
        }
    }

    pub fn total_blocks(&self) -> u64 {
        self.total_blocks
    }

    pub fn free_blocks(&self) -> u64 {
        self.group_free.iter().map(|n| u64::from(*n)).sum()
    }

    pub fn used_blocks(&self) -> u64 {
        self.total_blocks - self.free_blocks()
    }

    pub fn is_allocated(&self, blk: u32) -> bool {
        let blk = u64::from(blk);
        if blk >= self.total_blocks {
            return false;
        }
        let word = (blk / 64) as usize;
        let bit = blk % 64;
        self.bits[word].load(Ordering::Acquire) & (1u64 << bit) != 0
    }

    pub fn claim(&mut self, blk: u32) -> Result<()> {
        if u64::from(blk) >= self.total_blocks {
            return Err(Error::eio(format!("blk_id {blk} is out of range")));
        }
        if self.is_allocated(blk) {
            return Err(Error::eio(format!(
                "blk_id {blk} claimed twice during recovery"
            )));
        }
        self.set_allocated(blk, true);
        Ok(())
    }

    pub fn alloc_one(&mut self) -> Result<u32> {
        let groups = self.group_free.len();
        if groups == 0 {
            return Err(Error::new(libc::ENOSPC, "s3pool has no free blocks"));
        }
        for step in 0..groups {
            let g = (self.next_group + step) % groups;
            if self.group_free[g] == 0 {
                continue;
            }
            let group_start = (g as u64) * GROUP_BLOCKS;
            let group_end = (group_start + GROUP_BLOCKS).min(self.total_blocks);
            let start_word = (group_start / 64) as usize;
            let end_word = group_end.div_ceil(64) as usize;
            for w in start_word..end_word {
                let word = self.bits[w].load(Ordering::Relaxed);
                if word == u64::MAX {
                    continue;
                }
                let bit = (!word).trailing_zeros() as u64;
                let blk = (w as u64) * 64 + bit;
                if blk < group_end {
                    self.set_allocated(blk as u32, true);
                    self.next_group = g;
                    return Ok(blk as u32);
                }
            }
        }
        Err(Error::new(libc::ENOSPC, "s3pool has no free blocks"))
    }

    pub fn alloc_up_to(&mut self, max_n: u32) -> Result<(u32, u32)> {
        let max_n = max_n.clamp(1, 16);
        let first = self.alloc_one()?;
        let mut count = 1u32;
        while count < max_n {
            let cand = u64::from(first) + u64::from(count);
            if cand >= self.total_blocks || self.is_allocated(cand as u32) {
                break;
            }
            self.set_allocated(cand as u32, true);
            count += 1;
        }
        Ok((first, count))
    }

    pub fn alloc_contig(&mut self, n: u32) -> Result<(u32, u32)> {
        if n == 0 || n > 16 {
            return Err(Error::einval("contiguous alloc length must be 1..=16"));
        }
        if n == 1 {
            return self.alloc_one().map(|b| (b, 1));
        }
        let groups = self.group_free.len();
        for step in 0..groups {
            let g = (self.next_group + step) % groups;
            if self.group_free[g] < n {
                continue;
            }
            let group_start = (g as u64) * GROUP_BLOCKS;
            let group_end = (group_start + GROUP_BLOCKS).min(self.total_blocks);
            if let Some(start) = self.find_contig_range(group_start, group_end, n) {
                for i in 0..n {
                    self.set_allocated(start + i, true);
                }
                self.next_group = g;
                return Ok((start, n));
            }
        }
        // Fallback scan for runs straddling group boundaries.
        if let Some(start) = self.find_contig_range(0, self.total_blocks, n) {
            for i in 0..n {
                self.set_allocated(start + i, true);
            }
            self.next_group = (u64::from(start) / GROUP_BLOCKS) as usize;
            return Ok((start, n));
        }
        Err(Error::new(libc::ENOSPC, "s3pool has no free blocks"))
    }

    fn find_contig_range(&self, start_blk: u64, end_blk: u64, n: u32) -> Option<u32> {
        let mut run_start = 0u64;
        let mut run_len = 0u32;
        let mut blk = start_blk;
        while blk < end_blk {
            if blk % 64 == 0 && blk + 64 <= end_blk {
                let word = self.bits[(blk / 64) as usize].load(Ordering::Relaxed);
                if word == u64::MAX {
                    run_len = 0;
                    blk += 64;
                    continue;
                }
                if word == 0 {
                    if run_len == 0 {
                        run_start = blk;
                    }
                    if run_len + 64 >= n {
                        return Some(run_start as u32);
                    }
                    run_len += 64;
                    blk += 64;
                    continue;
                }
            }
            if !self.is_allocated(blk as u32) {
                if run_len == 0 {
                    run_start = blk;
                }
                run_len += 1;
                if run_len == n {
                    return Some(run_start as u32);
                }
            } else {
                run_len = 0;
            }
            blk += 1;
        }
        None
    }

    pub fn release_now(&mut self, blk: u32) {
        if self.is_allocated(blk) {
            self.set_allocated(blk, false);
        }
    }

    pub fn queue_pending_free(&mut self, release_wal_seq: u64, blks: Vec<u32>) {
        if !blks.is_empty() {
            for blk in &blks {
                if !self.is_allocated(*blk) {
                    self.set_allocated(*blk, true);
                }
            }
            self.pending_free.push_back((release_wal_seq, blks));
        }
    }

    pub fn advance_durable(&mut self, durable_wal_seq: u64) {
        self.durable_wal_seq = durable_wal_seq;
        while let Some((seq, _)) = self.pending_free.front() {
            if *seq > durable_wal_seq {
                break;
            }
            let (_, blks) = self.pending_free.pop_front().unwrap();
            for blk in blks {
                self.release_now(blk);
            }
        }
    }

    pub fn durable_wal_seq(&self) -> u64 {
        self.durable_wal_seq
    }

    pub fn extend(&mut self, new_total: u64) -> Result<()> {
        if new_total < self.total_blocks {
            return Err(Error::einval("pool resize cannot shrink"));
        }
        if new_total > u64::from(u32::MAX) {
            return Err(Error::einval("pool capacity exceeds u32 block limit"));
        }
        if new_total == self.total_blocks {
            return Ok(());
        }
        let words = new_total.div_ceil(64) as usize;
        self.bits.resize_with(words, || AtomicU64::new(0));
        let groups = new_total.div_ceil(GROUP_BLOCKS) as usize;
        let old_groups = self.group_free.len();
        self.group_free.resize(groups, GROUP_BLOCKS as u32);
        if old_groups > 0 {
            let old_last = (self.total_blocks - 1) / GROUP_BLOCKS;
            let old_rem = self.total_blocks % GROUP_BLOCKS;
            if old_rem != 0 {
                // Previously truncated last group may now be complete or still partial.
                let start = old_last * GROUP_BLOCKS;
                let end = new_total.min(start + GROUP_BLOCKS);
                let mut free = 0u32;
                for blk in start..end {
                    if !self.is_allocated(blk as u32) {
                        free += 1;
                    }
                }
                self.group_free[old_last as usize] = free;
            }
        }
        if groups > old_groups {
            if let Some(last) = self.group_free.last_mut() {
                let rem = (new_total % GROUP_BLOCKS) as u32;
                if rem != 0 {
                    *last = rem;
                }
            }
        }
        self.total_blocks = new_total;
        Ok(())
    }

    fn set_allocated(&mut self, blk: u32, allocated: bool) {
        let word = (blk / 64) as usize;
        let bit = blk % 64;
        let mask = 1u64 << bit;
        if allocated {
            self.bits[word].fetch_or(mask, Ordering::AcqRel);
        } else {
            self.bits[word].fetch_and(!mask, Ordering::AcqRel);
        }
        let group = (u64::from(blk) / GROUP_BLOCKS) as usize;
        if allocated {
            self.group_free[group] = self.group_free[group].saturating_sub(1);
        } else {
            self.group_free[group] += 1;
        }
    }
}

pub struct Pool {
    io: Arc<dyn PoolIo>,
    sb: Mutex<Superblock>,
    sb_off: Mutex<u64>,
    alloc: Mutex<Allocator>,
    resize_lock: Mutex<()>,
}

impl Pool {
    pub fn open(io: Arc<dyn PoolIo>, expected_uuid: Option<[u8; 16]>) -> Result<Self> {
        let size = io.size_bytes();
        if size < DATA_REGION_OFF + BLOCK_SIZE {
            return Err(Error::einval("pool is smaller than the metadata region"));
        }
        let (sb, sb_off) = match read_superblock_slot(io.as_ref())? {
            Some(found) => found,
            None => {
                let uuid = expected_uuid.unwrap_or_else(random_uuid);
                let total = (size - DATA_REGION_OFF) / BLOCK_SIZE;
                if total > u64::from(u32::MAX) {
                    return Err(Error::einval("pool capacity exceeds u32 block limit"));
                }
                let sb = Superblock::fresh(uuid, total);
                write_superblock(io.as_ref(), SUPERBLOCK_A, &sb)?;
                write_superblock(io.as_ref(), SUPERBLOCK_B, &sb)?;
                io.fdatasync()
                    .map_err(|e| Error::from_io("fdatasync new superblock", e))?;
                (sb, SUPERBLOCK_A)
            }
        };
        if let Some(want) = expected_uuid {
            if sb.pool_uuid != want {
                return Err(Error::einval("pool_uuid does not match this node"));
            }
        }
        let need = sb.data_region_offset + sb.total_blocks * BLOCK_SIZE;
        if size < need {
            return Err(Error::einval(
                "pool backing store is smaller than Superblock capacity",
            ));
        }
        let alloc = Allocator::new(sb.total_blocks);
        Ok(Self {
            io,
            sb: Mutex::new(sb),
            sb_off: Mutex::new(sb_off),
            alloc: Mutex::new(alloc),
            resize_lock: Mutex::new(()),
        })
    }

    pub fn io(&self) -> &Arc<dyn PoolIo> {
        &self.io
    }

    pub fn superblock(&self) -> Superblock {
        self.sb.lock().unwrap().clone()
    }

    pub fn data_offset(&self, blk: u32) -> u64 {
        DATA_REGION_OFF + u64::from(blk) * BLOCK_SIZE
    }

    pub fn alloc_one(&self) -> Result<u32> {
        self.alloc.lock().unwrap().alloc_one()
    }

    pub fn alloc_up_to(&self, max_n: u32) -> Result<(u32, u32)> {
        self.alloc.lock().unwrap().alloc_up_to(max_n)
    }

    pub fn alloc_contig(&self, n: u32) -> Result<(u32, u32)> {
        self.alloc.lock().unwrap().alloc_contig(n)
    }

    pub fn queue_pending_free(&self, seq: u64, blks: Vec<u32>) {
        self.alloc.lock().unwrap().queue_pending_free(seq, blks);
    }

    pub fn advance_durable(&self, seq: u64) {
        self.alloc.lock().unwrap().advance_durable(seq);
    }

    pub fn claim(&self, blk: u32) -> Result<()> {
        self.alloc.lock().unwrap().claim(blk)
    }

    pub fn status(&self) -> ([u8; 16], u64, u64, u64) {
        let sb = self.sb.lock().unwrap();
        let alloc = self.alloc.lock().unwrap();
        (
            sb.pool_uuid,
            sb.total_blocks,
            alloc.used_blocks(),
            alloc.free_blocks(),
        )
    }

    pub fn resize(&self, new_size: u64) -> Result<()> {
        if new_size % BLOCK_SIZE != 0 {
            return Err(Error::einval("pool size must be a multiple of 4 KiB"));
        }
        let _resize_guard = self.resize_lock.lock().unwrap();
        let current_cap = {
            let sb = self.sb.lock().unwrap();
            sb.data_region_offset + sb.total_blocks * BLOCK_SIZE
        };
        if new_size <= current_cap {
            return Err(Error::einval("pool resize can only grow"));
        }
        if self.io.size_bytes() < new_size {
            self.io
                .fallocate_extend(new_size)
                .map_err(|e| Error::from_io("extend pool", e))?;
            self.io
                .fdatasync()
                .map_err(|e| Error::from_io("fdatasync resized pool", e))?;
        }
        if self.io.size_bytes() < new_size {
            return Err(Error::einval(
                "pool backing store is smaller than requested size",
            ));
        }
        let new_total = (new_size - DATA_REGION_OFF) / BLOCK_SIZE;
        if new_total > u64::from(u32::MAX) {
            return Err(Error::einval("pool capacity exceeds u32 block limit"));
        }
        let mut sb = self.sb.lock().unwrap();
        if new_total <= sb.total_blocks {
            return Err(Error::einval("pool resize can only grow"));
        }
        let mut next = sb.clone();
        next.sb_gen += 1;
        next.total_blocks = new_total;
        let slot = inactive_sb_slot(*self.sb_off.lock().unwrap());
        write_superblock(self.io.as_ref(), slot, &next)?;
        self.io
            .fdatasync()
            .map_err(|e| Error::from_io("fdatasync resized superblock", e))?;
        {
            let mut alloc = self.alloc.lock().unwrap();
            alloc.extend(new_total)?;
        }
        *sb = next;
        *self.sb_off.lock().unwrap() = slot;
        Ok(())
    }

    pub fn fdatasync(&self) -> Result<()> {
        self.io
            .fdatasync()
            .map_err(|e| Error::from_io("fdatasync pool", e))
    }

    pub fn release_now(&self, blk: u32) {
        self.alloc.lock().unwrap().release_now(blk);
    }

    pub fn durable_wal_seq(&self) -> u64 {
        self.alloc.lock().unwrap().durable_wal_seq()
    }

    pub fn free_blocks(&self) -> u64 {
        self.alloc.lock().unwrap().free_blocks()
    }

    pub fn commit_checkpoint(
        &self,
        payload: &[u8],
        ckpt_wal_seq: u64,
        wal_head_offset: u64,
    ) -> Result<()> {
        if payload.len() as u64 > CHECKPOINT_BYTES {
            return Err(Error::new(libc::ENOSPC, "checkpoint exceeds 64 MiB slot"));
        }
        self.fdatasync()?;
        let inactive_ckpt = {
            let sb = self.sb.lock().unwrap();
            if sb.ckpt_slot == 0 {
                CHECKPOINT_B
            } else {
                CHECKPOINT_A
            }
        };
        self.io
            .pwrite_at(payload, inactive_ckpt)
            .map_err(|e| Error::from_io("write checkpoint", e))?;
        self.fdatasync()?;
        let mut sb = self.sb.lock().unwrap();
        let mut next = sb.clone();
        next.sb_gen += 1;
        next.ckpt_slot = 1 - sb.ckpt_slot;
        next.ckpt_offset = inactive_ckpt;
        next.ckpt_byte_len = payload.len() as u64;
        next.ckpt_crc32c = crc32c(payload);
        next.ckpt_wal_seq = ckpt_wal_seq;
        next.wal_head_offset = wal_head_offset;
        next.clean_shutdown = 0;
        let slot = inactive_sb_slot(*self.sb_off.lock().unwrap());
        write_superblock(self.io.as_ref(), slot, &next)?;
        self.fdatasync()?;
        *sb = next;
        *self.sb_off.lock().unwrap() = slot;
        Ok(())
    }

    pub fn read_checkpoint(&self) -> Result<Vec<u8>> {
        let sb = self.sb.lock().unwrap().clone();
        if sb.ckpt_byte_len == 0 {
            return Ok(Vec::new());
        }
        if sb.ckpt_byte_len > CHECKPOINT_BYTES {
            return Err(Error::eio("checkpoint length exceeds slot"));
        }
        let mut buf = vec![0u8; sb.ckpt_byte_len as usize];
        self.io
            .pread_at(&mut buf, sb.ckpt_offset)
            .map_err(|e| Error::from_io("read checkpoint", e))?;
        if crc32c(&buf) != sb.ckpt_crc32c {
            return Err(Error::eio("checkpoint crc mismatch"));
        }
        Ok(buf)
    }

    pub fn store_s3_session(&self, session: [u8; 16], etag: &[u8]) -> Result<()> {
        let mut sb = self.sb.lock().unwrap();
        let mut next = sb.clone();
        next.sb_gen += 1;
        next.s3_session_uuid = session;
        next.s3_root_etag = etag.to_vec();
        let slot = inactive_sb_slot(*self.sb_off.lock().unwrap());
        write_superblock(self.io.as_ref(), slot, &next)?;
        self.fdatasync()?;
        *sb = next;
        *self.sb_off.lock().unwrap() = slot;
        Ok(())
    }

    pub fn set_clean_shutdown(&self, clean: bool) -> Result<()> {
        let mut sb = self.sb.lock().unwrap();
        let mut next = sb.clone();
        next.sb_gen += 1;
        next.clean_shutdown = u8::from(clean);
        let slot = inactive_sb_slot(*self.sb_off.lock().unwrap());
        write_superblock(self.io.as_ref(), slot, &next)?;
        self.fdatasync()?;
        *sb = next;
        *self.sb_off.lock().unwrap() = slot;
        Ok(())
    }

    pub fn write_clean_cache(&self, payload: &[u8]) -> Result<()> {
        if payload.len() as u64 > CLEAN_SHUTDOWN_BYTES {
            return Err(Error::new(
                libc::ENOSPC,
                "clean shutdown cache exceeds 32 MiB",
            ));
        }
        self.io
            .pwrite_at(payload, CLEAN_SHUTDOWN_OFF)
            .map_err(|e| Error::from_io("write clean shutdown cache", e))?;
        self.fdatasync()
    }

    pub fn read_clean_cache(&self, len: usize) -> Result<Vec<u8>> {
        if len as u64 > CLEAN_SHUTDOWN_BYTES {
            return Err(Error::eio("clean shutdown cache length exceeds region"));
        }
        let mut buf = vec![0u8; len];
        self.io
            .pread_at(&mut buf, CLEAN_SHUTDOWN_OFF)
            .map_err(|e| Error::from_io("read clean shutdown cache", e))?;
        Ok(buf)
    }

    #[cfg(test)]
    pub fn rewrite_wal_bytes_for_test(&self, wal_bytes: u64) -> Result<()> {
        if wal_bytes == 0 || wal_bytes % BLOCK_SIZE != 0 || wal_bytes > WAL_BYTES {
            return Err(Error::einval("invalid test wal size"));
        }
        let mut sb = self.sb.lock().unwrap();
        sb.wal_region_bytes = wal_bytes;
        let off = *self.sb_off.lock().unwrap();
        write_superblock(self.io.as_ref(), off, &sb)?;
        self.fdatasync()
    }
}

fn inactive_sb_slot(active: u64) -> u64 {
    if active == SUPERBLOCK_A {
        SUPERBLOCK_B
    } else {
        SUPERBLOCK_A
    }
}

fn read_superblock_slot(io: &dyn PoolIo) -> Result<Option<(Superblock, u64)>> {
    let mut a = [0u8; 4096];
    let mut b = [0u8; 4096];
    io.pread_at(&mut a, SUPERBLOCK_A)
        .map_err(|e| Error::from_io("read superblock A", e))?;
    io.pread_at(&mut b, SUPERBLOCK_B)
        .map_err(|e| Error::from_io("read superblock B", e))?;
    // Never fall back to a stale generation or initialize over an incompatible
    // pool. A torn version field with a bad CRC still permits normal A/B recovery.
    for slot in [&a, &b] {
        let version = u32::from_le_bytes(slot[8..12].try_into().unwrap());
        if &slot[..8] == SB_MAGIC
            && version != SB_VERSION
            && crc32c(&slot[..4092]) == u32::from_le_bytes(slot[4092..].try_into().unwrap())
        {
            return Err(Error::enotsup(format!(
                "unsupported s3pool superblock version {version}; expected {SB_VERSION}"
            )));
        }
    }
    match (Superblock::decode(&a), Superblock::decode(&b)) {
        (Some(sa), Some(sb)) => {
            if sb.sb_gen >= sa.sb_gen {
                Ok(Some((sb, SUPERBLOCK_B)))
            } else {
                Ok(Some((sa, SUPERBLOCK_A)))
            }
        }
        (Some(sa), None) => Ok(Some((sa, SUPERBLOCK_A))),
        (None, Some(sb)) => Ok(Some((sb, SUPERBLOCK_B))),
        (None, None) => {
            if a.iter().all(|b| *b == 0) && b.iter().all(|b| *b == 0) {
                Ok(None)
            } else {
                Err(Error::eio("both superblock slots are corrupt"))
            }
        }
    }
}

fn write_superblock(io: &dyn PoolIo, offset: u64, sb: &Superblock) -> Result<()> {
    let buf = sb.encode();
    io.pwrite_at(&buf, offset)
        .map_err(|e| Error::from_io("write superblock", e))
}

fn random_uuid() -> [u8; 16] {
    *uuid::Uuid::new_v4().as_bytes()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn test_size(data_blocks: u64) -> u64 {
        DATA_REGION_OFF + data_blocks * BLOCK_SIZE
    }

    #[test]
    fn first_init_and_reopen_keeps_uuid_and_capacity() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(32)));
        let pool = Pool::open(io.clone(), None).unwrap();
        let uuid = pool.superblock().pool_uuid;
        let total = pool.superblock().total_blocks;
        assert_eq!(total, 32);
        io.fdatasync().unwrap();
        let again = Pool::open(io, Some(uuid)).unwrap();
        assert_eq!(again.superblock().pool_uuid, uuid);
        assert_eq!(again.superblock().total_blocks, 32);
    }

    #[test]
    fn incompatible_pool_is_never_reinitialized_or_replayed() {
        let sb = Superblock::fresh([7; 16], 16);
        let mut unknown = sb.encode();
        unknown[8..12].copy_from_slice(&u32::MAX.to_le_bytes());
        let crc = crc32c(&unknown[..4092]);
        unknown[4092..].copy_from_slice(&crc.to_le_bytes());
        for other in [unknown, [0; 4096], sb.encode()] {
            let io = Arc::new(FaultInjectPoolIo::new(test_size(16)));
            io.pwrite_at(&other, SUPERBLOCK_A).unwrap();
            io.pwrite_at(&unknown, SUPERBLOCK_B).unwrap();
            io.fdatasync().unwrap();
            let err = Pool::open(io.clone(), None)
                .err()
                .expect("must refuse unknown version");
            assert_eq!(err.errno, libc::ENOTSUP);
            assert_eq!(io.inner.lock().unwrap().pwrite_count, 2);
        }
    }

    #[test]
    fn corrupt_one_superblock_falls_back_to_the_other() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(16)));
        let pool = Pool::open(io.clone(), None).unwrap();
        pool.resize(test_size(24)).unwrap();
        let mut slot_a = [0u8; 4096];
        io.pread_at(&mut slot_a, SUPERBLOCK_A).unwrap();
        slot_a[8] ^= 0xff; // torn version, bad CRC
        io.pwrite_at(&slot_a, SUPERBLOCK_A).unwrap();
        io.fdatasync().unwrap();
        let recovered = Pool::open(io, None).unwrap();
        assert_eq!(recovered.superblock().total_blocks, 24);
        assert_eq!(recovered.superblock().sb_gen, 2);
    }

    #[test]
    fn pool_uuid_mismatch_refuses_open() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(8)));
        let pool = Pool::open(io.clone(), None).unwrap();
        let mut wrong = pool.superblock().pool_uuid;
        wrong[0] ^= 1;
        let err = match Pool::open(io, Some(wrong)) {
            Ok(_) => panic!("mismatched pool_uuid must refuse open"),
            Err(err) => err,
        };
        assert!(err.message.contains("pool_uuid"));
    }

    #[test]
    fn contiguous_alloc_and_pending_free_delay_reuse() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(64)));
        let pool = Pool::open(io, None).unwrap();
        let (start, n) = pool.alloc_contig(8).unwrap();
        assert_eq!(n, 8);
        pool.queue_pending_free(5, (start..start + n).collect());
        assert!(pool.alloc_contig(8).is_ok());
        pool.advance_durable(4);
        {
            let alloc = pool.alloc.lock().unwrap();
            for blk in start..start + n {
                assert!(alloc.is_allocated(blk));
            }
        }
        pool.advance_durable(5);
        {
            let alloc = pool.alloc.lock().unwrap();
            for blk in start..start + n {
                assert!(!alloc.is_allocated(blk));
            }
        }
    }

    #[test]
    fn resize_crash_after_extend_keeps_old_capacity_and_retry_succeeds() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(16)));
        let pool = Pool::open(io.clone(), None).unwrap();
        let before = pool.superblock().total_blocks;
        let next_sync = io.inner.lock().unwrap().sync_count + 1;
        io.crash_on_sync(next_sync);
        let err = pool.resize(test_size(32)).unwrap_err();
        assert_eq!(err.errno, libc::EIO);
        io.recover_after_crash();
        let recovered = Pool::open(io.clone(), None).unwrap();
        assert_eq!(recovered.superblock().total_blocks, before);
        recovered.resize(test_size(32)).unwrap();
        assert_eq!(recovered.superblock().total_blocks, 32);
    }

    #[test]
    fn resize_after_superblock_survives_reopen() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(16)));
        let pool = Pool::open(io.clone(), None).unwrap();
        pool.resize(test_size(40)).unwrap();
        let uuid = pool.superblock().pool_uuid;
        let again = Pool::open(io, Some(uuid)).unwrap();
        assert_eq!(again.superblock().total_blocks, 40);
        assert_eq!(again.superblock().sb_gen, 2);
    }

    #[test]
    fn metadata_regions_are_aligned_and_non_overlapping() {
        assert_eq!(SUPERBLOCK_A % BLOCK_SIZE, 0);
        assert_eq!(SUPERBLOCK_B % BLOCK_SIZE, 0);
        assert!(SUPERBLOCK_A + BLOCK_SIZE <= SUPERBLOCK_B);
        assert!(SUPERBLOCK_B + BLOCK_SIZE <= CHECKPOINT_A);
        assert_eq!(CHECKPOINT_A % BLOCK_SIZE, 0);
        assert!(CHECKPOINT_A + CHECKPOINT_BYTES <= CHECKPOINT_B);
        assert_eq!(CHECKPOINT_B % BLOCK_SIZE, 0);
        assert!(CHECKPOINT_B + CHECKPOINT_BYTES <= CLEAN_SHUTDOWN_OFF);
        assert_eq!(CLEAN_SHUTDOWN_OFF % BLOCK_SIZE, 0);
        assert!(CLEAN_SHUTDOWN_OFF + CLEAN_SHUTDOWN_BYTES <= WAL_OFF);
        assert_eq!(WAL_OFF % BLOCK_SIZE, 0);
        assert!(WAL_OFF + WAL_BYTES <= DATA_REGION_OFF);
        assert_eq!(DATA_REGION_OFF % BLOCK_SIZE, 0);
    }

    #[test]
    fn file_pool_creates_reopens_and_grows() {
        let dir = std::env::temp_dir().join(format!("cubestor-s3pool-file-{}", std::process::id()));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("pool.img");
        let io = Arc::new(FilePoolIo::open_or_create(&path, Some(test_size(8))).unwrap());
        let pool = Pool::open(io, None).unwrap();
        let uuid = pool.superblock().pool_uuid;
        pool.resize(test_size(12)).unwrap();
        drop(pool);
        let io = Arc::new(FilePoolIo::open_or_create(&path, None).unwrap());
        let again = Pool::open(io, Some(uuid)).unwrap();
        assert_eq!(again.superblock().total_blocks, 12);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn same_group_resize_preserves_allocated_count_and_no_underflow() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(100)));
        let pool = Pool::open(io, None).unwrap();
        let mut blks = Vec::new();
        for _ in 0..50 {
            blks.push(pool.alloc_one().unwrap());
        }
        pool.resize(test_size(200)).unwrap();
        let (_, total, used, free) = pool.status();
        assert_eq!(total, 200);
        assert_eq!(used, 50);
        assert_eq!(free, 150);
        for blk in blks {
            pool.release_now(blk);
        }
        let (_, total, used, free) = pool.status();
        assert_eq!(total, 200);
        assert_eq!(used, 0);
        assert_eq!(free, 200);
    }

    #[test]
    fn file_pool_rejects_concurrent_open_with_flock() {
        let dir = std::env::temp_dir().join(format!(
            "cubestor-s3pool-flock-{}-{}",
            std::process::id(),
            uuid::Uuid::new_v4()
        ));
        let _ = fs::remove_dir_all(&dir);
        fs::create_dir_all(&dir).unwrap();
        let path = dir.join("pool.img");
        let first = FilePoolIo::open_or_create(&path, Some(test_size(8))).unwrap();
        let err = FilePoolIo::open_or_create(&path, None)
            .err()
            .expect("concurrent open must fail flock");
        assert_eq!(err.errno, libc::EAGAIN);
        drop(first);
        let second = FilePoolIo::open_or_create(&path, None).unwrap();
        assert_eq!(second.size_bytes(), test_size(8));
        drop(second);
        let _ = fs::remove_dir_all(&dir);
    }

    #[test]
    fn concurrent_resize_never_shrinks_superblock() {
        let io = Arc::new(FaultInjectPoolIo::new(test_size(64)));
        let pool = Arc::new(Pool::open(io.clone(), None).unwrap());
        let p1 = Arc::clone(&pool);
        let p2 = Arc::clone(&pool);
        let t1 = std::thread::spawn(move || p1.resize(test_size(128)));
        let t2 = std::thread::spawn(move || p2.resize(test_size(96)));
        let r1 = t1.join().unwrap();
        let r2 = t2.join().unwrap();
        // Either (96 then 128 -> both Ok) or (128 then 96 -> r1 Ok, r2 EINVAL).
        assert!(r1.is_ok());
        if let Err(err) = r2 {
            assert_eq!(err.errno, libc::EINVAL);
        }
        assert_eq!(pool.superblock().total_blocks, 128);
        let reopened = Pool::open(io, None).unwrap();
        assert_eq!(reopened.superblock().total_blocks, 128);
    }

    #[test]
    fn allocator_scales_across_multiple_groups_and_reuses_freed_blocks() {
        let total = GROUP_BLOCKS * 2 + 128;
        let mut alloc = Allocator::new(total);
        // Allocate across group 0 into group 1 quickly via word-level scan.
        for _ in 0..GROUP_BLOCKS + 5 {
            alloc.alloc_one().unwrap();
        }
        assert_eq!(alloc.used_blocks(), GROUP_BLOCKS + 5);
        let (start, got) = alloc.alloc_up_to(16).unwrap();
        assert_eq!(got, 16);
        assert!(start >= GROUP_BLOCKS as u32);
        // Queue pending free, verify blocks stay reserved until advance_durable.
        let freed: Vec<u32> = (start..start + got).collect();
        alloc.queue_pending_free(10, freed.clone());
        let (next_blk, _) = alloc.alloc_up_to(1).unwrap();
        assert!(!freed.contains(&next_blk));
        alloc.advance_durable(10);
        assert_eq!(alloc.free_blocks(), total - (GROUP_BLOCKS + 6));
    }
}
