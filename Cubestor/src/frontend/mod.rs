// Copyright (C) 2026 Tencent. All rights reserved.
// Author: Chengguang Xu <charliecgxu@tencent.com>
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

mod defer;
pub mod nbd;
pub mod nvme;
pub mod ublk;

pub const DEFAULT_FRONTEND_IO_QUEUES: u16 = 4;
pub const MAX_FRONTEND_IO_QUEUES: u16 = 128;

/// Never round the backend's logical block size or truncate a partial last block.
fn validate_geometry(virtual_size: u64, min_block: u32, max_io: u32) -> Result<(), String> {
    if min_block < 512 || !min_block.is_power_of_two() || min_block > max_io {
        return Err(format!(
            "invalid logical block size {min_block} (maximum I/O {max_io})"
        ));
    }
    if virtual_size == 0 || !virtual_size.is_multiple_of(u64::from(min_block)) {
        return Err(format!(
            "volume size {virtual_size} must be a positive multiple of {min_block} bytes"
        ));
    }
    Ok(())
}

/// Number of online CPUs reported by the kernel (always at least 1).
pub fn online_cpus() -> usize {
    // SAFETY: `sysconf(_SC_NPROCESSORS_ONLN)` is a read-only POSIX query with no pointer arguments.
    let cpus = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
    if cpus < 1 {
        1
    } else {
        cpus as usize
    }
}

/// Worker threads when `threads` is omitted. NBD, NVMe, and ublk share this pool
/// size: four times the online CPU count, clamped to 16..=256.
pub fn default_worker_threads() -> usize {
    (online_cpus() * 4).clamp(16, 256)
}

/// Runtime upper bound for per-volume I/O queues/connections:
/// bounded by both online CPUs and worker thread count, and clamped to
/// `1..=MAX_FRONTEND_IO_QUEUES`.
pub fn max_io_queues_for(online_cpus: usize, worker_threads: usize) -> u16 {
    online_cpus
        .min(worker_threads)
        .clamp(1, MAX_FRONTEND_IO_QUEUES as usize) as u16
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn max_io_queues_respects_cpus_threads_and_bounds() {
        assert_eq!(max_io_queues_for(16, 64), 16);
        assert_eq!(max_io_queues_for(32, 2), 2);
        assert_eq!(max_io_queues_for(2, 16), 2);
        assert_eq!(max_io_queues_for(0, 16), 1);
        assert_eq!(max_io_queues_for(16, 0), 1);
        assert_eq!(max_io_queues_for(2048, 2048), MAX_FRONTEND_IO_QUEUES);
    }

    #[test]
    fn rejects_invalid_logical_geometry() {
        for (size, block) in [(0, 512), (4096, 0), (4096, 256), (3072, 1536), (4608, 4096)] {
            assert!(super::validate_geometry(size, block, 65536).is_err());
        }
        assert!(super::validate_geometry(4096, 4096, 2048).is_err());
    }
}
