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

/// Worker threads when `threads` is omitted. NBD and NVMe share this pool size:
/// four times the online CPU count, clamped to 16..=256.
pub fn default_worker_threads() -> usize {
    // SAFETY: `sysconf(_SC_NPROCESSORS_ONLN)` is a read-only POSIX query with no pointer arguments.
    let cpus = unsafe { libc::sysconf(libc::_SC_NPROCESSORS_ONLN) };
    let n = if cpus < 1 { 1 } else { cpus as usize };
    (n * 4).clamp(16, 256)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use crate::backend::s3pool::engine::{Engine, S3PoolSession};
    use crate::backend::s3pool::pool::{FaultInjectPoolIo, BLOCK_SIZE, DATA_REGION_OFF};
    use crate::backend::s3pool::wal::VolumeRole;
    use crate::core::{Backend, Result, Session};

    /// Real 4Kn sessions backed by an in-memory pool, without an S3 endpoint.
    pub(super) struct TestPool(Arc<Engine>);

    impl TestPool {
        pub(super) fn new(size: u64) -> Self {
            let io = FaultInjectPoolIo::new(DATA_REGION_OFF + 64 * BLOCK_SIZE);
            let engine = Engine::open(Arc::new(io)).unwrap();
            engine.create_volume("disk", size, VolumeRole::Data).unwrap();
            Self(engine)
        }
    }

    impl Backend for TestPool {
        fn name(&self) -> &'static str {
            "s3pool"
        }

        fn list_exports(&self) -> Result<Vec<String>> {
            Ok(self.0.list_exports())
        }

        fn open(&self, name: &str, readonly: bool) -> Result<Arc<dyn Session>> {
            Ok(Arc::new(S3PoolSession::open(self.0.clone(), name, readonly)?))
        }

        fn shutdown(&self) {
            self.0.shutdown();
        }
    }

    #[test]
    fn rejects_invalid_logical_geometry() {
        for (size, block) in [(0, 512), (4096, 0), (4096, 256), (3072, 1536), (4608, 4096)] {
            assert!(super::validate_geometry(size, block, 65536).is_err());
        }
        assert!(super::validate_geometry(4096, 4096, 2048).is_err());
    }
}
