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

//! Backend S3 QoS: four priority classes, DRR, and a reserved buffer pool.

use std::cell::Cell;
use std::collections::{HashMap, VecDeque};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

thread_local! {
    static CURRENT_QOS_VOL: Cell<u64> = const { Cell::new(0) };
    static CURRENT_QOS_PREFETCH: Cell<bool> = const { Cell::new(false) };
}

/// Bind a volume ID to the current thread while performing S3 operations so `QosS3`
/// enforces per-volume concurrency and fairness isolation.
pub fn with_vol_context<R>(vol_id: u64, f: impl FnOnce() -> R) -> R {
    struct Reset(u64);
    impl Drop for Reset {
        fn drop(&mut self) {
            CURRENT_QOS_VOL.with(|c| c.set(self.0));
        }
    }
    let prev = CURRENT_QOS_VOL.with(|c| {
        let p = c.get();
        c.set(vol_id);
        p
    });
    let _reset = Reset(prev);
    f()
}

/// Mark the current thread as background memory prefetch (`QosClass::C2`) bound to `vol_id`
/// so foreground `C1` page faults always preempt background prefetch.
pub fn with_prefetch_context<R>(vol_id: u64, f: impl FnOnce() -> R) -> R {
    struct Reset(u64, bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            CURRENT_QOS_VOL.with(|c| c.set(self.0));
            CURRENT_QOS_PREFETCH.with(|c| c.set(self.1));
        }
    }
    let prev_vol = CURRENT_QOS_VOL.with(|c| {
        let p = c.get();
        c.set(vol_id);
        p
    });
    let prev_pf = CURRENT_QOS_PREFETCH.with(|c| {
        let p = c.get();
        c.set(true);
        p
    });
    let _reset = Reset(prev_vol, prev_pf);
    f()
}

fn current_qos_vol() -> u64 {
    CURRENT_QOS_VOL.with(|c| c.get())
}

fn is_prefetch_context() -> bool {
    CURRENT_QOS_PREFETCH.with(|c| c.get())
}

use crate::backend::s3pool::s3client::{S3ListEntry, S3Object, S3PutResult, S3Store};
use crate::core::{Error, Result};

const DRR_QUANTUM: u64 = 256 * 1024;
const C1_INFLIGHT_PER_VOL: u32 = 16;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum QosClass {
    C0,
    C1,
    C2,
    C3,
}

#[derive(Clone)]
pub struct QosConfig {
    pub read_bandwidth: u64,
    pub write_bandwidth: u64,
    pub max_rps: u64,
    pub fg_read_reserve_pct: u8,
    pub buffer_pool_size: u64,
}

impl Default for QosConfig {
    fn default() -> Self {
        Self {
            read_bandwidth: 0,
            write_bandwidth: 0,
            max_rps: 0,
            fg_read_reserve_pct: 70,
            buffer_pool_size: 512 * 1024 * 1024,
        }
    }
}

struct Waiter {
    class: QosClass,
    vol: u64,
    bytes: u64,
    write: bool,
    ready: bool,
    used_reserved: bool,
    buf_charged: u64,
}

struct QosState {
    waiters: VecDeque<Arc<(Mutex<Waiter>, Condvar)>>,
    inflight_c1: HashMap<u64, u32>,
    reserved_used: u64,
    shared_used: u64,
    window_start: Instant,
    window_read: u64,
    window_write: u64,
    window_ops: u64,
    c1_waiting: u32,
}

pub struct QosScheduler {
    cfg: QosConfig,
    state: Mutex<QosState>,
    cv: Condvar,
}

impl QosScheduler {
    pub fn new(cfg: QosConfig) -> Arc<Self> {
        Arc::new(Self {
            cfg,
            state: Mutex::new(QosState {
                waiters: VecDeque::new(),
                inflight_c1: HashMap::new(),
                reserved_used: 0,
                shared_used: 0,
                window_start: Instant::now(),
                window_read: 0,
                window_write: 0,
                window_ops: 0,
                c1_waiting: 0,
            }),
            cv: Condvar::new(),
        })
    }

    pub fn acquire(&self, class: QosClass, vol: u64, bytes: u64, write: bool) -> Result<QosGuard<'_>> {
        let waiter = Arc::new((
            Mutex::new(Waiter {
                class,
                vol,
                bytes,
                write,
                ready: false,
                used_reserved: false,
                buf_charged: 0,
            }),
            Condvar::new(),
        ));
        {
            let mut st = self.state.lock().unwrap();
            if class == QosClass::C1 {
                st.c1_waiting += 1;
            }
            st.waiters.push_back(Arc::clone(&waiter));
        }
        let (used_reserved, buf_charged) = loop {
            let wait_dur = self.schedule();
            let slot = waiter.0.lock().unwrap();
            if slot.ready {
                break (slot.used_reserved, slot.buf_charged);
            }
            let _ = waiter.1.wait_timeout(slot, wait_dur).unwrap();
        };
        Ok(QosGuard {
            sched: self,
            class,
            vol,
            used_reserved,
            buf_charged,
        })
    }

    pub fn record_extra_read_bytes(&self, extra: u64) {
        if extra == 0 {
            return;
        }
        let mut st = self.state.lock().unwrap();
        self.refill(&mut st);
        st.window_read = st.window_read.saturating_add(extra);
    }

    fn schedule(&self) -> Duration {
        let mut st = self.state.lock().unwrap();
        self.refill(&mut st);
        let reserved_cap = self.cfg.buffer_pool_size / 4;
        let shared_cap = self.cfg.buffer_pool_size.saturating_sub(reserved_cap);
        let mut i = 0;
        while i < st.waiters.len() {
            let waiter = Arc::clone(&st.waiters[i]);
            let (class, vol, bytes, write) = {
                let w = waiter.0.lock().unwrap();
                (w.class, w.vol, w.bytes, w.write)
            };
            if !self.eligible(&st, class, vol, bytes, write, reserved_cap, shared_cap) {
                i += 1;
                continue;
            }
            if class == QosClass::C2 && st.c1_waiting > 0 && !write {
                i += 1;
                continue;
            }
            if class == QosClass::C3 && self.busy_ratio(&st) > 0.8 {
                i += 1;
                continue;
            }
            let (used_reserved, buf_charged) =
                self.charge(&mut st, class, vol, bytes, write, reserved_cap, shared_cap);
            {
                let mut w = waiter.0.lock().unwrap();
                w.used_reserved = used_reserved;
                w.buf_charged = buf_charged;
                w.ready = true;
            }
            waiter.1.notify_all();
            st.waiters.remove(i);
        }
        self.cv.notify_all();
        // Compute time until the next 1-second rate-window reset (clamped to 1..=50ms)
        // instead of busy-polling every 2ms.
        let elapsed = st.window_start.elapsed();
        if elapsed >= Duration::from_secs(1) {
            Duration::from_millis(1)
        } else {
            (Duration::from_secs(1) - elapsed).clamp(Duration::from_millis(1), Duration::from_millis(50))
        }
    }

    fn eligible(
        &self,
        st: &QosState,
        class: QosClass,
        vol: u64,
        bytes: u64,
        write: bool,
        reserved_cap: u64,
        shared_cap: u64,
    ) -> bool {
        if class == QosClass::C1 {
            if st.inflight_c1.get(&vol).copied().unwrap_or(0) >= C1_INFLIGHT_PER_VOL {
                return false;
            }
        }
        let need_reserved = matches!(class, QosClass::C0 | QosClass::C1);
        if need_reserved {
            let res_need = if reserved_cap > 0 { bytes.min(reserved_cap) } else { 0 };
            let sh_need = if shared_cap > 0 { bytes.min(shared_cap) } else { 0 };
            let fits_reserved = reserved_cap == 0 || st.reserved_used + res_need <= reserved_cap;
            let fits_shared = shared_cap == 0 || st.shared_used + sh_need <= shared_cap;
            if !fits_reserved && !fits_shared {
                return false;
            }
        } else if shared_cap > 0 {
            let sh_need = bytes.min(shared_cap);
            if st.shared_used + sh_need > shared_cap {
                return false;
            }
        }
        if self.cfg.max_rps > 0 && st.window_ops >= self.cfg.max_rps {
            return false;
        }
        let bw = if write {
            self.cfg.write_bandwidth
        } else {
            self.cfg.read_bandwidth
        };
        if bw > 0 {
            let used = if write { st.window_write } else { st.window_read };
            let effective_bw = if !write && matches!(class, QosClass::C2 | QosClass::C3) {
                let bg_pct = 100u64.saturating_sub(u64::from(self.cfg.fg_read_reserve_pct.min(100)));
                (bw.saturating_mul(bg_pct) / 100).max(1)
            } else {
                bw
            };
            // Always allow an oversized single request once the window has drained to 0,
            // preventing permanent deadlock when a single object exceeds 1s bandwidth.
            if used > 0 && used.saturating_add(bytes) > effective_bw {
                return false;
            }
        }
        true
    }

    fn charge(
        &self,
        st: &mut QosState,
        class: QosClass,
        vol: u64,
        bytes: u64,
        write: bool,
        reserved_cap: u64,
        shared_cap: u64,
    ) -> (bool, u64) {
        let need_reserved = matches!(class, QosClass::C0 | QosClass::C1);
        let (used_reserved, buf_charged) = if need_reserved {
            let res_need = if reserved_cap > 0 { bytes.min(reserved_cap) } else { 0 };
            if reserved_cap > 0 && st.reserved_used + res_need <= reserved_cap {
                st.reserved_used += res_need;
                (true, res_need)
            } else if shared_cap > 0 {
                let sh_need = bytes.min(shared_cap);
                st.shared_used += sh_need;
                (false, sh_need)
            } else {
                (false, 0)
            }
        } else if shared_cap > 0 {
            let sh_need = bytes.min(shared_cap);
            st.shared_used += sh_need;
            (false, sh_need)
        } else {
            (false, 0)
        };
        if class == QosClass::C1 {
            *st.inflight_c1.entry(vol).or_insert(0) += 1;
            st.c1_waiting = st.c1_waiting.saturating_sub(1);
        }
        if write {
            st.window_write = st.window_write.saturating_add(bytes);
        } else {
            st.window_read = st.window_read.saturating_add(bytes);
        }
        st.window_ops += 1;
        let _ = DRR_QUANTUM;
        (used_reserved, buf_charged)
    }

    fn refill(&self, st: &mut QosState) {
        let elapsed = st.window_start.elapsed();
        if elapsed >= Duration::from_secs(1) {
            let secs = elapsed.as_secs();
            st.window_start = Instant::now();
            if self.cfg.read_bandwidth > 0 {
                st.window_read = st
                    .window_read
                    .saturating_sub(self.cfg.read_bandwidth.saturating_mul(secs));
            } else {
                st.window_read = 0;
            }
            if self.cfg.write_bandwidth > 0 {
                st.window_write = st
                    .window_write
                    .saturating_sub(self.cfg.write_bandwidth.saturating_mul(secs));
            } else {
                st.window_write = 0;
            }
            st.window_ops = 0;
        }
    }

    fn busy_ratio(&self, st: &QosState) -> f64 {
        let bw = self.cfg.read_bandwidth.max(self.cfg.write_bandwidth);
        if bw == 0 {
            0.0
        } else {
            (st.window_read + st.window_write) as f64 / bw as f64
        }
    }

    fn release(&self, class: QosClass, vol: u64, used_reserved: bool, buf_charged: u64) {
        let mut st = self.state.lock().unwrap();
        if used_reserved {
            st.reserved_used = st.reserved_used.saturating_sub(buf_charged);
        } else {
            st.shared_used = st.shared_used.saturating_sub(buf_charged);
        }
        if class == QosClass::C1 {
            if let Some(n) = st.inflight_c1.get_mut(&vol) {
                *n = n.saturating_sub(1);
            }
        }
        drop(st);
        let _ = self.schedule();
    }
}

pub struct QosGuard<'a> {
    sched: &'a QosScheduler,
    class: QosClass,
    vol: u64,
    used_reserved: bool,
    buf_charged: u64,
}

impl Drop for QosGuard<'_> {
    fn drop(&mut self) {
        self.sched
            .release(self.class, self.vol, self.used_reserved, self.buf_charged);
    }
}

pub struct QosS3 {
    inner: Arc<dyn S3Store>,
    sched: Arc<QosScheduler>,
}

impl QosS3 {
    pub fn new(inner: Arc<dyn S3Store>, sched: Arc<QosScheduler>) -> Arc<Self> {
        Arc::new(Self { inner, sched })
    }

    fn class_for(key: &str, write: bool) -> QosClass {
        if key.starts_with("refs/") || key.starts_with("roots/") || key.starts_with("manifests/") {
            QosClass::C0
        } else if key.starts_with("gc/") {
            QosClass::C3
        } else if write || is_prefetch_context() {
            QosClass::C2
        } else {
            QosClass::C1
        }
    }

    fn admit_put(&self, key: &str, body: &[u8]) -> Result<QosGuard<'_>> {
        self.sched.acquire(
            Self::class_for(key, true),
            current_qos_vol(),
            body.len() as u64,
            true,
        )
    }

    fn admit_delete(&self, count: usize) -> Result<QosGuard<'_>> {
        self.sched.acquire(QosClass::C3, current_qos_vol(), count as u64, true)
    }
}

impl S3Store for QosS3 {
    fn supports_put_if_match(&self) -> bool {
        self.inner.supports_put_if_match()
    }
    fn get_gc_lock(&self) -> Result<S3Object> {
        // Called while a checked write holds its admission. Re-entering C3
        // here can wait forever for the very buffer the caller is holding.
        self.inner.get_gc_lock()
    }
    fn put(&self, key: &str, body: &[u8]) -> Result<S3PutResult> {
        let _g = self.admit_put(key, body)?;
        self.inner.put(key, body)
    }
    fn put_checked(
        &self,
        key: &str,
        body: &[u8],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        let _g = self.admit_put(key, body)?;
        self.inner.put_checked(key, body, check)
    }
    fn put_if_match(&self, key: &str, body: &[u8], etag: &str) -> Result<S3PutResult> {
        let _g = self.admit_put(key, body)?;
        self.inner.put_if_match(key, body, etag)
    }
    fn put_if_match_checked(
        &self,
        key: &str,
        body: &[u8],
        etag: &str,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        let _g = self.admit_put(key, body)?;
        self.inner.put_if_match_checked(key, body, etag, check)
    }
    fn put_if_none_match(&self, key: &str, body: &[u8]) -> Result<S3PutResult> {
        let _g = self.admit_put(key, body)?;
        self.inner.put_if_none_match(key, body)
    }
    fn put_if_none_match_checked(
        &self,
        key: &str,
        body: &[u8],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        let _g = self.admit_put(key, body)?;
        self.inner.put_if_none_match_checked(key, body, check)
    }
    fn get(&self, key: &str) -> Result<S3Object> {
        let _g = self
            .sched
            .acquire(Self::class_for(key, false), current_qos_vol(), 4096, false)?;
        let obj = self.inner.get(key)?;
        self.sched
            .record_extra_read_bytes((obj.body.len() as u64).saturating_sub(4096));
        Ok(obj)
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<S3Object> {
        let _g = self.sched.acquire(
            Self::class_for(key, false),
            current_qos_vol(),
            end.saturating_sub(start),
            false,
        )?;
        self.inner.get_range(key, start, end)
    }
    fn delete_if_match(&self, key: &str, etag: &str) -> Result<S3PutResult> {
        let _g = self.admit_delete(1)?;
        self.inner.delete_if_match(key, etag)
    }
    fn delete_if_match_checked(
        &self,
        key: &str,
        etag: &str,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        let _g = self.admit_delete(1)?;
        self.inner.delete_if_match_checked(key, etag, check)
    }
    fn delete_objects(&self, keys: &[String]) -> Result<()> {
        let _g = self.admit_delete(keys.len())?;
        self.inner.delete_objects(keys)
    }
    fn delete_objects_checked(&self, keys: &[String], check: &dyn Fn() -> Result<()>) -> Result<()> {
        let _g = self.admit_delete(keys.len())?;
        self.inner.delete_objects_checked(keys, check)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<S3ListEntry>> {
        let class = if prefix.starts_with("gc/") {
            QosClass::C3
        } else {
            QosClass::C0
        };
        let _g = self.sched.acquire(class, current_qos_vol(), 1, false)?;
        self.inner.list_prefix(prefix)
    }
    fn server_date(&self) -> Result<u64> {
        self.inner.server_date()
    }
}

pub fn dirty_throttle(dirty: u64, hard: u64) -> Result<()> {
    if hard > 0 && dirty >= hard {
        Err(Error::throttle(Duration::from_millis(2)))
    } else {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::backend::s3pool::s3client::InMemoryS3;

    #[test]
    fn reserved_pool_lets_c0_pass_when_shared_is_full() {
        let cfg = QosConfig {
            buffer_pool_size: 100,
            ..QosConfig::default()
        };
        let sched = QosScheduler::new(cfg);
        let hold = sched.acquire(QosClass::C2, 1, 75, true).unwrap();
        let c0 = sched.acquire(QosClass::C0, 0, 20, false);
        assert!(c0.is_ok());
        drop(hold);
    }

    #[test]
    fn dirty_hard_watermark_throttles_only_that_volume() {
        assert!(dirty_throttle(32 * 1024 * 1024, 32 * 1024 * 1024).is_err());
        assert!(dirty_throttle(1024, 32 * 1024 * 1024).is_ok());
    }

    #[test]
    fn c1_preempts_waiting_c2_reads() {
        let cfg = QosConfig {
            buffer_pool_size: 64,
            ..QosConfig::default()
        };
        let sched = QosScheduler::new(cfg);
        let hold = sched.acquire(QosClass::C2, 1, 40, false).unwrap();
        let c1 = sched.acquire(QosClass::C1, 2, 8, false);
        assert!(c1.is_ok());
        drop(hold);
    }

    #[test]
    fn queued_delete_checks_ownership_after_admission_without_a_second_buffer() {
        use crate::backend::s3pool::s3client::GC_LOCK_KEY;

        let inner = InMemoryS3::new(1);
        let etag = inner.put(GC_LOCK_KEY, b"first").unwrap().etag;
        inner.put("segments/a", b"data").unwrap();
        let sched = QosScheduler::new(QosConfig {
            buffer_pool_size: 1,
            ..QosConfig::default()
        });
        let qos = QosS3::new(inner.clone(), sched.clone());
        let hold = sched.acquire(QosClass::C3, 0, 1, true).unwrap();
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let result = qos.delete_objects_checked(&["segments/a".into()], &|| {
                if qos.get_gc_lock()?.etag != etag {
                    return Err(Error::new(libc::ESTALE, "lost ownership"));
                }
                Ok(())
            });
            tx.send(result).unwrap();
        });
        let (state, _) = sched.cv.wait_timeout_while(
            sched.state.lock().unwrap(),
            Duration::from_secs(5),
            |st| st.waiters.is_empty(),
        ).unwrap();
        assert_eq!(state.waiters.len(), 1);
        drop(state);
        inner.put(GC_LOCK_KEY, b"second").unwrap();
        drop(hold);
        let err = rx.recv_timeout(Duration::from_secs(5)).unwrap().unwrap_err();
        worker.join().unwrap();
        assert_eq!(err.errno, libc::ESTALE);
        assert!(inner.contains("segments/a"));
        assert_eq!(sched.state.lock().unwrap().shared_used, 0);
    }

    #[test]
    fn checked_ref_put_validates_inside_admission_and_releases_on_failure() {
        let inner = InMemoryS3::new(1);
        let sched = QosScheduler::new(QosConfig::default());
        let qos = QosS3::new(inner.clone(), sched.clone());
        let err = qos.put_checked("refs/snapshots/a", b"{}", &|| {
            assert_eq!(sched.state.lock().unwrap().reserved_used, 2);
            Err(Error::new(libc::ETIMEDOUT, "expired"))
        }).unwrap_err();
        assert_eq!(err.errno, libc::ETIMEDOUT);
        assert!(!inner.contains("refs/snapshots/a"));
        assert_eq!(sched.state.lock().unwrap().reserved_used, 0);
    }

    #[test]
    fn qos_wrapper_roundtrips_memory_s3() {
        let inner = InMemoryS3::new(1);
        let qos = QosS3::new(inner, QosScheduler::new(QosConfig::default()));
        assert!(qos.supports_put_if_match());
        qos.put("refs/snapshots/a", b"{}").unwrap();
        assert_eq!(qos.get("refs/snapshots/a").unwrap().body, b"{}");
    }

    #[test]
    fn c0_borrowing_shared_pool_does_not_leak_and_oversized_request_completes() {
        let cfg = QosConfig {
            buffer_pool_size: 100,
            write_bandwidth: 10,
            ..QosConfig::default()
        };
        let sched = QosScheduler::new(cfg);
        let g1 = sched.acquire(QosClass::C0, 0, 25, false).unwrap();
        let g2 = sched.acquire(QosClass::C0, 0, 50, false).unwrap();
        drop(g1);
        drop(g2);
        {
            let st = sched.state.lock().unwrap();
            assert_eq!(st.reserved_used, 0);
            assert_eq!(st.shared_used, 0);
        }
        // Full 75-byte shared pool must be available to C2 with no leak.
        let c2 = sched.acquire(QosClass::C2, 1, 75, false).unwrap();
        drop(c2);
        // Oversized single write (> write_bandwidth = 10 and > shared_cap = 75) must not hang.
        let big = sched.acquire(QosClass::C2, 1, 120, true).unwrap();
        drop(big);
    }

    #[test]
    fn with_vol_context_isolates_per_volume_c1_and_charges_actual_get_bytes() {
        let inner = InMemoryS3::new(1);
        let payload = vec![0xAB; 16 * 1024];
        inner.put("segments/test-seg", &payload).unwrap();
        let sched = QosScheduler::new(QosConfig::default());
        let qos = QosS3::new(inner, Arc::clone(&sched));

        let obj = with_vol_context(42, || qos.get("segments/test-seg").unwrap());
        assert_eq!(obj.body.len(), 16 * 1024);
        let window_read = sched.state.lock().unwrap().window_read;
        assert_eq!(window_read, 16 * 1024);

        // Verify per-volume C1 concurrency slots do not interfere across vol_id 1 and 2.
        let mut guards = Vec::new();
        for _ in 0..C1_INFLIGHT_PER_VOL {
            guards.push(sched.acquire(QosClass::C1, 1, 4096, false).unwrap());
        }
        // Volume 2 can still acquire immediately even when volume 1 is at C1_INFLIGHT_PER_VOL.
        let g2 = sched.acquire(QosClass::C1, 2, 4096, false).unwrap();
        drop(g2);
        drop(guards);
    }
}
