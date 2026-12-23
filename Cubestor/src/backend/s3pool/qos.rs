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
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::sync::{Arc, Condvar, Mutex};
use std::time::{Duration, Instant};

thread_local! {
    static CURRENT_QOS_VOL: Cell<u64> = const { Cell::new(0) };
    static CURRENT_QOS_PREFETCH: Cell<bool> = const { Cell::new(false) };
    static CURRENT_QOS_MEMORY: Cell<bool> = const { Cell::new(false) };
    static CURRENT_QOS_TASK: Cell<u64> = const { Cell::new(0) };
    static CURRENT_QOS_BG: Cell<bool> = const { Cell::new(false) };
    static CURRENT_QOS_MAINT: Cell<bool> = const { Cell::new(false) };
}

/// Bind a volume ID to the current thread while performing S3 operations so `QosS3`
/// enforces per-volume concurrency and fairness isolation.
pub fn with_vol_context<R>(vol_id: u64, f: impl FnOnce() -> R) -> R {
    with_vol_role(vol_id, false, f)
}

pub fn with_vol_role<R>(vol_id: u64, memory: bool, f: impl FnOnce() -> R) -> R {
    struct Reset(u64, bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            CURRENT_QOS_VOL.with(|c| c.set(self.0));
            CURRENT_QOS_MEMORY.with(|c| c.set(self.1));
        }
    }
    let prev_vol = CURRENT_QOS_VOL.with(|c| {
        let p = c.get();
        c.set(vol_id);
        p
    });
    let prev_mem = CURRENT_QOS_MEMORY.with(|c| {
        let p = c.get();
        c.set(memory);
        p
    });
    let _reset = Reset(prev_vol, prev_mem);
    f()
}

/// Bind a publish task so concurrent publishes share C2 by DRR instead of FIFO.
pub fn with_publish_context<R>(task_id: u64, f: impl FnOnce() -> R) -> R {
    struct Reset(u64, bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            CURRENT_QOS_TASK.with(|c| c.set(self.0));
            CURRENT_QOS_BG.with(|c| c.set(self.1));
        }
    }
    let prev_task = CURRENT_QOS_TASK.with(|c| {
        let p = c.get();
        c.set(task_id);
        p
    });
    let prev_bg = CURRENT_QOS_BG.with(|c| {
        let p = c.get();
        c.set(true);
        p
    });
    let _reset = Reset(prev_task, prev_bg);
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
    let prev_bg = CURRENT_QOS_BG.with(|c| {
        let p = c.get();
        c.set(true);
        p
    });
    let prev_mem = CURRENT_QOS_MEMORY.with(|c| {
        let p = c.get();
        c.set(true);
        p
    });
    let _reset = Reset(prev_vol, prev_pf);
    let _bg = BgReset(prev_bg);
    let _mem = MemReset(prev_mem);
    f()
}

struct BgReset(bool);
impl Drop for BgReset {
    fn drop(&mut self) {
        CURRENT_QOS_BG.with(|c| c.set(self.0));
    }
}

struct MemReset(bool);
impl Drop for MemReset {
    fn drop(&mut self) {
        CURRENT_QOS_MEMORY.with(|c| c.set(self.0));
    }
}

fn current_qos_vol() -> u64 {
    CURRENT_QOS_VOL.with(|c| c.get())
}

fn is_prefetch_context() -> bool {
    CURRENT_QOS_PREFETCH.with(|c| c.get())
}

fn current_qos_memory() -> bool {
    CURRENT_QOS_MEMORY.with(|c| c.get())
}

fn current_qos_task() -> u64 {
    CURRENT_QOS_TASK.with(|c| c.get())
}

pub fn in_background_pool() -> bool {
    CURRENT_QOS_BG.with(|c| c.get())
}

fn is_maint_context() -> bool {
    CURRENT_QOS_MAINT.with(|c| c.get())
}

/// Mark GC and compaction S3 traffic as `QosClass::C3`.
pub fn with_maint_context<R>(f: impl FnOnce() -> R) -> R {
    struct Reset(bool);
    impl Drop for Reset {
        fn drop(&mut self) {
            CURRENT_QOS_MAINT.with(|c| c.set(self.0));
        }
    }
    let prev = CURRENT_QOS_MAINT.with(|c| {
        let p = c.get();
        c.set(true);
        p
    });
    let _reset = Reset(prev);
    f()
}

fn drr_flow_id() -> u64 {
    let task = current_qos_task();
    if task != 0 {
        task | (1 << 63)
    } else {
        current_qos_vol()
    }
}

use crate::backend::s3pool::s3client::{S3ListEntry, S3Object, S3PutResult, S3Store};
use crate::core::{Error, Result};

const DRR_QUANTUM: u64 = 256 * 1024;
const C2_DRR_QUANTUM: u64 = 4 * 1024 * 1024;
const C1_INFLIGHT_PER_VOL: u32 = 16;
const C3_INFLIGHT_MAX: u32 = 2;
const S3_CONN_MAX: u32 = 64;
const C0_CONN_RESERVE: u32 = 8;
const FLUSH_SLOW: Duration = Duration::from_millis(5);
const WAL_BG_BACKOFF_PCT: u64 = 50;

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
    flow: u64,
    bytes: u64,
    write: bool,
    memory: bool,
    ready: bool,
    used_reserved: bool,
    buf_charged: u64,
}

struct Flow {
    deficit: u64,
    queued: u32,
    memory: bool,
}

struct QosState {
    waiters: VecDeque<Arc<(Mutex<Waiter>, Condvar)>>,
    flows: HashMap<(u8, u64), Flow>,
    rr: [VecDeque<u64>; 4],
    inflight_c1: HashMap<u64, u32>,
    reserved_used: u64,
    shared_used: u64,
    window_start: Instant,
    window_read: u64,
    window_write: u64,
    window_c1c2: u64,
    window_ops: u64,
    c1_waiting: u32,
    inflight_c3: u32,
    inflight_conn: u32,
    inflight_c0: u32,
}

fn class_key(class: QosClass) -> u8 {
    match class {
        QosClass::C0 => 0,
        QosClass::C1 => 1,
        QosClass::C2 => 2,
        QosClass::C3 => 3,
    }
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
                flows: HashMap::new(),
                rr: [
                    VecDeque::new(),
                    VecDeque::new(),
                    VecDeque::new(),
                    VecDeque::new(),
                ],
                inflight_c1: HashMap::new(),
                reserved_used: 0,
                shared_used: 0,
                window_start: Instant::now(),
                window_read: 0,
                window_write: 0,
                window_c1c2: 0,
                window_ops: 0,
                c1_waiting: 0,
                inflight_c3: 0,
                inflight_conn: 0,
                inflight_c0: 0,
            }),
            cv: Condvar::new(),
        })
    }

    pub fn acquire(
        &self,
        class: QosClass,
        vol: u64,
        bytes: u64,
        write: bool,
    ) -> Result<QosGuard<'_>> {
        let flow = drr_flow_id();
        let memory = current_qos_memory();
        let waiter = Arc::new((
            Mutex::new(Waiter {
                class,
                vol,
                flow,
                bytes,
                write,
                memory,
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
            let entry = st.flows.entry((class_key(class), flow)).or_insert(Flow {
                deficit: 0,
                queued: 0,
                memory,
            });
            entry.queued += 1;
            entry.memory |= memory;
            let rr = &mut st.rr[class_key(class) as usize];
            if !rr.iter().any(|id| *id == flow) {
                rr.push_back(flow);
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
        loop {
            let mut admitted = false;
            for class in [QosClass::C0, QosClass::C1, QosClass::C2, QosClass::C3] {
                if self.admit_one(&mut st, class, reserved_cap, shared_cap) {
                    admitted = true;
                    break;
                }
            }
            if !admitted {
                break;
            }
        }
        self.cv.notify_all();
        let elapsed = st.window_start.elapsed();
        if elapsed >= Duration::from_secs(1) {
            Duration::from_millis(1)
        } else {
            (Duration::from_secs(1) - elapsed)
                .clamp(Duration::from_millis(1), Duration::from_millis(50))
        }
    }

    fn admit_one(
        &self,
        st: &mut QosState,
        class: QosClass,
        reserved_cap: u64,
        shared_cap: u64,
    ) -> bool {
        let class_idx = class_key(class) as usize;
        let rounds = st.rr[class_idx].len();
        if rounds == 0 {
            return false;
        }
        let sole = rounds == 1;
        for _ in 0..rounds {
            let Some(flow) = st.rr[class_idx].pop_front() else {
                return false;
            };
            let Some(idx) = st.waiters.iter().position(|waiter| {
                let w = waiter.0.lock().unwrap();
                w.class == class && w.flow == flow && !w.ready
            }) else {
                st.flows.remove(&(class_key(class), flow));
                continue;
            };
            let (vol, bytes, write, memory) = {
                let w = st.waiters[idx].0.lock().unwrap();
                (w.vol, w.bytes, w.write, w.memory)
            };
            let blocked = !self.eligible(st, class, vol, bytes, write, reserved_cap, shared_cap)
                || (class == QosClass::C2 && st.c1_waiting > 0 && !write)
                || (class == QosClass::C3 && self.busy_ratio(st) > 0.8);
            if blocked {
                st.rr[class_idx].push_back(flow);
                continue;
            }
            let quantum = self.quantum(class, memory);
            let flow_state = st.flows.entry((class_key(class), flow)).or_insert(Flow {
                deficit: 0,
                queued: 1,
                memory,
            });
            flow_state.deficit = flow_state.deficit.saturating_add(quantum);
            if sole {
                while flow_state.deficit < bytes {
                    flow_state.deficit = flow_state.deficit.saturating_add(quantum);
                }
            }
            if flow_state.deficit < bytes {
                st.rr[class_idx].push_back(flow);
                continue;
            }
            let waiter = Arc::clone(&st.waiters[idx]);
            let (used_reserved, buf_charged) =
                self.charge(st, class, vol, bytes, write, reserved_cap, shared_cap);
            if let Some(flow_state) = st.flows.get_mut(&(class_key(class), flow)) {
                flow_state.deficit = flow_state.deficit.saturating_sub(bytes);
                flow_state.queued = flow_state.queued.saturating_sub(1);
                if flow_state.queued == 0 {
                    st.flows.remove(&(class_key(class), flow));
                } else {
                    st.rr[class_idx].push_back(flow);
                }
            }
            {
                let mut w = waiter.0.lock().unwrap();
                w.used_reserved = used_reserved;
                w.buf_charged = buf_charged;
                w.ready = true;
            }
            waiter.1.notify_all();
            st.waiters.remove(idx);
            return true;
        }
        false
    }

    fn quantum(&self, class: QosClass, memory: bool) -> u64 {
        match class {
            QosClass::C1 if memory => DRR_QUANTUM.saturating_mul(2),
            QosClass::C2 => C2_DRR_QUANTUM,
            _ => DRR_QUANTUM,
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
        if class == QosClass::C3 && st.inflight_c3 >= C3_INFLIGHT_MAX {
            return false;
        }
        if class == QosClass::C0 {
            if st.inflight_conn >= S3_CONN_MAX {
                return false;
            }
        } else if st.inflight_conn.saturating_sub(st.inflight_c0)
            >= S3_CONN_MAX.saturating_sub(C0_CONN_RESERVE)
        {
            return false;
        }
        let need_reserved = matches!(class, QosClass::C0 | QosClass::C1);
        if need_reserved {
            let res_need = if reserved_cap > 0 {
                bytes.min(reserved_cap)
            } else {
                0
            };
            let sh_need = if shared_cap > 0 {
                bytes.min(shared_cap)
            } else {
                0
            };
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
            let used = if write {
                st.window_write
            } else {
                st.window_read
            };
            let effective_bw = if !write && matches!(class, QosClass::C2 | QosClass::C3) {
                let bg_pct =
                    100u64.saturating_sub(u64::from(self.cfg.fg_read_reserve_pct.min(100)));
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
            let res_need = if reserved_cap > 0 {
                bytes.min(reserved_cap)
            } else {
                0
            };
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
        if class == QosClass::C3 {
            st.inflight_c3 += 1;
        }
        if class == QosClass::C0 {
            st.inflight_c0 += 1;
        }
        st.inflight_conn += 1;
        if write {
            st.window_write = st.window_write.saturating_add(bytes);
        } else {
            st.window_read = st.window_read.saturating_add(bytes);
        }
        if matches!(class, QosClass::C1 | QosClass::C2) {
            st.window_c1c2 = st.window_c1c2.saturating_add(bytes);
        }
        st.window_ops += 1;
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
            st.window_c1c2 = 0;
        }
    }

    fn busy_ratio(&self, st: &QosState) -> f64 {
        let bw = self.cfg.read_bandwidth.max(self.cfg.write_bandwidth);
        if bw == 0 {
            0.0
        } else {
            st.window_c1c2 as f64 / bw as f64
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
        if class == QosClass::C3 {
            st.inflight_c3 = st.inflight_c3.saturating_sub(1);
        }
        if class == QosClass::C0 {
            st.inflight_c0 = st.inflight_c0.saturating_sub(1);
        }
        st.inflight_conn = st.inflight_conn.saturating_sub(1);
        drop(st);
        let _ = self.schedule();
    }
}

/// Foreground flush / WAL pressure gate for background pool I/O.
pub struct PoolBg {
    slow: AtomicBool,
    inflight: AtomicU32,
    wal_pct: AtomicU64,
    lock: Mutex<()>,
    cv: Condvar,
}

impl PoolBg {
    pub fn new() -> Arc<Self> {
        Arc::new(Self {
            slow: AtomicBool::new(false),
            inflight: AtomicU32::new(0),
            wal_pct: AtomicU64::new(0),
            lock: Mutex::new(()),
            cv: Condvar::new(),
        })
    }

    pub fn note_flush_wait(&self, waited: Duration) {
        if waited > FLUSH_SLOW {
            self.slow.store(true, Ordering::Release);
        } else if self.wal_pct.load(Ordering::Acquire) <= WAL_BG_BACKOFF_PCT {
            self.slow.store(false, Ordering::Release);
        }
        self.cv.notify_all();
    }

    pub fn note_wal_pct(&self, pct: u64) {
        self.wal_pct.store(pct, Ordering::Release);
        if pct > WAL_BG_BACKOFF_PCT {
            self.slow.store(true, Ordering::Release);
        }
        self.cv.notify_all();
    }

    fn throttled(&self) -> bool {
        self.slow.load(Ordering::Acquire)
            || self.wal_pct.load(Ordering::Acquire) > WAL_BG_BACKOFF_PCT
    }

    pub fn enter(&self) -> PoolBgGuard<'_> {
        if !in_background_pool() {
            return PoolBgGuard { bg: None };
        }
        let mut guard = self.lock.lock().unwrap();
        while self.throttled() && self.inflight.load(Ordering::Acquire) >= 1 {
            guard = self.cv.wait(guard).unwrap();
        }
        self.inflight.fetch_add(1, Ordering::AcqRel);
        PoolBgGuard { bg: Some(self) }
    }

    fn leave(&self) {
        self.inflight.fetch_sub(1, Ordering::AcqRel);
        self.cv.notify_all();
    }
}

pub struct PoolBgGuard<'a> {
    bg: Option<&'a PoolBg>,
}

impl Drop for PoolBgGuard<'_> {
    fn drop(&mut self) {
        if let Some(bg) = self.bg {
            bg.leave();
        }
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
        if is_maint_context() || key.starts_with("gc/") {
            QosClass::C3
        } else if key.starts_with("refs/")
            || key.starts_with("roots/")
            || key.starts_with("manifests/")
        {
            QosClass::C0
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
        self.sched
            .acquire(QosClass::C3, current_qos_vol(), count as u64, true)
    }

    fn put_segment_or_whole(
        &self,
        key: &str,
        body: &[u8],
        check: Option<&dyn Fn() -> Result<()>>,
    ) -> Result<S3PutResult> {
        const CHUNK: usize = 4 * 1024 * 1024;
        if key.starts_with("segments/") && body.len() > CHUNK && self.inner.supports_multipart() {
            if let Some(check) = check {
                check()?;
            }
            match self.inner.get(key) {
                Ok(_) => return Err(Error::new(libc::EAGAIN, "s3 precondition failed")),
                Err(err) if err.errno == libc::ENOENT => {}
                Err(err) => return Err(err),
            }
            let upload_id = self.inner.create_multipart(key)?;
            let mut etags = Vec::new();
            let uploaded = (|| {
                for (idx, chunk) in body.chunks(CHUNK).enumerate() {
                    let _g = self.sched.acquire(
                        QosClass::C2,
                        current_qos_vol(),
                        chunk.len() as u64,
                        true,
                    )?;
                    if let Some(check) = check {
                        check()?;
                    }
                    etags.push(
                        self.inner
                            .upload_part(key, &upload_id, idx as u32 + 1, chunk)?,
                    );
                }
                self.inner.complete_multipart(key, &upload_id, &etags)
            })();
            if uploaded.is_err() {
                let _ = self.inner.abort_multipart(key, &upload_id);
            }
            return uploaded;
        }
        let _g = self.admit_put(key, body)?;
        match check {
            Some(check) => self.inner.put_if_none_match_checked(key, body, check),
            None => self.inner.put_if_none_match(key, body),
        }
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
        self.put_segment_or_whole(key, body, None)
    }
    fn put_if_none_match_checked(
        &self,
        key: &str,
        body: &[u8],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        self.put_segment_or_whole(key, body, Some(check))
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
    fn delete_objects_checked(
        &self,
        keys: &[String],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        let _g = self.admit_delete(keys.len())?;
        self.inner.delete_objects_checked(keys, check)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<S3ListEntry>> {
        let class = if is_maint_context() || prefix.starts_with("gc/") {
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
        let (state, _) = sched
            .cv
            .wait_timeout_while(sched.state.lock().unwrap(), Duration::from_secs(5), |st| {
                st.waiters.is_empty()
            })
            .unwrap();
        assert_eq!(state.waiters.len(), 1);
        drop(state);
        inner.put(GC_LOCK_KEY, b"second").unwrap();
        drop(hold);
        let err = rx
            .recv_timeout(Duration::from_secs(5))
            .unwrap()
            .unwrap_err();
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
        let err = qos
            .put_checked("refs/snapshots/a", b"{}", &|| {
                assert_eq!(sched.state.lock().unwrap().reserved_used, 2);
                Err(Error::new(libc::ETIMEDOUT, "expired"))
            })
            .unwrap_err();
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

    fn wait_waiters(sched: &QosScheduler, n: usize) {
        let (state, _) = sched
            .cv
            .wait_timeout_while(sched.state.lock().unwrap(), Duration::from_secs(5), |st| {
                st.waiters.len() < n
            })
            .unwrap();
        assert_eq!(state.waiters.len(), n);
    }

    fn fill_shared(sched: &QosScheduler) -> QosGuard<'_> {
        let shared = sched.cfg.buffer_pool_size - sched.cfg.buffer_pool_size / 4;
        sched.acquire(QosClass::C2, 9, shared, false).unwrap()
    }

    fn fill_reserved(sched: &QosScheduler) -> QosGuard<'_> {
        let reserved = sched.cfg.buffer_pool_size / 4;
        sched.acquire(QosClass::C0, 0, reserved, false).unwrap()
    }

    #[test]
    fn c1_admits_after_reserved_hold_drops() {
        let reserved = 256 * 1024;
        let sched = QosScheduler::new(QosConfig {
            buffer_pool_size: reserved * 4,
            ..QosConfig::default()
        });
        let hold_shared = fill_shared(&sched);
        let hold = fill_reserved(&sched);
        drop(hold);
        let g = with_vol_role(1, false, || {
            sched.acquire(QosClass::C1, 1, reserved, false).unwrap()
        });
        drop(g);
        drop(hold_shared);
    }

    #[test]
    fn drr_interleaves_volumes_instead_of_fifo() {
        let reserved = 256 * 1024;
        let sched = QosScheduler::new(QosConfig {
            buffer_pool_size: reserved * 4,
            ..QosConfig::default()
        });
        let hold_shared = fill_shared(&sched);
        let hold = fill_reserved(&sched);
        let (admitted_tx, admitted_rx) = std::sync::mpsc::channel();
        let mut workers = Vec::new();
        for vol in [1u64, 1, 1, 2] {
            let worker_sched = Arc::clone(&sched);
            let admitted_tx = admitted_tx.clone();
            workers.push(std::thread::spawn(move || {
                with_vol_role(vol, false, || {
                    let g = worker_sched
                        .acquire(QosClass::C1, vol, reserved, false)
                        .unwrap();
                    admitted_tx.send(vol).unwrap();
                    drop(g);
                });
            }));
            wait_waiters(&sched, workers.len());
        }
        drop(hold);
        let mut order = Vec::new();
        for _ in 0..4 {
            order.push(admitted_rx.recv_timeout(Duration::from_secs(5)).unwrap());
        }
        for w in workers {
            w.join().unwrap();
        }
        drop(hold_shared);
        assert_eq!(order[0], 1);
        assert!(order.contains(&2));
        assert_ne!(order, vec![1, 1, 1, 2]);
        assert_eq!(order.iter().filter(|v| **v == 2).count(), 1);
    }

    #[test]
    fn memory_volume_gets_double_c1_quantum() {
        let sched = QosScheduler::new(QosConfig {
            buffer_pool_size: DRR_QUANTUM * 4,
            ..QosConfig::default()
        });
        let hold_shared = fill_shared(&sched);
        let hold = fill_reserved(&sched);
        let (admitted_tx, admitted_rx) = std::sync::mpsc::channel();
        let mut workers = Vec::new();
        for (vol, memory) in [(1u64, true), (1, true), (1, true), (2, false), (2, false)] {
            let worker_sched = Arc::clone(&sched);
            let admitted_tx = admitted_tx.clone();
            workers.push(std::thread::spawn(move || {
                with_vol_role(vol, memory, || {
                    let g = worker_sched
                        .acquire(QosClass::C1, vol, DRR_QUANTUM, false)
                        .unwrap();
                    admitted_tx.send(vol).unwrap();
                    drop(g);
                });
            }));
            wait_waiters(&sched, workers.len());
        }
        drop(hold);
        let mut first_three = Vec::new();
        for _ in 0..3 {
            first_three.push(admitted_rx.recv_timeout(Duration::from_secs(5)).unwrap());
        }
        for _ in 0..2 {
            let _ = admitted_rx.recv_timeout(Duration::from_secs(5)).unwrap();
        }
        for w in workers {
            w.join().unwrap();
        }
        drop(hold_shared);
        assert_eq!(first_three.iter().filter(|v| **v == 1).count(), 2);
        assert_eq!(first_three.iter().filter(|v| **v == 2).count(), 1);
    }

    #[test]
    fn c3_concurrency_is_capped_at_two() {
        let sched = QosScheduler::new(QosConfig::default());
        let a = sched.acquire(QosClass::C3, 0, 1, true).unwrap();
        let b = sched.acquire(QosClass::C3, 0, 1, true).unwrap();
        let sched2 = Arc::clone(&sched);
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let g = sched2.acquire(QosClass::C3, 0, 1, true).unwrap();
            tx.send(()).unwrap();
            drop(g);
        });
        wait_waiters(&sched, 1);
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        drop(a);
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        worker.join().unwrap();
        drop(b);
    }

    #[test]
    fn c0_keeps_reserved_connections_when_data_slots_are_full() {
        let sched = QosScheduler::new(QosConfig::default());
        let mut holds = Vec::new();
        for _ in 0..(S3_CONN_MAX - C0_CONN_RESERVE) {
            holds.push(sched.acquire(QosClass::C2, 1, 1, false).unwrap());
        }
        let c0 = sched.acquire(QosClass::C0, 0, 1, false);
        assert!(c0.is_ok());
        let sched2 = Arc::clone(&sched);
        let (tx, rx) = std::sync::mpsc::channel();
        let worker = std::thread::spawn(move || {
            let g = sched2.acquire(QosClass::C1, 2, 1, false).unwrap();
            tx.send(()).unwrap();
            drop(g);
        });
        wait_waiters(&sched, 1);
        assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
        drop(holds.pop());
        rx.recv_timeout(Duration::from_secs(5)).unwrap();
        worker.join().unwrap();
        drop(c0);
        drop(holds);
    }

    #[test]
    fn background_pool_backs_off_when_wal_is_high() {
        let bg = PoolBg::new();
        bg.note_wal_pct(51);
        with_prefetch_context(1, || {
            let first = bg.enter();
            let bg2 = Arc::clone(&bg);
            let (tx, rx) = std::sync::mpsc::channel();
            let worker = std::thread::spawn(move || {
                with_prefetch_context(2, || {
                    let _g = bg2.enter();
                    tx.send(()).unwrap();
                });
            });
            assert!(rx.recv_timeout(Duration::from_millis(50)).is_err());
            drop(first);
            rx.recv_timeout(Duration::from_secs(5)).unwrap();
            worker.join().unwrap();
        });
    }

    #[test]
    fn publish_tasks_are_scheduled_by_drr_flow() {
        let sched = QosScheduler::new(QosConfig {
            buffer_pool_size: 100,
            ..QosConfig::default()
        });
        let hold = fill_shared(&sched);
        let (admitted_tx, admitted_rx) = std::sync::mpsc::channel();
        let mut workers = Vec::new();
        for task in [1u64, 1, 1, 2] {
            let worker_sched = Arc::clone(&sched);
            let admitted_tx = admitted_tx.clone();
            workers.push(std::thread::spawn(move || {
                with_publish_context(task, || {
                    let g = worker_sched.acquire(QosClass::C2, 0, 75, true).unwrap();
                    admitted_tx.send(task).unwrap();
                    drop(g);
                });
            }));
            wait_waiters(&sched, workers.len());
        }
        drop(hold);
        let mut order = Vec::new();
        for _ in 0..4 {
            order.push(admitted_rx.recv_timeout(Duration::from_secs(5)).unwrap());
        }
        for w in workers {
            w.join().unwrap();
        }
        assert_ne!(order, vec![1, 1, 1, 2]);
        assert!(order.contains(&2));
    }
}
