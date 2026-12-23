//! CubeBlock GC linearization and concurrent safety tests against the in-memory store.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;

use cubestor::backend::s3pool::engine::{Engine, S3PoolSession};
use cubestor::backend::s3pool::gc::run_gc;
use cubestor::backend::s3pool::lease::{LeaseManager, OriginBinding, SessionRoot};
use cubestor::backend::s3pool::manifest::{
    decode_manifest, encode_manifest, Manifest, SegEntry, SnapshotRef,
};
use cubestor::backend::s3pool::pagetable::ExtentRun;
use cubestor::backend::s3pool::pool::{FaultInjectPoolIo, DATA_REGION_OFF};
use cubestor::backend::s3pool::s3client::{
    InMemoryS3, S3ListEntry, S3Object, S3PutResult, S3Store,
};
use cubestor::backend::s3pool::segment::encode_segment;
use cubestor::backend::s3pool::wal::VolumeRole;
use cubestor::core::{IoFlags, Result, Session};

fn node_with_lease(
    name: &str,
    blocks: u64,
    s3: Arc<InMemoryS3>,
) -> (Arc<Engine>, Arc<LeaseManager>) {
    let io = Arc::new(FaultInjectPoolIo::new(DATA_REGION_OFF + blocks * 4096));
    let eng = Engine::open(io).unwrap();
    let store: Arc<dyn S3Store> = s3;
    eng.set_store(Arc::clone(&store));
    let lease = Arc::new(
        LeaseManager::start(store, name.to_string(), None, None, &eng.origin_bindings()).unwrap(),
    );
    eng.set_lease(Arc::clone(&lease));
    (eng, lease)
}

fn page(fill: u8) -> [u8; 4096] {
    [fill; 4096]
}

fn uuid_hex(bytes: &[u8; 16]) -> String {
    uuid::Uuid::from_bytes(*bytes).to_string()
}

#[test]
fn missing_attach_origin_does_not_starve_healthy_published_pins() {
    let s3 = InMemoryS3::new(100_000);
    let io = Arc::new(FaultInjectPoolIo::new(DATA_REGION_OFF + 64 * 4096));
    let node = Engine::open(io.clone()).unwrap();
    node.set_store(s3.clone());
    let lease = Arc::new(LeaseManager::start(s3.clone(), "dst".into(), None, None, &[]).unwrap());
    let stale_token = (lease.session_uuid(), lease.etag());
    node.set_lease(lease);
    let (other, _) = node_with_lease("src", 64, s3.clone());
    for (engine, name, byte) in [(&node, "good", 1), (&other, "bad", 2)] {
        engine.create_volume(name, 4096, VolumeRole::Data).unwrap();
        let s = S3PoolSession::open(engine.clone(), name, false).unwrap();
        s.pwrite(&page(byte), 0, IoFlags::default()).unwrap();
        engine.snapshot(name, "snap").unwrap();
        engine.publish("snap", name).unwrap();
    }
    node.attach("bad", "broken", VolumeRole::Data, false)
        .unwrap();
    node.snapshot("broken", "broken-snap").unwrap();
    s3.delete_objects(&["refs/snapshots/good".into(), "refs/snapshots/bad".into()])
        .unwrap();
    drop(other);
    drop(node);
    io.recover_after_crash();
    let node = Engine::open(io).unwrap();
    node.set_store(s3.clone());
    let lease = Arc::new(
        LeaseManager::start(
            s3.clone(),
            "dst".into(),
            Some(stale_token.0),
            stale_token.1,
            &node.origin_bindings(),
        )
        .unwrap(),
    );
    node.set_lease(lease.clone());
    assert!(node
        .status_line()
        .contains("s3_session_state=degraded fenced_volumes=broken"));
    let bad = S3PoolSession::open(node.clone(), "broken", false).unwrap();
    assert_eq!(
        bad.pread(&mut page(0), 0, IoFlags::default())
            .unwrap_err()
            .errno,
        libc::EIO
    );
    assert!(node.snapshot("broken", "copy").is_err());
    assert!(node.clone_local("broken-snap", "copy", None).is_err());
    assert!(node.publish("broken-snap", "copy").is_err());
    drop(bad);
    // Additional publishers and maintenance must not reintroduce a broken pin.
    lease.set_active_manifests(&node.origin_bindings());
    for _ in 0..37 {
        s3.advance(600);
        lease.maybe_renew(&node.origin_bindings()).unwrap();
    }
    let stats = run_gc(s3.as_ref(), false).unwrap();
    assert!(!stats.aborted);
    assert_eq!((stats.deleted_manifests, stats.deleted_segments), (1, 1));
    let good = S3PoolSession::open(node.clone(), "good", false).unwrap();
    let mut data = page(0);
    good.pread(&mut data, 0, IoFlags::default()).unwrap();
    assert_eq!(data, page(1));
    node.delete("volume", "broken").unwrap();
    node.delete("snapshot", "broken-snap").unwrap();
    assert_eq!(lease.state_name(), "leased");
    node.clone_local("snap", "broken", None).unwrap();
    assert!(!node.status_line().contains("fenced_volumes=broken"));
}

#[test]
fn gc_keeps_live_refs_and_reclaims_orphans_after_protection() {
    let s3 = InMemoryS3::new(1_000);
    let man = Manifest {
        manifest_uuid: [3u8; 16],
        virtual_size: 4096,
        created_unix_sec: 1_000,
        segments: Vec::new(),
        extents: Vec::new(),
    };
    let id = uuid_hex(&man.manifest_uuid);
    s3.put(
        &format!("manifests/{id}.zst"),
        &encode_manifest(&man).unwrap(),
    )
    .unwrap();
    let refer = SnapshotRef {
        snap_id: "live".into(),
        manifest_uuid: id.clone(),
        virtual_size: 4096,
        updated_at: 1_000,
    };
    s3.put("refs/snapshots/live", &serde_json::to_vec(&refer).unwrap())
        .unwrap();
    s3.put("segments/orphan", b"x").unwrap();
    s3.advance(6 * 3600 + 1);
    let stats = run_gc(s3.as_ref(), false).unwrap();
    assert!(s3.contains(&format!("manifests/{id}.zst")));
    assert!(!s3.contains("segments/orphan"));
    assert_eq!(stats.deleted_segments, 1);

    s3.put("segments/late", b"y").unwrap();
    s3.advance(6 * 3600 + 1);
    s3.inject_5xx(8);
    let failed = run_gc(s3.as_ref(), false);
    assert!(failed.is_err() || failed.unwrap().aborted);
    s3.inject_5xx(0);
    assert!(s3.contains("segments/late"));
}

/// Wrapper that simulates a node renewing its expired `roots/nodes/*` lease
/// right before GC's `DELETE If-Match` executes, deterministically exercising
/// the 412 conflict -> `merge_root` safety branch.
struct LeaseRenewalRaceS3 {
    inner: Arc<InMemoryS3>,
    root_reads: AtomicUsize,
    raced_root_key: String,
    raced: AtomicBool,
    after_root_list: Option<Box<dyn Fn() + Send + Sync>>,
    before_dispatch: Option<Box<dyn Fn(&str) + Send + Sync>>,
}

impl S3Store for LeaseRenewalRaceS3 {
    fn put(&self, key: &str, body: &[u8]) -> Result<S3PutResult> {
        self.inner.put(key, body)
    }
    fn put_if_match(&self, key: &str, body: &[u8], etag: &str) -> Result<S3PutResult> {
        self.inner.put_if_match(key, body, etag)
    }
    fn put_if_match_checked(
        &self,
        key: &str,
        body: &[u8],
        etag: &str,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        if let Some(callback) = &self.before_dispatch {
            callback(key);
        }
        self.inner.put_if_match_checked(key, body, etag, check)
    }
    fn put_if_none_match(&self, key: &str, body: &[u8]) -> Result<S3PutResult> {
        self.inner.put_if_none_match(key, body)
    }
    fn get(&self, key: &str) -> Result<S3Object> {
        if key.starts_with("roots/nodes/") {
            self.root_reads.fetch_add(1, Ordering::Relaxed);
        }
        self.inner.get(key)
    }
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<S3Object> {
        self.inner.get_range(key, start, end)
    }
    fn delete_if_match(&self, key: &str, etag: &str) -> Result<S3PutResult> {
        if key == self.raced_root_key && !self.raced.swap(true, Ordering::AcqRel) {
            // Node renews its lease right before GC tries to reap it, incrementing lease_seq
            // so both body and content-hashed ETag change.
            let obj = self.inner.get(key)?;
            let mut root: SessionRoot = serde_json::from_slice(&obj.body).unwrap();
            root.lease_seq += 1;
            self.inner.put(key, &serde_json::to_vec(&root).unwrap())?;
        }
        self.inner.delete_if_match(key, etag)
    }
    fn delete_objects(&self, keys: &[String]) -> Result<()> {
        self.inner.delete_objects(keys)
    }
    fn delete_objects_checked(
        &self,
        keys: &[String],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        if let Some(callback) = &self.before_dispatch {
            callback(&keys[0]);
        }
        self.inner.delete_objects_checked(keys, check)
    }
    fn list_prefix(&self, prefix: &str) -> Result<Vec<S3ListEntry>> {
        let entries = self.inner.list_prefix(prefix)?;
        if prefix == "roots/nodes/" {
            if let Some(callback) = &self.after_root_list {
                if !self.raced.swap(true, Ordering::AcqRel) {
                    callback();
                }
            }
        }
        Ok(entries)
    }
    fn server_date(&self) -> Result<u64> {
        self.inner.server_date()
    }
}

#[test]
fn delayed_gc_delete_cannot_remove_a_recovered_origin() {
    let s3 = InMemoryS3::new(100_000);
    let id = [14; 16];
    let key = format!("manifests/{}.zst", uuid_hex(&id));
    let manifest = Manifest {
        manifest_uuid: id,
        virtual_size: 4096,
        created_unix_sec: s3.now(),
        segments: vec![],
        extents: vec![],
    };
    s3.put(&key, &encode_manifest(&manifest).unwrap()).unwrap();
    s3.advance(6 * 3600 + 1);
    let recovering = s3.clone();
    let delayed = LeaseRenewalRaceS3 {
        inner: s3.clone(),
        root_reads: AtomicUsize::new(0),
        raced_root_key: String::new(),
        raced: AtomicBool::new(false),
        after_root_list: None,
        before_dispatch: Some(Box::new(move |key| {
            assert!(key.starts_with("manifests/"));
            // The old GC has marked this manifest dead and queued a delete.
            // A new node takes over the expired lock and publishes its root.
            recovering.advance(30 * 60);
            let origin = OriginBinding {
                name: "vol".into(),
                origin_snap_ids: vec![],
                origin_manifest_uuids: vec![id],
                remote: true,
            };
            let lease = LeaseManager::start(
                recovering.clone(),
                "rejoining".into(),
                None,
                None,
                &[origin],
            )
            .unwrap();
            assert!(!lease.is_fenced());
        })),
    };
    assert!(run_gc(&delayed, false).is_err());
    assert_eq!(s3.list_prefix("roots/nodes/").unwrap().len(), 1);
    assert!(s3.contains(&key));
    assert_eq!(run_gc(s3.as_ref(), false).unwrap().deleted_manifests, 0);
}

#[test]
fn compaction_does_not_switch_refs_after_lock_replacement() {
    let s3 = InMemoryS3::new(100_000);
    let manifest = Manifest {
        manifest_uuid: [15; 16],
        virtual_size: 4096,
        created_unix_sec: s3.now(),
        segments: vec![SegEntry {
            seg_uuid: [16; 16],
            page_count: 1,
            frame_end_offsets: vec![],
        }],
        extents: vec![], // A fully dead segment triggers a manifest rewrite.
    };
    let id = uuid_hex(&manifest.manifest_uuid);
    s3.put(
        &format!("manifests/{id}.zst"),
        &encode_manifest(&manifest).unwrap(),
    )
    .unwrap();
    let original = serde_json::to_vec(&SnapshotRef {
        snap_id: "cold".into(),
        manifest_uuid: id,
        virtual_size: 4096,
        updated_at: s3.now(),
    })
    .unwrap();
    s3.put("refs/snapshots/cold", &original).unwrap();
    let successor = s3.clone();
    let raced = LeaseRenewalRaceS3 {
        inner: s3.clone(),
        root_reads: AtomicUsize::new(0),
        raced_root_key: String::new(),
        raced: AtomicBool::new(false),
        after_root_list: None,
        before_dispatch: Some(Box::new(move |key| {
            assert_eq!(key, "refs/snapshots/cold");
            successor.put("gc/leader.lock", b"another leader").unwrap();
        })),
    };
    assert_eq!(run_gc(&raced, true).unwrap_err().errno, libc::ESTALE);
    assert_eq!(s3.get("refs/snapshots/cold").unwrap().body, original);
    assert_eq!(s3.get("gc/leader.lock").unwrap().body, b"another leader");
}

#[test]
fn gc_reads_one_root_per_covered_range_and_keeps_dropped_pins() {
    let s3 = InMemoryS3::new(1_000);
    let man = Manifest {
        manifest_uuid: [4; 16],
        virtual_size: 4096,
        created_unix_sec: 1_000,
        segments: vec![],
        extents: vec![],
    };
    let id = uuid_hex(&man.manifest_uuid);
    let key = format!("manifests/{id}.zst");
    s3.put(&key, &encode_manifest(&man).unwrap()).unwrap();
    s3.advance(6 * 3600 + 1);
    let lease = LeaseManager::start(s3.clone(), "node-a".into(), None, None, &[]).unwrap();
    for _ in 0..100 {
        lease.pin_active(&id).unwrap();
        lease.unpin_active(&id);
    }
    s3.advance(600);
    lease.maybe_renew(&[]).unwrap(); // drops the pin, starts a new coverage range
    let counted = LeaseRenewalRaceS3 {
        inner: s3.clone(),
        root_reads: AtomicUsize::new(0),
        raced_root_key: String::new(),
        raced: AtomicBool::new(false),
        after_root_list: None,
        before_dispatch: None,
    };
    assert!(!run_gc(&counted, false).unwrap().aborted);
    assert_eq!(counted.root_reads.load(Ordering::Relaxed), 2);
    assert!(s3.contains(&key));
    s3.advance(2 * 3600);
    assert!(!run_gc(&counted, false).unwrap().aborted);
    assert!(!s3.contains(&key));
}

#[test]
fn renewal_between_list_and_get_preserves_the_only_pin() {
    let s3 = InMemoryS3::new(10_000);
    let man = Manifest {
        manifest_uuid: [3; 16],
        virtual_size: 4096,
        created_unix_sec: 10_000,
        segments: vec![],
        extents: vec![],
    };
    let id = uuid_hex(&man.manifest_uuid);
    let key = format!("manifests/{id}.zst");
    s3.put(&key, &encode_manifest(&man).unwrap()).unwrap();
    s3.advance(6 * 3600 + 1);
    let lease = Arc::new(LeaseManager::start(s3.clone(), "node".into(), None, None, &[]).unwrap());
    lease.pin_active(&id).unwrap();
    let previous = lease.current_root_key();
    s3.advance(600);
    let renewing = lease.clone();
    let mut raced = LeaseRenewalRaceS3 {
        inner: s3.clone(),
        root_reads: AtomicUsize::new(0),
        raced_root_key: String::new(),
        raced: AtomicBool::new(false),
        after_root_list: Some(Box::new(move || renewing.maybe_renew(&[]).unwrap())),
        before_dispatch: None,
    };
    let stats = run_gc(&raced, false).unwrap();
    assert!(!stats.aborted);
    assert_ne!(lease.current_root_key(), previous);
    assert!(s3.contains(&previous));
    assert!(s3.contains(&key));

    // A listed, live generation unexpectedly disappearing is not an empty root.
    let removing = s3.clone();
    let current = lease.current_root_key();
    raced.raced.store(false, Ordering::Release);
    raced.after_root_list = Some(Box::new(move || {
        removing
            .delete_objects(std::slice::from_ref(&current))
            .unwrap();
    }));
    assert_eq!(run_gc(&raced, false).unwrap_err().errno, libc::ENOENT);
    assert!(s3.contains(&key));
    s3.advance(2 * 3600 + 1);
    let stats = run_gc(s3.as_ref(), false).unwrap();
    assert!(!stats.aborted);
    assert!(!s3.contains(&previous));
    assert!(!s3.contains(&key));
}

#[test]
fn gc_412_boundary_lease_renewal_preserves_pinned_manifest_even_without_ref() {
    let s3 = InMemoryS3::new(10_000);
    let seg_uuid = [0x42u8; 16];
    let (seg_obj, ends) = encode_segment(&page(0x7a)).unwrap();
    let seg_key = format!("segments/{}", uuid_hex(&seg_uuid));
    s3.put(&seg_key, &seg_obj).unwrap();

    let man = Manifest {
        manifest_uuid: [0x43u8; 16],
        virtual_size: 4096,
        created_unix_sec: 10_000,
        segments: vec![SegEntry {
            seg_uuid,
            page_count: 1,
            frame_end_offsets: ends,
        }],
        extents: vec![ExtentRun {
            start_page: 0,
            page_len: 1,
            seg_idx: 0,
            start_slot: 0,
        }],
    };
    let man_id = uuid_hex(&man.manifest_uuid);
    let man_key = format!("manifests/{man_id}.zst");
    s3.put(&man_key, &encode_manifest(&man).unwrap()).unwrap();

    // No snapshot ref points to `man_id`; ONLY the node's session root pins it.
    let root_key = "roots/nodes/node-race-sess1.json".to_string();
    let root = SessionRoot {
        node_id: "node-race".into(),
        session_uuid: "sess1".into(),
        lease_seq: 1,
        active_manifests: vec![man_id.clone()],
        recent_manifests: Vec::new(),
    };
    s3.put(&root_key, &serde_json::to_vec(&root).unwrap())
        .unwrap();

    // Advance past BOTH the 6h protection window and the 2h root TTL so GC tries to reap the root.
    s3.advance(6 * 3600 + 10);
    let raced = LeaseRenewalRaceS3 {
        inner: Arc::clone(&s3),
        root_reads: AtomicUsize::new(0),
        raced_root_key: root_key.clone(),
        raced: AtomicBool::new(false),
        after_root_list: None,
        before_dispatch: None,
    };
    let stats = run_gc(&raced, false).unwrap();
    assert!(raced.raced.load(Ordering::Acquire));
    assert!(!stats.aborted);
    assert_eq!(stats.deleted_manifests, 0);
    assert_eq!(stats.deleted_segments, 0);
    assert!(s3.contains(&root_key));
    assert!(s3.contains(&man_key));
    assert!(s3.contains(&seg_key));
}

#[test]
fn gc_concurrent_linearization_multinode_publish_attach_clone_delete_and_compact() {
    let s3 = InMemoryS3::new(100_000);
    let (node_a, lease_a) = node_with_lease("node-a", 4096, Arc::clone(&s3));
    let (node_b, lease_b) = node_with_lease("node-b", 4096, Arc::clone(&s3));
    let (node_c, lease_c) = node_with_lease("node-c", 4096, Arc::clone(&s3));

    // Seed an unreferenced orphan manifest + segment that must be reclaimed after 6h.
    s3.put(
        "manifests/00000000-0000-0000-0000-00000000dead.zst",
        b"orphan",
    )
    .unwrap();
    s3.put("segments/00000000-0000-0000-0000-00000000beef", b"orphan")
        .unwrap();

    // Seed a cold sparse snapshot (16 pages in segment, only 2 live) eligible for compaction.
    let mut sparse_pages = vec![0u8; 16 * 4096];
    sparse_pages[0..4096].fill(0x31);
    sparse_pages[4096..8192].fill(0x32);
    let (sparse_obj, sparse_ends) = encode_segment(&sparse_pages).unwrap();
    let sparse_seg = [0x99u8; 16];
    s3.put(&format!("segments/{}", uuid_hex(&sparse_seg)), &sparse_obj)
        .unwrap();
    let sparse_man = Manifest {
        manifest_uuid: [0x98u8; 16],
        virtual_size: 16 * 4096,
        created_unix_sec: 100_000,
        segments: vec![SegEntry {
            seg_uuid: sparse_seg,
            page_count: 16,
            frame_end_offsets: sparse_ends,
        }],
        extents: vec![ExtentRun {
            start_page: 0,
            page_len: 2,
            seg_idx: 0,
            start_slot: 0,
        }],
    };
    let sparse_old_id = uuid_hex(&sparse_man.manifest_uuid);
    s3.put(
        &format!("manifests/{sparse_old_id}.zst"),
        &encode_manifest(&sparse_man).unwrap(),
    )
    .unwrap();
    let sparse_ref = SnapshotRef {
        snap_id: "cold-sparse".into(),
        manifest_uuid: sparse_old_id.clone(),
        virtual_size: 16 * 4096,
        updated_at: 100_000,
    };
    s3.put(
        "refs/snapshots/cold-sparse",
        &serde_json::to_vec(&sparse_ref).unwrap(),
    )
    .unwrap();

    // Multi-hop clone chain: hop0 -> hop1 -> hop2, then delete intermediate hop0 & hop1.
    node_a
        .create_volume("chain", 8 * 4096, VolumeRole::Data)
        .unwrap();
    {
        let sess = S3PoolSession::open(Arc::clone(&node_a), "chain", false).unwrap();
        for p in 0..8u64 {
            sess.pwrite(&page(10 + p as u8), p * 4096, IoFlags::default())
                .unwrap();
        }
        sess.flush().unwrap();
    }
    node_a.snapshot("chain", "s-hop0").unwrap();
    node_a.publish("s-hop0", "hop0").unwrap();

    node_b
        .attach("hop0", "vb", VolumeRole::Data, false)
        .unwrap();
    {
        let sess = S3PoolSession::open(Arc::clone(&node_b), "vb", false).unwrap();
        for p in 4..8u64 {
            sess.pwrite(&page(80 + p as u8), p * 4096, IoFlags::default())
                .unwrap();
        }
        sess.flush().unwrap();
    }
    node_b.snapshot("vb", "s-hop1").unwrap();
    node_b.publish("s-hop1", "hop1").unwrap();
    node_c.remote_clone("hop1", "hop2").unwrap();

    // Delete intermediate remote snapshots while keeping grandchild `hop2`.
    node_a.delete("remote-snapshot", "hop0").unwrap();
    node_b.delete("remote-snapshot", "hop1").unwrap();

    // Prepare node_a writer volume for concurrent publish/delete churn.
    node_a
        .create_volume("churn", 4 * 4096, VolumeRole::Data)
        .unwrap();

    let done = Arc::new(AtomicBool::new(false));

    // Thread 1: node_a writes, snapshots, publishes, and deletes older remote snapshots.
    let t_pub = {
        let node_a = Arc::clone(&node_a);
        std::thread::spawn(move || {
            for round in 0..10u8 {
                {
                    let sess = S3PoolSession::open(Arc::clone(&node_a), "churn", false).unwrap();
                    sess.pwrite(&page(100 + round), 0, IoFlags::default())
                        .unwrap();
                    sess.pwrite(&page(200 + round), 4096, IoFlags::default())
                        .unwrap();
                    sess.flush().unwrap();
                }
                let local = format!("ls-{round}");
                let remote = format!("churn-{round}");
                node_a.snapshot("churn", &local).unwrap();
                node_a.publish(&local, &remote).unwrap();
                if round >= 2 {
                    let old = format!("churn-{}", round - 2);
                    node_a.delete("remote-snapshot", &old).unwrap();
                }
            }
        })
    };

    // Thread 2: node_c repeatedly remote-clones, attaches, and cold-reads `hop2` & `cold-sparse`.
    let t_read = {
        let node_c = Arc::clone(&node_c);
        let done = Arc::clone(&done);
        std::thread::spawn(move || {
            let mut iter = 0u32;
            while !done.load(Ordering::Acquire) || iter < 4 {
                let clone_snap = format!("rc-{iter}");
                node_c.remote_clone("hop2", &clone_snap).unwrap();
                let vol_name = format!("vc-{iter}");
                node_c
                    .attach(&clone_snap, &vol_name, VolumeRole::Data, false)
                    .unwrap();
                let bytes = node_c.volume_bytes(&vol_name).unwrap();
                for p in 0..4usize {
                    assert_eq!(&bytes[p * 4096..(p + 1) * 4096], &page(10 + p as u8));
                }
                for p in 4..8usize {
                    assert_eq!(&bytes[p * 4096..(p + 1) * 4096], &page(80 + p as u8));
                }
                node_c.delete("volume", &vol_name).unwrap();
                node_c.delete("remote-snapshot", &clone_snap).unwrap();
                iter += 1;
            }
        })
    };

    // Thread 3: GC + Compaction running concurrently while simulating 7+ hours of
    // S3 server time with periodic 10-minute lease renewals (crossing both 2h root TTL
    // and 6h orphan protection window while nodes actively publish/attach/delete).
    let t_gc = {
        let s3 = Arc::clone(&s3);
        let done = Arc::clone(&done);
        let na = Arc::clone(&node_a);
        let nb = Arc::clone(&node_b);
        let nc = Arc::clone(&node_c);
        let la = Arc::clone(&lease_a);
        let lb = Arc::clone(&lease_b);
        let lc = Arc::clone(&lease_c);
        std::thread::spawn(move || {
            let mut gc_ok_runs = 0u32;
            for step in 0..42 {
                s3.advance(600);
                la.advance_mono_for_test(600);
                lb.advance_mono_for_test(600);
                lc.advance_mono_for_test(600);
                la.maybe_renew(&na.origin_bindings()).unwrap();
                lb.maybe_renew(&nb.origin_bindings()).unwrap();
                lc.maybe_renew(&nc.origin_bindings()).unwrap();
                assert!(!la.is_fenced() && !lb.is_fenced() && !lc.is_fenced());
                if step % 3 == 0 {
                    match run_gc(s3.as_ref(), true) {
                        Ok(stats) if !stats.aborted => gc_ok_runs += 1,
                        Ok(_) => panic!("GC aborted during lease churn"),
                        Err(e) if e.errno == libc::EBUSY => {}
                        Err(e) => panic!("unexpected GC failure: {e}"),
                    }
                }
                std::thread::yield_now();
            }
            while !done.load(Ordering::Acquire) {
                la.maybe_renew(&na.origin_bindings()).unwrap();
                lb.maybe_renew(&nb.origin_bindings()).unwrap();
                lc.maybe_renew(&nc.origin_bindings()).unwrap();
                match run_gc(s3.as_ref(), true) {
                    Ok(stats) if !stats.aborted => gc_ok_runs += 1,
                    Ok(_) => panic!("GC aborted during publish"),
                    Err(e) if e.errno == libc::EBUSY => {}
                    Err(e) => panic!("unexpected GC failure: {e}"),
                }
                std::thread::yield_now();
            }
            assert!(
                gc_ok_runs >= 10,
                "expected >=10 successful GC runs, got {gc_ok_runs}"
            );
        })
    };

    t_pub.join().unwrap();
    done.store(true, Ordering::Release);
    t_read.join().unwrap();
    t_gc.join().unwrap();

    // Advance past the 6h protection window and run a clean final GC + compaction pass.
    s3.advance(6 * 3600 + 60);
    let final_stats = run_gc(s3.as_ref(), true).unwrap();
    assert!(!final_stats.aborted);

    // Seeded orphans must be 100% reclaimed.
    assert!(!s3.contains("manifests/00000000-0000-0000-0000-00000000dead.zst"));
    assert!(!s3.contains("segments/00000000-0000-0000-0000-00000000beef"));

    // Cold sparse snapshot must have been compacted to 2 pages and still cold-read cleanly on a fresh node.
    let updated_sparse: SnapshotRef =
        serde_json::from_slice(&s3.get("refs/snapshots/cold-sparse").unwrap().body).unwrap();
    assert_ne!(updated_sparse.manifest_uuid, sparse_old_id);
    let compacted_man = decode_manifest(
        &s3.get(&format!("manifests/{}.zst", updated_sparse.manifest_uuid))
            .unwrap()
            .body,
    )
    .unwrap();
    assert_eq!(compacted_man.segments[0].page_count, 2);

    // Fresh cold node attaches every surviving snapshot and verifies zero 404s and exact bytes.
    let (verifier, _lv) = node_with_lease("verifier", 4096, Arc::clone(&s3));
    verifier
        .attach("cold-sparse", "v-sparse", VolumeRole::Data, false)
        .unwrap();
    let sb = verifier.volume_bytes("v-sparse").unwrap();
    assert_eq!(&sb[0..4096], &page(0x31));
    assert_eq!(&sb[4096..8192], &page(0x32));
    assert_eq!(&sb[8192..16 * 4096], &vec![0u8; 14 * 4096][..]);

    verifier
        .attach("hop2", "v-hop2", VolumeRole::Data, false)
        .unwrap();
    let hb = verifier.volume_bytes("v-hop2").unwrap();
    for p in 0..4usize {
        assert_eq!(&hb[p * 4096..(p + 1) * 4096], &page(10 + p as u8));
    }
    for p in 4..8usize {
        assert_eq!(&hb[p * 4096..(p + 1) * 4096], &page(80 + p as u8));
    }

    verifier
        .attach("churn-9", "v-churn", VolumeRole::Data, false)
        .unwrap();
    let cb = verifier.volume_bytes("v-churn").unwrap();
    assert_eq!(&cb[0..4096], &page(109));
    assert_eq!(&cb[4096..8192], &page(209));
}
