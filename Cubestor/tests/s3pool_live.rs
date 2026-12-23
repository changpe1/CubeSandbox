//! Live CubeBlock smoke against a real S3/COS endpoint.
//!
//! Run with `CUBEBLOCK_LIVE_S3=1 cargo test --test s3pool_live -- --ignored`.

use std::fs::{self, OpenOptions};
use std::sync::Arc;

use cubestor::backend::s3pool::engine::{Engine, S3PoolSession};
use cubestor::backend::s3pool::pool::FilePoolIo;
use cubestor::backend::s3pool::s3client::{HttpS3, S3Store};
use cubestor::backend::s3pool::{S3Addressing, S3PoolConfig};
use cubestor::core::{IoFlags, Session};

fn cfg_value(text: &str, key: &str) -> Option<String> {
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('#') || !line.contains('=') {
            continue;
        }
        let (k, v) = line.split_once('=').unwrap();
        if k.trim() == key {
            return Some(v.trim().trim_matches('"').to_string());
        }
    }
    None
}

fn load_live_account() -> (String, String, String, String, String) {
    assert_eq!(
        std::env::var("CUBEBLOCK_LIVE_S3").as_deref(),
        Ok("1"),
        "live S3 test requires explicit opt-in with CUBEBLOCK_LIVE_S3=1"
    );
    if let (Ok(endpoint), Ok(bucket), Ok(access), Ok(secret)) = (
        std::env::var("CUBEBLOCK_S3_ENDPOINT"),
        std::env::var("CUBEBLOCK_S3_BUCKET"),
        std::env::var("CUBEBLOCK_S3_ACCESS_KEY"),
        std::env::var("CUBEBLOCK_S3_SECRET_KEY"),
    ) {
        let region = std::env::var("CUBEBLOCK_S3_REGION").unwrap_or_else(|_| "ap-nanjing".into());
        return (endpoint, region, bucket, access, secret);
    }
    let path = std::env::var("CUBEBLOCK_S3_CFG").unwrap_or_else(|_| "/data/cubelet/s3.cfg".into());
    let text = fs::read_to_string(&path).unwrap_or_else(|e| panic!("read {path}: {e}"));
    let endpoint = cfg_value(&text, "endpoint").expect("endpoint");
    let endpoint = if endpoint.contains("://") {
        endpoint
    } else {
        format!("https://{endpoint}")
    };
    let region = cfg_value(&text, "region").unwrap_or_else(|| "ap-nanjing".into());
    let buckets = cfg_value(&text, "buckets").expect("buckets");
    let bucket = buckets
        .trim_matches(|c| c == '[' || c == ']')
        .split(',')
        .next()
        .unwrap()
        .trim()
        .trim_matches('"')
        .to_string();
    let access = cfg_value(&text, "access_key_id").expect("access_key_id");
    let secret = cfg_value(&text, "secret_access_key").expect("secret_access_key");
    (endpoint, region, bucket, access, secret)
}

fn live_cfg(pool: &std::path::Path, prefix: &str) -> S3PoolConfig {
    let (endpoint, region, bucket, access, secret) = load_live_account();
    S3PoolConfig {
        pool_device: None,
        pool_file: Some(pool.to_path_buf()),
        pool_size: None,
        s3_endpoint: endpoint,
        s3_region: region,
        s3_bucket: bucket,
        s3_prefix: prefix.to_string(),
        s3_addressing: S3Addressing::VirtualHost,
        s3_access_key: access,
        s3_secret_key: secret,
        pool_read_iops: 0,
        pool_read_bandwidth: 0,
        pool_write_iops: 0,
        pool_write_bandwidth: 0,
        pool_vol_max_dirty_bytes: 32 * 1024 * 1024,
        s3_read_bandwidth: 0,
        s3_write_bandwidth: 0,
        s3_max_rps: 0,
        s3_fg_read_reserve_pct: 70,
        s3_buffer_pool_size: 64 * 1024 * 1024,
        codec_threads: 2,
    }
}

fn open_engine(pool: &std::path::Path, prefix: &str) -> Arc<Engine> {
    let cfg = live_cfg(pool, prefix);
    let io = Arc::new(FilePoolIo::open_or_create(pool, None).unwrap());
    let engine = Engine::open(io).unwrap();
    engine.set_store(Arc::new(HttpS3::from_config(&cfg).unwrap()));
    engine
}

#[test]
#[ignore = "requires CUBEBLOCK_LIVE_S3=1 and live S3 credentials"]
fn live_publish_attach_roundtrip() {
    let run_id = uuid::Uuid::new_v4();
    let root = std::env::var("CUBEBLOCK_LIVE_DIR").unwrap_or_else(|_| "/data/cubeblock-e2e".into());
    let root = std::path::PathBuf::from(root).join(run_id.to_string());
    let base = std::env::var("CUBEBLOCK_S3_PREFIX").unwrap_or_else(|_| "cubeblock-e2e".into());
    let prefix = format!("{}/{run_id}", base.trim_end_matches('/'));
    let pool_a = root.join("pool-a.img");
    let pool_b = root.join("pool-b.img");
    let cfg = live_cfg(&pool_a, &prefix);
    fs::create_dir_all(&root).unwrap();
    for pool in [&pool_a, &pool_b] {
        let f = OpenOptions::new()
            .create_new(true)
            .write(true)
            .open(pool)
            .unwrap();
        f.set_len(cubestor::backend::s3pool::pool::DATA_REGION_OFF + 16 * 1024 * 1024)
            .unwrap();
    }

    let store = HttpS3::from_config(&cfg).unwrap();
    store
        .put("probe", b"cubeblock")
        .expect("COS put probe failed");
    assert_eq!(store.get("probe").unwrap().body, b"cubeblock");
    match store.server_date() {
        Ok(date) => eprintln!("server_date={date}"),
        Err(err) => panic!("server_date failed errno={} {}", err.errno, err.message),
    }
    match store.list_prefix("segments/") {
        Ok(list) => eprintln!("list segments={}", list.len()),
        Err(err) => panic!("list failed errno={} {}", err.errno, err.message),
    }

    let a = open_engine(&pool_a, &prefix);
    a.create_volume(
        "vol",
        8 * 4096,
        cubestor::backend::s3pool::wal::VolumeRole::Data,
    )
    .unwrap();
    let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
    sess.pwrite(&[7u8; 4096], 0, IoFlags::default()).unwrap();
    sess.pwrite(&[9u8; 4096], 4096, IoFlags::default()).unwrap();
    sess.flush().unwrap();
    drop(sess);
    a.snapshot("vol", "snap1").unwrap();
    if let Err(err) = a.publish("snap1", "live-snap1") {
        panic!("publish failed errno={} {}", err.errno, err.message);
    }

    let b = open_engine(&pool_b, &prefix);
    b.attach(
        "live-snap1",
        "volb",
        cubestor::backend::s3pool::wal::VolumeRole::Data,
        false,
    )
    .unwrap();
    let bytes = b.volume_bytes("volb").unwrap();
    assert_eq!(&bytes[0..4096], &[7u8; 4096]);
    assert_eq!(&bytes[4096..8192], &[9u8; 4096]);

    drop((a, b));
    let keys: Vec<_> = store
        .list_prefix("")
        .unwrap()
        .into_iter()
        .map(|e| e.key)
        .collect();
    store.delete_objects(&keys).unwrap();
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[ignore = "requires CUBEBLOCK_LIVE_S3=1 and live S3 credentials"]
fn live_delete_remote_snapshot_and_gc_roundtrip() {
    use cubestor::backend::s3pool::gc::run_gc;
    use cubestor::backend::s3pool::manifest::{
        decode_manifest, encode_manifest, Manifest, SegEntry, SnapshotRef,
    };
    use cubestor::backend::s3pool::pagetable::ExtentRun;
    use cubestor::backend::s3pool::segment::encode_segment;
    use cubestor::backend::s3pool::wal::VolumeRole;

    let prefix = format!("cubeblock-live-gc-{}", uuid::Uuid::new_v4());
    let root = std::env::temp_dir().join(&prefix);
    let pool_a = root.join("pool-a.img");
    let pool_b = root.join("pool-b.img");
    let cfg = live_cfg(&pool_a, &prefix);
    fs::create_dir_all(&root).unwrap();
    for pool in [&pool_a, &pool_b] {
        let f = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(pool)
            .unwrap();
        f.set_len(cubestor::backend::s3pool::pool::DATA_REGION_OFF + 16 * 1024 * 1024)
            .unwrap();
    }

    let store = HttpS3::from_config(&cfg).unwrap();

    // Ensure full cleanup on exit even if an assertion fails.
    struct Cleanup {
        store: HttpS3,
        root: std::path::PathBuf,
    }
    impl Drop for Cleanup {
        fn drop(&mut self) {
            if let Ok(items) = self.store.list_prefix("") {
                let keys: Vec<String> = items.into_iter().map(|e| e.key).collect();
                for chunk in keys.chunks(1000) {
                    let _ = self.store.delete_objects(chunk);
                }
            }
            let _ = fs::remove_dir_all(&self.root);
        }
    }
    let _cleanup = Cleanup {
        store: HttpS3::from_config(&cfg).unwrap(),
        root: root.clone(),
    };

    // 1. Verify atomic gc/leader.lock acquisition (x-cos-forbid-overwrite / If-None-Match)
    //    and conditional DELETE If-Match on real COS.
    let now = store.server_date().unwrap();
    let lock_res = store
        .put_if_none_match("gc/leader.lock", format!("gc-{now}").as_bytes())
        .unwrap();
    let dup = store
        .put_if_none_match("gc/leader.lock", b"gc-dup")
        .unwrap_err();
    assert_eq!(
        dup.errno,
        libc::EAGAIN,
        "duplicate lock must fail with EAGAIN"
    );
    let busy = run_gc(&store, false).unwrap_err();
    assert_eq!(
        busy.errno,
        libc::EBUSY,
        "run_gc must return EBUSY when lock is held"
    );
    let wrong_del = store
        .delete_if_match("gc/leader.lock", "\"00000000000000000000000000000000\"")
        .unwrap_err();
    assert_eq!(
        wrong_del.errno,
        libc::EAGAIN,
        "wrong-etag DELETE must return 412/EAGAIN"
    );
    store
        .delete_if_match("gc/leader.lock", &lock_res.etag)
        .unwrap();

    // 2. Publish a snapshot and delete its remote ref via Engine::delete("remote-snapshot", ...).
    let a = open_engine(&pool_a, &prefix);
    a.create_volume("vol", 4 * 4096, VolumeRole::Data).unwrap();
    {
        let sess = S3PoolSession::open(Arc::clone(&a), "vol", false).unwrap();
        sess.pwrite(&[0x44u8; 4096], 0, IoFlags::default()).unwrap();
        sess.flush().unwrap();
    }
    a.snapshot("vol", "snap1").unwrap();
    a.publish("snap1", "live-del-snap").unwrap();
    assert!(store.get("refs/snapshots/live-del-snap").is_ok());
    a.delete("remote-snapshot", "live-del-snap").unwrap();
    assert_eq!(
        store.get("refs/snapshots/live-del-snap").unwrap_err().errno,
        libc::ENOENT
    );
    assert_eq!(
        a.delete("remote-snapshot", "live-del-snap")
            .unwrap_err()
            .errno,
        libc::ENOENT
    );

    // 3. Seed a cold sparse snapshot (16 pages in segment, 2 live = 12.5% < 25%) and run GC + compaction.
    let mut sparse_pages = vec![0u8; 16 * 4096];
    sparse_pages[0..4096].fill(0x21);
    sparse_pages[4096..8192].fill(0x22);
    let (seg_obj, ends) = encode_segment(&sparse_pages).unwrap();
    let seg_uuid = *uuid::Uuid::new_v4().as_bytes();
    let seg_hex = uuid::Uuid::from_bytes(seg_uuid).to_string();
    store.put(&format!("segments/{seg_hex}"), &seg_obj).unwrap();

    let man_uuid = *uuid::Uuid::new_v4().as_bytes();
    let old_man_hex = uuid::Uuid::from_bytes(man_uuid).to_string();
    let man = Manifest {
        manifest_uuid: man_uuid,
        virtual_size: 16 * 4096,
        created_unix_sec: now,
        segments: vec![SegEntry {
            seg_uuid,
            page_count: 16,
            frame_end_offsets: ends,
        }],
        extents: vec![ExtentRun {
            start_page: 0,
            page_len: 2,
            seg_idx: 0,
            start_slot: 0,
        }],
    };
    store
        .put(
            &format!("manifests/{old_man_hex}.zst"),
            &encode_manifest(&man).unwrap(),
        )
        .unwrap();
    let refer = SnapshotRef {
        snap_id: "live-sparse".into(),
        manifest_uuid: old_man_hex.clone(),
        virtual_size: 16 * 4096,
        updated_at: now,
    };
    store
        .put(
            "refs/snapshots/live-sparse",
            &serde_json::to_vec(&refer).unwrap(),
        )
        .unwrap();

    let compact = store.supports_put_if_match();
    if !compact {
        assert_eq!(run_gc(&store, true).unwrap_err().errno, libc::ENOTSUP);
    }
    let stats = run_gc(&store, compact).unwrap();
    assert!(!stats.aborted);
    // Leader lock must be released cleanly.
    assert_eq!(store.get("gc/leader.lock").unwrap_err().errno, libc::ENOENT);
    // Without PUT CAS, ordinary GC must preserve the original sparse ref.
    let updated: SnapshotRef =
        serde_json::from_slice(&store.get("refs/snapshots/live-sparse").unwrap().body).unwrap();
    assert_eq!(updated.manifest_uuid != old_man_hex, compact);
    let new_man = decode_manifest(
        &store
            .get(&format!("manifests/{}.zst", updated.manifest_uuid))
            .unwrap()
            .body,
    )
    .unwrap();
    assert_eq!(new_man.segments.len(), 1);
    assert_eq!(new_man.segments[0].page_count, if compact { 2 } else { 16 });

    // 4. A fresh node attaches the surviving snapshot and cold-reads every page.
    let b = open_engine(&pool_b, &prefix);
    b.attach("live-sparse", "vol-compacted", VolumeRole::Data, false)
        .unwrap();
    let bytes = b.volume_bytes("vol-compacted").unwrap();
    assert_eq!(&bytes[0..4096], &[0x21u8; 4096]);
    assert_eq!(&bytes[4096..8192], &[0x22u8; 4096]);
    assert_eq!(&bytes[8192..16 * 4096], &vec![0u8; 14 * 4096][..]);

    // 5. Verify batch DeleteObjects clears the entire prefix cleanly.
    let all_keys: Vec<String> = store
        .list_prefix("")
        .unwrap()
        .into_iter()
        .map(|e| e.key)
        .collect();
    assert!(!all_keys.is_empty());
    store.delete_objects(&all_keys).unwrap();
    assert!(
        store.list_prefix("").unwrap().is_empty(),
        "batch delete_objects must remove all objects under prefix"
    );
}
