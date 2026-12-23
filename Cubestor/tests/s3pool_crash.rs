//! CubeBlock crash consistency against FaultInjectPoolIo.

use std::sync::Arc;

use cubestor::backend::s3pool::engine::{Engine, S3PoolSession};
use cubestor::backend::s3pool::pool::{FaultInjectPoolIo, DATA_REGION_OFF};
use cubestor::backend::s3pool::wal::VolumeRole;
use cubestor::core::{IoFlags, Session};

#[test]
fn crash_fuzz_one_thousand_rounds_are_in_lib_and_smoke_here() {
    let mut seed = 0xBADC0DE_u64;
    let mut next = || {
        seed = seed.wrapping_mul(6364136223846793005).wrapping_add(1);
        seed
    };
    for round in 0..32 {
        let size = DATA_REGION_OFF + 64 * 4096;
        let io = Arc::new(FaultInjectPoolIo::new(size));
        let engine = Engine::open(io.clone()).unwrap();
        engine
            .create_volume("vol", 8 * 4096, VolumeRole::Data)
            .unwrap();
        let mut live = vec![0u8; 8 * 4096];
        let sess = S3PoolSession::open(Arc::clone(&engine), "vol", false).unwrap();
        for _ in 0..6 {
            let page = (next() % 8) as usize;
            let tag = (next() % 200) as u8 + 1;
            sess.pwrite(&[tag; 4096], (page as u64) * 4096, IoFlags::default())
                .unwrap();
            live[page * 4096..(page + 1) * 4096].fill(tag);
        }
        sess.flush().unwrap();
        drop(sess);
        if next() % 2 == 0 {
            drop(engine);
            io.recover_after_crash();
        } else {
            engine.shutdown();
            drop(engine);
        }
        let recovered = Engine::open(io).unwrap();
        assert_eq!(
            recovered.volume_bytes("vol").unwrap(),
            live,
            "round {round}"
        );
    }
}
