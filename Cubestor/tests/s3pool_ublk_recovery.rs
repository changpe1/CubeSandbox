//! ublk recovery requires root and CONFIG_BLK_DEV_UBLK (/dev/ublk-control).

#[test]
#[ignore = "requires root and /dev/ublk-control (CONFIG_BLK_DEV_UBLK)"]
fn s3pool_ublk_recovery_requires_ublk_device() {
    assert!(
        std::path::Path::new("/dev/ublk-control").exists(),
        "/dev/ublk-control must exist when running ignored ublk recovery tests"
    );
}
