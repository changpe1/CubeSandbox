//! CubeBlock integration tests that start from `cubestorcli`.
//!
//! The data plane attaches an NVMe namespace and reads or writes the block
//! device directly. Run the ignored tests on a dedicated NVMe host; the live
//! COS test additionally requires CUBEBLOCK_LIVE_S3=1 and credentials.

use std::collections::HashMap;
use std::fs::{self, OpenOptions};
use std::io::{Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

use cubestor::backend::s3pool::s3client::{HttpS3, S3Store};
use cubestor::backend::s3pool::{S3Addressing, S3PoolConfig};

const POOL_SIZE: u64 = 512 * 1024 * 1024;
const VOL_SIZE: u64 = 8 * 1024 * 1024;
const PAGE: usize = 4096;
const PAGES: u64 = VOL_SIZE / PAGE as u64;

static NVME_TEST_LOCK: Mutex<()> = Mutex::new(());

fn require_nvme() {
    OpenOptions::new()
        .read(true)
        .write(true)
        .open("/dev/nvme-fabrics")
        .expect(
            "NVMe CLI tests require read/write access to /dev/nvme-fabrics (root and nvme-tcp)",
        );
}

struct Obj {
    body: Vec<u8>,
    etag: String,
    modified: u64,
}

#[derive(Default)]
struct MockState {
    objects: HashMap<String, Obj>,
    etag: u64,
    clock_offset: u64,
    truncate_root_list: bool,
}

struct MockS3 {
    addr: String,
    state: Arc<Mutex<MockState>>,
    stop: Arc<AtomicBool>,
    thread: Option<JoinHandle<()>>,
}

impl MockS3 {
    fn start() -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.set_nonblocking(true).unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let stop = Arc::new(AtomicBool::new(false));
        let stop2 = Arc::clone(&stop);
        let state = Arc::new(Mutex::new(MockState::default()));
        let server_state = Arc::clone(&state);
        let thread = thread::spawn(move || {
            while !stop2.load(Ordering::Relaxed) {
                match listener.accept() {
                    Ok((stream, _)) => {
                        let state = Arc::clone(&server_state);
                        thread::spawn(move || handle_http(stream, state));
                    }
                    Err(err) if err.kind() == std::io::ErrorKind::WouldBlock => {
                        thread::sleep(Duration::from_millis(5));
                    }
                    Err(_) => break,
                }
            }
        });
        Self {
            addr,
            state,
            stop,
            thread: Some(thread),
        }
    }

    fn advance(&self, secs: u64) {
        self.state.lock().unwrap().clock_offset += secs;
    }
}

impl Drop for MockS3 {
    fn drop(&mut self) {
        self.stop.store(true, Ordering::Relaxed);
        let _ = TcpStream::connect(&self.addr);
        if let Some(thread) = self.thread.take() {
            let _ = thread.join();
        }
    }
}

fn handle_http(mut stream: TcpStream, state: Arc<Mutex<MockState>>) {
    let _ = stream.set_nonblocking(false);
    let _ = stream.set_read_timeout(Some(Duration::from_secs(5)));
    let mut buf = Vec::new();
    let mut tmp = [0u8; 4096];
    loop {
        match stream.read(&mut tmp) {
            Ok(0) => return,
            Ok(n) => buf.extend_from_slice(&tmp[..n]),
            Err(_) => return,
        }
        if let Some(pos) = find_headers(&buf) {
            let header = String::from_utf8_lossy(&buf[..pos]).into_owned();
            let mut lines = header.split("\r\n");
            let request = lines.next().unwrap_or("");
            let mut parts = request.split_whitespace();
            let method = parts.next().unwrap_or("");
            let target = parts.next().unwrap_or("/");
            let mut content_len = 0usize;
            let mut range = None;
            let mut if_match = None;
            let mut if_none_match = None;
            for line in lines {
                let lower = line.to_ascii_lowercase();
                if let Some(v) = lower.strip_prefix("content-length:") {
                    content_len = v.trim().parse().unwrap_or(0);
                } else if let Some(v) = line
                    .split_once(':')
                    .filter(|(k, _)| k.eq_ignore_ascii_case("range"))
                    .map(|(_, v)| v.trim().to_string())
                {
                    range = Some(v);
                } else if let Some((_, v)) = line
                    .split_once(':')
                    .filter(|(k, _)| k.eq_ignore_ascii_case("if-match"))
                {
                    if_match = Some(v.trim().to_string());
                } else if let Some((_, v)) = line
                    .split_once(':')
                    .filter(|(k, _)| k.eq_ignore_ascii_case("if-none-match"))
                {
                    if_none_match = Some(v.trim().to_string());
                }
            }
            let mut body = buf[pos + 4..].to_vec();
            while body.len() < content_len {
                match stream.read(&mut tmp) {
                    Ok(0) => break,
                    Ok(n) => body.extend_from_slice(&tmp[..n]),
                    Err(_) => break,
                }
            }
            body.truncate(content_len);
            let (path, query) = target.split_once('?').unwrap_or((target, ""));
            let key = path.trim_start_matches('/').to_string();
            let reply = dispatch(
                method,
                &key,
                query,
                &body,
                range.as_deref(),
                if_match.as_deref(),
                if_none_match.as_deref(),
                &mut state.lock().unwrap(),
            );
            let _ = stream.write_all(&reply);
            return;
        }
        if buf.len() > 1024 * 1024 {
            return;
        }
    }
}

fn find_headers(buf: &[u8]) -> Option<usize> {
    buf.windows(4).position(|w| w == b"\r\n\r\n")
}

fn dispatch(
    method: &str,
    key: &str,
    query: &str,
    body: &[u8],
    range: Option<&str>,
    if_match: Option<&str>,
    if_none_match: Option<&str>,
    state: &mut MockState,
) -> Vec<u8> {
    let now = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap()
        .as_secs()
        + state.clock_offset;
    let date = format_imf(now);
    let map = &mut state.objects;
    if method == "GET" && query.contains("list-type=2") {
        let prefix = query
            .split('&')
            .find_map(|part| part.strip_prefix("prefix="))
            .unwrap_or("");
        let prefix = url_decode(prefix);
        let mut xml = String::from("<ListBucketResult><IsTruncated>false</IsTruncated>");
        if state.truncate_root_list && prefix.ends_with("roots/nodes/") {
            return http_reply(200, &date, "\"list\"", xml.as_bytes());
        }
        for (k, obj) in map.iter() {
            if prefix.is_empty() || k.starts_with(&prefix) {
                xml.push_str("<Contents><Key>");
                xml.push_str(k);
                xml.push_str("</Key><ETag>");
                xml.push_str(&obj.etag);
                xml.push_str("</ETag><LastModified>");
                xml.push_str(&format_iso8601(obj.modified));
                xml.push_str("</LastModified></Contents>");
            }
        }
        xml.push_str("</ListBucketResult>");
        return http_reply(200, &date, "\"list\"", xml.as_bytes());
    }
    let object_key = key.strip_prefix("cubeblock/").unwrap_or(key).to_string();
    match method {
        "PUT" => {
            if let Some(want) = if_match {
                match map.get(&object_key) {
                    Some(obj) if obj.etag == want => {}
                    Some(_) => return http_reply(412, &date, "", b""),
                    None => return http_reply(404, &date, "", b""),
                }
            }
            if if_none_match == Some("*") && map.contains_key(&object_key) {
                return http_reply(412, &date, "", b"");
            }
            state.etag += 1;
            let tag = format!("\"etag-{}\"", state.etag);
            map.insert(
                object_key,
                Obj {
                    body: body.to_vec(),
                    etag: tag.clone(),
                    modified: now,
                },
            );
            http_reply(200, &date, &tag, b"")
        }
        "GET" => {
            let Some(obj) = map.get(&object_key) else {
                return http_reply(404, &date, "", b"");
            };
            let bytes = if let Some(range) = range {
                slice_range(&obj.body, range)
            } else {
                obj.body.clone()
            };
            http_reply(200, &date, &obj.etag, &bytes)
        }
        "DELETE" => {
            if let Some(want) = if_match {
                match map.get(&object_key) {
                    Some(obj) if obj.etag == want => {}
                    Some(_) => return http_reply(412, &date, "", b""),
                    None => return http_reply(404, &date, "", b""),
                }
            }
            map.remove(&object_key);
            http_reply(204, &date, "", b"")
        }
        "POST" => http_reply(200, &date, "\"delete\"", b"<DeleteResult/>"),
        _ => http_reply(405, &date, "", b""),
    }
}

fn slice_range(body: &[u8], range: &str) -> Vec<u8> {
    let spec = range.trim().trim_start_matches("bytes=");
    let (start, end) = spec.split_once('-').unwrap_or(("0", ""));
    let start: usize = start.parse().unwrap_or(0);
    let end: usize = if end.is_empty() {
        body.len().saturating_sub(1)
    } else {
        end.parse().unwrap_or(body.len().saturating_sub(1))
    };
    let end = end.min(body.len().saturating_sub(1));
    if start > end || start >= body.len() {
        Vec::new()
    } else {
        body[start..=end].to_vec()
    }
}

fn http_reply(status: u16, date: &str, etag: &str, body: &[u8]) -> Vec<u8> {
    let reason = match status {
        200 => "OK",
        204 => "No Content",
        404 => "Not Found",
        412 => "Precondition Failed",
        _ => "Error",
    };
    let mut out = format!(
        "HTTP/1.1 {status} {reason}\r\nDate: {date}\r\nETag: {etag}\r\nContent-Length: {}\r\nConnection: close\r\n\r\n",
        body.len()
    )
    .into_bytes();
    out.extend_from_slice(body);
    out
}

fn format_iso8601(unix: u64) -> String {
    let (y, m, d) = civil_from_days((unix / 86400) as i64);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        unix / 3600 % 24,
        unix / 60 % 60,
        unix % 60
    )
}

fn format_imf(unix: u64) -> String {
    const DAYS: [&str; 7] = ["Thu", "Fri", "Sat", "Sun", "Mon", "Tue", "Wed"];
    let days = unix / 86400;
    let tod = unix % 86400;
    let (y, m, d) = civil_from_days(days as i64);
    let month = [
        "Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec",
    ][(m - 1) as usize];
    format!(
        "{}, {:02} {} {:04} {:02}:{:02}:{:02} GMT",
        DAYS[(days % 7) as usize],
        d,
        month,
        y,
        tod / 3600,
        (tod % 3600) / 60,
        tod % 60
    )
}

fn civil_from_days(days: i64) -> (i32, u32, u32) {
    let z = days + 719468;
    let era = if z >= 0 { z } else { z - 146096 } / 146097;
    let doe = (z - era * 146097) as u64;
    let yoe = (doe - doe / 1460 + doe / 36524 - doe / 146096) / 365;
    let y = yoe as i64 + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if m <= 2 { y + 1 } else { y };
    (y as i32, m as u32, d as u32)
}

fn url_decode(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = Vec::new();
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = &input[i + 1..i + 3];
            if let Ok(v) = u8::from_str_radix(hex, 16) {
                out.push(v);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

struct Node {
    conf: PathBuf,
    child: Option<Child>,
    uses_nvme_device: bool,
}

impl Node {
    fn stop(&mut self) {
        if let Some(mut child) = self.child.take() {
            unsafe {
                libc::kill(child.id() as libc::pid_t, libc::SIGTERM);
            }
            let deadline = Instant::now() + Duration::from_secs(5);
            while Instant::now() < deadline {
                if let Ok(Some(_)) = child.try_wait() {
                    return;
                }
                thread::sleep(Duration::from_millis(25));
            }
            let _ = child.kill();
            let _ = child.wait();
        }
    }
}

impl Drop for Node {
    fn drop(&mut self) {
        if self.uses_nvme_device {
            disconnect_cubestor_nvme();
        }
        self.stop();
    }
}

fn disconnect_cubestor_nvme() {
    let Ok(entries) = fs::read_dir("/sys/class/nvme") else {
        return;
    };
    for entry in entries.flatten() {
        let dir = entry.path();
        let nqn = fs::read_to_string(dir.join("subsysnqn")).unwrap_or_default();
        if nqn.contains("io.cubestor:") {
            let _ = fs::write(dir.join("delete_controller"), b"1");
        }
    }
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        let leftover = fs::read_dir("/sys/class/nvme")
            .ok()
            .into_iter()
            .flatten()
            .flatten()
            .any(|entry| {
                fs::read_to_string(entry.path().join("subsysnqn"))
                    .map(|nqn| nqn.contains("io.cubestor:"))
                    .unwrap_or(false)
            });
        if !leftover {
            return;
        }
        thread::sleep(Duration::from_millis(20));
    }
}

struct S3Target {
    endpoint: String,
    region: String,
    bucket: String,
    prefix: String,
    addressing: String,
    access: String,
    secret: String,
}

fn start_node(root: &Path, s3: &S3Target, name: &str) -> Node {
    start_daemon(root, s3, name, true)
}

fn start_daemon(root: &Path, s3: &S3Target, name: &str, uses_nvme_device: bool) -> Node {
    let dir = root.join(name);
    fs::create_dir_all(&dir).unwrap();
    let access = dir.join("access");
    let secret = dir.join("secret");
    fs::write(&access, format!("{}\n", s3.access)).unwrap();
    fs::write(&secret, format!("{}\n", s3.secret)).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        fs::set_permissions(&access, fs::Permissions::from_mode(0o600)).unwrap();
        fs::set_permissions(&secret, fs::Permissions::from_mode(0o600)).unwrap();
    }
    let listen = {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        listener.local_addr().unwrap().to_string()
    };
    let ctl = dir.join("cubestord.ctl");
    let conf = dir.join("cubestord.conf");
    let pool = dir.join("pool.img");
    let pool_size = if pool.exists() {
        fs::metadata(&pool).unwrap().len()
    } else {
        POOL_SIZE
    };
    fs::write(
        &conf,
        format!(
            "control-socket = {ctl}\nmetrics = off\n\n[frontend]\ntype = nvme\nlisten = {listen}\nio-queues = 2\n\n[backend]\ntype = s3pool\npool-file = {pool}\npool-size = {pool_size}\ns3-endpoint = {endpoint}\ns3-region = {region}\ns3-bucket = {bucket}\ns3-prefix = {prefix}\ns3-addressing = {addressing}\ns3-access-key-file = {access}\ns3-secret-key-file = {secret}\n",
            ctl = ctl.display(),
            pool = pool.display(),
            endpoint = s3.endpoint,
            region = s3.region,
            bucket = s3.bucket,
            prefix = s3.prefix,
            addressing = s3.addressing,
            access = access.display(),
            secret = secret.display(),
        ),
    )
    .unwrap();
    let _ = fs::remove_file(&ctl);
    let mut cmd = if uses_nvme_device {
        let mut cmd = Command::new(env!("CARGO_BIN_EXE_cubestord"));
        cmd.arg("--multi-instance").arg("-c").arg(&conf);
        cmd
    } else {
        // Exercise the real backend + Unix control server in a killable child
        // without registering a system daemon in /run or touching host devices.
        let mut cmd = Command::new(std::env::current_exe().unwrap());
        cmd.arg("--exact")
            .arg("backend_restart_after_publish_recovers_pins_without_nvme_device")
            .arg("--nocapture")
            .env("CUBEBLOCK_TEST_CHILD_CONF", &conf);
        cmd
    };
    let mut child = cmd
        .env("CUBE_SANDBOX_NODE_ID", name)
        .stdout(Stdio::null())
        .stderr(Stdio::inherit())
        .spawn()
        .expect("spawn cubestord");
    let deadline = Instant::now() + Duration::from_secs(8);
    while Instant::now() < deadline {
        if let Ok(Some(status)) = child.try_wait() {
            panic!("cubestord exited early with {status}");
        }
        if ctl.exists() {
            return Node {
                conf,
                child: Some(child),
                uses_nvme_device,
            };
        }
        thread::sleep(Duration::from_millis(25));
    }
    let _ = child.kill();
    panic!("control socket {} did not appear", ctl.display());
}

fn mock_target(s3: &MockS3) -> S3Target {
    S3Target {
        endpoint: format!("http://{}", s3.addr),
        region: "us-east-1".into(),
        bucket: "cubeblock".into(),
        prefix: "cubeblock".into(),
        addressing: "path".into(),
        access: "test-access".into(),
        secret: "test-secret".into(),
    }
}

#[test]
fn mock_s3_enforces_conditional_puts() {
    let mock = MockS3::start();
    let store = http_store(&mock_target(&mock));
    let key = "test/conditional";
    let first = store.put_if_none_match(key, b"first").unwrap();
    let err = store.put_if_none_match(key, b"duplicate").unwrap_err();
    assert_eq!(err.errno, libc::EAGAIN);
    let second = store.put_if_match(key, b"second", &first.etag).unwrap();
    assert_ne!(first.etag, second.etag);
    let err = store.put_if_match(key, b"stale", &first.etag).unwrap_err();
    assert_eq!(err.errno, libc::EAGAIN);
    assert_eq!(store.get(key).unwrap().body, b"second");
}

#[test]
fn malformed_successful_root_list_prevents_sweep() {
    use cubestor::backend::s3pool::gc::run_gc;

    let mock = MockS3::start();
    let store = http_store(&mock_target(&mock));
    store.put("manifests/old.zst", b"old").unwrap();
    store.put("segments/old", b"old").unwrap();
    mock.advance(6 * 3600 + 1);
    mock.state.lock().unwrap().truncate_root_list = true;
    let err = run_gc(&store, false).unwrap_err();
    assert!(err.message.contains("invalid s3 list XML"), "{err}");
    assert_eq!(store.get("manifests/old.zst").unwrap().body, b"old");
    assert_eq!(store.get("segments/old").unwrap().body, b"old");
}

#[test]
fn mock_s3_gc_retains_previous_lease_root_until_ttl() {
    use cubestor::backend::s3pool::gc::run_gc;
    use cubestor::backend::s3pool::lease::{LeaseManager, RENEW_INTERVAL_SECS};

    let mock = MockS3::start();
    let store = Arc::new(http_store(&mock_target(&mock)));
    let lease = LeaseManager::start(store.clone(), "node-a".into(), None, None, &[]).unwrap();
    let previous = lease.current_root_key();
    mock.advance(RENEW_INTERVAL_SECS);
    lease.maybe_renew(&[]).unwrap();
    let current = lease.current_root_key();
    assert_ne!(previous, current);
    assert!(!run_gc(store.as_ref(), true).unwrap().aborted);
    store
        .get(&previous)
        .expect("renewal must retain the old root");
    store.get(&current).unwrap();

    // Cross the two-hour TTL for the predecessor only.
    mock.advance(2 * 3600 - RENEW_INTERVAL_SECS / 2);
    assert!(!run_gc(store.as_ref(), false).unwrap().aborted);
    assert_eq!(store.get(&previous).unwrap_err().errno, libc::ENOENT);
    store.get(&current).expect("newer root must remain live");
}

fn cli(conf: &Path, args: &[&str]) -> std::process::Output {
    Command::new(env!("CARGO_BIN_EXE_cubestorcli"))
        .arg("-c")
        .arg(conf)
        .args(args)
        .output()
        .expect("run cubestorcli")
}

fn cli_fail(conf: &Path, args: &[&str]) -> String {
    let out = cli(conf, args);
    assert!(
        !out.status.success(),
        "cubestorcli {args:?} unexpectedly succeeded\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    format!(
        "{}{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    )
}

fn cli_ok(conf: &Path, args: &[&str]) -> String {
    let out = cli(conf, args);
    assert!(
        out.status.success(),
        "cubestorcli {args:?} failed\nstdout:\n{}\nstderr:\n{}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
    String::from_utf8_lossy(&out.stdout).into_owned()
}

fn parse_device(text: &str) -> String {
    for line in text.lines() {
        let mut parts = line.split_whitespace();
        if parts.next() == Some("device") {
            if let Some(dev) = parts.next() {
                return dev.to_string();
            }
        }
    }
    panic!("attach output has no device line:\n{text}");
}

fn page_bytes(seed: u8, page: u64) -> [u8; PAGE] {
    let mut buf = [0u8; PAGE];
    for (i, byte) in buf.iter_mut().enumerate() {
        *byte = seed
            .wrapping_add(page as u8)
            .wrapping_add((i as u8).wrapping_mul(17));
    }
    buf
}

fn write_pages(dev: &str, start: u64, count: u64, seed: u8) {
    let mut f = OpenOptions::new().read(true).write(true).open(dev).unwrap();
    for page in start..start + count {
        f.seek(SeekFrom::Start(page * PAGE as u64)).unwrap();
        f.write_all(&page_bytes(seed, page)).unwrap();
    }
    f.sync_all().unwrap();
}

fn fill_volume(dev: &str, seed: u8) {
    write_pages(dev, 0, PAGES, seed);
}

fn assert_pages(dev: &str, start: u64, count: u64, seed: u8) {
    let mut f = OpenOptions::new().read(true).open(dev).unwrap();
    let mut got = [0u8; PAGE];
    for page in start..start + count {
        f.seek(SeekFrom::Start(page * PAGE as u64)).unwrap();
        f.read_exact(&mut got).unwrap();
        let want = page_bytes(seed, page);
        assert_eq!(
            got, want,
            "volume mismatch at page {page}: seed {seed} first_got={} first_want={}",
            got[0], want[0]
        );
    }
}

fn assert_volume(dev: &str, seed: u8) {
    assert_pages(dev, 0, PAGES, seed);
}

fn attach_dev(conf: &Path, name: &str) -> String {
    let dev = parse_device(&cli_ok(conf, &["attach", "--name", name, "--role", "data"]));
    let deadline = Instant::now() + Duration::from_secs(5);
    while Instant::now() < deadline {
        if Path::new(&dev).exists() {
            return dev;
        }
        thread::sleep(Duration::from_millis(20));
    }
    panic!("attached device {dev} did not appear");
}

fn temp_root(tag: &str) -> PathBuf {
    let root = PathBuf::from(format!(
        "/tmp/cubestor-s3pool-{tag}-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_nanos()
    ));
    let _ = fs::remove_dir_all(&root);
    fs::create_dir_all(&root).unwrap();
    root
}

#[test]
fn backend_restart_after_publish_recovers_pins_without_nvme_device() {
    use cubestor::backend::s3pool::engine::{Engine, S3PoolSession};
    use cubestor::backend::s3pool::pool::FilePoolIo;
    use cubestor::backend::s3pool::wal::VolumeRole;
    use cubestor::core::{IoFlags, Session};

    if let Ok(conf) = std::env::var("CUBEBLOCK_TEST_CHILD_CONF") {
        let (cfg, _) = cubestor::config::load(&["cubestord".into(), "-c".into(), conf]).unwrap();
        let cubestor::config::BackendConfig::S3Pool(pool) = cfg.backend else {
            panic!("expected s3pool backend");
        };
        let backend = cubestor::backend::s3pool::S3PoolBackend::open(pool).unwrap();
        let _server = cubestor::control::ControlServer::start_with_backend(
            cfg.common.control_socket.unwrap(),
            Some(Arc::new(backend)),
        )
        .unwrap();
        thread::park_timeout(Duration::from_secs(60));
        panic!("control child was not stopped by its parent");
    }

    let root = temp_root("pins");
    let mock = MockS3::start();
    let s3 = mock_target(&mock);
    let store = http_store(&s3);
    // Seed the offline pool via Session. Only the child backend opens it thereafter.
    let dir = root.join("source");
    fs::create_dir_all(&dir).unwrap();
    {
        let io = FilePoolIo::open_or_create(&dir.join("pool.img"), Some(POOL_SIZE)).unwrap();
        let engine = Engine::open(Arc::new(io)).unwrap();
        engine
            .create_volume("mem", VOL_SIZE, VolumeRole::Memory)
            .unwrap();
        let sess = S3PoolSession::open(engine, "mem", false).unwrap();
        sess.pwrite(&[0x62; PAGE], 16 * PAGE as u64, IoFlags::default())
            .unwrap();
        sess.flush().unwrap();
    }
    let mut source = start_daemon(&root, &s3, "source", false);
    cli_ok(&source.conf, &["snapshot", "mem", "local"]);
    cli_ok(&source.conf, &["publish", "local", "remote"]);
    let dest = start_daemon(&root, &s3, "dest", false);
    cli_ok(
        &dest.conf,
        &["attach", "remote", "restored", "--role", "memory"],
    );
    drop(dest);
    cli_ok(&source.conf, &["delete", "remote-snapshot", "remote"]);
    // Kill without graceful shutdown or waiting for the token persistence poll.
    let mut child = source.child.take().unwrap();
    child.kill().unwrap();
    child.wait().unwrap();
    mock.advance(6 * 3600 + 1);
    let source = start_daemon(&root, &s3, "source", false);
    let status = cli_ok(&source.conf, &["pool", "status"]);
    assert!(status.contains("s3_session_state=leased"), "{status}");
    let gc = cli_ok(&source.conf, &["gc"]);
    assert!(
        gc.contains("deleted_manifests=0 deleted_segments=0 aborted=false"),
        "{gc}"
    );
    let segments = store.list_prefix("segments/").unwrap();
    assert_eq!(segments.len(), 1);
    drop(source);

    // If just the segment disappears, a ref-less source must not un-fence
    // merely because its manifest can still be decoded.
    mock.advance(2 * 3600 + 1);
    store
        .delete_if_match(&segments[0].key, &segments[0].etag)
        .unwrap();
    let source = start_daemon(&root, &s3, "source", false);
    let status = cli_ok(&source.conf, &["pool", "status"]);
    assert!(status.contains("s3_session_state=fenced"), "{status}");
    assert!(status.contains("fenced_volumes=mem"), "{status}");
    cli_fail(&source.conf, &["publish", "local", "broken"]);
    drop(source);
    fs::remove_dir_all(root).unwrap();
}

#[test]
#[ignore = "requires root and kernel /dev/nvme-fabrics"]
fn cubestorcli_create_snapshot_publish_and_remote_attach() {
    let _nvme_guard = NVME_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    require_nvme();
    disconnect_cubestor_nvme();
    let root = temp_root("cli");
    let mock = MockS3::start();
    let s3 = mock_target(&mock);

    let mut node_a = start_node(&root, &s3, "node-a");
    cli_ok(
        &node_a.conf,
        &["create", "--name", "vol", "--size", "8M", "--role", "data"],
    );
    let status = cli_ok(&node_a.conf, &["pool", "status"]);
    assert!(status.contains("total_blocks="), "{status}");

    let dev = attach_dev(&node_a.conf, "vol");
    fill_volume(&dev, 0x11);
    assert_volume(&dev, 0x11);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);

    let reattached = attach_dev(&node_a.conf, "vol");
    assert_volume(&reattached, 0x11);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);

    node_a.stop();
    node_a = start_node(&root, &s3, "node-a");
    let after_restart = attach_dev(&node_a.conf, "vol");
    assert_volume(&after_restart, 0x11);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);

    cli_ok(&node_a.conf, &["snapshot", "vol", "snap1"]);
    cli_ok(&node_a.conf, &["publish", "snap1", "remote1"]);
    cli_ok(
        &node_a.conf,
        &["clone", "snap1", "clone1", "--role", "data"],
    );
    let clone_dev = attach_dev(&node_a.conf, "clone1");
    assert_volume(&clone_dev, 0x11);
    fill_volume(&clone_dev, 0x44);
    assert_volume(&clone_dev, 0x44);
    cli_ok(&node_a.conf, &["detach", "--name", "clone1"]);

    let source = attach_dev(&node_a.conf, "vol");
    assert_volume(&source, 0x11);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);
    cli_ok(
        &node_a.conf,
        &["clone", "snap1", "clone2", "--role", "data"],
    );
    let snap_clone = attach_dev(&node_a.conf, "clone2");
    assert_volume(&snap_clone, 0x11);
    cli_ok(&node_a.conf, &["detach", "--name", "clone2"]);

    let node_b = start_node(&root, &s3, "node-b");
    cli_ok(
        &node_b.conf,
        &["attach", "remote1", "volb", "--role", "data"],
    );
    let dev_b = attach_dev(&node_b.conf, "volb");
    assert_volume(&dev_b, 0x11);
    write_pages(&dev_b, PAGES - 256, 256, 0x33);
    assert_pages(&dev_b, 0, PAGES - 256, 0x11);
    assert_pages(&dev_b, PAGES - 256, 256, 0x33);
    cli_ok(&node_b.conf, &["detach", "--name", "volb"]);
    cli_ok(&node_b.conf, &["snapshot", "volb", "snap2"]);
    cli_ok(&node_b.conf, &["publish", "snap2", "remote2"]);
    cli_ok(&node_b.conf, &["remote-clone", "remote2", "remote2b"]);

    cli_ok(
        &node_a.conf,
        &["attach", "remote2b", "vola2", "--role", "data"],
    );
    let dev_a2 = attach_dev(&node_a.conf, "vola2");
    assert_pages(&dev_a2, 0, PAGES - 256, 0x11);
    assert_pages(&dev_a2, PAGES - 256, 256, 0x33);
    cli_ok(&node_a.conf, &["detach", "--name", "vola2"]);

    let before = parse_total_blocks(&cli_ok(&node_a.conf, &["pool", "status"]));
    cli_ok(&node_a.conf, &["pool", "resize", "--size", "576M"]);
    rewrite_pool_size(&node_a.conf, 576 * 1024 * 1024);
    let after = parse_total_blocks(&cli_ok(&node_a.conf, &["pool", "status"]));
    assert!(
        after > before,
        "resize did not grow pool: {before} -> {after}"
    );
    let after_resize = attach_dev(&node_a.conf, "vol");
    assert_volume(&after_resize, 0x11);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);

    let gc = cli_ok(&node_a.conf, &["gc"]);
    assert!(
        gc.contains("deleted_manifests=") && gc.contains("aborted=false"),
        "{gc}"
    );
    let gc_compact = cli_ok(&node_a.conf, &["gc", "--compact"]);
    assert!(
        gc_compact.contains("deleted_segments=") && gc_compact.contains("aborted=false"),
        "{gc_compact}"
    );
    let after_gc = attach_dev(&node_a.conf, "vol");
    assert_volume(&after_gc, 0x11);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);

    cli_ok(&node_a.conf, &["delete", "--name", "clone1"]);
    cli_ok(&node_a.conf, &["delete", "--name", "clone2"]);
    cli_ok(&node_a.conf, &["delete", "--name", "vol"]);
    cli_ok(&node_b.conf, &["delete", "--name", "volb"]);
    cli_ok(&node_a.conf, &["delete", "remote-snapshot", "remote1"]);
    let missing_rem = cli_fail(&node_a.conf, &["delete", "remote-snapshot", "remote1"]);
    assert!(!missing_rem.is_empty());

    let _ = fs::remove_dir_all(&root);
}

#[test]
#[ignore = "requires root and kernel /dev/nvme-fabrics"]
fn cubestorcli_delete_source_and_snapshot_keeps_clone_data() {
    let _nvme_guard = NVME_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    require_nvme();
    disconnect_cubestor_nvme();
    let root = temp_root("cli-delete");
    let mock = MockS3::start();
    let s3 = mock_target(&mock);
    let mut node = start_node(&root, &s3, "node-a");

    cli_ok(
        &node.conf,
        &["create", "--name", "vol", "--size", "8M", "--role", "data"],
    );
    let dev = attach_dev(&node.conf, "vol");
    fill_volume(&dev, 0x11);
    assert_volume(&dev, 0x11);
    cli_ok(&node.conf, &["detach", "--name", "vol"]);
    cli_ok(&node.conf, &["snapshot", "vol", "snap1"]);
    cli_ok(&node.conf, &["clone", "snap1", "clone1", "--role", "data"]);

    let clone_dev = attach_dev(&node.conf, "clone1");
    assert_volume(&clone_dev, 0x11);
    write_pages(&clone_dev, 0, 256, 0x44);
    assert_pages(&clone_dev, 0, 256, 0x44);
    assert_pages(&clone_dev, 256, PAGES - 256, 0x11);
    let busy = cli_fail(&node.conf, &["delete", "--name", "clone1"]);
    assert!(
        busy.contains("attached") || busy.contains("EBUSY") || busy.contains("errno=16"),
        "{busy}"
    );
    cli_ok(&node.conf, &["detach", "--name", "clone1"]);

    cli_ok(&node.conf, &["delete", "--name", "vol"]);
    let gone = cli_fail(&node.conf, &["attach", "--name", "vol"]);
    assert!(!gone.is_empty(), "{gone}");

    let clone_after_vol = attach_dev(&node.conf, "clone1");
    assert_pages(&clone_after_vol, 0, 256, 0x44);
    assert_pages(&clone_after_vol, 256, PAGES - 256, 0x11);
    cli_ok(&node.conf, &["detach", "--name", "clone1"]);

    cli_ok(&node.conf, &["clone", "snap1", "clone2", "--role", "data"]);
    let snap_clone = attach_dev(&node.conf, "clone2");
    assert_volume(&snap_clone, 0x11);
    cli_ok(&node.conf, &["detach", "--name", "clone2"]);

    cli_ok(&node.conf, &["delete", "snapshot", "snap1"]);
    let snap_gone = cli_fail(&node.conf, &["clone", "snap1", "clone3", "--role", "data"]);
    assert!(!snap_gone.is_empty(), "{snap_gone}");

    let clone_after_snap = attach_dev(&node.conf, "clone1");
    assert_pages(&clone_after_snap, 0, 256, 0x44);
    assert_pages(&clone_after_snap, 256, PAGES - 256, 0x11);
    cli_ok(&node.conf, &["detach", "--name", "clone1"]);
    let clone2_after_snap = attach_dev(&node.conf, "clone2");
    assert_volume(&clone2_after_snap, 0x11);
    cli_ok(&node.conf, &["detach", "--name", "clone2"]);

    node.stop();
    node = start_node(&root, &s3, "node-a");
    let clone_after_restart = attach_dev(&node.conf, "clone1");
    assert_pages(&clone_after_restart, 0, 256, 0x44);
    assert_pages(&clone_after_restart, 256, PAGES - 256, 0x11);
    cli_ok(&node.conf, &["detach", "--name", "clone1"]);
    let clone2_after_restart = attach_dev(&node.conf, "clone2");
    assert_volume(&clone2_after_restart, 0x11);
    cli_ok(&node.conf, &["detach", "--name", "clone2"]);

    cli_ok(&node.conf, &["delete", "--name", "clone1"]);
    cli_ok(&node.conf, &["delete", "--name", "clone2"]);
    let _ = fs::remove_dir_all(&root);
}

fn cfg_value(text: &str, key: &str) -> Option<String> {
    for line in text.lines() {
        let line = line.trim();
        if line.starts_with('#') || !line.contains('=') {
            continue;
        }
        let (k, v) = line.split_once('=')?;
        if k.trim() == key {
            return Some(v.trim().trim_matches('"').to_string());
        }
    }
    None
}

fn live_target(prefix: &str) -> Option<S3Target> {
    assert!(
        std::env::var("CUBEBLOCK_LIVE_S3").as_deref() == Ok("1"),
        "live COS test requires explicit opt-in with CUBEBLOCK_LIVE_S3=1"
    );
    let (endpoint, region, bucket, access, secret) =
        if let (Ok(endpoint), Ok(bucket), Ok(access), Ok(secret)) = (
            std::env::var("CUBEBLOCK_S3_ENDPOINT"),
            std::env::var("CUBEBLOCK_S3_BUCKET"),
            std::env::var("CUBEBLOCK_S3_ACCESS_KEY"),
            std::env::var("CUBEBLOCK_S3_SECRET_KEY"),
        ) {
            let region =
                std::env::var("CUBEBLOCK_S3_REGION").unwrap_or_else(|_| "ap-nanjing".into());
            (endpoint, region, bucket, access, secret)
        } else {
            let path =
                std::env::var("CUBEBLOCK_S3_CFG").unwrap_or_else(|_| "/data/cubelet/s3.cfg".into());
            let text = fs::read_to_string(&path).ok()?;
            let endpoint = cfg_value(&text, "endpoint")?;
            let endpoint = if endpoint.contains("://") {
                endpoint
            } else {
                format!("https://{endpoint}")
            };
            let region = cfg_value(&text, "region").unwrap_or_else(|| "ap-nanjing".into());
            let buckets = cfg_value(&text, "buckets")?;
            let bucket = buckets
                .trim_matches(|c| c == '[' || c == ']')
                .split(',')
                .next()?
                .trim()
                .trim_matches('"')
                .to_string();
            let access = cfg_value(&text, "access_key_id")?;
            let secret = cfg_value(&text, "secret_access_key")?;
            (endpoint, region, bucket, access, secret)
        };
    if [&endpoint, &region, &bucket, &access, &secret]
        .iter()
        .any(|value| value.trim().is_empty())
    {
        return None;
    }
    Some(S3Target {
        endpoint,
        region,
        bucket,
        prefix: prefix.to_string(),
        addressing: "virtual-host".into(),
        access,
        secret,
    })
}

#[test]
#[ignore = "requires root, /dev/nvme-fabrics, CUBEBLOCK_LIVE_S3=1 and live COS credentials"]
fn cubestorcli_live_cos_nvme_roundtrip() {
    let prefix = format!(
        "cubeblock-cli-{}-{}",
        std::process::id(),
        SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .unwrap()
            .as_secs()
    );
    let s3 = live_target(&prefix).expect(
        "provide CUBEBLOCK_S3_ENDPOINT, CUBEBLOCK_S3_BUCKET, CUBEBLOCK_S3_ACCESS_KEY and \
         CUBEBLOCK_S3_SECRET_KEY or a valid CUBEBLOCK_S3_CFG (default /data/cubelet/s3.cfg)",
    );
    let _nvme_guard = NVME_TEST_LOCK.lock().unwrap_or_else(|e| e.into_inner());
    require_nvme();
    disconnect_cubestor_nvme();
    let root = temp_root("cli-live");
    let mut node_a = start_node(&root, &s3, "node-a");
    cli_ok(
        &node_a.conf,
        &["create", "--name", "vol", "--size", "8M", "--role", "data"],
    );
    let dev = attach_dev(&node_a.conf, "vol");
    fill_volume(&dev, 0x5a);
    assert_volume(&dev, 0x5a);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);

    let again = attach_dev(&node_a.conf, "vol");
    assert_volume(&again, 0x5a);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);

    node_a.stop();
    node_a = start_node(&root, &s3, "node-a");
    let restarted = attach_dev(&node_a.conf, "vol");
    assert_volume(&restarted, 0x5a);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);

    cli_ok(&node_a.conf, &["snapshot", "vol", "snap1"]);
    cli_ok(
        &node_a.conf,
        &["clone", "snap1", "clone1", "--role", "data"],
    );
    let clone_dev = attach_dev(&node_a.conf, "clone1");
    assert_volume(&clone_dev, 0x5a);
    fill_volume(&clone_dev, 0xa5);
    assert_volume(&clone_dev, 0xa5);
    cli_ok(&node_a.conf, &["detach", "--name", "clone1"]);
    let source = attach_dev(&node_a.conf, "vol");
    assert_volume(&source, 0x5a);
    cli_ok(&node_a.conf, &["detach", "--name", "vol"]);

    cli_ok(&node_a.conf, &["publish", "snap1", "live-remote1"]);
    let node_b = start_node(&root, &s3, "node-b");
    cli_ok(
        &node_b.conf,
        &["attach", "live-remote1", "volb", "--role", "data"],
    );
    let remote = attach_dev(&node_b.conf, "volb");
    assert_volume(&remote, 0x5a);
    write_pages(&remote, PAGES - 256, 256, 0x3c);
    cli_ok(&node_b.conf, &["detach", "--name", "volb"]);
    cli_ok(&node_b.conf, &["snapshot", "volb", "snap2"]);
    cli_ok(&node_b.conf, &["publish", "snap2", "live-remote2"]);

    cli_ok(
        &node_a.conf,
        &["attach", "live-remote2", "vola2", "--role", "data"],
    );
    let back = attach_dev(&node_a.conf, "vola2");
    assert_pages(&back, 0, PAGES - 256, 0x5a);
    assert_pages(&back, PAGES - 256, 256, 0x3c);
    cli_ok(&node_a.conf, &["detach", "--name", "vola2"]);

    let gc = cli_ok(&node_a.conf, &["gc"]);
    assert!(
        gc.contains("deleted_manifests=") && gc.contains("aborted=false"),
        "{gc}"
    );
    if !http_store(&s3).supports_put_if_match() {
        let err = cli_fail(&node_a.conf, &["gc", "--compact"]);
        assert!(err.contains("PUT If-Match"), "{err}");
    }
    cli_ok(&node_a.conf, &["delete", "remote-snapshot", "live-remote1"]);
    cli_ok(&node_a.conf, &["delete", "remote-snapshot", "live-remote2"]);
    cli_ok(&node_a.conf, &["delete", "--name", "clone1"]);
    cli_ok(&node_a.conf, &["delete", "--name", "vol"]);
    cli_ok(&node_b.conf, &["delete", "--name", "volb"]);
    drop(node_b);
    drop(node_a);

    // Clean up all COS objects under the unique test prefix.
    let store = http_store(&s3);
    let items = store.list_prefix("").expect("list live COS test objects");
    let keys: Vec<String> = items.into_iter().map(|e| e.key).collect();
    for chunk in keys.chunks(1000) {
        store
            .delete_objects(chunk)
            .expect("delete live COS test objects");
    }
    let _ = fs::remove_dir_all(&root);
}

fn http_store(s3: &S3Target) -> HttpS3 {
    let cfg = S3PoolConfig {
        pool_device: None,
        pool_file: None,
        pool_size: None,
        s3_endpoint: s3.endpoint.clone(),
        s3_region: s3.region.clone(),
        s3_bucket: s3.bucket.clone(),
        s3_prefix: s3.prefix.clone(),
        s3_addressing: if s3.addressing == "path" {
            S3Addressing::Path
        } else {
            S3Addressing::VirtualHost
        },
        s3_access_key: s3.access.clone(),
        s3_secret_key: s3.secret.clone(),
        pool_read_iops: 0,
        pool_read_bandwidth: 0,
        pool_write_iops: 0,
        pool_write_bandwidth: 0,
        pool_vol_max_dirty_bytes: 0,
        s3_read_bandwidth: 0,
        s3_write_bandwidth: 0,
        s3_max_rps: 0,
        s3_fg_read_reserve_pct: 70,
        s3_buffer_pool_size: 0,
        codec_threads: 1,
    };
    HttpS3::from_config(&cfg).expect("configure test S3 client")
}

fn rewrite_pool_size(conf: &Path, size: u64) {
    let text = fs::read_to_string(conf).unwrap();
    let updated = text
        .lines()
        .map(|line| {
            if line.starts_with("pool-size = ") {
                format!("pool-size = {size}")
            } else {
                line.to_string()
            }
        })
        .collect::<Vec<_>>()
        .join("\n");
    fs::write(conf, updated + "\n").unwrap();
}

fn parse_total_blocks(status: &str) -> u64 {
    status
        .split_whitespace()
        .find_map(|part| part.strip_prefix("total_blocks="))
        .and_then(|v| v.parse().ok())
        .unwrap_or_else(|| panic!("pool status missing total_blocks: {status}"))
}
