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

//! S3 object store boundary: HTTPS+SigV4 client and in-memory fault injector.

use std::collections::{HashMap, HashSet};
use std::io::Read;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use hmac::{Hmac, Mac};
use sha2::{Digest, Sha256};

use crate::backend::s3pool::lease::BootInstant;
use crate::backend::s3pool::{S3Addressing, S3PoolConfig};
use crate::core::{Error, Result};

type HmacSha256 = Hmac<Sha256>;

pub(super) const GC_LOCK_KEY: &str = "gc/leader.lock";
pub(super) const CHECKED_TIMEOUT_SECS: u64 = 30;
const CHECKED_TIMEOUT: Duration = Duration::from_secs(CHECKED_TIMEOUT_SECS);

// ureq's Instant-based timeout does not include system suspend on Linux.
// A checked POST/PUT must not resume feeding a stale body after a stall in
// DNS, TLS or an earlier write. S3 requires the entire signed payload.
struct CheckedBody<'a> {
    started: BootInstant,
    bytes: &'a [u8],
}

impl Read for CheckedBody<'_> {
    fn read(&mut self, buf: &mut [u8]) -> std::io::Result<usize> {
        if self.started.elapsed() >= CHECKED_TIMEOUT {
            return Err(std::io::ErrorKind::TimedOut.into());
        }
        self.bytes.read(buf)
    }
}

#[derive(Clone, Debug)]
pub struct S3Object {
    pub body: Vec<u8>,
    pub etag: String,
    pub server_date_unix: u64,
}

#[derive(Clone, Debug)]
pub struct S3PutResult {
    pub etag: String,
    pub server_date_unix: u64,
}

#[derive(Clone, Debug)]
pub struct S3ListEntry {
    pub key: String,
    pub etag: String,
    pub last_modified_unix: u64,
    pub server_date_unix: u64,
}

pub trait S3Store: Send + Sync {
    fn put(&self, key: &str, body: &[u8]) -> Result<S3PutResult>;
    fn put_if_match(&self, key: &str, body: &[u8], etag: &str) -> Result<S3PutResult>;
    fn put_if_none_match(&self, key: &str, body: &[u8]) -> Result<S3PutResult>;
    fn get(&self, key: &str) -> Result<S3Object>;
    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<S3Object>;
    fn delete_if_match(&self, key: &str, etag: &str) -> Result<S3PutResult>;
    fn delete_objects(&self, keys: &[String]) -> Result<()>;
    fn list_prefix(&self, prefix: &str) -> Result<Vec<S3ListEntry>>;
    fn server_date(&self) -> Result<u64>;

    /// Lock validation can run inside an already admitted write. Wrappers
    /// must not try to reserve a second buffer from the same pool for it.
    fn get_gc_lock(&self) -> Result<S3Object> {
        self.get(GC_LOCK_KEY)
    }

    /// Queueing and retrying stores must forward the check to the actual
    /// dispatch point, after admission and before *each* attempt. The
    /// defaults suffice for stores that execute synchronously without retries.
    fn put_checked(
        &self,
        key: &str,
        body: &[u8],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        check()?;
        self.put(key, body)
    }
    fn put_if_match_checked(
        &self,
        key: &str,
        body: &[u8],
        etag: &str,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        check()?;
        self.put_if_match(key, body, etag)
    }
    fn put_if_none_match_checked(
        &self,
        key: &str,
        body: &[u8],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        check()?;
        self.put_if_none_match(key, body)
    }
    fn delete_if_match_checked(
        &self,
        key: &str,
        etag: &str,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        check()?;
        self.delete_if_match(key, etag)
    }
    fn delete_objects_checked(
        &self,
        keys: &[String],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        check()?;
        self.delete_objects(keys)
    }

    /// Whether `put_if_match` enforces server-side ETag CAS.
    /// Tencent COS ignores `If-Match` on PUT (overwriting unconditionally).
    fn supports_put_if_match(&self) -> bool {
        true
    }

    fn supports_multipart(&self) -> bool {
        false
    }
    fn create_multipart(&self, _key: &str) -> Result<String> {
        Err(Error::enotsup("multipart upload is not supported"))
    }
    fn upload_part(
        &self,
        _key: &str,
        _upload_id: &str,
        _part: u32,
        _body: &[u8],
    ) -> Result<String> {
        Err(Error::enotsup("multipart upload is not supported"))
    }
    fn complete_multipart(
        &self,
        _key: &str,
        _upload_id: &str,
        _etags: &[String],
    ) -> Result<S3PutResult> {
        Err(Error::enotsup("multipart upload is not supported"))
    }
    fn abort_multipart(&self, _key: &str, _upload_id: &str) -> Result<()> {
        Err(Error::enotsup("multipart upload is not supported"))
    }
}

#[derive(Clone)]
struct MemObj {
    body: Vec<u8>,
    etag: String,
    last_modified: u64,
}

pub struct InMemoryS3 {
    inner: Mutex<MemState>,
}

struct MemState {
    now: u64,
    next_etag: u64,
    objects: HashMap<String, MemObj>,
    uploads: HashMap<String, (String, Vec<(u32, Vec<u8>, String)>)>,
    next_upload: u64,
    fail_5xx: u32,
    force_412: bool,
}

impl InMemoryS3 {
    pub fn new(now: u64) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(MemState {
                now,
                next_etag: 1,
                objects: HashMap::new(),
                uploads: HashMap::new(),
                next_upload: 1,
                fail_5xx: 0,
                force_412: false,
            }),
        })
    }

    pub fn set_now(&self, now: u64) {
        self.inner.lock().unwrap().now = now;
    }

    pub fn advance(&self, secs: u64) {
        self.inner.lock().unwrap().now += secs;
    }

    pub fn now(&self) -> u64 {
        self.inner.lock().unwrap().now
    }

    pub fn inject_5xx(&self, n: u32) {
        self.inner.lock().unwrap().fail_5xx = n;
    }

    pub fn inject_412(&self, on: bool) {
        self.inner.lock().unwrap().force_412 = on;
    }

    pub fn contains(&self, key: &str) -> bool {
        self.inner.lock().unwrap().objects.contains_key(key)
    }

    fn check_fault(st: &mut MemState) -> Result<()> {
        if st.fail_5xx > 0 {
            st.fail_5xx -= 1;
            return Err(Error::eio("injected s3 5xx"));
        }
        Ok(())
    }

    fn fresh_etag(st: &mut MemState) -> String {
        let etag = format!("\"etag-{}\"", st.next_etag);
        st.next_etag += 1;
        etag
    }
}

impl S3Store for InMemoryS3 {
    fn put(&self, key: &str, body: &[u8]) -> Result<S3PutResult> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        let etag = Self::fresh_etag(&mut st);
        let now = st.now;
        st.objects.insert(
            key.to_string(),
            MemObj {
                body: body.to_vec(),
                etag: etag.clone(),
                last_modified: now,
            },
        );
        Ok(S3PutResult {
            etag,
            server_date_unix: now,
        })
    }

    fn put_if_match(&self, key: &str, body: &[u8], etag: &str) -> Result<S3PutResult> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        if st.force_412 {
            return Err(Error::new(libc::EAGAIN, "s3 precondition failed"));
        }
        match st.objects.get(key) {
            Some(obj) if obj.etag == etag => {}
            Some(_) => return Err(Error::new(libc::EAGAIN, "s3 precondition failed")),
            None => return Err(Error::new(libc::ENOENT, "s3 object not found")),
        }
        let new_etag = Self::fresh_etag(&mut st);
        let now = st.now;
        st.objects.insert(
            key.to_string(),
            MemObj {
                body: body.to_vec(),
                etag: new_etag.clone(),
                last_modified: now,
            },
        );
        Ok(S3PutResult {
            etag: new_etag,
            server_date_unix: now,
        })
    }

    fn put_if_none_match(&self, key: &str, body: &[u8]) -> Result<S3PutResult> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        if st.objects.contains_key(key) {
            return Err(Error::new(libc::EAGAIN, "s3 precondition failed"));
        }
        let etag = Self::fresh_etag(&mut st);
        let now = st.now;
        st.objects.insert(
            key.to_string(),
            MemObj {
                body: body.to_vec(),
                etag: etag.clone(),
                last_modified: now,
            },
        );
        Ok(S3PutResult {
            etag,
            server_date_unix: now,
        })
    }

    fn get(&self, key: &str) -> Result<S3Object> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        let now = st.now;
        let obj = st
            .objects
            .get(key)
            .ok_or_else(|| Error::new(libc::ENOENT, "s3 object not found"))?;
        Ok(S3Object {
            body: obj.body.clone(),
            etag: obj.etag.clone(),
            server_date_unix: now,
        })
    }

    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<S3Object> {
        let obj = self.get(key)?;
        let start = start as usize;
        let end = (end as usize).min(obj.body.len());
        if start > obj.body.len() || start > end {
            return Err(Error::einval("invalid s3 range"));
        }
        Ok(S3Object {
            body: obj.body[start..end].to_vec(),
            etag: obj.etag,
            server_date_unix: obj.server_date_unix,
        })
    }

    fn delete_if_match(&self, key: &str, etag: &str) -> Result<S3PutResult> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        match st.objects.get(key) {
            Some(obj) if obj.etag == etag => {}
            Some(_) => return Err(Error::new(libc::EAGAIN, "s3 precondition failed")),
            None => return Err(Error::new(libc::ENOENT, "s3 object not found")),
        }
        st.objects.remove(key);
        Ok(S3PutResult {
            etag: etag.to_string(),
            server_date_unix: st.now,
        })
    }

    fn delete_objects(&self, keys: &[String]) -> Result<()> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        for key in keys {
            st.objects.remove(key);
        }
        Ok(())
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<S3ListEntry>> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        let now = st.now;
        let mut out: Vec<_> = st
            .objects
            .iter()
            .filter(|(k, _)| k.starts_with(prefix))
            .map(|(k, v)| S3ListEntry {
                key: k.clone(),
                etag: v.etag.clone(),
                last_modified_unix: v.last_modified,
                server_date_unix: now,
            })
            .collect();
        out.sort_by(|a, b| a.key.cmp(&b.key));
        Ok(out)
    }

    fn server_date(&self) -> Result<u64> {
        Ok(self.inner.lock().unwrap().now)
    }

    fn supports_multipart(&self) -> bool {
        true
    }
    fn create_multipart(&self, key: &str) -> Result<String> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        let id = format!("upload-{}", st.next_upload);
        st.next_upload += 1;
        st.uploads.insert(id.clone(), (key.to_string(), Vec::new()));
        Ok(id)
    }
    fn upload_part(&self, key: &str, upload_id: &str, part: u32, body: &[u8]) -> Result<String> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        let etag = Self::fresh_etag(&mut st);
        let entry = st
            .uploads
            .get_mut(upload_id)
            .ok_or_else(|| Error::new(libc::ENOENT, "multipart upload not found"))?;
        if entry.0 != key {
            return Err(Error::einval("multipart key mismatch"));
        }
        entry.1.push((part, body.to_vec(), etag.clone()));
        Ok(etag)
    }
    fn complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        etags: &[String],
    ) -> Result<S3PutResult> {
        let mut st = self.inner.lock().unwrap();
        Self::check_fault(&mut st)?;
        if st.objects.contains_key(key) {
            return Err(Error::new(libc::EAGAIN, "s3 precondition failed"));
        }
        let (_, mut parts) = st
            .uploads
            .remove(upload_id)
            .ok_or_else(|| Error::new(libc::ENOENT, "multipart upload not found"))?;
        parts.sort_by_key(|p| p.0);
        if parts.len() != etags.len() || parts.iter().zip(etags).any(|(p, e)| p.2 != *e) {
            return Err(Error::eio("multipart etag mismatch"));
        }
        let mut body = Vec::new();
        for (_, chunk, _) in parts {
            body.extend(chunk);
        }
        let etag = Self::fresh_etag(&mut st);
        let now = st.now;
        st.objects.insert(
            key.to_string(),
            MemObj {
                body,
                etag: etag.clone(),
                last_modified: now,
            },
        );
        Ok(S3PutResult {
            etag,
            server_date_unix: now,
        })
    }
    fn abort_multipart(&self, _key: &str, upload_id: &str) -> Result<()> {
        self.inner.lock().unwrap().uploads.remove(upload_id);
        Ok(())
    }
}

pub struct HttpS3 {
    agent: ureq::Agent,
    checked_agent: ureq::Agent,
    endpoint: String,
    host: String,
    region: String,
    bucket: String,
    prefix: String,
    addressing: S3Addressing,
    access_key: String,
    secret_key: String,
}

impl HttpS3 {
    pub fn from_config(cfg: &S3PoolConfig) -> Result<Self> {
        let mut endpoint = cfg.s3_endpoint.trim().trim_end_matches('/').to_string();
        if endpoint.is_empty() {
            return Err(Error::einval("s3-endpoint must not be empty"));
        }
        if !endpoint.contains("://") {
            endpoint = format!("https://{endpoint}");
        }
        let (_scheme, rest) = endpoint
            .split_once("://")
            .ok_or_else(|| Error::einval("s3-endpoint must include a scheme"))?;
        let host = rest.split('/').next().unwrap_or(rest).to_string();
        if host.is_empty() {
            return Err(Error::einval("s3-endpoint must include a host"));
        }
        if cfg.s3_bucket.trim().is_empty() {
            return Err(Error::einval("s3-bucket must not be empty"));
        }
        Ok(Self {
            agent: ureq::AgentBuilder::new()
                .timeout(Duration::from_secs(60))
                .max_idle_connections(64)
                .max_idle_connections_per_host(32)
                .build(),
            // ureq can transparently replay a request on a stale pooled
            // connection. Only our explicit loop may retry checked writes.
            checked_agent: ureq::AgentBuilder::new()
                .max_idle_connections(0)
                .redirects(0)
                .timeout(CHECKED_TIMEOUT)
                .build(),
            endpoint,
            host,
            region: cfg.s3_region.clone(),
            bucket: cfg.s3_bucket.clone(),
            prefix: cfg.s3_prefix.trim_matches('/').to_string(),
            addressing: cfg.s3_addressing,
            access_key: cfg.s3_access_key.clone(),
            secret_key: cfg.s3_secret_key.clone(),
        })
    }

    fn is_cos_endpoint(&self) -> bool {
        let host = self.host.split(':').next().unwrap_or(&self.host);
        host.eq_ignore_ascii_case("myqcloud.com")
            || host.to_ascii_lowercase().ends_with(".myqcloud.com")
    }

    fn object_key(&self, key: &str) -> String {
        if self.prefix.is_empty() {
            key.trim_start_matches('/').to_string()
        } else {
            format!("{}/{}", self.prefix, key.trim_start_matches('/'))
        }
    }

    fn url_and_host(&self, key: &str, query: &str) -> (String, String, String) {
        let object = self.object_key(key);
        match self.addressing {
            S3Addressing::Path => {
                let raw_path = if key.is_empty() && !query.is_empty() {
                    format!("/{}", self.bucket)
                } else {
                    format!("/{}/{}", self.bucket, object)
                };
                let encoded_path = uri_encode_path(&raw_path);
                let url = if query.is_empty() {
                    format!("{}{}", self.endpoint, encoded_path)
                } else {
                    format!("{}{}?{}", self.endpoint, encoded_path, query)
                };
                (url, self.host.clone(), encoded_path)
            }
            S3Addressing::VirtualHost => {
                let host = format!("{}.{}", self.bucket, self.host);
                let raw_path = if key.is_empty() && !query.is_empty() {
                    "/".to_string()
                } else {
                    format!("/{object}")
                };
                let encoded_path = uri_encode_path(&raw_path);
                let scheme = self.endpoint.split("://").next().unwrap_or("https");
                let url = if query.is_empty() {
                    format!("{scheme}://{host}{encoded_path}")
                } else {
                    format!("{scheme}://{host}{encoded_path}?{query}")
                };
                (url, host, encoded_path)
            }
        }
    }

    fn request(
        &self,
        method: &str,
        key: &str,
        query: &str,
        body: &[u8],
        extra: &[(&str, String)],
        check: Option<&dyn Fn() -> Result<()>>,
    ) -> Result<(u16, Vec<u8>, String, u64)> {
        const MAX_ATTEMPTS: usize = 3;
        const BACKOFF_MS: [u64; 2] = [50, 150];
        let mut last_err = None;
        for attempt in 0..MAX_ATTEMPTS {
            match self.request_once(method, key, query, body, extra, check) {
                Ok(ok) => return Ok(ok),
                Err((retryable, err)) => {
                    if !retryable || attempt + 1 == MAX_ATTEMPTS {
                        return Err(err);
                    }
                    last_err = Some(err);
                    std::thread::sleep(Duration::from_millis(BACKOFF_MS[attempt]));
                }
            }
        }
        Err(last_err.unwrap_or_else(|| Error::eio("s3 request failed")))
    }

    fn request_once(
        &self,
        method: &str,
        key: &str,
        query: &str,
        body: &[u8],
        extra: &[(&str, String)],
        check: Option<&dyn Fn() -> Result<()>>,
    ) -> std::result::Result<(u16, Vec<u8>, String, u64), (bool, Error)> {
        let (url, host, encoded_path) = self.url_and_host(key, query);
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        let amz_date = format_amz_date(now);
        let date_stamp = &amz_date[..8];
        let payload_hash = hex_sha256(body);
        let mut headers = vec![
            ("host".to_string(), host.clone()),
            ("x-amz-content-sha256".to_string(), payload_hash.clone()),
            ("x-amz-date".to_string(), amz_date.clone()),
        ];
        for (k, v) in extra {
            headers.push((k.to_ascii_lowercase(), v.clone()));
        }
        headers.sort_by(|a, b| a.0.cmp(&b.0));
        let signed_headers = headers
            .iter()
            .map(|(k, _)| k.as_str())
            .collect::<Vec<_>>()
            .join(";");
        let canonical_headers = headers
            .iter()
            .map(|(k, v)| format!("{k}:{v}\n"))
            .collect::<String>();
        let canonical = format!(
            "{method}\n{encoded_path}\n{query}\n{canonical_headers}\n{signed_headers}\n{payload_hash}",
        );
        let scope = format!("{date_stamp}/{}/s3/aws4_request", self.region);
        let string_to_sign = format!(
            "AWS4-HMAC-SHA256\n{amz_date}\n{scope}\n{}",
            hex_sha256(canonical.as_bytes())
        );
        let signing_key = signing_key(&self.secret_key, date_stamp, &self.region);
        let signature = hex_hmac(&signing_key, string_to_sign.as_bytes());
        let auth = format!(
            "AWS4-HMAC-SHA256 Credential={}/{scope}, SignedHeaders={signed_headers}, Signature={signature}",
            self.access_key
        );
        let agent = if check.is_some() {
            &self.checked_agent
        } else {
            &self.agent
        };
        let mut req = agent.request(method, &url);
        req = req.set("Authorization", &auth);
        req = req.set("x-amz-content-sha256", &payload_hash);
        req = req.set("x-amz-date", &amz_date);
        for (k, v) in extra {
            req = req.set(k, v);
        }
        let resp = if let Some(check) = check {
            // Do not move this above payload hashing/signing or retry backoff.
            let started = BootInstant::now();
            check().map_err(|err| (false, err))?;
            if started.elapsed() >= CHECKED_TIMEOUT {
                return Err((
                    false,
                    Error::new(libc::ETIMEDOUT, "s3 dispatch check timed out"),
                ));
            }
            if method == "DELETE" {
                req.call()
            } else {
                req.set("Content-Length", &body.len().to_string())
                    .send(CheckedBody {
                        started,
                        bytes: body,
                    })
            }
        } else if body.is_empty() && method != "PUT" && method != "POST" {
            req.call()
        } else {
            req.send_bytes(body)
        };
        match resp {
            Ok(resp) if !(200..300).contains(&resp.status()) => Err((
                false,
                Error::eio(format!("unexpected s3 http {}", resp.status())),
            )),
            Ok(resp) => read_resp(resp).map_err(|e| (check.is_none(), e)),
            Err(ureq::Error::Status(code, _resp)) => {
                if code == 404 {
                    Err((false, Error::new(libc::ENOENT, "s3 object not found")))
                } else if code == 412 || code == 409 {
                    Err((false, Error::new(libc::EAGAIN, "s3 precondition failed")))
                } else {
                    let retryable = code == 429 || (500..=599).contains(&code);
                    Err((retryable, Error::eio(format!("s3 http {code}"))))
                }
            }
            // After a timeout/transport failure a mutation may still be
            // executing remotely. Do not replay it or mask that uncertainty.
            Err(err) => Err((
                check.is_none(),
                Error::eio(format!("s3 request failed: {err}")),
            )),
        }
    }
}

fn read_resp(resp: ureq::Response) -> Result<(u16, Vec<u8>, String, u64)> {
    let status = resp.status();
    let etag = resp.header("etag").unwrap_or("").to_string();
    let date = resp
        .header("date")
        .ok_or_else(|| Error::eio("s3 response missing Date header"))?;
    let server_date = parse_http_date(date)?;
    let mut body = Vec::new();
    resp.into_reader()
        .read_to_end(&mut body)
        .map_err(|e| Error::from_io("read s3 body", e))?;
    Ok((status, body, etag, server_date))
}

impl HttpS3 {
    fn put_request(
        &self,
        key: &str,
        body: &[u8],
        extra: &[(&str, String)],
        check: Option<&dyn Fn() -> Result<()>>,
    ) -> Result<S3PutResult> {
        let (_, _, etag, date) = self.request("PUT", key, "", body, extra, check)?;
        Ok(S3PutResult {
            etag,
            server_date_unix: date,
        })
    }

    fn put_if_match_request(
        &self,
        key: &str,
        body: &[u8],
        etag: &str,
        check: Option<&dyn Fn() -> Result<()>>,
    ) -> Result<S3PutResult> {
        if !self.supports_put_if_match() {
            return Err(Error::enotsup("Tencent COS does not enforce PUT If-Match"));
        }
        self.put_request(key, body, &[("If-Match", etag.to_string())], check)
    }

    fn put_if_none_match_request(
        &self,
        key: &str,
        body: &[u8],
        check: Option<&dyn Fn() -> Result<()>>,
    ) -> Result<S3PutResult> {
        // Tencent COS ignores `If-None-Match: *` on PUT and enforces create-only
        // semantics via `x-cos-forbid-overwrite: true` (returning 409 FileAlreadyExists).
        let hdr = if self.is_cos_endpoint() {
            ("x-cos-forbid-overwrite", "true".into())
        } else {
            ("If-None-Match", "*".into())
        };
        self.put_request(key, body, &[hdr], check)
    }

    fn delete_if_match_request(
        &self,
        key: &str,
        etag: &str,
        check: Option<&dyn Fn() -> Result<()>>,
    ) -> Result<S3PutResult> {
        let (_, _, got, date) = self.request(
            "DELETE",
            key,
            "",
            &[],
            &[("If-Match", etag.to_string())],
            check,
        )?;
        Ok(S3PutResult {
            etag: got,
            server_date_unix: date,
        })
    }

    fn delete_objects_request(
        &self,
        keys: &[String],
        check: Option<&dyn Fn() -> Result<()>>,
    ) -> Result<()> {
        if keys.is_empty() {
            return Ok(());
        }
        let mut xml = String::from("<Delete>");
        for key in keys {
            xml.push_str("<Object><Key>");
            xml.push_str(&xml_escape(&self.object_key(key)));
            xml.push_str("</Key></Object>");
        }
        xml.push_str("</Delete>");
        let body = xml.into_bytes();
        let md5 = content_md5_b64(&body);
        let (_, resp_body, _, _) = self.request(
            "POST",
            "",
            "delete=",
            &body,
            &[
                ("Content-MD5", md5),
                ("Content-Type", "application/xml".into()),
            ],
            check,
        )?;
        check_delete_objects_response(&String::from_utf8_lossy(&resp_body))?;
        Ok(())
    }
}

impl S3Store for HttpS3 {
    fn put(&self, key: &str, body: &[u8]) -> Result<S3PutResult> {
        self.put_request(key, body, &[], None)
    }

    fn put_checked(
        &self,
        key: &str,
        body: &[u8],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        self.put_request(key, body, &[], Some(check))
    }

    fn put_if_match(&self, key: &str, body: &[u8], etag: &str) -> Result<S3PutResult> {
        self.put_if_match_request(key, body, etag, None)
    }

    fn put_if_match_checked(
        &self,
        key: &str,
        body: &[u8],
        etag: &str,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        self.put_if_match_request(key, body, etag, Some(check))
    }

    fn supports_put_if_match(&self) -> bool {
        !self.is_cos_endpoint()
    }

    fn put_if_none_match(&self, key: &str, body: &[u8]) -> Result<S3PutResult> {
        self.put_if_none_match_request(key, body, None)
    }

    fn put_if_none_match_checked(
        &self,
        key: &str,
        body: &[u8],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        self.put_if_none_match_request(key, body, Some(check))
    }

    fn get(&self, key: &str) -> Result<S3Object> {
        let (_, body, etag, date) = self.request("GET", key, "", &[], &[], None)?;
        Ok(S3Object {
            body,
            etag,
            server_date_unix: date,
        })
    }

    fn get_range(&self, key: &str, start: u64, end: u64) -> Result<S3Object> {
        if end == 0 || end <= start {
            return Err(Error::einval("invalid s3 range"));
        }
        let range = format!("bytes={}-{}", start, end - 1);
        let (_, body, etag, date) = self.request("GET", key, "", &[], &[("Range", range)], None)?;
        Ok(S3Object {
            body,
            etag,
            server_date_unix: date,
        })
    }

    fn delete_if_match(&self, key: &str, etag: &str) -> Result<S3PutResult> {
        self.delete_if_match_request(key, etag, None)
    }

    fn delete_if_match_checked(
        &self,
        key: &str,
        etag: &str,
        check: &dyn Fn() -> Result<()>,
    ) -> Result<S3PutResult> {
        self.delete_if_match_request(key, etag, Some(check))
    }

    fn delete_objects(&self, keys: &[String]) -> Result<()> {
        self.delete_objects_request(keys, None)
    }

    fn delete_objects_checked(
        &self,
        keys: &[String],
        check: &dyn Fn() -> Result<()>,
    ) -> Result<()> {
        self.delete_objects_request(keys, Some(check))
    }

    fn list_prefix(&self, prefix: &str) -> Result<Vec<S3ListEntry>> {
        let full = self.object_key(prefix);
        let mut entries = Vec::new();
        let mut token: Option<String> = None;
        let mut seen_tokens = HashSet::new();
        loop {
            let query = match &token {
                Some(tok) => format!(
                    "continuation-token={}&list-type=2&prefix={}",
                    uri_encode(tok),
                    uri_encode(&full)
                ),
                None => format!("list-type=2&prefix={}", uri_encode(&full)),
            };
            let (status, body, _, date) = self.request("GET", "", &query, &[], &[], None)?;
            if status != 200 {
                return Err(Error::eio(format!("unexpected s3 list status {status}")));
            }
            let (mut page, next_token) = parse_list_page(&body, date, &full)?;
            if !self.prefix.is_empty() {
                let head = format!("{}/", self.prefix);
                for entry in &mut page {
                    if let Some(rest) = entry.key.strip_prefix(&head) {
                        entry.key = rest.to_string();
                    }
                }
            }
            entries.extend(page);
            match next_token {
                Some(next) if !seen_tokens.insert(next.clone()) => {
                    return Err(Error::eio("s3 list pagination repeated continuation token"));
                }
                Some(next) => token = Some(next),
                None => break,
            }
        }
        Ok(entries)
    }

    fn server_date(&self) -> Result<u64> {
        let (_, _, _, date) = self.request("GET", "", "list-type=2&max-keys=0", &[], &[], None)?;
        Ok(date)
    }

    fn supports_multipart(&self) -> bool {
        true
    }
    fn create_multipart(&self, key: &str) -> Result<String> {
        let (_, body, _, _) = self.request("POST", key, "uploads=", &[], &[], None)?;
        let text = String::from_utf8_lossy(&body);
        let id = text
            .split("<UploadId>")
            .nth(1)
            .and_then(|rest| rest.split("</UploadId>").next())
            .ok_or_else(|| Error::eio("multipart create missing UploadId"))?;
        Ok(id.to_string())
    }
    fn upload_part(&self, key: &str, upload_id: &str, part: u32, body: &[u8]) -> Result<String> {
        let query = format!("partNumber={part}&uploadId={}", uri_encode(upload_id));
        let (_, _, etag, _) = self.request("PUT", key, &query, body, &[], None)?;
        Ok(etag)
    }
    fn complete_multipart(
        &self,
        key: &str,
        upload_id: &str,
        etags: &[String],
    ) -> Result<S3PutResult> {
        let mut xml = String::from("<CompleteMultipartUpload>");
        for (idx, etag) in etags.iter().enumerate() {
            xml.push_str(&format!(
                "<Part><PartNumber>{}</PartNumber><ETag>{etag}</ETag></Part>",
                idx + 1
            ));
        }
        xml.push_str("</CompleteMultipartUpload>");
        let query = format!("uploadId={}", uri_encode(upload_id));
        let (_, _, etag, date) = self.request("POST", key, &query, xml.as_bytes(), &[], None)?;
        Ok(S3PutResult {
            etag,
            server_date_unix: date,
        })
    }
    fn abort_multipart(&self, key: &str, upload_id: &str) -> Result<()> {
        let query = format!("uploadId={}", uri_encode(upload_id));
        self.request("DELETE", key, &query, &[], &[], None)?;
        Ok(())
    }
}

// Only direct, unique scalar fields count. Preserve whitespace in keys and opaque tokens.
fn list_field(parent: roxmltree::Node<'_, '_>, name: &str) -> Result<Option<String>> {
    let mut fields = parent.children().filter(|n| n.has_tag_name(name));
    let Some(field) = fields.next() else {
        return Ok(None);
    };
    if fields.next().is_some() || field.children().any(|n| n.is_element()) {
        return Err(Error::eio(format!("invalid s3 list {name}")));
    }
    let text = field
        .children()
        .filter(|n| n.is_text())
        .filter_map(|n| n.text());
    Ok(Some(text.collect()))
}

fn required_list_field(parent: roxmltree::Node<'_, '_>, name: &str) -> Result<String> {
    list_field(parent, name)?
        .filter(|s| !s.trim().is_empty())
        .ok_or_else(|| Error::eio(format!("missing or empty s3 list {name}")))
}

fn parse_list_page(
    body: &[u8],
    server_date: u64,
    prefix: &str,
) -> Result<(Vec<S3ListEntry>, Option<String>)> {
    // Even a 200 response may contain invalid XML. Never give GC a partial root set.
    let xml = std::str::from_utf8(body).map_err(|_| Error::eio("invalid s3 list UTF-8"))?;
    let doc = roxmltree::Document::parse(xml)
        .map_err(|e| Error::eio(format!("invalid s3 list XML: {e}")))?;
    let root = doc.root_element();
    if !root.has_tag_name("ListBucketResult") {
        return Err(Error::eio("expected s3 ListBucketResult"));
    }
    if list_field(root, "Prefix")?.is_some_and(|p| p != prefix) {
        return Err(Error::eio("unexpected s3 list prefix"));
    }
    let truncated = required_list_field(root, "IsTruncated")?;
    let token = list_field(root, "NextContinuationToken")?.filter(|s| !s.trim().is_empty());
    let next_token = match truncated.trim() {
        "true" if token.is_some() => token,
        "false" if token.is_none() => None,
        _ => return Err(Error::eio("inconsistent s3 list pagination")),
    };

    // No delimiter was requested: grouped results would omit objects. Allow
    // provider metadata (e.g. Owner), but never ignore misplaced list fields.
    for node in root.descendants().skip(1) {
        let at_root = node.parent() == Some(root);
        let in_object = node.parent().is_some_and(|p| p.has_tag_name("Contents"));
        let valid = match node.tag_name().name() {
            "ListBucketResult" | "Error" | "CommonPrefixes" => false,
            "Contents" | "IsTruncated" | "NextContinuationToken" | "KeyCount" | "Prefix" => at_root,
            "Key" | "ETag" | "LastModified" => in_object,
            _ if node.is_element() && at_root => !node.children().any(|n| n.is_element()),
            _ if node.is_text() && (at_root || in_object) => {
                node.text().is_some_and(|s| s.trim().is_empty())
            }
            _ => true,
        };
        if !valid {
            return Err(Error::eio("unexpected structure in s3 list"));
        }
    }

    let mut out = Vec::new();
    for node in root.children().filter(|n| n.has_tag_name("Contents")) {
        let key = required_list_field(node, "Key")?;
        if !key.starts_with(prefix) {
            return Err(Error::eio("s3 list key outside requested prefix"));
        }
        let etag = required_list_field(node, "ETag")?;
        let last_modified_unix = parse_iso8601_utc(&required_list_field(node, "LastModified")?)
            .ok_or_else(|| Error::eio("invalid s3 list LastModified"))?;
        out.push(S3ListEntry {
            key,
            etag,
            last_modified_unix,
            server_date_unix: server_date,
        });
    }
    if let Some(count) = list_field(root, "KeyCount")? {
        let count = count.trim();
        if !count.bytes().all(|b| b.is_ascii_digit())
            || count.parse::<usize>().ok() != Some(out.len())
        {
            return Err(Error::eio("invalid s3 list KeyCount"));
        }
    }
    Ok((out, next_token))
}

fn parse_iso8601_utc(value: &str) -> Option<u64> {
    fn number(s: &str, width: usize) -> Option<u32> {
        if s.len() != width || !s.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s.parse().ok()
    }

    let value = value.trim();
    let mut s = value
        .strip_suffix('Z')
        .or_else(|| value.strip_suffix("+00:00"))?;
    if let Some((whole, fraction)) = s.split_once('.') {
        if fraction.is_empty() || !fraction.bytes().all(|b| b.is_ascii_digit()) {
            return None;
        }
        s = whole;
    }
    let (date, rest) = s.split_once('T')?;
    let mut dp = date.split('-');
    let year = number(dp.next()?, 4)? as i32;
    let month = number(dp.next()?, 2)?;
    let day = number(dp.next()?, 2)?;
    if dp.next().is_some() || !(1..=12).contains(&month) || !(1..=31).contains(&day) {
        return None;
    }
    let mut tp = rest.split(':');
    let hour = number(tp.next()?, 2)? as u64;
    let min = number(tp.next()?, 2)? as u64;
    let sec = number(tp.next()?, 2)? as u64;
    if tp.next().is_some() || hour >= 24 || min >= 60 || sec >= 60 {
        return None;
    }
    let days = days_from_civil(year, month, day);
    if days < 0 || civil_from_days(days) != (year, month, day) {
        return None;
    }
    Some((days as u64) * 86400 + hour * 3600 + min * 60 + sec)
}

fn check_delete_objects_response(xml: &str) -> Result<()> {
    if let Some(err_block) = xml.split("<Error>").nth(1) {
        let key = xml_tag(err_block, "Key").unwrap_or_default();
        let code = xml_tag(err_block, "Code").unwrap_or_default();
        return Err(Error::eio(format!(
            "s3 delete_objects failed for key '{key}' ({code})"
        )));
    }
    Ok(())
}

fn xml_tag(chunk: &str, tag: &str) -> Option<String> {
    let start = format!("<{tag}>");
    let end = format!("</{tag}>");
    let s = chunk.find(&start)? + start.len();
    let e = chunk[s..].find(&end)? + s;
    Some(chunk[s..e].to_string())
}

fn xml_escape(s: &str) -> String {
    s.replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
}

fn hex_sha256(data: &[u8]) -> String {
    hex_encode(&Sha256::digest(data))
}

fn hex_hmac(key: &[u8], data: &[u8]) -> String {
    let mut mac = HmacSha256::new_from_slice(key).expect("hmac key");
    mac.update(data);
    hex_encode(&mac.finalize().into_bytes())
}

fn hmac_raw(key: &[u8], data: &[u8]) -> Vec<u8> {
    let mut mac = HmacSha256::new_from_slice(key).expect("hmac key");
    mac.update(data);
    mac.finalize().into_bytes().to_vec()
}

fn signing_key(secret: &str, date: &str, region: &str) -> Vec<u8> {
    let k_date = hmac_raw(format!("AWS4{secret}").as_bytes(), date.as_bytes());
    let k_region = hmac_raw(&k_date, region.as_bytes());
    let k_service = hmac_raw(&k_region, b"s3");
    hmac_raw(&k_service, b"aws4_request")
}

fn hex_encode(data: &[u8]) -> String {
    data.iter().map(|b| format!("{b:02x}")).collect()
}

fn uri_encode(s: &str) -> String {
    let mut out = String::new();
    for b in s.bytes() {
        match b {
            b'A'..=b'Z' | b'a'..=b'z' | b'0'..=b'9' | b'-' | b'_' | b'.' | b'~' => {
                out.push(b as char)
            }
            _ => out.push_str(&format!("%{b:02X}")),
        }
    }
    out
}

fn uri_encode_path(path: &str) -> String {
    path.split('/')
        .map(uri_encode)
        .collect::<Vec<_>>()
        .join("/")
}

fn format_amz_date(unix: u64) -> String {
    // Signing uses UTC from the host clock; lease expiry uses S3 Date.
    let days = unix / 86400;
    let tod = unix % 86400;
    let (y, m, d) = civil_from_days(days as i64);
    format!(
        "{y:04}{m:02}{d:02}T{:02}{:02}{:02}Z",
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

pub fn parse_http_date(value: &str) -> Result<u64> {
    // IMF-fixdate: Sun, 06 Nov 1994 08:49:37 GMT
    let parts: Vec<&str> = value.split_whitespace().collect();
    if parts.len() < 6 {
        return Err(Error::eio(format!("invalid http date '{value}'")));
    }
    let day: u32 = parts[1]
        .parse()
        .map_err(|_| Error::eio("invalid http date day"))?;
    if !(1..=31).contains(&day) {
        return Err(Error::eio("http date day out of range"));
    }
    let month = match parts[2] {
        "Jan" => 1,
        "Feb" => 2,
        "Mar" => 3,
        "Apr" => 4,
        "May" => 5,
        "Jun" => 6,
        "Jul" => 7,
        "Aug" => 8,
        "Sep" => 9,
        "Oct" => 10,
        "Nov" => 11,
        "Dec" => 12,
        _ => return Err(Error::eio("invalid http date month")),
    };
    let year: i32 = parts[3]
        .parse()
        .map_err(|_| Error::eio("invalid http date year"))?;
    let mut hms = parts[4].split(':');
    let hour: u64 = hms
        .next()
        .ok_or_else(|| Error::eio("missing http date hour"))?
        .parse()
        .map_err(|_| Error::eio("invalid http date hour"))?;
    let min: u64 = hms
        .next()
        .ok_or_else(|| Error::eio("missing http date minute"))?
        .parse()
        .map_err(|_| Error::eio("invalid http date minute"))?;
    let sec: u64 = hms
        .next()
        .ok_or_else(|| Error::eio("missing http date second"))?
        .parse()
        .map_err(|_| Error::eio("invalid http date second"))?;
    if hms.next().is_some() || hour >= 24 || min >= 60 || sec >= 60 {
        return Err(Error::eio("http date time out of range"));
    }
    let days = days_from_civil(year, month, day);
    if days < 0 {
        return Err(Error::eio("http date before unix epoch"));
    }
    Ok((days as u64) * 86400 + hour * 3600 + min * 60 + sec)
}

fn days_from_civil(year: i32, month: u32, day: u32) -> i64 {
    let mut y = year as i64;
    let m = month as i64;
    y -= if m <= 2 { 1 } else { 0 };
    let era = if y >= 0 { y } else { y - 399 } / 400;
    let yoe = (y - era * 400) as u64;
    let mp = if m > 2 { m - 3 } else { m + 9 };
    let doy = (153 * mp as u64 + 2) / 5 + day as u64 - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    era * 146097 + doe as i64 - 719468
}

fn content_md5_b64(data: &[u8]) -> String {
    base64_encode(&md5(data))
}

fn md5(input: &[u8]) -> [u8; 16] {
    // Compact MD5 for S3 DeleteObjects Content-MD5.
    let mut msg = input.to_vec();
    let bit_len = (input.len() as u64) * 8;
    msg.push(0x80);
    while msg.len() % 64 != 56 {
        msg.push(0);
    }
    msg.extend_from_slice(&bit_len.to_le_bytes());
    let mut a0: u32 = 0x67452301;
    let mut b0: u32 = 0xefcdab89;
    let mut c0: u32 = 0x98badcfe;
    let mut d0: u32 = 0x10325476;
    let s: [u32; 64] = [
        7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 7, 12, 17, 22, 5, 9, 14, 20, 5, 9, 14, 20, 5,
        9, 14, 20, 5, 9, 14, 20, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 4, 11, 16, 23, 6, 10,
        15, 21, 6, 10, 15, 21, 6, 10, 15, 21, 6, 10, 15, 21,
    ];
    let k: [u32; 64] = [
        0xd76aa478, 0xe8c7b756, 0x242070db, 0xc1bdceee, 0xf57c0faf, 0x4787c62a, 0xa8304613,
        0xfd469501, 0x698098d8, 0x8b44f7af, 0xffff5bb1, 0x895cd7be, 0x6b901122, 0xfd987193,
        0xa679438e, 0x49b40821, 0xf61e2562, 0xc040b340, 0x265e5a51, 0xe9b6c7aa, 0xd62f105d,
        0x02441453, 0xd8a1e681, 0xe7d3fbc8, 0x21e1cde6, 0xc33707d6, 0xf4d50d87, 0x455a14ed,
        0xa9e3e905, 0xfcefa3f8, 0x676f02d9, 0x8d2a4c8a, 0xfffa3942, 0x8771f681, 0x6d9d6122,
        0xfde5380c, 0xa4beea44, 0x4bdecfa9, 0xf6bb4b60, 0xbebfbc70, 0x289b7ec6, 0xeaa127fa,
        0xd4ef3085, 0x04881d05, 0xd9d4d039, 0xe6db99e5, 0x1fa27cf8, 0xc4ac5665, 0xf4292244,
        0x432aff97, 0xab9423a7, 0xfc93a039, 0x655b59c3, 0x8f0ccc92, 0xffeff47d, 0x85845dd1,
        0x6fa87e4f, 0xfe2ce6e0, 0xa3014314, 0x4e0811a1, 0xf7537e82, 0xbd3af235, 0x2ad7d2bb,
        0xeb86d391,
    ];
    for chunk in msg.chunks(64) {
        let mut m = [0u32; 16];
        for i in 0..16 {
            m[i] = u32::from_le_bytes(chunk[i * 4..i * 4 + 4].try_into().unwrap());
        }
        let (mut a, mut b, mut c, mut d) = (a0, b0, c0, d0);
        for i in 0..64 {
            let (f, g) = if i < 16 {
                ((b & c) | ((!b) & d), i)
            } else if i < 32 {
                ((d & b) | ((!d) & c), (5 * i + 1) % 16)
            } else if i < 48 {
                (b ^ c ^ d, (3 * i + 5) % 16)
            } else {
                (c ^ (b | !d), (7 * i) % 16)
            };
            let tmp = d;
            d = c;
            c = b;
            b = b.wrapping_add(
                a.wrapping_add(f)
                    .wrapping_add(k[i])
                    .wrapping_add(m[g])
                    .rotate_left(s[i]),
            );
            a = tmp;
        }
        a0 = a0.wrapping_add(a);
        b0 = b0.wrapping_add(b);
        c0 = c0.wrapping_add(c);
        d0 = d0.wrapping_add(d);
    }
    let mut out = [0u8; 16];
    out[0..4].copy_from_slice(&a0.to_le_bytes());
    out[4..8].copy_from_slice(&b0.to_le_bytes());
    out[8..12].copy_from_slice(&c0.to_le_bytes());
    out[12..16].copy_from_slice(&d0.to_le_bytes());
    out
}

fn base64_encode(data: &[u8]) -> String {
    const T: &[u8] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::new();
    let mut i = 0;
    while i < data.len() {
        let b0 = data[i];
        let b1 = if i + 1 < data.len() { data[i + 1] } else { 0 };
        let b2 = if i + 2 < data.len() { data[i + 2] } else { 0 };
        out.push(T[(b0 >> 2) as usize] as char);
        out.push(T[(((b0 & 3) << 4) | (b1 >> 4)) as usize] as char);
        if i + 1 < data.len() {
            out.push(T[(((b1 & 15) << 2) | (b2 >> 6)) as usize] as char);
        } else {
            out.push('=');
        }
        if i + 2 < data.len() {
            out.push(T[(b2 & 63) as usize] as char);
        } else {
            out.push('=');
        }
        i += 3;
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn memory_s3_put_range_conditions_and_delete() {
        let s3 = InMemoryS3::new(1_700_000_000);
        let put = s3.put("a", b"hello world").unwrap();
        assert_eq!(put.server_date_unix, 1_700_000_000);
        let got = s3.get_range("a", 6, 11).unwrap();
        assert_eq!(got.body, b"world");
        assert!(s3.put_if_none_match("a", b"x").is_err());
        let updated = s3.put_if_match("a", b"zzzz", &put.etag).unwrap();
        assert_ne!(updated.etag, put.etag);
        assert!(s3.put_if_match("a", b"nope", &put.etag).is_err());
        s3.delete_if_match("a", &updated.etag).unwrap();
        assert!(s3.get("a").is_err());
        s3.put("p/1", b"1").unwrap();
        s3.put("p/2", b"2").unwrap();
        assert_eq!(s3.list_prefix("p/").unwrap().len(), 2);
        s3.delete_objects(&["p/1".into(), "p/2".into()]).unwrap();
        assert!(s3.list_prefix("p/").unwrap().is_empty());
    }

    #[test]
    fn http_date_parses_imf_fixdate() {
        assert_eq!(
            parse_http_date("Sun, 06 Nov 1994 08:49:37 GMT").unwrap(),
            784111777
        );
    }

    #[test]
    fn md5_matches_known_vector() {
        assert_eq!(hex_encode(&md5(b"abc")), "900150983cd24fb0d6963f7d28e17f72");
    }

    #[test]
    fn parse_list_page_parses_last_modified_unescapes_xml_and_paginates() {
        let xml = r#"<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">
  <Prefix>pfx/</Prefix>
  <KeyCount>1</KeyCount>
  <IsTruncated>true</IsTruncated>
  <NextContinuationToken>tok&amp;2</NextContinuationToken>
  <Contents>
    <Key>pfx/refs/snapshots/a&amp;b&#x20;<![CDATA[c<d]]></Key>
    <LastModified>2025-01-02T03:04:05.123Z</LastModified>
    <ETag>&quot;abc-123&quot;</ETag>
    <Owner><ID>123</ID></Owner>
  </Contents>
</ListBucketResult>"#;
        let (entries, next) = parse_list_page(xml.as_bytes(), 1_900_000_000, "pfx/").unwrap();
        assert_eq!(entries.len(), 1);
        assert_eq!(entries[0].key, "pfx/refs/snapshots/a&b c<d");
        assert_eq!(entries[0].etag, "\"abc-123\"");
        assert_eq!(entries[0].last_modified_unix, 1_735_787_045);
        assert_eq!(entries[0].server_date_unix, 1_900_000_000);
        assert_eq!(next.as_deref(), Some("tok&2"));

        let empty = br#"<s:ListBucketResult xmlns:s="urn:s3"><s:IsTruncated>false</s:IsTruncated>
            <s:NextContinuationToken/></s:ListBucketResult>"#;
        let (entries, next) = parse_list_page(empty, 0, "").unwrap();
        assert!(entries.is_empty() && next.is_none());
    }

    #[test]
    fn parse_list_page_rejects_invalid_or_incomplete_results() {
        for xml in [
            b"".as_slice(),
            b"<Error><Code>InternalError</Code></Error>",
            b"<html><IsTruncated>false</IsTruncated></html>",
            b"<ListBucketResult><IsTruncated>false</IsTruncated><Contents>",
            b"<ListBucketResult><IsTruncated>false</IsTruncated>",
            b"<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult><Error/>",
            b"<ListBucketResult><IsTruncated>false</IsTruncated><Name>\xff</Name></ListBucketResult>",
        ] {
            assert_eq!(parse_list_page(xml, 0, "").unwrap_err().errno, libc::EIO);
        }
        for body in [
            "",
            "<IsTruncated>no</IsTruncated>",
            "<IsTruncated>true</IsTruncated>",
            "<IsTruncated>true</IsTruncated><NextContinuationToken> </NextContinuationToken>",
            "<IsTruncated>true</IsTruncated><NextContinuationToken>x</NextContinuationToken>\
             <NextContinuationToken>y</NextContinuationToken>",
            "<IsTruncated>false</IsTruncated><NextContinuationToken>x</NextContinuationToken>",
            "<IsTruncated>false</IsTruncated><IsTruncated>false</IsTruncated>",
            "<IsTruncated>false</IsTruncated><KeyCount>1</KeyCount>",
            "<IsTruncated>false</IsTruncated><Prefix>other/</Prefix>",
            "<IsTruncated>false</IsTruncated><Wrapper><Contents/></Wrapper>",
            "<IsTruncated>false</IsTruncated><html><body>Unavailable</body></html>",
            "<IsTruncated>false</IsTruncated><Error/>",
            "<IsTruncated>false</IsTruncated><CommonPrefixes><Prefix>x</Prefix></CommonPrefixes>",
            "<IsTruncated>false</IsTruncated>garbage",
        ] {
            let xml = format!("<ListBucketResult>{body}</ListBucketResult>");
            assert!(parse_list_page(xml.as_bytes(), 0, "").is_err(), "{xml}");
        }
    }

    #[test]
    fn parse_list_page_rejects_a_single_bad_entry_or_timestamp() {
        let good = "<Contents><Key>p/a</Key><ETag>e</ETag>\
                    <LastModified>2024-02-29T01:02:03+00:00</LastModified></Contents>";
        let page = |entry: &str| {
            let xml = format!(
                "<ListBucketResult><IsTruncated>false</IsTruncated>{good}{entry}</ListBucketResult>"
            );
            parse_list_page(xml.as_bytes(), 1_900_000_000, "p/")
        };
        assert_eq!(page("").unwrap().0.len(), 1);
        for (from, to) in [
            ("<Key>p/a</Key>", ""),
            ("p/a", "other/a"),
            ("p/a", "p/&unknown;"),
            ("p/a", "p/<nested/>"),
            ("<ETag>e</ETag>", ""),
            ("<ETag>e</ETag>", "<ETag> </ETag>"),
            ("<ETag>e</ETag>", "<ETag>e</ETag><ETag>f</ETag>"),
            ("LastModified", "Missing"),
            ("2024-02-29", "2025-02-29"),
            ("2024-02-29", "2024-04-31"),
            ("01:02:03", "24:00:00"),
            ("01:02:03", "01:02:03.1x"),
            ("01:02:03", "1:02:03"),
            ("+00:00", ""),
        ] {
            let bad = good.replace(from, to);
            assert!(page(&bad).is_err(), "{bad}");
        }
    }

    fn http_list_pages(pages: &'static [(&str, &str)]) -> Result<Vec<S3ListEntry>> {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            for &(query, body) in pages {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                reader.read_line(&mut request_line).unwrap();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                }
                assert!(request_line.contains(query), "{request_line}");
                let resp = format!(
                    "HTTP/1.1 200 OK\r\nDate: Tue, 22 Dec 2026 12:00:00 GMT\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                stream.write_all(resp.as_bytes()).unwrap();
            }
        });

        let entries = test_http_client(&format!("http://{addr}")).list_prefix("segments/");
        server.join().unwrap();
        entries
    }

    const FIRST_PAGE: &str = "<ListBucketResult><IsTruncated>true</IsTruncated>\
        <NextContinuationToken>a&amp;b</NextContinuationToken><Contents><Key>pfx/segments/s1</Key>\
        <LastModified>2025-01-01T00:00:00Z</LastModified><ETag>&quot;e1&quot;</ETag>\
        </Contents></ListBucketResult>";

    #[test]
    fn http_s3_list_prefix_follows_continuation_tokens() {
        let entries = http_list_pages(&[
            ("?list-type=2", FIRST_PAGE),
            (
                "?continuation-token=a%26b&",
                "<ListBucketResult><IsTruncated>false</IsTruncated><Contents>\
                 <Key>pfx/segments/s2</Key><LastModified>2025-01-02T00:00:00Z</LastModified>\
                 <ETag>&quot;e2&quot;</ETag></Contents></ListBucketResult>",
            ),
        ])
        .unwrap();
        assert_eq!(entries.len(), 2);
        assert_eq!(entries[0].key, "segments/s1");
        assert_eq!(entries[0].etag, "\"e1\"");
        assert_eq!(entries[0].last_modified_unix, 1_735_689_600);
        assert_eq!(entries[1].key, "segments/s2");
        assert_eq!(entries[1].etag, "\"e2\"");
        assert_eq!(entries[1].last_modified_unix, 1_735_776_000);
    }

    #[test]
    fn http_s3_list_prefix_discards_partial_results_and_rejects_token_cycles() {
        let err = http_list_pages(&[
            ("?list-type=2", FIRST_PAGE),
            (
                "?continuation-token=a%26b&",
                "<ListBucketResult><IsTruncated>false</IsTruncated>",
            ),
        ])
        .unwrap_err();
        assert_eq!(err.errno, libc::EIO);

        let err = http_list_pages(&[
            ("?list-type=2", FIRST_PAGE),
            (
                "?continuation-token=a%26b&",
                "<ListBucketResult><IsTruncated>true</IsTruncated>\
                 <NextContinuationToken>c</NextContinuationToken></ListBucketResult>",
            ),
            ("?continuation-token=c&", FIRST_PAGE),
        ])
        .unwrap_err();
        assert!(err.message.contains("repeated continuation token"));
    }

    #[test]
    fn check_delete_objects_response_detects_partial_xml_error() {
        assert!(check_delete_objects_response(
            "<DeleteResult><Deleted><Key>a</Key></Deleted></DeleteResult>"
        )
        .is_ok());
        assert!(check_delete_objects_response(
            "<DeleteResult><Error><Key>a</Key><Code>AccessDenied</Code></Error></DeleteResult>"
        )
        .is_err());
    }

    #[test]
    fn parse_http_date_rejects_out_of_range_time_fields() {
        assert!(parse_http_date("Sun, 06 Nov 1994 25:00:00 GMT").is_err());
        assert!(parse_http_date("Sun, 06 Nov 1994 12:60:00 GMT").is_err());
        assert!(parse_http_date("Sun, 06 Nov 1994 12:00:xx GMT").is_err());
        assert!(parse_http_date("Sun, 00 Nov 1994 12:00:00 GMT").is_err());
    }

    #[test]
    fn http_s3_encodes_path_and_retries_transient_503_but_not_412() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            // Request 1 -> 503 (should retry), Request 2 -> 200 OK (verify encoded path),
            // Request 3 -> 412 (must NOT retry).
            let responses = [
                ("503 Service Unavailable", ""),
                ("200 OK", "ok-body"),
                ("412 Precondition Failed", ""),
            ];
            for (idx, (status, body)) in responses.iter().enumerate() {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(stream.try_clone().unwrap());
                let mut request_line = String::new();
                reader.read_line(&mut request_line).unwrap();
                loop {
                    let mut line = String::new();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                }
                if idx < 2 {
                    assert!(
                        request_line.contains("/bucket/pfx/a%20b%23c"),
                        "expected percent-encoded path, got: {request_line}"
                    );
                }
                let resp = format!(
                    "HTTP/1.1 {status}\r\nDate: Tue, 22 Dec 2026 12:00:00 GMT\r\nETag: \"e1\"\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                    body.len(),
                    body
                );
                stream.write_all(resp.as_bytes()).unwrap();
            }
        });

        let cfg = S3PoolConfig {
            pool_device: None,
            pool_file: None,
            pool_size: None,
            s3_endpoint: format!("http://{addr}"),
            s3_region: "us-east-1".into(),
            s3_bucket: "bucket".into(),
            s3_prefix: "pfx".into(),
            s3_addressing: S3Addressing::Path,
            s3_access_key: "ak".into(),
            s3_secret_key: "sk".into(),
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
        let client = HttpS3::from_config(&cfg).unwrap();
        let obj = client.get("a b#c").unwrap();
        assert_eq!(obj.body, b"ok-body");
        let err = client.put_if_match("k", b"v", "\"old\"").unwrap_err();
        assert_eq!(err.errno, libc::EAGAIN);
        server.join().unwrap();
    }

    #[test]
    fn checked_writes_revalidate_after_http_503() {
        use std::cell::Cell;
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        for method in ["POST", "PUT"] {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let client = test_http_client(&format!("http://{}", listener.local_addr().unwrap()));
            let server = std::thread::spawn(move || {
                let (mut stream, _) = listener.accept().unwrap();
                let mut reader = BufReader::new(&stream);
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                assert!(line.starts_with(method));
                let mut length = 0;
                loop {
                    line.clear();
                    reader.read_line(&mut line).unwrap();
                    if line == "\r\n" || line.is_empty() {
                        break;
                    }
                    if let Some(n) = line.to_lowercase().strip_prefix("content-length:") {
                        length = n.trim().parse().unwrap();
                    }
                }
                assert!(length > 0);
                reader.read_exact(&mut vec![0; length]).unwrap();
                stream.write_all(b"HTTP/1.1 503 Unavailable\r\nContent-Length: 0\r\nConnection: close\r\n\r\n").unwrap();
            });
            let checks = Cell::new(0);
            let check = || {
                checks.set(checks.get() + 1);
                if checks.get() == 1 {
                    Ok(())
                } else {
                    Err(Error::new(libc::ESTALE, "lost ownership"))
                }
            };
            let err = if method == "POST" {
                client
                    .delete_objects_checked(&["segments/a".into()], &check)
                    .unwrap_err()
            } else {
                client
                    .put_checked("refs/snapshots/a", b"{}", &check)
                    .unwrap_err()
            };
            server.join().unwrap();
            assert_eq!(err.errno, libc::ESTALE);
            assert_eq!(checks.get(), 2);
        }
    }

    #[test]
    fn http_s3_409_conflict_maps_to_eagain() {
        use std::io::{BufRead, BufReader, Write};
        use std::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let server = std::thread::spawn(move || {
            let (mut stream, _) = listener.accept().unwrap();
            let mut reader = BufReader::new(stream.try_clone().unwrap());
            let mut seen_inm = false;
            loop {
                let mut line = String::new();
                reader.read_line(&mut line).unwrap();
                if line.to_ascii_lowercase().starts_with("if-none-match:") {
                    seen_inm = true;
                }
                if line == "\r\n" || line.is_empty() {
                    break;
                }
            }
            assert!(seen_inm, "generic S3 endpoint must send If-None-Match");
            let resp = "HTTP/1.1 409 Conflict\r\nDate: Tue, 22 Dec 2026 12:00:00 GMT\r\nContent-Length: 0\r\nConnection: close\r\n\r\n";
            stream.write_all(resp.as_bytes()).unwrap();
        });

        let generic = test_http_client(&format!("http://{addr}"));
        assert!(generic.supports_put_if_match());
        let err = generic.put_if_none_match("lock", b"v").unwrap_err();
        assert_eq!(err.errno, libc::EAGAIN);
        server.join().unwrap();
    }

    #[test]
    fn cos_rejects_put_if_match_and_qos_wrapped_gc_compaction_before_io() {
        use crate::backend::s3pool::gc::run_gc;
        use crate::backend::s3pool::qos::{QosConfig, QosS3, QosScheduler};

        let mut cos = test_http_client("https://cos.ap-nanjing.myqcloud.com");
        // Keep the COS host for capability detection, but never contact it on regression.
        cos.endpoint = "http://127.0.0.1:0".into();
        assert!(!cos.supports_put_if_match());
        let err = cos.put_if_match("k", b"v", "\"old\"").unwrap_err();
        assert_eq!(err.errno, libc::ENOTSUP);

        let wrapped = QosS3::new(Arc::new(cos), QosScheduler::new(QosConfig::default()));
        assert!(!wrapped.supports_put_if_match());
        let err = run_gc(wrapped.as_ref(), true).unwrap_err();
        assert_eq!(err.errno, libc::ENOTSUP);
    }

    fn test_http_client(endpoint: &str) -> HttpS3 {
        let cfg = S3PoolConfig {
            pool_device: None,
            pool_file: None,
            pool_size: None,
            s3_endpoint: endpoint.into(),
            s3_region: "us-east-1".into(),
            s3_bucket: "bucket".into(),
            s3_prefix: "pfx".into(),
            s3_addressing: S3Addressing::Path,
            s3_access_key: "ak".into(),
            s3_secret_key: "sk".into(),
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
        HttpS3::from_config(&cfg).unwrap()
    }
}
