// Copyright (c) 2026 Edgar Ramírez-Mondragón
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//         http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use std::io::Read;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use serde::Deserialize;
use ureq::tls::{RootCerts, TlsConfig};

pub const DEFAULT_BASE_URL: &str = "https://pypistats.org/api";
const USER_AGENT: &str = concat!("adbc-driver-pypistats/", env!("CARGO_PKG_VERSION"));
const MAX_ERROR_BODY_BYTES: u64 = 512;
const BACKOFF: Duration = Duration::from_secs(1);

#[derive(Deserialize)]
pub struct ApiRow {
    pub category: Option<String>,
    pub date: String,
    pub downloads: u32,
}

#[derive(Deserialize)]
pub struct ApiResponse {
    pub data: Vec<ApiRow>,
}

#[derive(Debug)]
pub enum FetchError {
    NotFound(String),
    Cancelled,
    Timeout(String),
    Io(String),
}

pub struct Client {
    agent: ureq::Agent,
    base_url: String,
    max_retries: u32,
}

impl Client {
    pub fn new(base_url: &str, timeout: Duration, max_retries: u32) -> Self {
        let agent = ureq::Agent::config_builder()
            .timeout_global(Some(timeout))
            .http_status_as_error(false)
            .user_agent(USER_AGENT)
            .tls_config(
                TlsConfig::builder()
                    .root_certs(RootCerts::PlatformVerifier)
                    .build(),
            )
            .build()
            .into();
        Self {
            agent,
            base_url: base_url.trim_end_matches('/').to_owned(),
            max_retries,
        }
    }

    /// GETs /packages/<pkg>/<endpoint>, retrying on transport errors, 429 and 5xx.
    pub fn fetch(
        &self,
        pkg: &str,
        endpoint: &str,
        cancel: &AtomicBool,
    ) -> Result<ApiResponse, FetchError> {
        let url = format!("{}/packages/{}/{endpoint}", self.base_url, path_escape(pkg));
        let mut attempt = 0;
        loop {
            let delay = match self.attempt(&url) {
                Attempt::Done(res) => return res,
                Attempt::Retry(err, _) if attempt >= self.max_retries => return Err(err),
                Attempt::Retry(_, retry_after) => {
                    retry_after.unwrap_or(BACKOFF * 2u32.pow(attempt))
                }
            };
            sleep_unless_cancelled(delay, cancel)?;
            attempt += 1;
        }
    }

    fn attempt(&self, url: &str) -> Attempt {
        let mut res = match self
            .agent
            .get(url)
            .header("Accept", "application/json")
            .call()
        {
            Ok(res) => res,
            Err(ureq::Error::Timeout(_)) => {
                return Attempt::Retry(FetchError::Timeout(format!("GET {url} timed out")), None);
            }
            Err(e) => return Attempt::Retry(FetchError::Io(format!("GET {url}: {e}")), None),
        };
        let status = res.status();
        if status == 200 {
            return Attempt::Done(
                res.body_mut()
                    .read_json()
                    .map_err(|e| FetchError::Io(format!("decoding response from {url}: {e}"))),
            );
        }
        let retry_after = res
            .headers()
            .get("Retry-After")
            .and_then(|v| v.to_str().ok()?.trim().parse().ok())
            .map(Duration::from_secs);
        let mut snippet = String::new();
        let _ = res
            .body_mut()
            .as_reader()
            .take(MAX_ERROR_BODY_BYTES)
            .read_to_string(&mut snippet);
        let msg = format!("GET {url} returned {status}: {}", snippet.trim());
        match status.as_u16() {
            404 => Attempt::Done(Err(FetchError::NotFound(format!("GET {url} returned 404")))),
            429 | 500.. => Attempt::Retry(FetchError::Io(msg), retry_after),
            _ => Attempt::Done(Err(FetchError::Io(msg))),
        }
    }
}

enum Attempt {
    Done(Result<ApiResponse, FetchError>),
    Retry(FetchError, Option<Duration>),
}

fn sleep_unless_cancelled(delay: Duration, cancel: &AtomicBool) -> Result<(), FetchError> {
    let deadline = Instant::now() + delay;
    loop {
        if cancel.load(Ordering::Relaxed) {
            return Err(FetchError::Cancelled);
        }
        let left = deadline.saturating_duration_since(Instant::now());
        if left.is_zero() {
            return Ok(());
        }
        std::thread::sleep(left.min(Duration::from_millis(50)));
    }
}

/// Percent-encodes everything outside RFC 3986's unreserved set.
fn path_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for b in s.bytes() {
        if b.is_ascii_alphanumeric() || b"-._~".contains(&b) {
            out.push(b as char);
        } else {
            out.push_str(&format!("%{b:02X}"));
        }
    }
    out
}
