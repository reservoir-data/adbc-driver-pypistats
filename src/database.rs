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

use std::time::Duration;

use adbc_core::Optionable;
use adbc_core::options::{OptionConnection, OptionDatabase, OptionValue};
use driverbase::error::ErrorHelper as _;

use crate::client::DEFAULT_BASE_URL;
use crate::connection::Connection;
use crate::{ErrorHelper, Result};

/// Comma-separated list of PyPI package names. Settable on the database
/// (default for all statements) and on statements.
pub const OPTION_PACKAGES: &str = "pypistats.query.packages";
/// Overrides the API root (default https://pypistats.org/api).
pub const OPTION_BASE_URL: &str = "pypistats.base_url";
/// Bounds concurrent HTTP requests per query. Unset (the default) picks a
/// value automatically from the available CPUs.
pub const OPTION_MAX_CONCURRENCY: &str = "pypistats.max_concurrency";
/// Number of retries on HTTP 429/5xx (default 3).
pub const OPTION_MAX_RETRIES: &str = "pypistats.max_retries";
/// Per-request timeout in seconds (default 30).
pub const OPTION_REQUEST_TIMEOUT: &str = "pypistats.request_timeout";

/// Database-level settings; connections and statements copy them.
#[derive(Clone)]
pub struct Config {
    pub packages: Vec<String>,
    pub base_url: String,
    /// 0 means detect automatically.
    pub max_concurrency: usize,
    pub max_retries: u32,
    pub timeout: Duration,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            packages: Vec::new(),
            base_url: DEFAULT_BASE_URL.to_owned(),
            max_concurrency: 0,
            max_retries: 3,
            timeout: Duration::from_secs(30),
        }
    }
}

impl Config {
    /// Requests are I/O-bound and pypistats.org rate-limits aggressively, so
    /// the automatic concurrency is clamped to a small range.
    pub fn effective_max_concurrency(&self) -> usize {
        if self.max_concurrency > 0 {
            return self.max_concurrency;
        }
        std::thread::available_parallelism()
            .map_or(2, |n| n.get())
            .clamp(2, 8)
    }
}

pub fn parse_packages(v: &str) -> Vec<String> {
    v.split(',')
        .map(str::trim)
        .filter(|p| !p.is_empty())
        .map(str::to_owned)
        .collect()
}

fn invalid(key: &str, msg: impl std::fmt::Display) -> adbc_core::error::Error {
    ErrorHelper::invalid_argument()
        .message(format!("could not set {key}: {msg}"))
        .to_adbc()
}

#[derive(Default)]
pub struct Driver;

impl adbc_core::Driver for Driver {
    type DatabaseType = Database;

    fn new_database(&mut self) -> Result<Database> {
        Ok(Database {
            cfg: Config::default(),
        })
    }

    fn new_database_with_opts(
        &mut self,
        opts: impl IntoIterator<Item = (OptionDatabase, OptionValue)>,
    ) -> Result<Database> {
        let mut db = self.new_database()?;
        for (k, v) in opts {
            db.set_option(k, v)?;
        }
        Ok(db)
    }
}

pub struct Database {
    cfg: Config,
}

impl adbc_core::Database for Database {
    type ConnectionType = Connection;

    fn new_connection(&self) -> Result<Connection> {
        Ok(Connection::new(self.cfg.clone()))
    }

    fn new_connection_with_opts(
        &self,
        opts: impl IntoIterator<Item = (OptionConnection, OptionValue)>,
    ) -> Result<Connection> {
        let mut conn = self.new_connection()?;
        for (k, v) in opts {
            conn.set_option(k, v)?;
        }
        Ok(conn)
    }
}

impl Optionable for Database {
    type Option = OptionDatabase;

    fn set_option(&mut self, key: OptionDatabase, value: OptionValue) -> Result<()> {
        use OptionValue::{Double, Int, String as Str};
        let k = key.as_ref();
        match (k, value) {
            (OPTION_PACKAGES, Str(v)) => self.cfg.packages = parse_packages(&v),
            (OPTION_BASE_URL, Str(v)) if v.is_empty() => {
                return Err(invalid(k, "must not be empty"));
            }
            (OPTION_BASE_URL, Str(v)) => self.cfg.base_url = v,
            // An empty string resets to automatic.
            (OPTION_MAX_CONCURRENCY, Str(v)) if v.is_empty() => self.cfg.max_concurrency = 0,
            (OPTION_MAX_CONCURRENCY | OPTION_MAX_RETRIES, Str(v)) => {
                let n = v
                    .parse::<i64>()
                    .map_err(|_| invalid(k, format!("must be an integer, got {v:?}")))?;
                return self.set_option(key, Int(n));
            }
            (OPTION_MAX_CONCURRENCY, Int(n)) if (1..=1024).contains(&n) => {
                self.cfg.max_concurrency = n as usize
            }
            (OPTION_MAX_CONCURRENCY, Int(n)) => {
                return Err(invalid(k, format!("must be between 1 and 1024, got {n}")));
            }
            (OPTION_MAX_RETRIES, Int(n)) if (0..=1024).contains(&n) => {
                self.cfg.max_retries = n as u32
            }
            (OPTION_MAX_RETRIES, Int(n)) => {
                return Err(invalid(k, format!("must be between 0 and 1024, got {n}")));
            }
            (OPTION_REQUEST_TIMEOUT, Str(v)) => {
                let f = v
                    .parse::<f64>()
                    .map_err(|_| invalid(k, format!("must be a number of seconds, got {v:?}")))?;
                return self.set_option(key, Double(f));
            }
            (OPTION_REQUEST_TIMEOUT, Int(n)) => return self.set_option(key, Double(n as f64)),
            (OPTION_REQUEST_TIMEOUT, Double(f)) => {
                self.cfg.timeout = Duration::try_from_secs_f64(f)
                    .ok()
                    .filter(|d| !d.is_zero())
                    .ok_or_else(|| invalid(k, format!("must be > 0, got {f}")))?;
            }
            // Nothing to connect to; accept an empty or pypistats:// URI so
            // the driver works with tools that always pass one.
            ("uri", Str(v)) if v.is_empty() || v.starts_with("pypistats://") => {}
            ("uri", _) => return Err(invalid("uri", "expected empty or pypistats://")),
            _ => return Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
        Ok(())
    }

    fn get_option_string(&self, key: OptionDatabase) -> Result<String> {
        Ok(match key.as_ref() {
            OPTION_PACKAGES => self.cfg.packages.join(","),
            OPTION_BASE_URL => self.cfg.base_url.clone(),
            OPTION_MAX_CONCURRENCY if self.cfg.max_concurrency == 0 => String::new(),
            OPTION_MAX_CONCURRENCY => self.cfg.max_concurrency.to_string(),
            OPTION_MAX_RETRIES => self.cfg.max_retries.to_string(),
            OPTION_REQUEST_TIMEOUT => self.cfg.timeout.as_secs_f64().to_string(),
            _ => return Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
        })
    }

    fn get_option_bytes(&self, key: OptionDatabase) -> Result<Vec<u8>> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_int(&self, key: OptionDatabase) -> Result<i64> {
        Ok(match key.as_ref() {
            OPTION_MAX_CONCURRENCY => self.cfg.effective_max_concurrency() as i64,
            OPTION_MAX_RETRIES => self.cfg.max_retries as i64,
            _ => return Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
        })
    }

    fn get_option_double(&self, key: OptionDatabase) -> Result<f64> {
        match key.as_ref() {
            OPTION_REQUEST_TIMEOUT => Ok(self.cfg.timeout.as_secs_f64()),
            _ => Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
        }
    }
}
