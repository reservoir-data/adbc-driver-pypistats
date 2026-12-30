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

//! A read-only ADBC driver that exposes the pypistats.org API as Arrow
//! record streams.

mod client;
mod connection;
mod database;
mod pypistats;
mod query;
mod reader;
mod statement;
mod tables;
mod util;

pub use database::{
    Driver, OPTION_BASE_URL, OPTION_MAX_CONCURRENCY, OPTION_MAX_RETRIES, OPTION_PACKAGES,
    OPTION_REQUEST_TIMEOUT,
};

adbc_ffi::export_driver!(AdbcDriverPypistatsInit, Driver);

#[derive(Clone, Copy, Debug)]
pub struct ErrorHelper;

impl driverbase::error::ErrorHelper for ErrorHelper {
    // Prefixes every error message as "[pypistats] ...".
    const NAME: &'static str = "pypistats";
}

pub(crate) type Error = driverbase::error::Error<ErrorHelper>;
pub(crate) type Result<T> = adbc_core::error::Result<T>;
