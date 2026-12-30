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

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::mpsc::{Receiver, SyncSender, sync_channel};

use arrow_array::builder::{Date32Builder, StringDictionaryBuilder, UInt32Builder};
use arrow_array::types::Int8Type;
use arrow_array::{ArrayRef, RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use driverbase::error::ErrorHelper as _;

use crate::client::{Client, FetchError, path_escape};
use crate::pypistats::{ApiResponse, ApiRow};
use crate::tables::{CATEGORY_SCHEMA, Table};
use crate::{Error, ErrorHelper};

type BatchResult = Result<RecordBatch, ArrowError>;

/// Streams one record batch per package. Packages are fetched concurrently
/// (bounded by max_concurrency) but batches are emitted in the order the
/// packages were configured.
pub struct DownloadsReader {
    schema: SchemaRef,
    results: Vec<Receiver<BatchResult>>,
    next: usize,
    done: bool,
    cancel: Arc<AtomicBool>,
}

impl DownloadsReader {
    pub fn new(
        client: Arc<Client>,
        table: &'static Table,
        packages: Vec<String>,
        cols: Option<Vec<usize>>,
        max_concurrency: usize,
    ) -> Self {
        let schema = match &cols {
            Some(cols) => Arc::new(CATEGORY_SCHEMA.project(cols).expect("validated columns")),
            None => CATEGORY_SCHEMA.clone(),
        };
        let (senders, results): (Vec<SyncSender<BatchResult>>, Vec<_>) =
            packages.iter().map(|_| sync_channel(1)).unzip();
        let cancel = Arc::new(AtomicBool::new(false));

        // Workers claim packages in order, so earlier packages arrive first.
        let job = Arc::new(AtomicUsize::new(0));
        let senders = Arc::new(senders);
        let packages = Arc::new(packages);
        let cols = Arc::new(cols);
        for _ in 0..max_concurrency.clamp(1, packages.len().max(1)) {
            let (job, senders, packages, cols, cancel, client) = (
                job.clone(),
                senders.clone(),
                packages.clone(),
                cols.clone(),
                cancel.clone(),
                client.clone(),
            );
            std::thread::spawn(move || {
                loop {
                    let i = job.fetch_add(1, Ordering::Relaxed);
                    let Some(pkg) = packages.get(i) else { break };
                    let res = if cancel.load(Ordering::Relaxed) {
                        Err(fetch_error(FetchError::Cancelled, pkg, table))
                    } else {
                        fetch_batch(&client, pkg, table, cols.as_deref(), &cancel)
                    };
                    // The receiver is gone if the reader was dropped; that's fine.
                    let _ = senders[i].send(res.map_err(|e| ErrorHelper::to_arrow(e.to_adbc())));
                }
            });
        }
        Self {
            schema,
            results,
            next: 0,
            done: false,
            cancel,
        }
    }
}

fn fetch_batch(
    client: &Client,
    pkg: &str,
    table: &Table,
    cols: Option<&[usize]>,
    cancel: &AtomicBool,
) -> Result<RecordBatch, Error> {
    let path = format!("/packages/{}/{}", path_escape(pkg), table.endpoint);
    let resp: ApiResponse = client
        .fetch(&path, cancel)
        .map_err(|e| fetch_error(e, pkg, table))?;
    let batch = build_batch(pkg, &resp.data).map_err(|e| {
        ErrorHelper::invalid_data()
            .message(format!("could not parse {pkg}/{}: {e}", table.endpoint))
    })?;
    match cols {
        Some(cols) => Ok(batch.project(cols)?),
        None => Ok(batch),
    }
}

fn fetch_error(err: FetchError, pkg: &str, table: &Table) -> Error {
    let what = format!("{pkg}/{}", table.endpoint);
    match err {
        FetchError::NotFound(msg) => ErrorHelper::not_found().message(format!(
            "could not fetch package {pkg:?} from table {}: not found on pypistats: {msg}",
            table.name
        )),
        FetchError::Cancelled => {
            ErrorHelper::cancelled().message(format!("could not fetch {what}: cancelled"))
        }
        FetchError::Timeout(msg) => {
            ErrorHelper::timeout().message(format!("could not fetch {what}: {msg}"))
        }
        FetchError::Io(msg) => ErrorHelper::io().message(format!("could not fetch {what}: {msg}")),
    }
}

fn build_batch(pkg: &str, rows: &[ApiRow]) -> Result<RecordBatch, String> {
    // A single repeated package per batch.
    let mut pkg_b = StringDictionaryBuilder::<Int8Type>::with_capacity(rows.len(), 1, pkg.len());
    // A handful of distinct categories per endpoint; Int8 keys overflow past 128 distinct values.
    let mut cat_b = StringDictionaryBuilder::<Int8Type>::with_capacity(rows.len(), 15, 64);
    let mut date_b = Date32Builder::with_capacity(rows.len());
    let mut dl_b = UInt32Builder::with_capacity(rows.len());

    pkg_b
        .append_n(pkg, rows.len())
        .expect("single value cannot overflow");
    for row in rows {
        let days =
            parse_date(&row.date).ok_or_else(|| format!("could not parse date {:?}", row.date))?;
        // category is part of the primary key, so it must not be null.
        // pypistats reports unknown categories as the string "null"; a JSON
        // null is normalized to the same value.
        cat_b
            .append(row.category.as_deref().unwrap_or("null"))
            .map_err(|e| e.to_string())?;
        date_b.append_value(days);
        dl_b.append_value(row.downloads);
    }
    let cols: Vec<ArrayRef> = vec![
        Arc::new(pkg_b.finish()),
        Arc::new(cat_b.finish()),
        Arc::new(date_b.finish()),
        Arc::new(dl_b.finish()),
    ];
    RecordBatch::try_new(CATEGORY_SCHEMA.clone(), cols).map_err(|e| e.to_string())
}

/// Parses YYYY-MM-DD into days since the Unix epoch.
fn parse_date(s: &str) -> Option<i32> {
    let b = s.as_bytes();
    if b.len() != 10 || b[4] != b'-' || b[7] != b'-' {
        return None;
    }
    let num = |r: std::ops::Range<usize>| s.get(r)?.parse::<i32>().ok();
    let (y, m, d) = (num(0..4)?, num(5..7)?, num(8..10)?);
    let leap = (y % 4 == 0 && y % 100 != 0) || y % 400 == 0;
    let month_len = [
        31,
        if leap { 29 } else { 28 },
        31,
        30,
        31,
        30,
        31,
        31,
        30,
        31,
        30,
        31,
    ];
    if !(1..=12).contains(&m) || d < 1 || d > month_len[(m - 1) as usize] {
        return None;
    }
    // Howard Hinnant's days_from_civil.
    let y = if m <= 2 { y - 1 } else { y };
    let era = y.div_euclid(400);
    let yoe = y - era * 400;
    let doy = (153 * (if m > 2 { m - 3 } else { m + 9 }) + 2) / 5 + d - 1;
    let doe = yoe * 365 + yoe / 4 - yoe / 100 + doy;
    Some(era * 146_097 + doe - 719_468)
}

impl Iterator for DownloadsReader {
    type Item = BatchResult;

    fn next(&mut self) -> Option<BatchResult> {
        while !self.done && self.next < self.results.len() {
            let res = self.results[self.next].recv().unwrap_or_else(|_| {
                Err(ErrorHelper::to_arrow(
                    ErrorHelper::internal_no_location()
                        .message("fetch worker exited")
                        .to_adbc(),
                ))
            });
            self.next += 1;
            match res {
                Ok(batch) if batch.num_rows() == 0 => continue,
                Ok(batch) => return Some(Ok(batch)),
                Err(e) => {
                    self.done = true;
                    self.cancel.store(true, Ordering::Relaxed);
                    return Some(Err(e));
                }
            }
        }
        None
    }
}

impl RecordBatchReader for DownloadsReader {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
}

impl Drop for DownloadsReader {
    fn drop(&mut self) {
        // Stop outstanding retries; unconsumed batches are freed with the channels.
        self.cancel.store(true, Ordering::Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::{build_batch, parse_date};
    use crate::pypistats::ApiRow;
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int8Type;

    #[test]
    fn dates() {
        assert_eq!(parse_date("1970-01-01"), Some(0));
        assert_eq!(parse_date("2000-03-01"), Some(11_017));
        assert_eq!(parse_date("2024-02-29"), Some(19_782));
        assert_eq!(parse_date("2023-02-29"), None);
        assert_eq!(parse_date("2024-1-01"), None);
        assert_eq!(parse_date("1900-02-29"), None);
    }

    #[test]
    fn category_overflow_after_128() {
        let get_rows = |n: usize| {
            (0..n)
                .map(|i| ApiRow {
                    category: Some(format!("category-{i}")),
                    date: "2026-01-01".to_owned(),
                    downloads: 1,
                })
                .collect::<Vec<_>>()
        };

        // Up to 128 categories is fine.
        let batch = build_batch("foo", &get_rows(128)).unwrap();
        let cat = batch.column(1).as_dictionary::<Int8Type>();
        assert_eq!(cat.values().len(), 128);

        // Int8 dictionary keys hold 128 distinct values; the 129th overflows.
        assert!(build_batch("foo", &get_rows(129)).is_err());
    }
}
