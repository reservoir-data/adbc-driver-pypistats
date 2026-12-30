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

use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::{ArrowError, SchemaRef};
use driverbase::error::ErrorHelper as _;

use crate::client::{Client, FetchError, path_escape};
use crate::pypistats::{ApiResponse, build_batch};
use crate::tables::Table;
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
            Some(cols) => Arc::new(table.schema.project(cols).expect("validated columns")),
            None => SchemaRef::clone(table.schema),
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
