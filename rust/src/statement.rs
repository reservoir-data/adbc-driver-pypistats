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

use adbc_core::options::{OptionStatement, OptionValue};
use adbc_core::{Optionable, PartitionedResult};
use arrow_array::{RecordBatch, RecordBatchReader};
use arrow_schema::Schema;
use driverbase::error::ErrorHelper as _;

use crate::client::Client;
use crate::database::{Config, OPTION_PACKAGES};
use crate::pypistats::TABLES;
use crate::query::{self, QueryError};
use crate::reader::DownloadsReader;
use crate::tables::{self, Table};
use crate::util::{clean_package_names, parse_packages};
use crate::{ErrorHelper, Result};

/// Treats the "SQL query" as a table name, optionally written as
/// `SELECT * FROM <table> [WHERE package ...]` for tools that insist on SQL.
/// `cfg.packages` is the default scope, used when the query has no package
/// predicate.
pub struct Statement {
    cfg: Config,
    client: Arc<Client>,
    query: String,
}

struct Resolved {
    table: &'static Table,
    packages: Vec<String>,
    cols: Option<Vec<usize>>,
}

fn not_supported(what: &str) -> adbc_core::error::Error {
    ErrorHelper::not_implemented()
        .message(format!("could not {what}: not supported"))
        .to_adbc()
}

impl Statement {
    pub fn new(cfg: Config, client: Arc<Client>) -> Self {
        Self {
            cfg,
            client,
            query: String::new(),
        }
    }

    fn resolve(&self) -> Result<Resolved> {
        if self.query.trim().is_empty() {
            return Err(ErrorHelper::invalid_state()
                .message(format!(
                    "could not execute: no query set, use one of {:?}",
                    tables::names(&TABLES)
                ))
                .to_adbc());
        }
        let q = query::parse_query(&self.query).map_err(|e| match e {
            QueryError::Unsupported(m) => {
                ErrorHelper::not_implemented().message(format!("could not run query: {m}"))
            }
            QueryError::Syntax(m) => {
                ErrorHelper::invalid_argument().message(format!("could not parse query: {m}"))
            }
        })?;
        let table = tables::lookup(&TABLES, &q.table).ok_or_else(|| {
            ErrorHelper::not_found().message(format!(
                "could not find table: {:?} is unknown, available tables: {:?}",
                q.table,
                tables::names(&TABLES)
            ))
        })?;
        let cols = q
            .columns
            .map(|names| {
                names
                    .iter()
                    .map(|name| {
                        table
                            .schema
                            .fields()
                            .iter()
                            .position(|f| f.name().eq_ignore_ascii_case(name))
                            .ok_or_else(|| {
                                ErrorHelper::not_found().message(format!(
                                    "could not find column: {name:?} is not in table {}",
                                    table.name
                                ))
                            })
                    })
                    .collect::<std::result::Result<Vec<_>, _>>()
            })
            .transpose()?;
        let packages = clean_package_names(q.packages.as_deref().unwrap_or(&self.cfg.packages));
        Ok(Resolved {
            table,
            packages,
            cols,
        })
    }
}

impl adbc_core::Statement for Statement {
    fn bind(&mut self, _: RecordBatch) -> Result<()> {
        Err(not_supported("bind parameters"))
    }

    fn bind_stream(&mut self, _: Box<dyn RecordBatchReader + Send>) -> Result<()> {
        Err(not_supported("bind parameters"))
    }

    fn execute(&mut self) -> Result<Box<dyn RecordBatchReader + Send + 'static>> {
        let r = self.resolve()?;
        if r.packages.is_empty() {
            return Err(ErrorHelper::invalid_state()
                .message(format!(
                    "could not execute: no packages selected, add WHERE package = '<name>' (or package IN (...)) or set {OPTION_PACKAGES}"
                ))
                .to_adbc());
        }
        let concurrency = self.cfg.effective_max_concurrency();
        Ok(Box::new(DownloadsReader::new(
            self.client.clone(),
            r.table,
            r.packages,
            r.cols,
            concurrency,
        )))
    }

    fn execute_update(&mut self) -> Result<Option<i64>> {
        Err(ErrorHelper::not_implemented()
            .message("could not execute update: driver is read-only")
            .to_adbc())
    }

    fn execute_schema(&mut self) -> Result<Schema> {
        let r = self.resolve()?;
        Ok(match r.cols {
            Some(cols) => r.table.schema.project(&cols)?,
            None => r.table.schema.as_ref().clone(),
        })
    }

    fn execute_partitions(&mut self) -> Result<PartitionedResult> {
        Err(not_supported("execute partitions"))
    }

    fn get_parameter_schema(&self) -> Result<Schema> {
        Err(not_supported("get parameter schema"))
    }

    fn prepare(&mut self) -> Result<()> {
        self.resolve().map(|_| ())
    }

    fn set_sql_query(&mut self, query: impl AsRef<str>) -> Result<()> {
        self.query = query.as_ref().to_owned();
        Ok(())
    }

    fn set_substrait_plan(&mut self, _: impl AsRef<[u8]>) -> Result<()> {
        Err(not_supported("set substrait plan"))
    }
}

impl Optionable for Statement {
    type Option = OptionStatement;

    fn set_option(&mut self, key: OptionStatement, value: OptionValue) -> Result<()> {
        match (key.as_ref(), value) {
            (OPTION_PACKAGES, OptionValue::String(v)) => {
                self.cfg.packages = parse_packages(&v);
                Ok(())
            }
            _ => Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_string(&self, key: OptionStatement) -> Result<String> {
        match key.as_ref() {
            OPTION_PACKAGES => Ok(self.cfg.packages.join(",")),
            _ => Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_bytes(&self, key: OptionStatement) -> Result<Vec<u8>> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_int(&self, key: OptionStatement) -> Result<i64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_double(&self, key: OptionStatement) -> Result<f64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }
}
