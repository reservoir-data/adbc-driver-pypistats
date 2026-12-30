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

use std::collections::HashSet;
use std::sync::Arc;

use adbc_core::Optionable;
use adbc_core::options::{InfoCode, ObjectDepth, OptionConnection, OptionValue};
use arrow_array::{RecordBatch, RecordBatchIterator, RecordBatchReader, StringArray};
use arrow_schema::Schema;
use driverbase::InfoRegistry;
use driverbase::error::ErrorHelper as _;
use driverbase::get_objects::{
    ColumnInfo, ConstraintInfo, GetObjectsImpl, TableAndColumnInfo, TableInfo,
};

use crate::client::Client;
use crate::database::Config;
use crate::pypistats::{TABLES, USER_AGENT};
use crate::statement::Statement;
use crate::tables::{self, like, type_name, xdbc_type};
use crate::{Error, ErrorHelper, Result};

const CATALOG: &str = "pypistats";
const DB_SCHEMA: &str = "api";
const TABLE_TYPE: &str = "TABLE";

type Reader = Box<dyn RecordBatchReader + Send + 'static>;

pub struct Connection {
    cfg: Config,
    client: Arc<Client>,
    autocommit: bool,
}

impl Connection {
    pub fn new(cfg: Config) -> Self {
        let client = Arc::new(Client::new(
            &cfg.base_url,
            cfg.timeout,
            cfg.max_retries,
            USER_AGENT,
        ));
        Self {
            cfg,
            client,
            autocommit: true,
        }
    }
}

fn not_implemented(what: &str) -> adbc_core::error::Error {
    ErrorHelper::not_implemented()
        .message(format!("{what} is not supported"))
        .to_adbc()
}

impl adbc_core::Connection for Connection {
    type StatementType = Statement;

    fn new_statement(&mut self) -> Result<Statement> {
        Ok(Statement::new(self.cfg.clone(), self.client.clone()))
    }

    fn get_info(&self, codes: Option<HashSet<InfoCode>>) -> Result<Reader> {
        let mut info = InfoRegistry::new();
        info.add_string(InfoCode::VendorName, "PyPIStats");
        info.add_bool(InfoCode::VendorSql, false);
        info.add_bool(InfoCode::VendorSubstrait, false);
        info.add_string(InfoCode::DriverName, "ADBC Driver for pypistats.org");
        info.add_string(
            InfoCode::DriverVersion,
            concat!("v", env!("CARGO_PKG_VERSION")),
        );
        info.add_string(
            InfoCode::DriverArrowVersion,
            format!("v{}", arrow_array::ARROW_VERSION),
        );
        info.add_int64(
            InfoCode::DriverAdbcVersion,
            adbc_core::constants::ADBC_VERSION_1_1_0 as i64,
        );
        Ok(info.get_info(codes).build())
    }

    fn get_objects(
        &self,
        depth: ObjectDepth,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: Option<&str>,
        table_type: Option<Vec<&str>>,
        column_name: Option<&str>,
    ) -> Result<Reader> {
        Ok(driverbase::get_objects::get_objects(
            Metadata,
            depth,
            catalog,
            db_schema,
            table_name,
            table_type,
            column_name,
        ))
    }

    fn get_table_schema(
        &self,
        catalog: Option<&str>,
        db_schema: Option<&str>,
        table_name: &str,
    ) -> Result<Schema> {
        let other =
            catalog.is_some_and(|c| c != CATALOG) || db_schema.is_some_and(|s| s != DB_SCHEMA);
        let table = tables::lookup(&TABLES, table_name)
            .filter(|_| !other)
            .ok_or_else(|| {
                ErrorHelper::not_found()
                    .message(format!(
                        "could not get schema: table {table_name:?} not found (available: {:?})",
                        tables::names(&TABLES)
                    ))
                    .to_adbc()
            })?;
        Ok(table.schema.as_ref().clone())
    }

    fn get_table_types(&self) -> Result<Reader> {
        let schema = adbc_core::schemas::GET_TABLE_TYPES_SCHEMA.clone();
        let batch = RecordBatch::try_new(
            schema.clone(),
            vec![Arc::new(StringArray::from(vec![TABLE_TYPE]))],
        )?;
        Ok(Box::new(RecordBatchIterator::new([Ok(batch)], schema)))
    }

    fn get_statistic_names(&self) -> Result<Reader> {
        Err(not_implemented("get_statistic_names"))
    }

    fn get_statistics(
        &self,
        _: Option<&str>,
        _: Option<&str>,
        _: Option<&str>,
        _: bool,
    ) -> Result<Reader> {
        Err(not_implemented("get_statistics"))
    }

    // The driver is read-only, so transactions are meaningless. Accept either
    // autocommit mode and make commit/rollback no-ops so the driver manager
    // treats the connection as DB-API 2.0 compliant instead of warning.
    fn commit(&mut self) -> Result<()> {
        Ok(())
    }

    fn rollback(&mut self) -> Result<()> {
        Ok(())
    }

    fn read_partition(&self, _: impl AsRef<[u8]>) -> Result<Reader> {
        Err(not_implemented("read_partition"))
    }
}

impl Optionable for Connection {
    type Option = OptionConnection;

    fn set_option(&mut self, key: OptionConnection, value: OptionValue) -> Result<()> {
        match (&key, &value) {
            (OptionConnection::AutoCommit, OptionValue::String(v))
                if v == "true" || v == "false" =>
            {
                self.autocommit = v == "true";
                Ok(())
            }
            _ => Err(ErrorHelper::set_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_string(&self, key: OptionConnection) -> Result<String> {
        match key {
            OptionConnection::AutoCommit => Ok(self.autocommit.to_string()),
            OptionConnection::CurrentCatalog => Ok(CATALOG.to_owned()),
            OptionConnection::CurrentSchema => Ok(DB_SCHEMA.to_owned()),
            _ => Err(ErrorHelper::get_unknown_option(&key).to_adbc()),
        }
    }

    fn get_option_bytes(&self, key: OptionConnection) -> Result<Vec<u8>> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_int(&self, key: OptionConnection) -> Result<i64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }

    fn get_option_double(&self, key: OptionConnection) -> Result<f64> {
        Err(ErrorHelper::get_unknown_option(&key).to_adbc())
    }
}

/// The fixed catalog → schema → tables hierarchy, for GetObjects.
struct Metadata;

impl Metadata {
    fn tables(
        catalog: &str,
        db_schema: &str,
        filter: Option<&str>,
        types: Option<&[String]>,
    ) -> impl Iterator<Item = &'static tables::Table> {
        let visible = catalog == CATALOG
            && db_schema == DB_SCHEMA
            && types.is_none_or(|t| t.iter().any(|t| t == TABLE_TYPE));
        TABLES
            .iter()
            .filter(move |t| visible && like(filter, t.name))
    }
}

impl GetObjectsImpl<ErrorHelper> for Metadata {
    fn get_catalogs(&self, filter: Option<&str>) -> std::result::Result<Vec<String>, Error> {
        Ok([CATALOG]
            .into_iter()
            .filter(|c| like(filter, c))
            .map(str::to_owned)
            .collect())
    }

    fn get_db_schemas(
        &self,
        catalog: &str,
        filter: Option<&str>,
    ) -> std::result::Result<Vec<String>, Error> {
        let ok = catalog == CATALOG && like(filter, DB_SCHEMA);
        Ok(ok.then(|| DB_SCHEMA.to_owned()).into_iter().collect())
    }

    fn get_tables(
        &self,
        catalog: &str,
        db_schema: &str,
        filter: Option<&str>,
        types: Option<&[String]>,
    ) -> std::result::Result<Vec<TableInfo>, Error> {
        Ok(Self::tables(catalog, db_schema, filter, types)
            .map(|t| TableInfo {
                table_name: t.name.to_owned(),
                table_type: TABLE_TYPE.to_owned(),
            })
            .collect())
    }

    fn get_columns(
        &self,
        catalog: &str,
        db_schema: &str,
        filter: Option<&str>,
        types: Option<&[String]>,
        column_filter: Option<&str>,
    ) -> std::result::Result<Vec<TableAndColumnInfo>, Error> {
        Ok(Self::tables(catalog, db_schema, filter, types)
            .map(|t| TableAndColumnInfo {
                table: TableInfo {
                    table_name: t.name.to_owned(),
                    table_type: TABLE_TYPE.to_owned(),
                },
                columns: t
                    .schema
                    .fields()
                    .into_iter()
                    .enumerate()
                    .filter(|(_, f)| like(column_filter, f.name()))
                    .map(|(i, f)| ColumnInfo {
                        column_name: f.name().to_owned(),
                        ordinal_position: Some(i as i32 + 1),
                        xdbc_data_type: xdbc_type(f.data_type()),
                        xdbc_sql_data_type: xdbc_type(f.data_type()),
                        xdbc_type_name: type_name(f.data_type()),
                        xdbc_nullable: Some(f.is_nullable() as i16),
                        xdbc_is_nullable: Some(
                            if f.is_nullable() { "YES" } else { "NO" }.to_owned(),
                        ),
                        ..Default::default()
                    })
                    .collect(),
            })
            .collect())
    }

    fn get_constraints(
        &self,
        _: &str,
        _: &str,
        table: &str,
    ) -> std::result::Result<Vec<ConstraintInfo>, Error> {
        let Some(t) = tables::lookup(&TABLES, table).filter(|t| !t.primary_key.is_empty()) else {
            return Ok(Vec::new());
        };
        Ok(vec![ConstraintInfo {
            constraint_name: Some(format!("{}_pkey", t.name)),
            constraint_type: "PRIMARY KEY".to_owned(),
            constraint_column_names: t.primary_key.iter().map(|c| c.to_string()).collect(),
            constraint_column_usage: None,
        }])
    }
}
