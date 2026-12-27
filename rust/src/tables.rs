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

use std::sync::{Arc, LazyLock};

use arrow_schema::{DataType, Field, Schema, SchemaRef};

/// One pypistats endpoint exposed as a virtual table.
pub struct Table {
    /// Table name, used as the statement query text and in GetObjects.
    pub name: &'static str,
    /// Path segment after /api/packages/<package>/.
    pub endpoint: &'static str,
    /// Columns surfaced as the table's PRIMARY KEY constraint in GetObjects.
    pub primary_key: &'static [&'static str],
}

pub static TABLES: [Table; 2] = [
    // Daily downloads per package by Python minor version. Mirrors excluded.
    Table {
        name: "python_minor",
        endpoint: "python_minor",
        primary_key: &["package", "category", "date"],
    },
    // Daily downloads per package by OS (darwin, linux, windows, other).
    Table {
        name: "system",
        endpoint: "system",
        primary_key: &["package", "category", "date"],
    },
];

/// XDBC (ODBC/JDBC) SQL type codes reported in GetObjects column metadata.
///
/// Values are the `#define`s in the ODBC `sql.h` header
/// (<https://github.com/microsoft/ODBC-Specification/blob/master/Windows/inc/sql.h>),
/// which match JDBC's `java.sql.Types` for these types. Type descriptions:
/// <https://learn.microsoft.com/en-us/sql/odbc/reference/appendixes/sql-data-types>.
pub mod xdbc {
    pub const SQL_INTEGER: i16 = 4;
    pub const SQL_VARCHAR: i16 = 12;
    pub const SQL_TYPE_DATE: i16 = 91;
}

/// A column of the shared "category" schema, with its XDBC metadata.
pub struct Column {
    pub name: &'static str,
    pub xdbc_type: i16,
    pub type_name: &'static str,
}

pub static COLUMNS: [Column; 4] = [
    Column {
        name: "package",
        xdbc_type: xdbc::SQL_VARCHAR,
        type_name: "dictionary<values=string, indices=int8>",
    },
    Column {
        name: "category",
        xdbc_type: xdbc::SQL_VARCHAR,
        type_name: "dictionary<values=string, indices=int8>",
    },
    Column {
        name: "date",
        xdbc_type: xdbc::SQL_TYPE_DATE,
        type_name: "date32",
    },
    Column {
        name: "downloads",
        xdbc_type: xdbc::SQL_INTEGER,
        type_name: "uint32",
    },
];

/// Schema shared by every "category"-style endpoint.
pub static CATEGORY_SCHEMA: LazyLock<SchemaRef> = LazyLock::new(|| {
    Arc::new(Schema::new(vec![
        Field::new(
            "package",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new(
            "category",
            DataType::Dictionary(Box::new(DataType::Int8), Box::new(DataType::Utf8)),
            false,
        ),
        Field::new("date", DataType::Date32, false),
        Field::new("downloads", DataType::UInt32, false),
    ]))
});

pub fn lookup(name: &str) -> Option<&'static Table> {
    let name = name.trim().to_lowercase();
    TABLES.iter().find(|t| t.name == name)
}

pub fn names() -> Vec<&'static str> {
    TABLES.iter().map(|t| t.name).collect()
}

/// Matches `s` against an SQL LIKE pattern (`%` and `_` wildcards). A missing
/// pattern matches everything.
pub fn like(pattern: Option<&str>, s: &str) -> bool {
    fn go(p: &[char], s: &[char]) -> bool {
        match p.split_first() {
            None => s.is_empty(),
            Some(('%', rest)) => (0..=s.len()).any(|i| go(rest, &s[i..])),
            Some(('_', rest)) => !s.is_empty() && go(rest, &s[1..]),
            Some((c, rest)) => s.first() == Some(c) && go(rest, &s[1..]),
        }
    }
    let Some(pattern) = pattern else { return true };
    let p: Vec<char> = pattern.chars().collect();
    let s: Vec<char> = s.chars().collect();
    go(&p, &s)
}

#[cfg(test)]
mod tests {
    use super::like;

    #[test]
    fn like_patterns() {
        assert!(like(None, "system"));
        assert!(like(Some("sys%"), "system"));
        assert!(like(Some("%minor"), "python_minor"));
        assert!(like(Some("s_stem"), "system"));
        assert!(!like(Some("sys"), "system"));
        assert!(!like(Some("x%"), "system"));
    }
}
