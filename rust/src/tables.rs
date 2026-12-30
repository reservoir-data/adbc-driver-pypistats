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

use std::sync::LazyLock;

use arrow_schema::{DataType, SchemaRef};

/// One API endpoint exposed as a virtual table.
pub struct Table {
    /// Table name, used as the statement query text and in GetObjects.
    pub name: &'static str,
    /// API-specific endpoint identifier, used to build the request path.
    pub endpoint: &'static str,
    /// Arrow schema of the full table, before projection.
    pub schema: &'static LazyLock<SchemaRef>,
    /// Columns surfaced as the table's PRIMARY KEY constraint in GetObjects.
    pub primary_key: &'static [&'static str],
}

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

/// Map an Arrow type to an XDBC type integer. None means the type isn't mapped yet.
pub fn xdbc_type(dt: &DataType) -> Option<i16> {
    match dt {
        DataType::Dictionary(_, values) => xdbc_type(values),
        DataType::Utf8 => Some(xdbc::SQL_VARCHAR),
        DataType::Date32 => Some(xdbc::SQL_TYPE_DATE),
        DataType::UInt32 => Some(xdbc::SQL_INTEGER),
        _ => None,
    }
}

/// Get a useful name for an Arrow type.
pub fn type_name(dt: &DataType) -> Option<String> {
    Some(match dt {
        DataType::Dictionary(k, v) => {
            format!(
                "dictionary<values={}, indices={}>",
                type_name(v)?,
                type_name(k)?
            )
        }
        DataType::Utf8 => "string".to_owned(),
        DataType::Int8 => "int8".to_owned(),
        DataType::UInt32 => "uint32".to_owned(),
        DataType::Date32 => "date32".to_owned(),
        _ => return None,
    })
}

pub fn lookup(tables: &'static [Table], name: &str) -> Option<&'static Table> {
    let name = name.trim().to_lowercase();
    tables.iter().find(|t| t.name == name)
}

pub fn names(tables: &'static [Table]) -> Vec<&'static str> {
    tables.iter().map(|t| t.name).collect()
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
