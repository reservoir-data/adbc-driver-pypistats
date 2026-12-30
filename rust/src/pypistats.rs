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

use arrow_array::{
    ArrayRef, RecordBatch,
    builder::{Date32Builder, StringDictionaryBuilder, UInt32Builder},
    types::Int8Type,
};
use arrow_schema::{DataType, Field, Schema, SchemaRef};
use serde::Deserialize;

use crate::tables::Table;
use crate::util::parse_date;

pub const BASE_URL: &str = "https://pypistats.org/api";
pub const USER_AGENT: &str = concat!("adbc-driver-pypistats/", env!("CARGO_PKG_VERSION"));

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

/// Tables exposed by the driver. `endpoint` is the segment after
/// /api/packages/<package>/.
pub static TABLES: [Table; 2] = [
    // Daily downloads per package by Python minor version. Mirrors excluded.
    Table {
        name: "python_minor",
        endpoint: "python_minor",
        schema: &CATEGORY_SCHEMA,
        primary_key: &["package", "category", "date"],
    },
    // Daily downloads per package by OS (darwin, linux, windows, other).
    Table {
        name: "system",
        endpoint: "system",
        schema: &CATEGORY_SCHEMA,
        primary_key: &["package", "category", "date"],
    },
];

pub fn build_batch(pkg: &str, rows: &[ApiRow]) -> Result<RecordBatch, String> {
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

#[cfg(test)]
mod tests {
    use super::build_batch;
    use crate::pypistats::ApiRow;
    use arrow_array::Array;
    use arrow_array::cast::AsArray;
    use arrow_array::types::Int8Type;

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
