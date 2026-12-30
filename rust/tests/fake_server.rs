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

//! End-to-end tests against a fake pypistats.org server.

use std::sync::atomic::{AtomicI64, Ordering};
use std::sync::{Arc, Mutex};
use std::thread::JoinHandle;
use std::time::{Duration, Instant};

use adbc_core::error::{Error as AdbcError, Status};
use adbc_core::options::{ObjectDepth, OptionConnection, OptionDatabase, OptionValue};
use adbc_core::{Connection, Database, Driver as _, Optionable, Statement};
use adbc_driver_pypistats::{
    Driver, OPTION_BASE_URL, OPTION_MAX_CONCURRENCY, OPTION_MAX_RETRIES, OPTION_PACKAGES,
    OPTION_REQUEST_TIMEOUT,
};
use arrow_array::cast::AsArray;
use arrow_array::types::{Date32Type, Int8Type, Int16Type, Int32Type, UInt32Type};
use arrow_array::{Array, ArrayAccessor, RecordBatch, RecordBatchReader, StringArray};
use arrow_schema::{ArrowError, DataType, Field, Schema};

const PYTHON_MINOR_BODY: &str = r#"{"data": [
  {"category": "3.12", "date": "2026-11-01", "downloads": 10},
  {"category": "null", "date": "2026-11-01", "downloads": 2},
  {"category": "3.13", "date": "2026-11-02", "downloads": 7}
], "package": "PKG", "type": "python_minor_downloads"}"#;

const SYSTEM_BODY: &str = r#"{"data": [
  {"category": "linux", "date": "2026-11-01", "downloads": 100},
  {"category": "darwin", "date": "2026-11-01", "downloads": 20}
], "package": "PKG", "type": "system_downloads"}"#;

// ---- Fake server ----

#[derive(Default)]
struct State {
    hits: AtomicI64,
    /// Respond 429 this many times before succeeding.
    throttle: AtomicI64,
    /// Seconds sent in the Retry-After header of 429 responses.
    retry_after: AtomicI64,
    user_agent: Mutex<String>,
}

struct FakeServer {
    server: Arc<tiny_http::Server>,
    url: String,
    state: Arc<State>,
    thread: Option<JoinHandle<()>>,
}

impl FakeServer {
    fn start() -> Self {
        let server = Arc::new(tiny_http::Server::http("127.0.0.1:0").unwrap());
        let url = format!("http://{}", server.server_addr());
        let state = Arc::new(State::default());
        let (srv, st) = (server.clone(), state.clone());
        let thread = std::thread::spawn(move || {
            for req in srv.incoming_requests() {
                let res = handle(&st, &req);
                let _ = req.respond(res);
            }
        });
        Self {
            server,
            url,
            state,
            thread: Some(thread),
        }
    }

    fn hits(&self) -> i64 {
        self.state.hits.load(Ordering::SeqCst)
    }
}

fn handle(st: &State, req: &tiny_http::Request) -> tiny_http::Response<std::io::Cursor<Vec<u8>>> {
    st.hits.fetch_add(1, Ordering::SeqCst);
    if let Some(ua) = req.headers().iter().find(|h| h.field.equiv("User-Agent")) {
        *st.user_agent.lock().unwrap() = ua.value.to_string();
    }
    if st.throttle.fetch_sub(1, Ordering::SeqCst) > 0 {
        let retry_after = st.retry_after.load(Ordering::SeqCst).to_string();
        return tiny_http::Response::from_string("slow down")
            .with_status_code(429)
            .with_header(tiny_http::Header::from_bytes("Retry-After", retry_after).unwrap());
    }
    let not_found = || tiny_http::Response::from_string("404 page not found").with_status_code(404);
    let path = req.url().strip_prefix("/api/packages/").unwrap_or_default();
    let body = match path.split('/').collect::<Vec<_>>().as_slice() {
        ["does-not-exist", _] => return not_found(),
        [pkg, "python_minor"] => PYTHON_MINOR_BODY.replace("PKG", pkg),
        [pkg, "system"] => SYSTEM_BODY.replace("PKG", pkg),
        _ => return not_found(),
    };
    tiny_http::Response::from_string(body)
        .with_header(tiny_http::Header::from_bytes("Content-Type", "application/json").unwrap())
}

impl Drop for FakeServer {
    fn drop(&mut self) {
        self.server.unblock();
        if let Some(h) = self.thread.take() {
            let _ = h.join();
        }
    }
}

// ---- Harness ----

type Reader = Box<dyn RecordBatchReader + Send>;

fn db_opts<'a>(
    pairs: impl IntoIterator<Item = (&'a str, &'a str)>,
) -> Vec<(OptionDatabase, OptionValue)> {
    pairs
        .into_iter()
        .map(|(k, v)| (k.into(), v.into()))
        .collect()
}

fn setup(fs: &FakeServer, opts: &[(&str, &str)]) -> impl Connection {
    let base_url = format!("{}/api", fs.url);
    let mut all = vec![
        (OPTION_BASE_URL, base_url.as_str()),
        (OPTION_PACKAGES, "requests, numpy"),
    ];
    all.extend_from_slice(opts);
    let db = Driver.new_database_with_opts(db_opts(all)).unwrap();
    db.new_connection().unwrap()
}

fn query(
    conn: &mut impl Connection,
    q: &str,
    stmt_opts: &[(&str, &str)],
) -> Result<Reader, AdbcError> {
    let mut stmt = conn.new_statement().unwrap();
    for (k, v) in stmt_opts {
        stmt.set_option((*k).into(), (*v).into()).unwrap();
    }
    stmt.set_sql_query(q).unwrap();
    stmt.execute()
}

type Row = (String, String, String, u32);

fn row(pkg: &str, category: &str, date: &str, downloads: u32) -> Row {
    (pkg.into(), category.into(), date.into(), downloads)
}

fn collect(rdr: Reader) -> Vec<Row> {
    let mut out = Vec::new();
    for batch in rdr {
        let batch = batch.unwrap();
        let pkg = batch.column(0).as_dictionary::<Int8Type>();
        let pkg = pkg.downcast_dict::<StringArray>().expect("utf8 dictionary");
        let cat = batch.column(1).as_dictionary::<Int8Type>();
        let cat = cat.downcast_dict::<StringArray>().expect("utf8 dictionary");
        let date = batch.column(2).as_primitive::<Date32Type>();
        let dl = batch.column(3).as_primitive::<UInt32Type>();
        for i in 0..batch.num_rows() {
            assert!(cat.is_valid(i), "category must not be null");
            let d = date.value_as_date(i).unwrap().to_string();
            out.push((pkg.value(i).into(), cat.value(i).into(), d, dl.value(i)));
        }
    }
    out
}

/// The ADBC status carried by an error surfaced through a reader.
fn arrow_status(err: &ArrowError) -> &AdbcError {
    match err {
        ArrowError::ExternalError(e) => e.downcast_ref::<AdbcError>().expect("ADBC error"),
        other => panic!("expected an ADBC error, got {other:?}"),
    }
}

fn status<T>(res: Result<T, AdbcError>) -> Status {
    match res {
        Ok(_) => panic!("expected an error"),
        Err(e) => e.status,
    }
}

fn category_schema() -> Schema {
    Schema::new(vec![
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
    ])
}

// ---- Tests ----

#[test]
fn python_minor() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[]);

    let rdr = query(&mut conn, "python_minor", &[]).unwrap();
    assert_eq!(rdr.schema().as_ref(), &category_schema());
    assert_eq!(
        collect(rdr),
        vec![
            row("requests", "3.12", "2026-11-01", 10),
            row("requests", "null", "2026-11-01", 2),
            row("requests", "3.13", "2026-11-02", 7),
            row("numpy", "3.12", "2026-11-01", 10),
            row("numpy", "null", "2026-11-01", 2),
            row("numpy", "3.13", "2026-11-02", 7),
        ]
    );
    assert_eq!(
        *fs.state.user_agent.lock().unwrap(),
        concat!("adbc-driver-pypistats/", env!("CARGO_PKG_VERSION"))
    );
}

#[test]
fn system_with_sql_and_statement_packages() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[]);

    let rdr = query(
        &mut conn,
        "SELECT * FROM pypistats.api.SYSTEM;",
        &[(OPTION_PACKAGES, "python-backoff")],
    )
    .unwrap();
    assert_eq!(
        collect(rdr),
        vec![
            row("python-backoff", "linux", "2026-11-01", 100),
            row("python-backoff", "darwin", "2026-11-01", 20)
        ]
    );
}

#[test]
fn where_package() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[]); // default scope is "requests, numpy"

    let rdr = query(
        &mut conn,
        "SELECT * FROM system WHERE package = 'urllib3'",
        &[],
    )
    .unwrap();
    assert_eq!(
        collect(rdr),
        vec![
            row("urllib3", "linux", "2026-11-01", 100),
            row("urllib3", "darwin", "2026-11-01", 20)
        ]
    );
    assert_eq!(fs.hits(), 1);
}

#[test]
fn where_package_in() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[]);

    // The predicate overrides both the database default and the statement
    // option; duplicates are fetched once and order is preserved.
    let rdr = query(
        &mut conn,
        r#"select * from pypistats.api."system" where PACKAGE in ('urllib3', 'Requests', 'requests', 'urllib3');"#,
        &[(OPTION_PACKAGES, "ignored")],
    )
    .unwrap();
    let rows = collect(rdr);
    assert_eq!(rows.len(), 4);
    assert_eq!(rows[0].0, "urllib3");
    assert_eq!(rows[2].0, "requests");
    assert_eq!(fs.hits(), 2);
}

#[test]
fn no_packages_selected() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[(OPTION_PACKAGES, "")]);

    let err = query(&mut conn, "SELECT * FROM system", &[]).err().unwrap();
    assert_eq!(err.status, Status::InvalidState);
    assert!(err.message.contains("WHERE package"), "{}", err.message);

    // A predicate is enough without any default scope.
    let rdr = query(
        &mut conn,
        "SELECT * FROM system WHERE package = 'requests'",
        &[],
    )
    .unwrap();
    assert_eq!(collect(rdr).len(), 2);
}

#[test]
fn column_projection() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[]);

    let rdr = query(
        &mut conn,
        r#"SELECT "downloads", "package" FROM system WHERE package = 'requests'"#,
        &[],
    )
    .unwrap();
    let names: Vec<_> = rdr
        .schema()
        .fields()
        .iter()
        .map(|f| f.name().clone())
        .collect();
    assert_eq!(names, ["downloads", "package"]);
    let mut rows = 0;
    for batch in rdr {
        let batch = batch.unwrap();
        assert_eq!(batch.num_columns(), 2);
        let dl = batch.column(0).as_primitive::<UInt32Type>();
        let pkg = batch.column(1).as_dictionary::<Int8Type>();
        let pkg = pkg.downcast_dict::<StringArray>().expect("utf8 dictionary");
        for i in 0..batch.num_rows() {
            assert_eq!(pkg.value(i), "requests");
            assert!(dl.value(i) > 0);
            rows += 1;
        }
    }
    assert_eq!(rows, 2);

    assert_eq!(
        status(query(&mut conn, "SELECT nope FROM system", &[])),
        Status::NotFound
    );
}

#[test]
fn unsupported_sql() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[]);

    for q in [
        "SELECT * FROM system WHERE category = 'linux'",
        "SELECT * FROM system WHERE package LIKE 'a%'",
        "SELECT * FROM system WHERE package = 'a' AND category = 'linux'",
        "SELECT * FROM system WHERE package = 'a' OR package = 'b'",
        "SELECT * FROM system WHERE package = 'a' LIMIT 1",
        "SELECT * FROM system ORDER BY date",
    ] {
        assert_eq!(
            status(query(&mut conn, q, &[])),
            Status::NotImplemented,
            "{q}"
        );
    }
    for q in [
        "SELECT * FROM system WHERE package = ",
        "SELECT * FROM system WHERE package IN ()",
        "SELECT * FROM system WHERE package IN ('a'",
        "SELECT * FROM system WHERE package = 'a",
        "SELECT * FROM system WHERE package = 1",
        "SELECT * FROM system WHERE package = ''",
        "DELETE FROM system",
    ] {
        assert_eq!(
            status(query(&mut conn, q, &[])),
            Status::InvalidArguments,
            "{q}"
        );
    }
    assert_eq!(fs.hits(), 0);
}

#[test]
fn retries_on_429() {
    let fs = FakeServer::start();
    fs.state.throttle.store(2, Ordering::SeqCst);
    let mut conn = setup(&fs, &[(OPTION_PACKAGES, "requests")]);

    let rdr = query(&mut conn, "system", &[]).unwrap();
    assert_eq!(collect(rdr).len(), 2);
    assert_eq!(fs.hits(), 3);
}

#[test]
fn retries_exhausted() {
    let fs = FakeServer::start();
    fs.state.throttle.store(100, Ordering::SeqCst);
    let mut conn = setup(
        &fs,
        &[(OPTION_PACKAGES, "requests"), (OPTION_MAX_RETRIES, "1")],
    );

    let mut rdr = query(&mut conn, "system", &[]).unwrap();
    let err = rdr.next().unwrap().unwrap_err();
    assert_eq!(arrow_status(&err).status, Status::IO);
    assert!(rdr.next().is_none());
    assert_eq!(fs.hits(), 2);
}

#[test]
fn package_not_found() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[(OPTION_PACKAGES, "requests,does-not-exist,numpy")]);

    let mut rdr = query(&mut conn, "python_minor", &[]).unwrap();
    assert!(rdr.next().unwrap().is_ok()); // requests succeeds first
    let err = rdr.next().unwrap().unwrap_err();
    let err = arrow_status(&err);
    assert_eq!(err.status, Status::NotFound);
    assert!(err.message.contains("does-not-exist"), "{}", err.message);
    assert!(rdr.next().is_none());
}

/// Go checks that Release frees pending batches; in Rust those are freed by
/// Drop, so check the part that can go wrong: dropping the reader stops
/// workers that are waiting to retry.
#[test]
fn dropping_reader_cancels_pending_retries() {
    let fs = FakeServer::start();
    fs.state.throttle.store(i64::MAX, Ordering::SeqCst);
    fs.state.retry_after.store(1, Ordering::SeqCst);
    let mut conn = setup(
        &fs,
        &[(OPTION_PACKAGES, "a,b,c,d"), (OPTION_MAX_CONCURRENCY, "4")],
    );

    let rdr = query(&mut conn, "system", &[]).unwrap();
    // Every worker gets a 429 and now sleeps for a second before retrying.
    let deadline = Instant::now() + Duration::from_secs(5);
    while fs.hits() < 4 {
        assert!(
            Instant::now() < deadline,
            "workers never sent their first request"
        );
        std::thread::sleep(Duration::from_millis(5));
    }
    drop(rdr);
    std::thread::sleep(Duration::from_millis(1500));
    assert_eq!(fs.hits(), 4, "workers retried after the reader was dropped");
}

#[test]
fn query_errors() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[]);

    assert_eq!(status(query(&mut conn, "overall", &[])), Status::NotFound);
    assert_eq!(
        status(query(&mut conn, "system", &[(OPTION_PACKAGES, " , ")])),
        Status::InvalidState
    );
    assert_eq!(fs.hits(), 0);
}

#[test]
fn typed_options() {
    let mut db = Driver.new_database().unwrap();

    // Profiles pass TOML integers/floats through SetOptionInt/SetOptionDouble.
    db.set_option(OPTION_MAX_CONCURRENCY.into(), OptionValue::Int(5))
        .unwrap();
    db.set_option(OPTION_REQUEST_TIMEOUT.into(), OptionValue::Int(7))
        .unwrap();
    db.set_option(OPTION_REQUEST_TIMEOUT.into(), OptionValue::Double(2.5))
        .unwrap();
    db.set_option(OPTION_PACKAGES.into(), "a,b".into()).unwrap();

    assert_eq!(db.get_option_int(OPTION_MAX_CONCURRENCY.into()).unwrap(), 5);
    assert_eq!(
        db.get_option_double(OPTION_REQUEST_TIMEOUT.into()).unwrap(),
        2.5
    );
    assert_eq!(db.get_option_string(OPTION_PACKAGES.into()).unwrap(), "a,b");

    assert_eq!(
        status(db.set_option(OPTION_MAX_CONCURRENCY.into(), OptionValue::Int(0))),
        Status::InvalidArguments
    );
    assert_eq!(
        status(db.set_option(OptionDatabase::Uri, "https://example.com".into())),
        Status::InvalidArguments
    );
    assert_eq!(
        status(db.set_option("pypistats.bogus".into(), "x".into())),
        Status::NotImplemented
    );
}

#[test]
fn empty_base_url_rejected() {
    let mut db = Driver.new_database().unwrap();
    db.set_option(
        OptionDatabase::Other(OPTION_BASE_URL.into()),
        OptionValue::String("https://dummy.pypistats.org".into()),
    )
    .unwrap();

    let err = db
        .set_option(
            OptionDatabase::Other(OPTION_BASE_URL.into()),
            OptionValue::String("".into()),
        )
        .unwrap_err();

    assert_eq!(
        err.message,
        "[pypistats] could not set pypistats.base_url: must not be empty"
    );
    assert_eq!(err.status, Status::InvalidArguments);
    assert_eq!(
        db.get_option_string(OPTION_BASE_URL.into()).unwrap(),
        "https://dummy.pypistats.org",
    );
}

/// The driver manager calls set_autocommit(False) on connect and warns that
/// the connection is not DB-API 2.0 compliant if that fails.
#[test]
fn autocommit_is_no_op() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[]);
    for v in ["false", "true", "false"] {
        conn.set_option(OptionConnection::AutoCommit, v.into())
            .unwrap();
        assert_eq!(
            conn.get_option_string(OptionConnection::AutoCommit)
                .unwrap(),
            v
        );
    }

    // With autocommit off, commit/rollback must succeed.
    conn.commit().unwrap();
    conn.rollback().unwrap();
}

#[test]
fn metadata() {
    let fs = FakeServer::start();
    let conn = setup(&fs, &[]);

    assert_eq!(
        conn.get_table_schema(None, None, "python_minor").unwrap(),
        category_schema()
    );
    assert_eq!(
        status(conn.get_table_schema(None, None, "overall")),
        Status::NotFound
    );

    let rdr = conn
        .get_objects(ObjectDepth::All, None, None, Some("py%"), None, None)
        .unwrap();
    let mut names = Vec::new();
    for batch in rdr {
        let batch = batch.unwrap();
        let catalogs = batch.column(0).as_string::<i32>();
        let schemas = batch.column(1).as_list::<i32>().values().as_struct();
        let tables = schemas.column(1).as_list::<i32>().values().as_struct();
        for i in 0..batch.num_rows() {
            assert_eq!(catalogs.value(i), "pypistats");
        }
        let table_names = tables.column(0).as_string::<i32>();
        names.extend((0..table_names.len()).map(|j| table_names.value(j).to_owned()));

        let columns = tables.column(2).as_list::<i32>().values().as_struct();
        let text = |name: &str, i: usize| {
            let col = columns.column_by_name(name).unwrap().as_string::<i32>();
            col.is_valid(i).then(|| col.value(i))
        };
        let int16 = |name: &str, i: usize| {
            let col = columns.column_by_name(name).unwrap();
            let col = col.as_primitive::<Int16Type>();
            col.is_valid(i).then(|| col.value(i))
        };
        let positions = columns.column_by_name("ordinal_position").unwrap();
        let positions = positions.as_primitive::<Int32Type>();
        let dict = "dictionary<values=string, indices=int8>";
        let want = [
            ("package", 12, dict),
            ("category", 12, dict),
            ("date", 91, "date32"),
            ("downloads", 4, "uint32"),
        ];
        assert_eq!(columns.len(), want.len());
        for (i, (name, xdbc_type, type_name)) in want.into_iter().enumerate() {
            assert_eq!(text("column_name", i), Some(name));
            assert!(positions.is_valid(i), "{name}");
            assert_eq!(positions.value(i), i as i32 + 1, "{name}");
            assert_eq!(int16("xdbc_data_type", i), Some(xdbc_type), "{name}");
            assert_eq!(int16("xdbc_sql_data_type", i), Some(xdbc_type), "{name}");
            assert_eq!(text("xdbc_type_name", i), Some(type_name), "{name}");
            assert_eq!(int16("xdbc_nullable", i), Some(0), "{name}");
            assert_eq!(text("xdbc_is_nullable", i), Some("NO"), "{name}");
        }

        let constraints = tables.column(3).as_list::<i32>().values().as_struct();
        assert_eq!(constraints.len(), 1);
        assert_eq!(
            constraints.column(1).as_string::<i32>().value(0),
            "PRIMARY KEY"
        );
        let pk = constraints.column(2).as_list::<i32>().value(0);
        let pk: Vec<_> = pk
            .as_string::<i32>()
            .iter()
            .map(|s| s.unwrap().to_owned())
            .collect();
        assert_eq!(pk, ["package", "category", "date"]);
    }
    assert_eq!(names, ["python_minor"]);
}

/// Every record batch must carry the same schema the reader and
/// execute_schema advertise, otherwise consumers that trust the stream schema
/// misread the data.
#[test]
fn batch_schemas_match_reader() {
    let fs = FakeServer::start();
    let mut conn = setup(&fs, &[]);

    for q in [
        "python_minor",
        "system",
        "SELECT * FROM system WHERE package IN ('requests', 'numpy')",
        r#"SELECT "downloads", "package" FROM python_minor"#,
        "SELECT date FROM system WHERE package = 'requests'",
    ] {
        let mut stmt = conn.new_statement().unwrap();
        stmt.set_sql_query(q).unwrap();
        let want = stmt.execute_schema().unwrap();
        let rdr = stmt.execute().unwrap();
        assert_eq!(rdr.schema().as_ref(), &want, "{q}");
        let batches: Vec<RecordBatch> = rdr.collect::<Result<_, _>>().unwrap();
        assert!(!batches.is_empty(), "{q}");
        for batch in batches {
            assert_eq!(batch.schema().as_ref(), &want, "{q}");
        }
    }
}
