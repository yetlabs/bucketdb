//! What a commit does when the bucket fails under it: an S3 in memory that refuses a
//! PUT, or applies it and loses the answer. Needs no bucket.

// The helpers below the tests fail the test they serve, as an assert would.
#![allow(clippy::unwrap_used)]

use bucketdb_storage::bucket::{Bucket, Config};
use bucketdb_storage::s3::S3;
use bucketdb_storage::{store, sync, vfs};
use rusqlite::Connection;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};

#[derive(Debug, Clone, Copy, PartialEq)]
enum Fault {
    /// 503, nothing written.
    Refuse,
    /// Written, and the connection closed without an answer.
    LoseAnswer,
}

/// One bucket in memory, over HTTP: GET (ranges, If-None-Match), conditional PUT, DELETE.
#[derive(Default)]
struct Fake {
    objects: Mutex<HashMap<String, (Vec<u8>, String)>>,
    /// The next PUT of a path containing the text fails so.
    fault: Mutex<Option<(&'static str, Fault)>>,
    requests: AtomicU64,
}

impl Fake {
    fn start() -> (Arc<Fake>, Arc<dyn Bucket>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let bucket = Arc::new(Fake::default());
        let b = bucket.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let b = b.clone();
                std::thread::spawn(move || b.answer(&stream.unwrap()));
            }
        });
        let client = S3::new(Config {
            endpoint,
            bucket: "b".into(),
            region: "us-east-1".into(),
            access_key: "k".into(),
            secret_key: "s".into(),
            session_token: None,
        });
        (bucket, Arc::new(client))
    }

    fn fail_next(&self, path: &'static str, fault: Fault) {
        *self.fault.lock().unwrap() = Some((path, fault));
    }

    fn fault_is_spent(&self) -> bool {
        self.fault.lock().unwrap().is_none()
    }

    /// One request per connection.
    fn answer(&self, stream: &TcpStream) {
        let mut r = BufReader::new(stream);
        let mut line = String::new();
        r.read_line(&mut line).unwrap();
        let mut words = line.split_whitespace();
        let (Some(method), Some(path)) = (words.next(), words.next()) else {
            return;
        };
        let mut headers = HashMap::new();
        loop {
            let mut h = String::new();
            r.read_line(&mut h).unwrap();
            let Some((k, v)) = h.trim_end().split_once(':') else {
                break;
            };
            headers.insert(k.to_ascii_lowercase(), v.trim().to_string());
        }
        let len = headers.get("content-length").map_or(0, |v| v.parse().unwrap());
        let mut body = vec![0u8; len];
        r.read_exact(&mut body).unwrap();
        let n = self.requests.fetch_add(1, Ordering::Relaxed);

        let mut fault = None;
        if method == "PUT" {
            let mut f = self.fault.lock().unwrap();
            if f.is_some_and(|(p, _)| path.contains(p)) {
                fault = f.take().map(|(_, f)| f);
            }
        }
        if fault == Some(Fault::Refuse) {
            return reply(stream, 503, "", &[]);
        }
        let (status, etag, out) = self.apply(method, path, &headers, body, n);
        if fault != Some(Fault::LoseAnswer) {
            reply(stream, status, &etag, &out);
        }
    }

    fn apply(
        &self,
        method: &str,
        path: &str,
        headers: &HashMap<String, String>,
        body: Vec<u8>,
        n: u64,
    ) -> (u16, String, Vec<u8>) {
        let mut objects = self.objects.lock().unwrap();
        let found = objects.get(path);
        let etag = found.map(|o| o.1.clone());
        match method {
            "PUT" => {
                let lost = headers.get("if-match").is_some_and(|m| Some(m) != etag.as_ref())
                    || (headers.contains_key("if-none-match") && etag.is_some());
                if lost {
                    return (412, String::new(), vec![]);
                }
                let etag = format!("\"{n}\"");
                objects.insert(path.into(), (body, etag.clone()));
                (200, etag, vec![])
            }
            "DELETE" => {
                objects.remove(path);
                (204, String::new(), vec![])
            }
            _ => {
                let Some((bytes, etag)) = found else {
                    return (404, String::new(), vec![]);
                };
                if headers.get("if-none-match") == Some(etag) {
                    return (304, etag.clone(), vec![]);
                }
                let Some(range) = headers.get("range") else {
                    return (200, etag.clone(), bytes.clone());
                };
                let (a, z) = range.trim_start_matches("bytes=").split_once('-').unwrap();
                let (a, z): (usize, usize) = (a.parse().unwrap(), z.parse().unwrap());
                (206, etag.clone(), bytes[a..bytes.len().min(z + 1)].to_vec())
            }
        }
    }
}

fn reply(mut stream: &TcpStream, status: u16, etag: &str, body: &[u8]) {
    let length = if status == 204 || status == 304 {
        String::new()
    } else {
        format!("content-length: {}\r\n", body.len())
    };
    let head = format!("HTTP/1.1 {status} x\r\n{length}etag: {etag}\r\nconnection: close\r\n\r\n");
    let _ = stream.write_all(&[head.as_bytes(), body].concat());
}

fn dir(name: &str) -> PathBuf {
    let d = std::env::temp_dir().join(format!("bucketdb-faults-{}-{name}", std::process::id()));
    let _ = std::fs::remove_dir_all(&d);
    std::fs::create_dir_all(&d).unwrap();
    d
}

fn open(s3: &Arc<dyn Bucket>, db: &str) -> store::RemoteDb {
    store::RemoteDb::open(db, s3.clone(), store::Options::from_env()).unwrap()
}

fn page(byte: u8) -> Vec<u8> {
    vec![byte; 4096]
}

/// Commits one page over the sidecar's snapshot.
fn put(db: &store::RemoteDb, pgno: u64, byte: u8, count: u64) {
    let base = db.snapshot().unwrap();
    let dirty = BTreeMap::from([(pgno, page(byte))]);
    let done = db.commit(&base, &dirty, Some(&HashSet::new()), count).unwrap();
    assert!(done.is_some(), "the commit was told it lost");
}

/// Page pgno as a sidecar that starts now reads it.
fn read(s3: &Arc<dyn Bucket>, db: &str, pgno: u64) -> u8 {
    let fresh = open(s3, db);
    let mut out = page(0);
    fresh.read_page(&fresh.snapshot().unwrap(), pgno, &mut out).unwrap();
    out[0]
}

#[test]
fn a_commit_whose_answer_was_lost_is_a_commit() {
    let (bucket, s3) = Fake::start();
    sync::create(s3.as_ref(), "db", 4).unwrap();
    let db = open(&s3, "db");
    put(&db, 2, 1, 4);
    bucket.fail_next("manifest.json", Fault::LoseAnswer);
    put(&db, 3, 2, 4);
    assert!(bucket.fault_is_spent());
    assert_eq!(db.snapshot().unwrap().manifest.version, 3);
    // Its segment is still there, and the next commit goes over it.
    assert_eq!(read(&s3, "db", 3), 2);
    put(&db, 4, 3, 4);
    assert_eq!((read(&s3, "db", 2), read(&s3, "db", 4)), (1, 3));
}

#[test]
fn a_compaction_whose_answer_was_lost_keeps_its_chunks() {
    let (bucket, s3) = Fake::start();
    sync::create(s3.as_ref(), "db", 4).unwrap();
    let db = open(&s3, "db");
    put(&db, 2, 1, 4);
    put(&db, 3, 2, 4);
    bucket.fail_next("manifest.json", Fault::LoseAnswer);
    assert!(db.compact().unwrap().is_some());
    assert!(bucket.fault_is_spent());
    assert_eq!((read(&s3, "db", 2), read(&s3, "db", 3)), (1, 2));
}

#[test]
fn a_race_lost_to_this_process_asks_nothing_of_the_bucket() {
    let (bucket, s3) = Fake::start();
    sync::create(s3.as_ref(), "db", 4).unwrap();
    let db = open(&s3, "db");
    put(&db, 2, 1, 4);
    let base = db.snapshot().unwrap();
    put(&db, 2, 2, 4);
    let before = bucket.requests.load(Ordering::Relaxed);
    let reads = HashSet::from([2]);
    let lost = db
        .commit(&base, &BTreeMap::from([(3, page(9))]), Some(&reads), 4)
        .unwrap();
    assert!(lost.is_none(), "it read a page since changed");
    assert_eq!(bucket.requests.load(Ordering::Relaxed), before);
    // One that read nothing of it is replayed over it.
    let done = db.commit(&base, &BTreeMap::from([(3, page(9))]), Some(&HashSet::new()), 4);
    assert!(done.unwrap().is_some());
    assert_eq!((read(&s3, "db", 2), read(&s3, "db", 3)), (2, 9));
}

/// Its version was folded and forgotten since, but nothing was sent twice: no doubt.
#[test]
fn a_sidecar_far_behind_loses_the_race() {
    let (_, s3) = Fake::start();
    sync::create(s3.as_ref(), "db", 4).unwrap();
    let (behind, db) = (open(&s3, "db"), open(&s3, "db"));
    let base = behind.snapshot().unwrap();
    for byte in 1..4 {
        put(&db, 2, byte, 4);
        db.compact().unwrap();
    }
    let dirty = BTreeMap::from([(2, page(9))]);
    assert!(
        behind
            .commit(&base, &dirty, Some(&HashSet::new()), 4)
            .unwrap()
            .is_none()
    );
    assert_eq!(read(&s3, "db", 2), 3);
}

#[test]
fn an_upload_whose_answer_was_lost_is_kept() {
    let (bucket, s3) = Fake::start();
    let d = dir("upload");
    let file = |n: &str| d.join(n).to_string_lossy().into_owned();
    let (a, b, out) = (file("a"), file("b"), file("out"));
    Connection::open(&a)
        .unwrap()
        .execute_batch("CREATE TABLE t (v); INSERT INTO t VALUES (1);")
        .unwrap();
    sync::import(s3.as_ref(), "db", &a, false, 4, 2).unwrap();
    std::fs::copy(&a, &b).unwrap();
    Connection::open(&b).unwrap().execute("UPDATE t SET v = 2", []).unwrap();
    let value = || -> i64 {
        sync::export(s3.as_ref(), "db", &out, 2).unwrap();
        let c = Connection::open(&out).unwrap();
        c.query_row("SELECT v FROM t", [], |r| r.get(0)).unwrap()
    };

    bucket.fail_next("manifest.json", Fault::LoseAnswer);
    sync::upsert(s3.as_ref(), "db", &a, &b).unwrap();
    assert!(bucket.fault_is_spent());
    assert_eq!(value(), 2);

    bucket.fail_next("manifest.json", Fault::LoseAnswer);
    sync::import(s3.as_ref(), "db", &a, true, 4, 2).unwrap();
    assert!(bucket.fault_is_spent());
    assert_eq!(value(), 1);
    let _ = std::fs::remove_dir_all(&d);
}

/// The VFS registers once per process, so one test drives SQLite through it.
#[test]
fn a_commit_the_bucket_refused_is_an_error() {
    let (bucket, s3) = Fake::start();
    sync::create(s3.as_ref(), "app", 4).unwrap();
    let d = dir("vfs");
    let paths = vfs::placeholders(&d, &["app".to_string()]).unwrap();
    let db = Arc::new(open(&s3, "app"));
    vfs::register(vec![(paths[0].to_string_lossy().into_owned(), db)]).unwrap();
    let c = Connection::open(&paths[0]).unwrap();
    c.execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v BLOB)")
        .unwrap();
    let count = |c: &Connection| -> i64 { c.query_row("SELECT count(*) FROM t", [], |r| r.get(0)).unwrap() };
    let code = |r: rusqlite::Result<()>| match r {
        Err(rusqlite::Error::SqliteFailure(f, _)) => f.extended_code,
        other => panic!("the commit answered {other:?}"),
    };

    for (i, object) in ["/seg/", "manifest.json"].into_iter().enumerate() {
        // On its own, then in a transaction.
        bucket.fail_next(object, Fault::Refuse);
        assert_eq!(
            code(c.execute_batch("INSERT INTO t (v) VALUES (1)")),
            vfs::COMMIT_UNKNOWN
        );
        assert_eq!(count(&c), i as i64);
        c.execute_batch("BEGIN; INSERT INTO t (v) VALUES (2);").unwrap();
        bucket.fail_next(object, Fault::Refuse);
        assert_eq!(code(c.execute_batch("COMMIT")), vfs::COMMIT_UNKNOWN);
        let _ = c.execute_batch("ROLLBACK");
        assert_eq!(count(&c), i as i64);
        // The connection goes on.
        c.execute_batch("INSERT INTO t (v) VALUES (3)").unwrap();
        assert_eq!(count(&c), i as i64 + 1);
    }

    // One too big for SQLite's cache commits at a sync, not as a batch.
    let big = "PRAGMA cache_size = 10; BEGIN;
        WITH n(i) AS (SELECT 1 UNION ALL SELECT i + 1 FROM n WHERE i < 200)
        INSERT INTO t (v) SELECT randomblob(3000) FROM n;";
    c.execute_batch(big).unwrap();
    bucket.fail_next("manifest.json", Fault::Refuse);
    assert_eq!(code(c.execute_batch("COMMIT")), vfs::COMMIT_UNKNOWN);
    let _ = c.execute_batch("ROLLBACK");
    assert_eq!(count(&c), 2);
    c.execute_batch(big).unwrap();
    c.execute_batch("COMMIT").unwrap();
    assert_eq!(count(&c), 202);
    let ok: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
    assert_eq!(ok, "ok");
    let _ = std::fs::remove_dir_all(&d);
}
