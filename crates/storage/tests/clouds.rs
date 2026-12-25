//! The same database over each cloud: a bucket in memory with the ways that set one
//! apart from S3, as its documentation has them. Needs no bucket.

// The helpers below the tests fail the test they serve, as an assert would.
#![allow(clippy::unwrap_used)]

use bucketdb_storage::bucket::{Bucket, Cloud, Cond, Config, Get, Put};
use bucketdb_storage::gcs::Gcs;
use bucketdb_storage::r2::R2;
use bucketdb_storage::s3::S3;
use bucketdb_storage::{past, store, sync, vfs};
use rusqlite::Connection;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::io::{BufRead, BufReader, Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

/// How often R2 and Google take a write of a key: a second there, less here.
const TURN: Duration = Duration::from_millis(150);

#[derive(Clone)]
struct Object {
    path: String,
    generation: u64,
    body: Vec<u8>,
    at: String,
}

struct Fake {
    cloud: Cloud,
    /// Every version ever written, the newest last.
    kept: Mutex<Vec<Object>>,
    live: Mutex<HashMap<String, u64>>,
    written: Mutex<HashMap<String, Instant>>,
}

struct Request {
    method: String,
    path: String,
    query: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

struct Reply(u16, Vec<(&'static str, String)>, Vec<u8>);

impl Fake {
    fn start(cloud: Cloud) -> (Arc<Fake>, Arc<dyn Bucket>) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let cfg = Config {
            endpoint: format!("http://{}", listener.local_addr().unwrap()),
            bucket: "b".into(),
            region: "auto".into(),
            access_key: "k".into(),
            secret_key: "s".into(),
            session_token: None,
        };
        let fake = Arc::new(Fake {
            cloud,
            kept: Mutex::default(),
            live: Mutex::default(),
            written: Mutex::default(),
        });
        let f = fake.clone();
        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let f = f.clone();
                std::thread::spawn(move || f.serve(&stream.unwrap()));
            }
        });
        let bucket: Arc<dyn Bucket> = match cloud {
            Cloud::S3 => Arc::new(S3::new(cfg)),
            Cloud::R2 => Arc::new(R2::new(cfg)),
            Cloud::Gcs => Arc::new(Gcs::new(cfg, Some("p".into()))),
        };
        (fake, bucket)
    }

    /// One request per connection.
    fn serve(&self, mut stream: &TcpStream) {
        let mut r = BufReader::new(stream);
        let mut line = String::new();
        r.read_line(&mut line).unwrap();
        let mut words = line.split_whitespace();
        let (Some(method), Some(url)) = (words.next(), words.next()) else {
            return;
        };
        let (path, query) = url.split_once('?').unwrap_or((url, ""));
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
        let Reply(status, headers, body) = self.answer(Request {
            method: method.into(),
            path: path.into(),
            query: query.into(),
            headers,
            body,
        });
        let mut head = format!("HTTP/1.1 {status} x\r\nconnection: close\r\n");
        if status != 204 && status != 304 {
            head.push_str(&format!("content-length: {}\r\n", body.len()));
        }
        for (k, v) in headers {
            head.push_str(&format!("{k}: {v}\r\n"));
        }
        let _ = stream.write_all(&[head.as_bytes(), b"\r\n", &body].concat());
    }

    fn answer(&self, r: Request) -> Reply {
        let (own, other) = match self.cloud {
            Cloud::Gcs => ("x-goog-", "x-amz-"),
            _ => ("x-amz-", "x-goog-"),
        };
        let signed = r.headers.get("authorization").cloned().unwrap_or_default();
        let covered = |k: &String| signed.contains(k.as_str());
        if !r.headers.keys().filter(|k| k.starts_with(own)).all(covered)
            || r.headers.keys().any(|k| k.starts_with(other))
        {
            return Reply(403, vec![], b"SignatureDoesNotMatch".to_vec());
        }
        if r.path == "/b" {
            return self.bucket(&r);
        }
        let mut live = self.live.lock().unwrap();
        let mut kept = self.kept.lock().unwrap();
        let now = live.get(&r.path).copied();
        match r.method.as_str() {
            "PUT" => {
                let mut written = self.written.lock().unwrap();
                if self.cloud != Cloud::S3 && written.get(&r.path).is_some_and(|t| t.elapsed() < TURN) {
                    return Reply(429, vec![], b"slow down".to_vec());
                }
                let lost = if self.cloud == Cloud::Gcs {
                    // If-Match and If-None-Match are for reads: a write goes on without a word.
                    r.headers
                        .get("x-goog-if-generation-match")
                        .is_some_and(|g| g.parse::<u64>().unwrap() != now.unwrap_or(0))
                } else {
                    r.headers
                        .get("if-match")
                        .is_some_and(|t| Some(t) != now.map(etag).as_ref())
                        || (r.headers.contains_key("if-none-match") && now.is_some())
                };
                if lost {
                    return Reply(412, vec![], vec![]);
                }
                let generation = kept.len() as u64 + 1;
                written.insert(r.path.clone(), Instant::now());
                live.insert(r.path.clone(), generation);
                kept.push(Object {
                    path: r.path,
                    generation,
                    body: r.body,
                    at: chrono::Utc::now().to_rfc3339_opts(chrono::SecondsFormat::Micros, true),
                });
                Reply(200, self.names(generation), vec![])
            }
            "DELETE" => {
                live.remove(&r.path);
                Reply(204, vec![], vec![])
            }
            _ => {
                let wanted = match r.query.split_once('=') {
                    Some(("generation", g)) if self.cloud == Cloud::Gcs => Some(g.parse().unwrap()),
                    Some(("versionId", g)) if self.cloud == Cloud::S3 => Some(g.parse().unwrap()),
                    Some(_) => return Reply(400, vec![], vec![]),
                    None => now,
                };
                let Some(o) = kept.iter().find(|o| o.path == r.path && Some(o.generation) == wanted) else {
                    return Reply(404, vec![], vec![]);
                };
                if r.headers.get("if-none-match") == Some(&etag(o.generation)) {
                    return Reply(304, self.names(o.generation), vec![]);
                }
                let Some(range) = r.headers.get("range") else {
                    return Reply(200, self.names(o.generation), o.body.clone());
                };
                let (a, z) = range.trim_start_matches("bytes=").split_once('-').unwrap();
                let (a, z): (usize, usize) = (a.parse().unwrap(), z.parse().unwrap());
                let part = o.body[a..o.body.len().min(z + 1)].to_vec();
                Reply(206, self.names(o.generation), part)
            }
        }
    }

    /// A call on the bucket itself: made by whoever may, its versions listed.
    fn bucket(&self, r: &Request) -> Reply {
        if r.method == "PUT" {
            // The key is for objects, but on S3.
            return Reply(if self.cloud == Cloud::S3 { 200 } else { 403 }, vec![], vec![]);
        }
        let id = match (self.cloud, r.headers.get("x-goog-interop-list-objects-format")) {
            (Cloud::S3, _) | (Cloud::Gcs, Some(_)) => "VersionId",
            _ => return Reply(501, vec![], vec![]),
        };
        let prefix = r.query.split('&').find_map(|p| p.strip_prefix("prefix=")).unwrap();
        let prefix = prefix.replace("%2F", "/");
        let live = self.live.lock().unwrap();
        let mut xml = String::from("<ListVersionsResult><IsTruncated>false</IsTruncated>");
        for o in self.kept.lock().unwrap().iter() {
            let key = o.path.trim_start_matches("/b/");
            if key.starts_with(&prefix) {
                xml.push_str(&format!(
                    "<Version><Key>{key}</Key><{id}>{}</{id}><IsLatest>{}</IsLatest><LastModified>{}</LastModified><Size>{}</Size></Version>",
                    o.generation,
                    live.get(&o.path) == Some(&o.generation),
                    o.at,
                    o.body.len()
                ));
            }
        }
        xml.push_str("</ListVersionsResult>");
        Reply(200, vec![], xml.into_bytes())
    }

    fn names(&self, generation: u64) -> Vec<(&'static str, String)> {
        let mut out = vec![("etag", etag(generation))];
        if self.cloud == Cloud::Gcs {
            out.push(("x-goog-generation", generation.to_string()));
        }
        out
    }
}

fn etag(generation: u64) -> String {
    format!("\"e{generation}\"")
}

const CLOUDS: [Cloud; 3] = [Cloud::S3, Cloud::R2, Cloud::Gcs];

fn page(byte: u8) -> Vec<u8> {
    vec![byte; 4096]
}

fn open(bucket: &Arc<dyn Bucket>) -> store::RemoteDb {
    store::RemoteDb::open("db", bucket.clone(), store::Options::from_env()).unwrap()
}

/// Commits one page over the sidecar's snapshot.
fn commit(db: &store::RemoteDb, pgno: u64, byte: u8, count: u64) {
    let dirty = BTreeMap::from([(pgno, page(byte))]);
    let base = db.snapshot().unwrap();
    let done = db.commit(&base, &dirty, Some(&HashSet::new()), count).unwrap();
    assert!(done.is_some(), "the commit was told it lost");
}

fn read(db: &store::RemoteDb, pgno: u64) -> u8 {
    let mut out = page(0);
    db.read_page(&db.snapshot().unwrap(), pgno, &mut out).unwrap();
    out[0]
}

#[test]
fn a_put_lands_only_over_the_version_it_names() {
    for cloud in CLOUDS {
        let (_, bucket) = Fake::start(cloud);
        let done = |p: Put| match p {
            Put::Done { etag } => Some(etag),
            Put::PreconditionFailed { resent } => {
                assert!(!resent);
                None
            }
        };
        let put = |body: &[u8], cond: Cond<'_>| done(bucket.put("a/k", body, cond).unwrap());
        let first = put(b"1", Cond::IfNoneMatch).unwrap();
        assert!(
            put(b"x", Cond::IfNoneMatch).is_none(),
            "{cloud:?}: over one that is there"
        );
        let second = put(b"2", Cond::IfMatch(&first)).unwrap();
        assert!(
            put(b"x", Cond::IfMatch(&first)).is_none(),
            "{cloud:?}: over a version gone by"
        );

        // The tag a GET gives is as good as the PUT's.
        let Get::Found { body, etag } = bucket.get("a/k", None, Some(&first)).unwrap() else {
            panic!("{cloud:?}: the new version is not seen");
        };
        assert_eq!((body.as_slice(), &etag), (b"2".as_slice(), &second));
        assert!(matches!(
            bucket.get("a/k", None, Some(&etag)).unwrap(),
            Get::NotModified
        ));
        assert!(put(b"3", Cond::IfMatch(&etag)).is_some());
        bucket.delete("a/k").unwrap();
        assert!(matches!(bucket.get("a/k", None, None).unwrap(), Get::NotFound));
    }
}

/// Two sidecars, each writing pages of its own at once: over a condition the bucket
/// ignores, or an answer of 429 taken for a failure, some would be lost.
#[test]
fn commits_of_two_sidecars_all_land() {
    const EACH: u64 = 6;
    for cloud in CLOUDS {
        let (_, bucket) = Fake::start(cloud);
        sync::create(bucket.as_ref(), "db", 4).unwrap();
        commit(&open(&bucket), 2, 1, 2 + 2 * EACH);
        std::thread::scope(|s| {
            for side in 0..2 {
                let db = open(&bucket);
                s.spawn(move || {
                    for i in 0..EACH {
                        commit(&db, 3 + side * EACH + i, 10 + i as u8, 2 + 2 * EACH);
                    }
                });
            }
        });
        let db = open(&bucket);
        assert_eq!(db.snapshot().unwrap().manifest.version, 2 + 2 * EACH, "{cloud:?}");
        for side in 0..2 {
            for i in 0..EACH {
                assert_eq!(read(&db, 3 + side * EACH + i), 10 + i as u8, "{cloud:?}");
            }
        }
        let throttled = bucket.stats().throttled.load(Ordering::Relaxed);
        assert_eq!(throttled > 0, cloud != Cloud::S3, "{cloud:?}: {throttled}");
    }
}

#[test]
fn the_past_is_kept_where_the_cloud_keeps_versions() {
    for cloud in [Cloud::S3, Cloud::Gcs] {
        let (_, bucket) = Fake::start(cloud);
        sync::create(bucket.as_ref(), "db", 4).unwrap();
        let db = open(&bucket);
        commit(&db, 2, 1, 2);
        commit(&db, 2, 2, 2);
        let versions = past::versions(bucket.as_ref(), "db", 0).unwrap();
        let of: Vec<(u64, bool)> = versions.iter().map(|v| (v.version, v.latest)).collect();
        assert_eq!(of, [(3, true), (2, false), (1, false)], "{cloud:?}");
        let snap = past::at(bucket.as_ref(), "db", &versions[1].id).unwrap();
        let then = store::RemoteDb::open_pinned("db", bucket.clone(), store::Options::from_env(), snap).unwrap();
        assert_eq!((read(&then, 2), read(&db, 2)), (1, 2), "{cloud:?}");
    }
    let (_, r2) = Fake::start(Cloud::R2);
    let e = past::versions(r2.as_ref(), "db", 0).unwrap_err();
    assert!(e.to_string().contains("r2://b: R2 keeps no versions"), "{e}");
}

/// SQL on SQLite over each cloud, two connections writing by turns, through a
/// compaction; then the file as the bucket has it. One test: the VFS registers once.
#[test]
fn sqlite_runs_over_each_cloud() {
    let dir = std::env::temp_dir().join(format!("bucketdb-clouds-{}", std::process::id()));
    let _ = std::fs::remove_dir_all(&dir);
    std::fs::create_dir_all(&dir).unwrap();
    let names = CLOUDS.map(|c| c.scheme().to_string());
    let paths = vfs::placeholders(&dir, &names).unwrap();
    let buckets = CLOUDS.map(|c| Fake::start(c).1);
    let mut served = Vec::new();
    for (path, bucket) in paths.iter().zip(&buckets) {
        sync::create(bucket.as_ref(), "db", 4).unwrap();
        served.push((path.to_string_lossy().into_owned(), Arc::new(open(bucket))));
    }
    vfs::register(served.clone()).unwrap();
    for ((path, db), bucket) in served.iter().zip(&buckets) {
        let conns = [Connection::open(path).unwrap(), Connection::open(path).unwrap()];
        conns[0]
            .execute_batch("CREATE TABLE t (id INTEGER PRIMARY KEY, v TEXT)")
            .unwrap();
        for i in 0..8 {
            if i == 5 {
                db.compact().unwrap();
            }
            let n = conns[i % 2]
                .execute("INSERT INTO t (v) VALUES (?1)", [format!("row {i}")])
                .unwrap();
            assert_eq!(n, 1);
        }
        conns[0]
            .execute_batch("BEGIN; DELETE FROM t WHERE id = 1; ROLLBACK;")
            .unwrap();
        let out = dir.join("out.sqlite").to_string_lossy().into_owned();
        sync::export(bucket.as_ref(), "db", &out, 2).unwrap();
        let c = Connection::open(&out).unwrap();
        let rows: String = c
            .query_row("SELECT group_concat(v, ',' ORDER BY id) FROM t", [], |r| r.get(0))
            .unwrap();
        let want: Vec<String> = (0..8).map(|i| format!("row {i}")).collect();
        assert_eq!(rows, want.join(","), "{}", bucket.url());
        let ok: String = c.query_row("PRAGMA integrity_check", [], |r| r.get(0)).unwrap();
        assert_eq!(ok, "ok");
    }
    let _ = std::fs::remove_dir_all(&dir);
}
