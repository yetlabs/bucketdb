//! The server over TCP, on a plain SQLite file (no bucket): the types of a select
//! list's expressions, and a write that waits for another's lock.

#![allow(clippy::unwrap_used)]

use bucketdb_postgres::{Config, serve};
use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::sync::Arc;
use std::time::Duration;

fn start(name: &str) -> String {
    let path = std::env::temp_dir().join(format!("bucketdb-pg-{}-{name}.sqlite", std::process::id()));
    let _ = std::fs::remove_file(&path);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let cfg = Config {
        dbs: HashMap::from([("db".to_string(), path)]),
        password: None,
        max_connections: 8,
        read_only: false,
    };
    std::thread::spawn(move || serve(listener, Arc::new(cfg)));
    addr
}

struct Client(TcpStream);

/// What a simple query answered.
#[derive(Debug, Default)]
struct Answer {
    oids: Vec<u32>,
    rows: usize,
    tag: String,
    error: String,
}

impl Client {
    fn connect(addr: &str) -> Client {
        let mut c = Client(TcpStream::connect(addr).unwrap());
        let body = b"\0\x03\0\0user\0u\0database\0db\0\0";
        c.0.write_all(&(body.len() as u32 + 4).to_be_bytes()).unwrap();
        c.0.write_all(body).unwrap();
        c.answer();
        c
    }

    fn query(&mut self, sql: &str) -> Answer {
        self.0.write_all(b"Q").unwrap();
        self.0.write_all(&(sql.len() as u32 + 5).to_be_bytes()).unwrap();
        self.0.write_all(sql.as_bytes()).unwrap();
        self.0.write_all(b"\0").unwrap();
        self.answer()
    }

    /// Reads until ReadyForQuery.
    fn answer(&mut self) -> Answer {
        let mut a = Answer::default();
        loop {
            let mut head = [0u8; 5];
            self.0.read_exact(&mut head).unwrap();
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize - 4;
            let mut body = vec![0u8; len];
            self.0.read_exact(&mut body).unwrap();
            match head[0] {
                b'T' => {
                    let mut at = 2;
                    while at < len {
                        at += body[at..].iter().position(|&b| b == 0).unwrap() + 1 + 6;
                        a.oids.push(u32::from_be_bytes(body[at..at + 4].try_into().unwrap()));
                        at += 12;
                    }
                }
                b'D' => a.rows += 1,
                b'C' => a.tag = String::from_utf8_lossy(&body[..len - 1]).into_owned(),
                b'E' => a.error = String::from_utf8_lossy(&body).replace('\0', " "),
                b'Z' => return a,
                _ => {}
            }
        }
    }
}

#[test]
fn expressions_have_types() {
    let mut c = Client::connect(&start("types"));
    c.query("CREATE TABLE t (i int, b bigint, n numeric(12,2), f float8, s text, at timestamptz)");
    c.query("INSERT INTO t (i, b, n, f, s) VALUES (1, 2, 3.5, 4.5, 'x')");
    const INT8: u32 = 20;
    const TEXT: u32 = 25;
    const FLOAT8: u32 = 701;
    const TIMESTAMPTZ: u32 = 1184;
    const NUMERIC: u32 = 1700;
    for (list, want) in [
        ("count(*), count(s) AS n", vec![INT8, INT8]),
        ("sum(i), sum(t.b), sum(n), sum(f)", vec![INT8, INT8, NUMERIC, FLOAT8]),
        ("avg(i), avg(f)", vec![NUMERIC, FLOAT8]),
        ("min(i), max(s), max(at)", vec![INT8, TEXT, TIMESTAMPTZ]),
        ("coalesce(sum(b), 0), sum(b)::bigint", vec![INT8, INT8]),
        ("max(i)::text, max(s)::numeric, sum(s)", vec![TEXT, NUMERIC, TEXT]),
    ] {
        let a = c.query(&format!("SELECT {list} FROM t"));
        assert_eq!((a.oids, a.rows), (want, 1), "{list}: {}", a.error);
    }
}

#[test]
fn a_write_in_a_transaction_waits_for_the_lock() {
    let addr = start("lock");
    let (mut a, mut b) = (Client::connect(&addr), Client::connect(&addr));
    a.query("CREATE TABLE t (v int)");
    a.query("INSERT INTO t (v) VALUES (1)");
    // Both read first: SQLite would refuse the second writer at once.
    for c in [&mut a, &mut b] {
        c.query("BEGIN");
        assert_eq!(c.query("SELECT v FROM t").rows, 1);
    }
    assert_eq!(a.query("UPDATE t SET v = 2").tag, "UPDATE 1");
    let waiting = std::thread::spawn(move || {
        let first = b.query("UPDATE t SET v = 3 RETURNING v");
        (first, b.query("COMMIT"))
    });
    std::thread::sleep(Duration::from_millis(300));
    assert!(!waiting.is_finished(), "it did not wait");
    a.query("ROLLBACK");
    let (update, commit) = waiting.join().unwrap();
    assert_eq!((update.rows, update.error.as_str()), (1, ""));
    assert_eq!(commit.tag, "COMMIT");
}
