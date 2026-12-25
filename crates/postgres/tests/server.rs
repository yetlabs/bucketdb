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
    start_with(name, false)
}

fn start_with(name: &str, read_committed: bool) -> String {
    let path = std::env::temp_dir().join(format!("bucketdb-pg-{}-{name}.sqlite", std::process::id()));
    for suffix in ["", "-wal", "-shm"] {
        let _ = std::fs::remove_file(format!("{}{suffix}", path.display()));
    }
    // As over a bucket: a reader keeps its snapshot, and blocks no writer.
    let wal = rusqlite::Connection::open(&path).unwrap();
    wal.query_row("PRAGMA journal_mode = WAL", [], |_| Ok(())).unwrap();
    drop(wal);
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap().to_string();
    let cfg = Config {
        dbs: HashMap::from([("db".to_string(), path)]),
        password: None,
        // Counted over the tests that run at once.
        max_connections: 64,
        read_only: false,
        read_committed,
    };
    std::thread::spawn(move || serve(listener, Arc::new(cfg)));
    addr
}

struct Client(TcpStream);

/// What a simple query answered.
#[derive(Debug, Default)]
struct Answer {
    oids: Vec<u32>,
    params: Vec<u32>,
    rows: usize,
    /// The rows as psql -A prints them: cells between bars.
    text: Vec<String>,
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

    /// The types a prepared statement's parameters are described with.
    fn params(&mut self, sql: &str) -> Vec<u32> {
        let mut out = Vec::new();
        for (kind, body) in [
            (b'P', format!("\0{sql}\0\0\0")),
            (b'D', "S\0".to_string()),
            (b'S', String::new()),
        ] {
            out.push(kind);
            out.extend((body.len() as u32 + 4).to_be_bytes());
            out.extend(body.as_bytes());
        }
        self.0.write_all(&out).unwrap();
        let a = self.answer();
        assert_eq!(a.error, "", "{sql}");
        a.params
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
                b't' => {
                    a.params = body[2..]
                        .chunks(4)
                        .map(|c| u32::from_be_bytes(c.try_into().unwrap()))
                        .collect();
                }
                b'D' => {
                    a.rows += 1;
                    let mut cells = Vec::new();
                    let mut at = 2;
                    while at < len {
                        let n = i32::from_be_bytes(body[at..at + 4].try_into().unwrap());
                        at += 4;
                        let n = usize::try_from(n).unwrap_or(0);
                        cells.push(String::from_utf8_lossy(&body[at..at + n]).into_owned());
                        at += n;
                    }
                    a.text.push(cells.join("|"));
                }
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

/// A driver writes a value in the form of the type it is told: a time described as text
/// comes in the language's own form.
#[test]
fn parameters_have_the_type_of_their_column() {
    let mut c = Client::connect(&start("params"));
    c.query("CREATE TABLE t (i bigint PRIMARY KEY, s text, at timestamptz)");
    const INT8: u32 = 20;
    const TEXT: u32 = 25;
    const TIMESTAMPTZ: u32 = 1184;
    for (sql, want) in [
        (
            "SELECT s FROM t WHERE at < $1 AND i IN ($2, $3) LIMIT $4",
            vec![TIMESTAMPTZ, INT8, INT8, INT8],
        ),
        (
            "INSERT INTO t (i, s, at) VALUES ($1, $2, $3) ON CONFLICT (i) DO UPDATE SET at = $4, s = excluded.s",
            vec![INT8, TEXT, TIMESTAMPTZ, TIMESTAMPTZ],
        ),
        (
            "INSERT INTO t (i, at) SELECT i + 1, $1 FROM t WHERE i = $2",
            vec![TIMESTAMPTZ, INT8],
        ),
        (
            "UPDATE t SET at = CASE WHEN s = $1 THEN $2 ELSE COALESCE(at, $3) END",
            vec![TEXT, TIMESTAMPTZ, TIMESTAMPTZ],
        ),
    ] {
        assert_eq!(c.params(sql), want, "{sql}");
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

/// Runs each query and compares what it answers with what Postgres 17 does.
fn check(c: &mut Client, cases: &[(&str, &str)]) {
    for (sql, want) in cases {
        let a = c.query(sql);
        assert_eq!(a.error, "", "{sql}");
        assert_eq!(a.text.join("\n"), *want, "{sql}");
    }
}

fn setup(c: &mut Client, sqls: &[&str]) {
    for sql in sqls {
        assert_eq!(c.query(sql).error, "", "{sql}");
    }
}

#[test]
fn distinct_on_and_order_of_nulls() {
    let mut c = Client::connect(&start("distinct"));
    setup(
        &mut c,
        &[
            "CREATE TABLE m (id bigserial PRIMARY KEY, thread int NOT NULL, body text, at timestamptz)",
            "INSERT INTO m (thread, body, at) VALUES (1, 'a', '2026-01-01'), (1, 'b', '2026-01-03'),
             (2, 'c', '2026-01-02'), (2, null, null), (3, 'e', '2026-01-01')",
        ],
    );
    check(
        &mut c,
        &[
            (
                "SELECT DISTINCT ON (thread) * FROM m WHERE thread IN (1, 3) ORDER BY thread, at DESC, id DESC",
                "2|1|b|2026-01-03 00:00:00\n5|3|e|2026-01-01 00:00:00",
            ),
            // NULL is the largest: first in DESC.
            (
                "SELECT DISTINCT ON (thread) id FROM m ORDER BY thread, at DESC",
                "2\n4\n5",
            ),
            (
                "SELECT DISTINCT ON (x.thread) x.body AS b, x.thread FROM m x ORDER BY x.thread DESC, x.at",
                "e|3\nc|2\na|1",
            ),
            (
                "SELECT count(*) FROM (SELECT DISTINCT ON (thread) * FROM m ORDER BY thread, id) l WHERE body = 'c'",
                "1",
            ),
            ("SELECT id FROM m ORDER BY body", "1\n2\n3\n5\n4"),
            ("SELECT id FROM m ORDER BY body DESC LIMIT 2", "4\n5"),
            ("SELECT id FROM m ORDER BY body NULLS FIRST LIMIT 1", "4"),
        ],
    );
    assert_eq!(
        c.query("SELECT DISTINCT ON (thread) * FROM m ORDER BY thread").oids,
        [20, 20, 25, 1184]
    );
}

#[test]
fn json_operators() {
    let mut c = Client::connect(&start("json"));
    setup(
        &mut c,
        &[
            "CREATE TABLE p (id int PRIMARY KEY, f jsonb NOT NULL DEFAULT '[]', o jsonb)",
            r#"INSERT INTO p VALUES (1, '["escrow","verified"]', '{"a":{"b":[1,2]},"t":true,"s":"x"}'), (2, '[]', null)"#,
            "UPDATE p SET f = f - 'escrow' WHERE f ? 'escrow'",
        ],
    );
    check(
        &mut c,
        &[
            ("SELECT f FROM p ORDER BY id", "[\"verified\"]\n[]"),
            ("SELECT id FROM p WHERE f @> '[\"verified\"]'::jsonb", "1"),
            (
                "SELECT coalesce((SELECT q.f FROM p q WHERE q.id = 9), '[]'::jsonb) @> '[\"x\"]'::jsonb, '[1]'::jsonb <@ '[1,2]'",
                "f|t",
            ),
            (
                "SELECT o->>'t', o->>'s', o#>>'{a,b,1}', o->'a' FROM p WHERE id = 1",
                "true|x|2|{\"b\":[1,2]}",
            ),
            (
                "SELECT f ?| ARRAY['verified','z'], f ?& '{verified,z}' FROM p WHERE id = 1",
                "t|f",
            ),
            (
                "SELECT f || '[\"n\"]'::jsonb, 'a' || 'b' FROM p WHERE id = 2",
                "[\"n\"]|ab",
            ),
            ("SELECT jsonb_set('{\"a\":1}'::jsonb, '{b}', '2')", "{\"a\":1,\"b\":2}"),
            (
                "SELECT replace(f::text, 'verified', 'v')::jsonb FROM p WHERE id = 1",
                "[\"v\"]",
            ),
        ],
    );
    assert!(c.query("SELECT 'nope'::jsonb").error.contains("22P02"));
}

#[test]
fn text_and_times() {
    let mut c = Client::connect(&start("text"));
    setup(&mut c, &["CREATE EXTENSION IF NOT EXISTS unaccent"]);
    check(
        &mut c,
        &[
            (
                "SELECT lower('ÁFRICA'), 'África' ILIKE 'á%', unaccent(lower('SÃO')), public.unaccent('é')",
                "áfrica|t|sao|e",
            ),
            // The backslash escapes without being told.
            (r"SELECT '50% off' LIKE '50\%%', '500' LIKE '50\%%'", "t|f"),
            (
                "SELECT greatest(null, 2, 1), least(3, null), greatest('a', 'b')",
                "2|3|b",
            ),
            (
                "SELECT date_trunc('hour', timestamptz '2026-01-02 03:04:05-03')",
                "2026-01-02 06:00:00",
            ),
            (
                "SELECT '2026-01-31'::timestamptz + interval '1 month', timestamp '2026-01-02' - timestamp '2026-01-01'",
                "2026-02-28 00:00:00|1 day",
            ),
            (
                "SELECT now() - interval '1 day' < now(), extract(year FROM date '2026-05-06'), '2026-05-06 10:00'::date",
                "t|2026|2026-05-06",
            ),
            (
                "SELECT percentile_cont(0.5) WITHIN GROUP (ORDER BY x) FROM (VALUES (1), (2), (10), (null)) v (x)",
                "2",
            ),
            (
                "SELECT percentile_disc(0.5) WITHIN GROUP (ORDER BY x DESC) FROM (VALUES (1), (2)) v (x)",
                "2",
            ),
            ("SELECT string_agg(x, ',') FROM (VALUES ('a'), ('b')) v (x)", "a,b"),
            ("SELECT 1 = 2, true, not true, 1 IN (1, 2), null IS NULL", "f|t|f|t|t"),
        ],
    );
    assert_eq!(
        c.query("SELECT 1, 1 = 1, now(), 2.5, 1 + 1").oids,
        [23, 16, 1184, 1700, 23]
    );
    setup(
        &mut c,
        &["CREATE TABLE u (id uuid PRIMARY KEY, at timestamptz, ok boolean)"],
    );
    setup(
        &mut c,
        &[
            "INSERT INTO u (id, at, ok) VALUES ('A0000000-0000-4000-8000-000000000001', '2026-01-01 10:00:00-03', 'yes')",
        ],
    );
    check(
        &mut c,
        &[(
            "SELECT * FROM u WHERE at = '2026-01-01T13:00:00Z'",
            "a0000000-0000-4000-8000-000000000001|2026-01-01 13:00:00|t",
        )],
    );
    assert!(c.query("SELECT * FROM u WHERE id = 'nope'").error.contains("22P02"));
    assert!(
        c.query("INSERT INTO u (id, at) VALUES (gen_random_uuid(), 'soon')")
            .error
            .contains("22007")
    );
}

#[test]
fn sequences_and_functions() {
    let addr = start("sequences");
    let mut c = Client::connect(&addr);
    setup(
        &mut c,
        &[
            "CREATE TABLE auto (id bigserial PRIMARY KEY)",
            "CREATE SEQUENCE IF NOT EXISTS dps",
            "CREATE SEQUENCE IF NOT EXISTS dps",
            "CREATE SEQUENCE few START WITH 5 INCREMENT BY 2 MAXVALUE 8",
            "CREATE OR REPLACE FUNCTION fold(text) RETURNS text LANGUAGE sql IMMUTABLE STRICT PARALLEL SAFE
             AS $$ SELECT lower(public.unaccent('public.unaccent'::regdictionary, $1)) $$",
            "CREATE FUNCTION add(a int, b int) RETURNS int LANGUAGE sql AS 'SELECT a + $2'",
            "CREATE TABLE s (id int PRIMARY KEY, name text, city text)",
            "INSERT INTO s VALUES (1, 'Sebo Árvore', null)",
        ],
    );
    assert!(c.query("CREATE SEQUENCE dps").error.contains("42P07"));
    let column = "ALTER TABLE s ADD COLUMN IF NOT EXISTS search text
                  GENERATED ALWAYS AS (fold(coalesce(name, '') || ' ' || coalesce(city, ''))) STORED";
    setup(
        &mut c,
        &[
            column,
            column,
            "CREATE INDEX IF NOT EXISTS s_trgm ON s USING gin (search gin_trgm_ops)",
            "ALTER TABLE s ADD COLUMN a int DEFAULT 1, ADD COLUMN b text",
        ],
    );
    check(
        &mut c,
        &[
            ("SELECT nextval('dps')", "1"),
            ("SELECT nextval('public.dps'), currval('dps')", "2|2"),
            ("SELECT nextval('few')", "5"),
            ("SELECT nextval('few')", "7"),
            ("SELECT setval('dps', 10)", "10"),
            // A serial key's own sequence, as pg_dump sets it.
            ("SELECT pg_catalog.setval('public.auto_id_seq', 7, true)", "7"),
            ("SELECT fold('ÇA'), fold(null), add(1, 2) + add(3, 4)", "ca||10"),
            ("SELECT search, a FROM s WHERE search LIKE '%arvore%'", "sebo arvore |1"),
            (
                "SELECT column_name FROM information_schema.columns WHERE table_name = 's' ORDER BY ordinal_position",
                "id\nname\ncity\nsearch\na\nb",
            ),
            ("SELECT count(*) FROM pg_class WHERE relname LIKE 'bucketdb%'", "0"),
        ],
    );
    assert!(c.query("SELECT nextval('few')").error.contains("2200H"));
    assert!(c.query("SELECT nextval('nope')").error.contains("42P01"));
    // Another session takes the next, and none twice.
    let ids: Vec<_> = (0..4)
        .map(|_| {
            let addr = addr.clone();
            std::thread::spawn(move || {
                let mut c = Client::connect(&addr);
                (0..10)
                    .map(|_| c.query("SELECT nextval('dps')").text.remove(0))
                    .collect::<Vec<_>>()
            })
        })
        .flat_map(|t| t.join().unwrap())
        .collect();
    assert_eq!(ids.iter().collect::<std::collections::HashSet<_>>().len(), 40);
    setup(
        &mut c,
        &[
            "DROP SEQUENCE dps",
            "DROP SEQUENCE IF EXISTS dps",
            "DROP FUNCTION fold(text)",
        ],
    );
    assert!(
        c.query("CREATE FUNCTION g() RETURNS int LANGUAGE plpgsql AS 'BEGIN END'")
            .error
            .contains("0A000")
    );
}

#[test]
fn writes_with_an_alias() {
    let mut c = Client::connect(&start("alias"));
    setup(
        &mut c,
        &[
            "CREATE TABLE q (id int PRIMARY KEY, name text)",
            "CREATE TABLE a (id int PRIMARY KEY, queue_id int, name text)",
            "INSERT INTO q VALUES (1, 'x'), (2, 'y')",
            "INSERT INTO a VALUES (1, null, 'x'), (2, null, 'y'), (3, null, 'z')",
            "UPDATE a t SET queue_id = q.id FROM q WHERE t.queue_id IS NULL AND q.name = t.name",
            "UPDATE a t SET name = upper(t.name) WHERE t.id = 3",
            "DELETE FROM a t USING q WHERE q.id = t.queue_id AND q.name = 'y'",
        ],
    );
    check(
        &mut c,
        &[
            ("SELECT * FROM a ORDER BY id", "1|1|x\n3||Z"),
            ("DELETE FROM a t WHERE t.id = 3 RETURNING t.id, t.name", "3|Z"),
            (
                "INSERT INTO q SELECT id, name FROM a ON CONFLICT (id) DO UPDATE SET name = 'again' RETURNING q.*",
                "1|again",
            ),
            ("TRUNCATE a, q", ""),
            ("SELECT (SELECT count(*) FROM a) + (SELECT count(*) FROM q)", "0"),
        ],
    );
}

#[test]
fn read_committed_sees_what_others_commit() {
    let addr = start_with("rc", true);
    let (mut a, mut b) = (Client::connect(&addr), Client::connect(&addr));
    setup(
        &mut a,
        &[
            "CREATE TABLE t (v int)",
            "INSERT INTO t VALUES (1)",
            "BEGIN",
            "SAVEPOINT s",
        ],
    );
    check(&mut a, &[("SELECT v FROM t", "1")]);
    setup(&mut b, &["UPDATE t SET v = v + 1"]);
    // No 40001: the update runs over b's, and the savepoint is still there.
    check(&mut a, &[("SELECT v FROM t", "2")]);
    setup(&mut a, &["UPDATE t SET v = v + 1", "ROLLBACK TO SAVEPOINT s"]);
    check(&mut a, &[("SELECT v FROM t", "2")]);
    setup(&mut a, &["UPDATE t SET v = v + 1", "COMMIT"]);
    check(&mut b, &[("SELECT v FROM t", "3")]);

    // One that asks for more keeps its snapshot, and loses.
    setup(&mut a, &["BEGIN ISOLATION LEVEL SERIALIZABLE"]);
    check(&mut a, &[("SELECT v FROM t", "3")]);
    setup(&mut b, &["UPDATE t SET v = 9"]);
    check(&mut a, &[("SELECT v FROM t", "3")]);
    assert!(a.query("UPDATE t SET v = 4").error.contains("40001"));
    setup(&mut a, &["ROLLBACK"]);
}

#[test]
fn for_update_holds_the_rows() {
    let addr = start("forupdate");
    let (mut a, mut b) = (Client::connect(&addr), Client::connect(&addr));
    setup(&mut a, &["CREATE TABLE t (v int)", "INSERT INTO t VALUES (1)", "BEGIN"]);
    check(&mut a, &[("SELECT v FROM t FOR UPDATE", "1")]);
    let waiting = std::thread::spawn(move || {
        setup(&mut b, &["BEGIN"]);
        let v = b.query("SELECT v FROM t FOR UPDATE").text;
        (v, b.query("COMMIT").tag)
    });
    std::thread::sleep(Duration::from_millis(300));
    assert!(!waiting.is_finished(), "it did not wait");
    setup(&mut a, &["UPDATE t SET v = 2", "COMMIT"]);
    assert_eq!(waiting.join().unwrap(), (vec!["2".to_string()], "COMMIT".to_string()));
}
