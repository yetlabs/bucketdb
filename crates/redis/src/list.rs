//! Lists: a key's items live in `bucketdb_kv_list`, in the order of a position that
//! grows both ways from zero, so a push or a pop at either end touches one row. Its
//! type and expiry are in its row of `bucketdb_kv`, as a hash's are. A list left with
//! no items is deleted.
//!
//! BLPOP and BRPOP here pop what there is; waiting for more is the server's part.

use crate::cmd::{Error, NOT_INT, Store, WRONGTYPE, drop_parts, entry, fail, int, upper};
use crate::resp::Reply;
use rusqlite::{Connection, OptionalExtension, params};

pub(crate) const LIST: i64 = 2;

/// Whether key is a live list (false: there is no such key); WRONGTYPE when it is
/// another type.
fn live(c: &Connection, key: &[u8], now: i64) -> Result<bool, Error> {
    match entry(c, key, now)? {
        None => Ok(false),
        Some(e) if e.kind == LIST => Ok(true),
        Some(_) => fail(WRONGTYPE),
    }
}

/// Whether any of the keys has an item to pop.
///
/// # Errors
///
/// WRONGTYPE when a key before that one is no list, or SQLite's.
pub(crate) fn ready(c: &Connection, keys: &[Vec<u8>], now: i64) -> Result<bool, Error> {
    for key in keys {
        if live(c, key, now)? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn create(c: &Connection, key: &[u8], now: i64) -> Result<(), Error> {
    if live(c, key, now)? {
        return Ok(());
    }
    drop_parts(c, key)?;
    c.prepare_cached(
        "INSERT INTO bucketdb_kv (key, type, value, expires_at) VALUES (?1, 2, x'', NULL)
         ON CONFLICT (key) DO UPDATE SET type = 2, value = x'', expires_at = NULL",
    )?
    .execute([key])?;
    Ok(())
}

pub(crate) fn drop_items(c: &Connection, key: &[u8]) -> rusqlite::Result<()> {
    c.prepare_cached("DELETE FROM bucketdb_kv_list WHERE key = ?1")?
        .execute([key])?;
    Ok(())
}

pub(crate) fn len(c: &Connection, key: &[u8]) -> rusqlite::Result<i64> {
    c.prepare_cached("SELECT count(*) FROM bucketdb_kv_list WHERE key = ?1")?
        .query_row([key], |r| r.get(0))
}

fn push(c: &Connection, key: &[u8], value: &[u8], left: bool) -> rusqlite::Result<()> {
    c.prepare_cached(if left {
        "INSERT INTO bucketdb_kv_list (key, pos, value)
         SELECT ?1, coalesce(min(pos), 0) - 1, ?2 FROM bucketdb_kv_list WHERE key = ?1"
    } else {
        "INSERT INTO bucketdb_kv_list (key, pos, value)
         SELECT ?1, coalesce(max(pos), 0) + 1, ?2 FROM bucketdb_kv_list WHERE key = ?1"
    })?
    .execute([key, value])?;
    Ok(())
}

/// Takes the item at an end; the key goes with its last one.
fn pop(c: &Connection, key: &[u8], left: bool) -> rusqlite::Result<Option<Vec<u8>>> {
    let value = c
        .prepare_cached(if left {
            "DELETE FROM bucketdb_kv_list WHERE key = ?1
             AND pos = (SELECT min(pos) FROM bucketdb_kv_list WHERE key = ?1) RETURNING value"
        } else {
            "DELETE FROM bucketdb_kv_list WHERE key = ?1
             AND pos = (SELECT max(pos) FROM bucketdb_kv_list WHERE key = ?1) RETURNING value"
        })?
        .query_row([key], |r| r.get(0))
        .optional()?;
    drop_empty(c, key)?;
    Ok(value)
}

fn drop_empty(c: &Connection, key: &[u8]) -> rusqlite::Result<()> {
    c.prepare_cached(
        "DELETE FROM bucketdb_kv WHERE key = ?1 AND NOT EXISTS (SELECT 1 FROM bucketdb_kv_list WHERE key = ?1)",
    )?
    .execute([key])?;
    Ok(())
}

/// count items from the one at index from: position and value.
pub(crate) fn items(c: &Connection, key: &[u8], from: i64, count: i64) -> rusqlite::Result<Vec<(i64, Vec<u8>)>> {
    c.prepare_cached("SELECT pos, value FROM bucketdb_kv_list WHERE key = ?1 ORDER BY pos LIMIT ?3 OFFSET ?2")?
        .query_map(params![key, from, count], |r| Ok((r.get(0)?, r.get(1)?)))?
        .collect()
}

fn number(arg: &[u8]) -> Result<i64, Error> {
    int(arg).map_or_else(|| fail(NOT_INT), Ok)
}

/// Redis' start and stop, from the end when negative, as (first, count).
fn span(start: i64, stop: i64, n: i64) -> (i64, i64) {
    let at = |i: i64| if i < 0 { n.saturating_add(i) } else { i };
    let (first, last) = (at(start).max(0), at(stop).min(n - 1));
    (first, (last - first + 1).max(0))
}

/// LEFT or RIGHT, whether it is the first.
fn side(arg: &[u8]) -> Result<bool, Error> {
    match upper(arg).as_str() {
        "LEFT" => Ok(true),
        "RIGHT" => Ok(false),
        _ => fail("ERR syntax error"),
    }
}

fn shift(s: &mut impl Store, from: &[u8], to: &[u8], (left, to_left): (bool, bool)) -> Result<Reply, Error> {
    s.write(&mut |c, now| {
        if !live(c, from, now)? {
            return Ok(Reply::Nil);
        }
        live(c, to, now)?;
        let Some(v) = pop(c, from, left)? else {
            return Ok(Reply::Nil);
        };
        create(c, to, now)?;
        push(c, to, &v, to_left)?;
        Ok(Reply::Bulk(v))
    })
}

/// Runs a list command, None when the name is not one. Arity is checked already.
pub(crate) fn run(s: &mut impl Store, name: &str, args: &[Vec<u8>]) -> Option<Result<Reply, Error>> {
    let key = args.first()?;
    Some(match name {
        "LPUSH" | "RPUSH" | "LPUSHX" | "RPUSHX" => s.write(&mut |c, now| {
            if name.ends_with('X') && !live(c, key, now)? {
                return Ok(Reply::Int(0));
            }
            create(c, key, now)?;
            for v in &args[1..] {
                push(c, key, v, name.starts_with('L'))?;
            }
            Ok(Reply::Int(len(c, key)?))
        }),
        "LPOP" | "RPOP" => {
            let count = match args.get(1).map(|n| int(n)) {
                None => None,
                Some(Some(n)) if n >= 0 => Some(n),
                Some(_) => return Some(fail("ERR value is out of range, must be positive")),
            };
            s.write(&mut |c, now| {
                if !live(c, key, now)? {
                    return Ok(if count.is_some() { Reply::NilArray } else { Reply::Nil });
                }
                let left = name == "LPOP";
                let Some(n) = count else {
                    return Ok(Reply::bulk_or_nil(pop(c, key, left)?));
                };
                let mut out = Vec::new();
                while (out.len() as i64) < n
                    && let Some(v) = pop(c, key, left)?
                {
                    out.push(Reply::Bulk(v));
                }
                Ok(Reply::Array(out))
            })
        }
        // The last argument is how long to wait.
        "BLPOP" | "BRPOP" => s.write(&mut |c, now| {
            for key in &args[..args.len() - 1] {
                if live(c, key, now)?
                    && let Some(v) = pop(c, key, name == "BLPOP")?
                {
                    return Ok(Reply::Array(vec![Reply::Bulk(key.clone()), Reply::Bulk(v)]));
                }
            }
            Ok(Reply::NilArray)
        }),
        "RPOPLPUSH" => shift(s, key, &args[1], (false, true)),
        "LMOVE" => match (side(&args[2]), side(&args[3])) {
            (Ok(from), Ok(to)) => shift(s, key, &args[1], (from, to)),
            (Err(e), _) | (_, Err(e)) => Err(e),
        },
        "LLEN" => s.read(&mut |c, now| Ok(Reply::Int(if live(c, key, now)? { len(c, key)? } else { 0 }))),
        "LRANGE" => s.read(&mut |c, now| {
            let (start, stop) = (number(&args[1])?, number(&args[2])?);
            if !live(c, key, now)? {
                return Ok(Reply::Array(vec![]));
            }
            let (from, count) = span(start, stop, len(c, key)?);
            Ok(Reply::Array(
                items(c, key, from, count)?
                    .into_iter()
                    .map(|(_, v)| Reply::Bulk(v))
                    .collect(),
            ))
        }),
        "LINDEX" => s.read(&mut |c, now| {
            let i = number(&args[1])?;
            if !live(c, key, now)? {
                return Ok(Reply::Nil);
            }
            let i = if i < 0 { len(c, key)?.saturating_add(i) } else { i };
            let found = if i < 0 { None } else { items(c, key, i, 1)?.pop() };
            Ok(Reply::bulk_or_nil(found.map(|(_, v)| v)))
        }),
        "LSET" => s.write(&mut |c, now| {
            let i = number(&args[1])?;
            if !live(c, key, now)? {
                return fail("ERR no such key");
            }
            let i = if i < 0 { len(c, key)?.saturating_add(i) } else { i };
            let found = if i < 0 { None } else { items(c, key, i, 1)?.pop() };
            let Some((pos, _)) = found else {
                return fail("ERR index out of range");
            };
            c.prepare_cached("UPDATE bucketdb_kv_list SET value = ?3 WHERE key = ?1 AND pos = ?2")?
                .execute(params![key, pos, args[2]])?;
            Ok(Reply::ok())
        }),
        // count > 0: from the first; < 0: from the last; 0: all of them.
        "LREM" => s.write(&mut |c, now| {
            let count = number(&args[1])?;
            if !live(c, key, now)? {
                return Ok(Reply::Int(0));
            }
            let order = if count < 0 { "DESC" } else { "ASC" };
            let limit = if count == 0 { -1 } else { count.saturating_abs() };
            let n = c
                .prepare_cached(&format!(
                    "DELETE FROM bucketdb_kv_list WHERE key = ?1 AND pos IN (
                       SELECT pos FROM bucketdb_kv_list WHERE key = ?1 AND value = ?2 ORDER BY pos {order} LIMIT ?3)"
                ))?
                .execute(params![key, args[2], limit])?;
            drop_empty(c, key)?;
            Ok(Reply::Int(n as i64))
        }),
        "LTRIM" => s.write(&mut |c, now| {
            let (start, stop) = (number(&args[1])?, number(&args[2])?);
            if live(c, key, now)? {
                let (from, count) = span(start, stop, len(c, key)?);
                c.prepare_cached(
                    "DELETE FROM bucketdb_kv_list WHERE key = ?1 AND pos NOT IN (
                       SELECT pos FROM bucketdb_kv_list WHERE key = ?1 ORDER BY pos LIMIT ?3 OFFSET ?2)",
                )?
                .execute(params![key, from, count])?;
                drop_empty(c, key)?;
            }
            Ok(Reply::ok())
        }),
        _ => return None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::cmd::tests::{bulk, cmd, mem};

    fn all(items: &[&str]) -> Reply {
        Reply::Array(items.iter().map(|i| bulk(i)).collect())
    }

    #[test]
    fn both_ends() {
        let s = &mut mem();
        assert_eq!(cmd(s, "RPUSH l b c"), Reply::Int(2));
        assert_eq!(cmd(s, "LPUSH l a z"), Reply::Int(4));
        assert_eq!(cmd(s, "LRANGE l 0 -1"), all(&["z", "a", "b", "c"]));
        assert_eq!(cmd(s, "LRANGE l -2 9"), all(&["b", "c"]));
        assert_eq!(cmd(s, "LRANGE l 3 1"), all(&[]));
        assert_eq!(cmd(s, "LPOP l"), bulk("z"));
        assert_eq!(cmd(s, "RPOP l 2"), all(&["c", "b"]));
        assert_eq!(cmd(s, "TYPE l"), Reply::Simple("list".into()));
        assert_eq!(cmd(s, "BRPOP no l 5"), all(&["l", "a"]));
        // The last item takes the key with it.
        assert_eq!(cmd(s, "EXISTS l"), Reply::Int(0));
        assert_eq!(cmd(s, "BLPOP l 5"), Reply::NilArray);
        assert_eq!(cmd(s, "RPOP l"), Reply::Nil);
        assert_eq!(cmd(s, "LPUSHX l x"), Reply::Int(0));
    }

    #[test]
    fn edits_and_moves() {
        let s = &mut mem();
        cmd(s, "RPUSH l a x b x c x");
        assert_eq!(cmd(s, "LREM l -2 x"), Reply::Int(2));
        assert_eq!(cmd(s, "LINDEX l -1"), bulk("c"));
        assert_eq!(cmd(s, "LSET l 1 y"), Reply::ok());
        assert_eq!(cmd(s, "LSET l 9 y"), Reply::err("ERR index out of range"));
        assert_eq!(cmd(s, "RPOPLPUSH l m"), bulk("c"));
        assert_eq!(cmd(s, "LMOVE l m LEFT RIGHT"), bulk("a"));
        assert_eq!(cmd(s, "LRANGE m 0 -1"), all(&["c", "a"]));
        assert_eq!(cmd(s, "LTRIM l 1 -1"), Reply::ok());
        assert_eq!(cmd(s, "LRANGE l 0 -1"), all(&["b"]));
        // Another type refuses, a SET replaces, an expired list is gone with its items.
        cmd(s, "SET str v");
        assert_eq!(cmd(s, "LPUSH str a"), Reply::err(WRONGTYPE));
        assert_eq!(cmd(s, "GET m"), Reply::err(WRONGTYPE));
        cmd(s, "RENAME m n");
        assert_eq!(cmd(s, "LLEN n"), Reply::Int(2));
        cmd(s, "PEXPIRE n 1");
        s.now += 1;
        assert_eq!(cmd(s, "RPUSH n new"), Reply::Int(1));
        cmd(s, "SET n v");
        cmd(s, "DEL l");
        let rows: i64 = s
            .conn
            .query_row("SELECT count(*) FROM bucketdb_kv_list", [], |r| r.get(0))
            .unwrap();
        assert_eq!(rows, 0);
    }
}
