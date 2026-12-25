//! What a rewrite asks of the database: a table's columns, and the SQL functions and
//! sequences made with CREATE. Those live in the schema itself, as a view and a table
//! named `bucketdb_*`, so a new one changes the schema's version like any table does.

use rusqlite::Connection;
use std::collections::HashMap;

/// The view that keeps a function: its name and its number of arguments after it.
pub const FUNCTION: &str = "bucketdb_function_";
/// The table that keeps a sequence.
pub const SEQUENCE: &str = "bucketdb_sequence_";

#[derive(Debug, Clone)]
pub struct Column {
    pub name: String,
    pub decl: Option<String>,
    pub not_null: bool,
}

/// A function made with CREATE FUNCTION ... LANGUAGE sql: calls become its body.
#[derive(Debug, Clone)]
pub struct Function {
    pub args: Vec<String>,
    /// NULL when any argument is.
    pub strict: bool,
    pub body: String,
}

/// What was read, good while the schema's version is the same.
#[derive(Debug, Default)]
pub struct Cache {
    version: Option<i64>,
    tables: HashMap<String, Vec<Column>>,
    functions: Option<HashMap<String, Function>>,
}

pub struct Catalog<'a> {
    conn: &'a Connection,
    cache: &'a mut Cache,
    checked: bool,
    /// The first read that failed. It is the statement's error: a guess made instead
    /// would stay with the prepared statement.
    pub error: Option<rusqlite::Error>,
}

impl<'a> Catalog<'a> {
    pub fn new(conn: &'a Connection, cache: &'a mut Cache) -> Catalog<'a> {
        Catalog {
            conn,
            cache,
            checked: false,
            error: None,
        }
    }

    fn fail<T: Default>(&mut self, e: rusqlite::Error) -> T {
        self.error.get_or_insert(e);
        T::default()
    }

    /// Drops the cache when the schema changed since it was filled.
    fn check(&mut self) {
        if self.checked {
            return;
        }
        self.checked = true;
        match self.conn.query_row("PRAGMA schema_version", [], |r| r.get(0)) {
            Ok(v) if self.cache.version == Some(v) => {}
            Ok(v) => {
                *self.cache = Cache {
                    version: Some(v),
                    ..Cache::default()
                }
            }
            Err(e) => self.fail(e),
        }
    }

    /// The columns of a table or view; none when there is no such one.
    pub fn columns(&mut self, table: &str) -> Vec<Column> {
        self.check();
        if let Some(cols) = self.cache.tables.get(table) {
            return cols.clone();
        }
        let read = || -> rusqlite::Result<Vec<Column>> {
            self.conn
                .prepare_cached("SELECT name, type, \"notnull\" OR pk > 0 FROM pragma_table_xinfo(?1)")?
                .query_map([table], |r| {
                    Ok(Column {
                        name: r.get(0)?,
                        decl: r.get(1)?,
                        not_null: r.get(2)?,
                    })
                })?
                .collect()
        };
        match read() {
            Ok(cols) => {
                self.cache.tables.insert(table.to_string(), cols.clone());
                cols
            }
            Err(e) => self.fail(e),
        }
    }

    /// The column of this name in the first of the tables that has one.
    pub fn column(&mut self, tables: &[String], name: &str) -> Option<Column> {
        tables
            .iter()
            .find_map(|t| self.columns(t).into_iter().find(|c| c.name.eq_ignore_ascii_case(name)))
    }

    /// The function of this name that takes n arguments.
    pub fn function(&mut self, name: &str, n: usize) -> Option<Function> {
        self.check();
        if self.cache.functions.is_none() {
            let functions = self.functions().unwrap_or_else(|e| self.fail(e));
            self.cache.functions = Some(functions);
        }
        self.cache.functions.as_ref()?.get(&format!("{name}_{n}")).cloned()
    }

    fn functions(&self) -> rusqlite::Result<HashMap<String, Function>> {
        let views: Vec<String> = self
            .conn
            .prepare_cached("SELECT name FROM sqlite_master WHERE type = 'view' AND name GLOB ?1")?
            .query_map([format!("{FUNCTION}*")], |r| r.get(0))?
            .collect::<rusqlite::Result<_>>()?;
        let mut out = HashMap::new();
        for view in views {
            let def: String =
                self.conn
                    .query_row(&format!("SELECT def FROM \"{}\"", view.replace('"', "\"\"")), [], |r| {
                        r.get(0)
                    })?;
            let Ok(def) = serde_json::from_str::<serde_json::Value>(&def) else {
                continue;
            };
            let args = def["args"].as_array().map(|a| {
                a.iter()
                    .map(|n| n.as_str().unwrap_or_default().to_string())
                    .collect::<Vec<_>>()
            });
            out.insert(
                view[FUNCTION.len()..].to_string(),
                Function {
                    args: args.unwrap_or_default(),
                    strict: def["strict"] == true,
                    body: def["body"].as_str().unwrap_or_default().to_string(),
                },
            );
        }
        Ok(out)
    }
}
