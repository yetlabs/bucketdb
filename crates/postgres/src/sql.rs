//! Postgres SQL in, SQLite SQL out: parsed into sqlparser's AST, rewritten where the
//! two differ, printed back. What SQLite already takes stays as it is: `$1`
//! parameters (named parameters to SQLite), RETURNING, ON CONFLICT, quoted names.
//!
//! The rewrites here: a `public.` schema, row locks, the Postgres column types and
//! serials of CREATE TABLE, index methods, ALTER TABLE, sequences and SQL functions,
//! and the statements that only set or show session state. Expressions are expr.rs',
//! the shape of queries query.rs'.

use crate::catalog::{Catalog, FUNCTION, SEQUENCE};
use crate::expr::{self, column_name};
use crate::{query, types};
use sqlparser::ast::{
    self, ColumnOption, DataType, Expr, Ident, ObjectName, ObjectNamePart, Statement, TableConstraint, Value,
    visit_expressions_mut, visit_relations_mut,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;
use std::collections::HashMap;
use std::ops::ControlFlow;

/// Where a parameter's type comes from.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ParamType {
    /// This OID.
    Is(u32),
    /// The type of the column it meets.
    Column(String),
}

/// Why a statement is refused: SQLSTATE and message.
pub type Refused = (&'static str, String);

/// What a client statement becomes.
#[derive(Debug, Clone)]
pub enum Plan {
    /// SQL for SQLite, with the tag its CommandComplete carries and what each
    /// `$n` stands for.
    Sql {
        sql: String,
        tag: Tag,
        params: usize,
        param_types: Vec<Option<ParamType>>,
        /// The type of each select-list expression, where it is known: SQLite types
        /// only plain columns.
        result_types: Vec<Option<ResultType>>,
        /// SELECT ... FOR UPDATE: the rows stay as they were read until the end.
        lock: bool,
    },
    /// Statements that are one in Postgres, in one transaction.
    Batch {
        sqls: Vec<String>,
        tag: &'static str,
    },
    /// Whether it asks for READ COMMITTED, None when it does not say.
    Begin {
        read_committed: Option<bool>,
    },
    /// SET TRANSACTION, of the one under way.
    Isolation {
        read_committed: bool,
    },
    Commit,
    Rollback,
    /// SET name = value: kept for SHOW, otherwise a no-op.
    Set {
        name: String,
        value: String,
    },
    Show {
        name: String,
    },
    /// Accepted and ignored (DISCARD, CREATE EXTENSION, LISTEN...).
    Noop {
        tag: String,
    },
    Empty,
}

/// The type of a select-list expression.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ResultType {
    /// This OID.
    Is(u32),
    /// The type of a column (min, max).
    Column(String),
    /// sum() of a column.
    Sum(String),
    /// avg() of a column.
    Avg(String),
    /// Arithmetic on two.
    Math(Box<ResultType>, Box<ResultType>),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Tag {
    Select,
    Insert,
    Update,
    Delete,
    Other(&'static str),
}

/// The statements of a query string; none when it is empty.
///
/// # Errors
///
/// When the text is not Postgres SQL.
pub fn parse(sql: &str) -> Result<Vec<Statement>, String> {
    Parser::parse_sql(&PostgreSqlDialect {}, sql).map_err(|e| e.to_string())
}

fn ident_text(i: &Ident) -> String {
    i.value.clone()
}

pub fn object_text(o: &ObjectName) -> String {
    o.0.iter()
        .filter_map(|p| match p {
            ObjectNamePart::Identifier(i) => Some(i.value.clone()),
            ObjectNamePart::Function(_) => None,
        })
        .collect::<Vec<_>>()
        .join(".")
}

fn unsupported(m: String) -> Refused {
    ("0A000", m)
}

/// Whether the modes name an isolation level, and it is READ COMMITTED (or less).
fn read_committed(modes: &[ast::TransactionMode]) -> Option<bool> {
    use ast::TransactionIsolationLevel as L;
    modes.iter().rev().find_map(|m| match m {
        ast::TransactionMode::IsolationLevel(l) => Some(matches!(l, L::ReadCommitted | L::ReadUncommitted)),
        ast::TransactionMode::AccessMode(_) => None,
    })
}

/// See the module documentation.
///
/// # Errors
///
/// When the statement is not one that bucketdb can run.
pub fn plan(mut stmt: Statement, catalog: &mut Catalog<'_>) -> Result<Plan, Refused> {
    let tag = match &stmt {
        Statement::StartTransaction { modes, .. } => {
            return Ok(Plan::Begin {
                read_committed: read_committed(modes),
            });
        }
        Statement::Commit { .. } => return Ok(Plan::Commit),
        Statement::Rollback { savepoint: None, .. } => return Ok(Plan::Rollback),
        Statement::Set(ast::Set::SetTransaction { modes, session, .. }) => {
            return Ok(match (read_committed(modes), session) {
                (Some(read_committed), false) => Plan::Isolation { read_committed },
                (Some(rc), true) => Plan::Set {
                    name: ISOLATION.into(),
                    value: if rc { "read committed" } else { "serializable" }.into(),
                },
                (None, _) => Plan::Noop { tag: "SET".into() },
            });
        }
        Statement::Set(set) => return Ok(plan_set(set)),
        Statement::ShowVariable { variable } => {
            return Ok(Plan::Show {
                name: variable.iter().map(ident_text).collect::<Vec<_>>().join(" "),
            });
        }
        Statement::Discard { .. } => {
            return Ok(Plan::Noop {
                tag: "DISCARD ALL".into(),
            });
        }
        Statement::CreateExtension(_) => {
            return Ok(Plan::Noop {
                tag: "CREATE EXTENSION".into(),
            });
        }
        Statement::Comment { .. } => return Ok(Plan::Noop { tag: "COMMENT".into() }),
        Statement::CreateSequence { .. } => return create_sequence(&stmt).map_err(unsupported),
        Statement::CreateFunction(f) => return create_function(f),
        Statement::DropFunction(f) => return Ok(drop_function(f)),
        Statement::Truncate(t) => {
            return Ok(Plan::Batch {
                sqls: t
                    .table_names
                    .iter()
                    .map(|t| format!("DELETE FROM {}", bare_name(&t.name)))
                    .collect(),
                tag: "TRUNCATE TABLE",
            });
        }
        Statement::Query(_) => Tag::Select,
        Statement::Insert(_) => Tag::Insert,
        Statement::Update(_) => Tag::Update,
        Statement::Delete(_) => Tag::Delete,
        Statement::CreateTable(_) => Tag::Other("CREATE TABLE"),
        Statement::CreateIndex(_) => Tag::Other("CREATE INDEX"),
        Statement::CreateView { .. } => Tag::Other("CREATE VIEW"),
        Statement::Drop {
            object_type: ast::ObjectType::Sequence,
            if_exists,
            names,
            ..
        } => {
            let exists = if *if_exists { "IF EXISTS " } else { "" };
            return Ok(Plan::Batch {
                sqls: names
                    .iter()
                    .map(|n| format!("DROP TABLE {exists}{}", hidden(SEQUENCE, &relation_name(n))))
                    .collect(),
                tag: "DROP SEQUENCE",
            });
        }
        Statement::Drop { object_type, .. } => match object_type {
            ast::ObjectType::Table => Tag::Other("DROP TABLE"),
            ast::ObjectType::Index => Tag::Other("DROP INDEX"),
            ast::ObjectType::View => Tag::Other("DROP VIEW"),
            _ => Tag::Other("DROP"),
        },
        Statement::AlterTable(_) => {
            // ADD CONSTRAINT ... UNIQUE (cols) is a unique index in SQLite.
            if let Statement::AlterTable(at) = &stmt
                && let [
                    ast::AlterTableOperation::AddConstraint {
                        constraint: TableConstraint::Unique(u),
                        ..
                    },
                ] = at.operations.as_slice()
            {
                let name = u
                    .name
                    .as_ref()
                    .map_or_else(|| "unique".to_string(), ToString::to_string);
                let cols: Vec<String> = u.columns.iter().map(ToString::to_string).collect();
                let sql = format!("CREATE UNIQUE INDEX {name} ON {} ({})", at.name, cols.join(", "));
                return Ok(Plan::Sql {
                    sql,
                    tag: Tag::Other("ALTER TABLE"),
                    params: 0,
                    param_types: vec![],
                    result_types: vec![],
                    lock: false,
                });
            }
            if let Statement::AlterTable(at) = &mut stmt {
                alter_table(at, catalog).map_err(unsupported)?;
                if at.operations.is_empty() {
                    return Ok(Plan::Noop {
                        tag: "ALTER TABLE".into(),
                    });
                }
            }
            Tag::Other("ALTER TABLE")
        }
        Statement::Savepoint { .. } => Tag::Other("SAVEPOINT"),
        Statement::ReleaseSavepoint { .. } => Tag::Other("RELEASE"),
        Statement::Rollback { .. } => Tag::Other("ROLLBACK"),
        Statement::Explain { .. } => Tag::Select,
        _ => Tag::Other("OK"),
    };
    let lock = matches!(&stmt, Statement::Query(q) if !q.locks.is_empty());
    let casts = cast_params(&stmt);
    let result_types = rewrite(&mut stmt, catalog)?;
    // SQLite alters one thing at a time.
    if let Statement::AlterTable(at) = &stmt
        && at.operations.len() > 1
    {
        let sqls = at
            .operations
            .iter()
            .map(|op| {
                let mut one = at.clone();
                one.operations = vec![op.clone()];
                Statement::AlterTable(one).to_string()
            })
            .collect();
        return Ok(Plan::Batch {
            sqls,
            tag: "ALTER TABLE",
        });
    }
    let sql = stmt.to_string();
    let params = max_placeholder(&sql);
    let mut param_types: Vec<Option<ParamType>> = param_columns(&stmt)
        .into_iter()
        .map(|c| c.map(ParamType::Column))
        .collect();
    param_types.resize(params, None);
    for (n, oid) in casts {
        if let Some(t) = n.checked_sub(1).and_then(|i| param_types.get_mut(i)) {
            *t = Some(ParamType::Is(oid));
        }
    }
    // LIMIT $n and OFFSET $n count rows: integers.
    for kw in ["LIMIT $", "OFFSET $"] {
        let mut rest = sql.as_str();
        while let Some(i) = rest.find(kw) {
            rest = &rest[i + kw.len()..];
            let digits: String = rest.chars().take_while(char::is_ascii_digit).collect();
            if let Ok(n) = digits.parse::<usize>()
                && (1..=params).contains(&n)
                && param_types[n - 1].is_none()
            {
                param_types[n - 1] = Some(ParamType::Is(types::INT8));
            }
        }
    }
    Ok(Plan::Sql {
        sql,
        tag,
        params,
        param_types,
        result_types,
        lock,
    })
}

/// The setting a session's isolation level is.
pub const ISOLATION: &str = "default_transaction_isolation";

fn plan_set(set: &ast::Set) -> Plan {
    let text = set.to_string();
    // SET [SESSION|LOCAL] name {=|TO} value, and SET TIME ZONE value.
    let body = text
        .trim_start_matches("SET ")
        .trim_start_matches("SESSION ")
        .trim_start_matches("LOCAL ");
    if let Some(v) = body.strip_prefix("TIME ZONE ") {
        return Plan::Set {
            name: "TimeZone".into(),
            value: unquote(v),
        };
    }
    let (name, value) = body
        .split_once(" = ")
        .or_else(|| body.split_once(" TO "))
        .or_else(|| body.split_once('='))
        .unwrap_or((body, ""));
    Plan::Set {
        name: name.trim().to_string(),
        value: unquote(value.trim()),
    }
}

fn unquote(v: &str) -> String {
    v.trim().trim_matches('\'').to_string()
}

/// The highest `$n` in the SQL: how many parameters the statement takes.
fn max_placeholder(sql: &str) -> usize {
    let b = sql.as_bytes();
    let mut max = 0;
    let mut i = 0;
    let mut in_str = false;
    while i < b.len() {
        match b[i] {
            b'\'' => in_str = !in_str,
            b'$' if !in_str => {
                let mut j = i + 1;
                while j < b.len() && b[j].is_ascii_digit() {
                    j += 1;
                }
                if j > i + 1 {
                    max = max.max(sql[i + 1..j].parse().unwrap_or(0));
                }
                i = j;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    max
}

pub fn parse_expr(sql: &str) -> Result<Expr, String> {
    Parser::new(&PostgreSqlDialect {})
        .try_with_sql(sql)
        .and_then(|mut p| p.parse_expr())
        .map_err(|e| e.to_string())
}

pub fn parse_query(sql: &str) -> Result<Box<ast::Query>, String> {
    Parser::new(&PostgreSqlDialect {})
        .try_with_sql(sql)
        .and_then(|mut p| p.parse_query())
        .map_err(|e| e.to_string())
}

/// A relation's name without its schema, as SQLite takes it.
fn bare_name(o: &ObjectName) -> String {
    o.0.last().map(ToString::to_string).unwrap_or_default()
}

/// The name as Postgres keeps it: lower case unless quoted.
fn relation_name(o: &ObjectName) -> String {
    match o.0.last() {
        Some(ObjectNamePart::Identifier(i)) if i.quote_style.is_some() => i.value.clone(),
        Some(ObjectNamePart::Identifier(i)) => i.value.to_ascii_lowercase(),
        _ => String::new(),
    }
}

/// The table a FROM item names, None when it is something else.
pub fn relation(tf: &ast::TableFactor) -> Option<String> {
    match tf {
        ast::TableFactor::Table { name, args: None, .. } => Some(object_text(name)),
        _ => None,
    }
}

/// The quoted name of a table or view of bucketdb's own.
fn hidden(prefix: &str, name: &str) -> String {
    Ident::with_quote('"', format!("{prefix}{name}")).to_string()
}

/// A sequence is a table of one row: funcs.rs moves it in nextval().
fn create_sequence(stmt: &Statement) -> Result<Plan, String> {
    use ast::SequenceOptions as O;
    let Statement::CreateSequence {
        if_not_exists,
        name,
        sequence_options,
        ..
    } = stmt
    else {
        return Err("not a sequence".into());
    };
    let number = |e: &Expr| e.to_string().replace(' ', "").parse::<i64>().map_err(|e| e.to_string());
    let (mut start, mut step, mut min, mut max, mut cycle) = (None, 1, None, None, false);
    for o in sequence_options {
        match o {
            O::IncrementBy(e, _) => step = number(e)?,
            O::StartWith(e, _) => start = Some(number(e)?),
            O::MinValue(Some(e)) => min = Some(number(e)?),
            O::MaxValue(Some(e)) => max = Some(number(e)?),
            O::Cycle(no) => cycle = !no,
            _ => {}
        }
    }
    if step == 0 {
        return Err("INCREMENT must not be zero".into());
    }
    let (low, high) = if step > 0 { (1, i64::MAX) } else { (i64::MIN + 1, -1) };
    let (min, max) = (min.unwrap_or(low), max.unwrap_or(high));
    let start = start.unwrap_or(if step > 0 { min } else { max });
    let exists = if *if_not_exists { "IF NOT EXISTS " } else { "" };
    Ok(Plan::Batch {
        sqls: vec![format!(
            "CREATE TABLE {exists}{} AS SELECT {start} AS last, 0 AS called, {step} AS step, {min} AS min, \
             {max} AS max, {} AS cycle",
            hidden(SEQUENCE, &relation_name(name)),
            i32::from(cycle)
        )],
        tag: "CREATE SEQUENCE",
    })
}

/// CREATE FUNCTION ... LANGUAGE sql of one SELECT: kept as a view that says it, for
/// expr::expand to put in the place of its calls.
fn create_function(f: &ast::CreateFunction) -> Result<Plan, Refused> {
    let language = f
        .language
        .as_ref()
        .map_or_else(|| "sql".into(), |l| l.value.to_ascii_lowercase());
    if language != "sql" {
        return Err(unsupported(format!(
            "function {}: LANGUAGE {language} is not supported, only sql is",
            f.name
        )));
    }
    if matches!(f.return_type, Some(ast::FunctionReturnType::SetOf(_))) {
        return Err(unsupported(format!(
            "function {}: RETURNS SETOF is not supported",
            f.name
        )));
    }
    let text = match &f.function_body {
        Some(ast::CreateFunctionBody::AsBeforeOptions { body, .. } | ast::CreateFunctionBody::AsAfterOptions(body)) => {
            match body {
                Expr::Value(v) => v.value.clone().into_string(),
                _ => None,
            }
        }
        Some(ast::CreateFunctionBody::Return(e)) => Some(format!("SELECT {e}")),
        _ => None,
    };
    let refused = || {
        unsupported(format!(
            "function {}: only a body of one SELECT of one value is supported",
            f.name
        ))
    };
    let text = text.ok_or_else(refused)?;
    let parsed = parse(&text).map_err(|e| ("42601", e))?;
    let [Statement::Query(q)] = parsed.as_slice() else {
        return Err(refused());
    };
    let ast::SetExpr::Select(sel) = q.body.as_ref() else {
        return Err(refused());
    };
    let [ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. }] = sel.projection.as_slice()
    else {
        return Err(refused());
    };
    let body = if sel.from.is_empty() && sel.selection.is_none() {
        e.to_string()
    } else {
        format!("({q})")
    };
    let args: Vec<String> = f
        .args
        .iter()
        .flatten()
        .map(|a| a.name.as_ref().map(|n| n.value.clone()).unwrap_or_default())
        .collect();
    let strict = matches!(
        f.called_on_null,
        Some(ast::FunctionCalledOnNull::Strict | ast::FunctionCalledOnNull::ReturnsNullOnNullInput)
    );
    let view = hidden(FUNCTION, &format!("{}_{}", relation_name(&f.name), args.len()));
    let def = serde_json::json!({"args": args, "strict": strict, "body": body}).to_string();
    let mut sqls = vec![format!(
        "CREATE VIEW {view} AS SELECT '{}' AS def",
        def.replace('\'', "''")
    )];
    if f.or_replace {
        sqls.insert(0, format!("DROP VIEW IF EXISTS {view}"));
    }
    Ok(Plan::Batch {
        sqls,
        tag: "CREATE FUNCTION",
    })
}

fn drop_function(f: &ast::DropFunction) -> Plan {
    let exists = if f.if_exists { "IF EXISTS " } else { "" };
    let sqls = f
        .func_desc
        .iter()
        .map(|d| {
            let n = d.args.as_ref().map_or(0, Vec::len);
            let view = hidden(FUNCTION, &format!("{}_{n}", relation_name(&d.name)));
            format!("DROP VIEW {exists}{view}")
        })
        .collect();
    Plan::Batch {
        sqls,
        tag: "DROP FUNCTION",
    }
}

/// The parameters that are cast, with the type they are cast to.
fn cast_params(stmt: &Statement) -> Vec<(usize, u32)> {
    let mut out = Vec::new();
    let _ = ast::visit_expressions(stmt, |e: &Expr| {
        if let Expr::Cast { expr, data_type, .. } = e
            && let Some(n) = placeholder(expr)
        {
            let decl = types::sqlite_decl(&data_type.to_string());
            out.push((n, types::oid_of_decl(Some(&decl))));
        }
        ControlFlow::<()>::Continue(())
    });
    out
}

/// n when the expression is `$n`.
fn placeholder(e: &Expr) -> Option<usize> {
    match e {
        Expr::Value(v) => match &v.value {
            Value::Placeholder(p) => p.strip_prefix('$')?.parse().ok(),
            _ => None,
        },
        Expr::Nested(e) => placeholder(e),
        _ => None,
    }
}

/// The types of a query's select list, as far as they are known; none after a `*`,
/// whose columns are not counted here.
fn result_types(stmt: &Statement) -> Vec<Option<ResultType>> {
    let Statement::Query(q) = stmt else { return vec![] };
    let ast::SetExpr::Select(sel) = q.body.as_ref() else {
        return vec![];
    };
    sel.projection
        .iter()
        .map_while(|item| match item {
            ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => Some(result_type(e)),
            _ => None,
        })
        .collect()
}

fn result_type(e: &Expr) -> Option<ResultType> {
    use ast::BinaryOperator as B;
    let is = |oid| Some(ResultType::Is(oid));
    let typed = |e: &Expr| result_type(e).or_else(|| column_name(e).map(ResultType::Column));
    match e {
        Expr::Nested(inner) => result_type(inner),
        Expr::Value(v) => match &v.value {
            Value::Boolean(_) => is(types::BOOL),
            Value::Number(n, _) if n.parse::<i32>().is_ok() => is(types::INT4),
            Value::Number(n, _) if n.parse::<i64>().is_ok() => is(types::INT8),
            Value::Number(..) => is(types::NUMERIC),
            _ => None,
        },
        Expr::UnaryOp { op, expr } => match op {
            ast::UnaryOperator::Not => is(types::BOOL),
            ast::UnaryOperator::Minus | ast::UnaryOperator::Plus => typed(expr),
            _ => None,
        },
        Expr::IsNull(_)
        | Expr::IsNotNull(_)
        | Expr::IsTrue(_)
        | Expr::IsNotTrue(_)
        | Expr::IsFalse(_)
        | Expr::IsNotFalse(_)
        | Expr::IsDistinctFrom(..)
        | Expr::IsNotDistinctFrom(..)
        | Expr::In { .. }
        | Expr::Between { .. }
        | Expr::Like { .. }
        | Expr::ILike { .. }
        | Expr::AnyOp { .. }
        | Expr::Exists { .. } => is(types::BOOL),
        Expr::BinaryOp { left, op, right } => match op {
            B::Eq
            | B::NotEq
            | B::Lt
            | B::LtEq
            | B::Gt
            | B::GtEq
            | B::And
            | B::Or
            | B::AtArrow
            | B::ArrowAt
            | B::Question
            | B::QuestionAnd
            | B::QuestionPipe
            | B::PGRegexMatch
            | B::PGRegexIMatch
            | B::PGRegexNotMatch
            | B::PGRegexNotIMatch => is(types::BOOL),
            B::Arrow | B::HashArrow => is(types::JSONB),
            // A timestamp moved by an interval.
            B::Plus | B::Minus if matches!(right.as_ref(), Expr::Interval(_)) => typed(left),
            B::Plus | B::Minus | B::Multiply | B::Divide | B::Modulo => {
                Some(ResultType::Math(Box::new(typed(left)?), Box::new(typed(right)?)))
            }
            _ => None,
        },
        Expr::Case {
            conditions,
            else_result,
            ..
        } => conditions
            .iter()
            .map(|c| &c.result)
            .chain(else_result.as_deref())
            .find_map(typed),
        Expr::Subquery(q) => match q.body.as_ref() {
            ast::SetExpr::Select(s) => match s.projection.first()? {
                ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => typed(e),
                _ => None,
            },
            _ => None,
        },
        Expr::Cast { data_type, .. } => is(types::oid_of_decl(Some(&types::sqlite_decl(&data_type.to_string())))),
        Expr::TypedString(t) => is(types::oid_of_decl(Some(&types::sqlite_decl(&t.data_type.to_string())))),
        Expr::Extract { .. } => is(types::NUMERIC),
        Expr::Function(f) => {
            let args = expr::args(f);
            match object_text(&f.name).to_ascii_lowercase().as_str() {
                "count" | "nextval" | "currval" | "setval" | "row_number" | "rank" | "dense_rank" => is(types::INT8),
                "now" | "current_timestamp" | "date_trunc" => is(types::TIMESTAMPTZ),
                "current_date" => is(types::DATE),
                "percentile_cont" | "random" => is(types::FLOAT8),
                "bool_or" | "bool_and" | "every" => is(types::BOOL),
                "jsonb_set" | "jsonb_build_object" | "jsonb_build_array" | "jsonb_agg" => is(types::JSONB),
                "json_build_object" | "json_build_array" | "json_agg" => is(types::JSON),
                "coalesce" | "greatest" | "least" | "nullif" => args.into_iter().find_map(typed),
                name @ ("min" | "max" | "sum" | "avg") => {
                    let [arg] = args.as_slice() else { return None };
                    let col = column_name(arg)?;
                    Some(match name {
                        "sum" => ResultType::Sum(col),
                        "avg" => ResultType::Avg(col),
                        _ => ResultType::Column(col),
                    })
                }
                _ => None,
            }
        }
        _ => None,
    }
}

/// The SQLite type a cast goes to, None to keep the value as it is.
pub fn cast_target(dt: &DataType) -> Option<&'static str> {
    let t = dt.to_string().to_ascii_uppercase();
    let base = t.split('(').next().unwrap_or("").trim();
    match base {
        "INT" | "INT2" | "INT4" | "INT8" | "INTEGER" | "BIGINT" | "SMALLINT" => Some("INTEGER"),
        "REAL" | "FLOAT" | "FLOAT4" | "FLOAT8" | "DOUBLE PRECISION" | "DOUBLE" | "NUMERIC" | "DECIMAL" => Some("REAL"),
        "TEXT" | "VARCHAR" | "CHARACTER VARYING" | "CHAR" | "CHARACTER" | "BPCHAR" | "NAME" => Some("TEXT"),
        "BYTEA" => Some("BLOB"),
        "BOOL" | "BOOLEAN" => Some("BOOLEAN"),
        _ => None,
    }
}

/// The name Postgres gives an unnamed select-list expression: a function's name, a
/// cast's operand's, else ?column?. SQLite would name it by its text.
fn pg_name(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(_) | Expr::CompoundIdentifier(_) => None,
        Expr::Function(f) => Some(match f.name.0.last() {
            Some(ObjectNamePart::Identifier(i)) => i.value.to_ascii_lowercase(),
            _ => "?column?".into(),
        }),
        Expr::Cast { expr, data_type, .. } => Some(match expr.as_ref() {
            Expr::Identifier(i) => i.value.clone(),
            Expr::CompoundIdentifier(v) => v.last().map(|i| i.value.clone()).unwrap_or_default(),
            inner => pg_name(inner).unwrap_or_else(|| data_type.to_string().to_ascii_lowercase()),
        }),
        Expr::Nested(inner) => pg_name(inner),
        _ => Some("?column?".into()),
    }
}

/// The name a select-list item's column has.
pub fn output_name(item: &ast::SelectItem) -> String {
    match item {
        ast::SelectItem::ExprWithAlias { alias, .. } => alias.value.clone(),
        ast::SelectItem::UnnamedExpr(e) => pg_name(e).or_else(|| column_name(e)).unwrap_or_default(),
        _ => String::new(),
    }
}

fn name_columns(q: &mut ast::Query) {
    if let ast::SetExpr::Select(sel) = q.body.as_mut() {
        for item in &mut sel.projection {
            if let ast::SelectItem::UnnamedExpr(e) = item
                && let Some(name) = pg_name(e)
            {
                *item = ast::SelectItem::ExprWithAlias {
                    expr: e.clone(),
                    alias: Ident::with_quote('"', name),
                };
            }
        }
    }
}

/// A select-list `x::regclass` shows the relation's name; elsewhere (`oid =
/// '16385'::regclass`) the cast keeps the OID.
fn regclass_names(q: &mut ast::Query) -> Result<(), String> {
    if let ast::SetExpr::Select(sel) = q.body.as_mut() {
        for item in &mut sel.projection {
            if let ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } = item
                && let Expr::Cast { expr, data_type, .. } = e
                && data_type.to_string().to_ascii_lowercase().ends_with("regclass")
            {
                *e = parse_expr(&format!("pg_regclass({expr})"))?;
            }
        }
    }
    Ok(())
}

/// A table is never partitioned: `pg_partition_ancestors(x) [WITH ORDINALITY] AS a
/// (relid, depth)` in a FROM, as psql writes it, is an empty table.
struct NoPartitions;

impl ast::VisitorMut for NoPartitions {
    type Break = ();

    fn post_visit_table_factor(&mut self, tf: &mut ast::TableFactor) -> ControlFlow<()> {
        if let ast::TableFactor::Table {
            name,
            args: Some(_),
            alias,
            ..
        } = tf
            && matches!(name.0.last(), Some(ObjectNamePart::Identifier(i)) if i.value == "pg_partition_ancestors")
        {
            let mut alias = alias.take();
            let cols: Vec<String> = alias
                .as_mut()
                .map(|a| {
                    std::mem::take(&mut a.columns)
                        .into_iter()
                        .map(|c| c.name.to_string())
                        .collect()
                })
                .unwrap_or_default();
            let cols = if cols.is_empty() {
                vec!["relid".to_string()]
            } else {
                cols
            };
            let select = cols
                .iter()
                .map(|c| format!("NULL AS {c}"))
                .collect::<Vec<_>>()
                .join(", ");
            if let Ok(q) = Parser::new(&PostgreSqlDialect {})
                .try_with_sql(&format!("SELECT {select} WHERE 0"))
                .and_then(|mut p| p.parse_query())
            {
                *tf = ast::TableFactor::Derived {
                    lateral: false,
                    subquery: q,
                    alias,
                    sample: None,
                };
            }
        }
        ControlFlow::Continue(())
    }
}

/// Rewrites the statement for SQLite; the types of its select list, read on the way.
fn rewrite(stmt: &mut Statement, catalog: &mut Catalog<'_>) -> Result<Vec<Option<ResultType>>, Refused> {
    let _ = ast::VisitMut::visit(stmt, &mut NoPartitions);
    if let Statement::Query(q) = stmt {
        name_columns(q);
        regclass_names(q).map_err(unsupported)?;
    }
    let _ = visit_relations_mut(stmt, |name: &mut ObjectName| {
        if name.0.len() == 2
            && let (ObjectNamePart::Identifier(schema), ObjectNamePart::Identifier(rel)) = (&name.0[0], &name.0[1])
        {
            let schema = schema.value.to_ascii_lowercase();
            let rel = rel.value.to_ascii_lowercase();
            match schema.as_str() {
                // public.t is the database's t; SQLite's own schema is main.
                "public" => {
                    name.0.remove(0);
                }
                // The catalogs are per-connection views (funcs::CATALOG).
                "information_schema" => {
                    *name = ObjectName::from(vec![Ident::new(format!("information_schema_{rel}"))]);
                }
                "pg_catalog" => *name = ObjectName::from(vec![Ident::new(rel)]),
                _ => {}
            }
        }
        ControlFlow::<()>::Continue(())
    });

    expr::expand(stmt, catalog).map_err(unsupported)?;
    let types = result_types(stmt);
    let mut tables = Vec::new();
    let _ = ast::visit_relations(stmt, |name: &ObjectName| {
        tables.push(object_text(name));
        ControlFlow::<()>::Continue(())
    });
    expr::literals(stmt, catalog, &tables)?;
    query::write(stmt).map_err(unsupported)?;
    let mut queries = query::Queries { catalog, error: None };
    let _ = ast::VisitMut::visit(stmt, &mut queries);
    if let Some(m) = queries.error {
        return Err(unsupported(m));
    }
    let mut exprs = expr::Exprs {
        catalog,
        tables,
        error: None,
    };
    let _ = ast::VisitMut::visit(stmt, &mut exprs);
    if let Some(m) = exprs.error {
        return Err(unsupported(m));
    }

    match stmt {
        Statement::Query(q) => {
            q.locks.clear();
        }
        Statement::CreateTable(ct) => create_table(ct),
        Statement::CreateIndex(ci) => {
            ci.using = None;
            ci.concurrently = false;
            ci.include.clear();
            ci.with.clear();
            ci.nulls_distinct = None;
            for c in &mut ci.columns {
                // gin_trgm_ops and the like: every index here is a B-tree.
                c.operator_class = None;
                c.column.options.nulls_first = None;
            }
        }
        _ => {}
    }
    Ok(types)
}

/// Postgres column types to the decls bucketdb keeps, and a serial key to SQLite's
/// INTEGER PRIMARY KEY, which takes the next rowid when no value is given.
fn create_table(ct: &mut ast::CreateTable) {
    let single_pk: Option<String> = ct.constraints.iter().find_map(|c| match c {
        TableConstraint::PrimaryKey(pk) if pk.columns.len() == 1 => {
            Some(pk.columns[0].to_string().trim_matches('"').to_string())
        }
        _ => None,
    });
    let mut moved_pk = false;
    for col in &mut ct.columns {
        let pg = col.data_type.to_string();
        let serial = types::is_serial(&pg);
        let col_pk = col
            .options
            .iter()
            .any(|o| matches!(o.option, ColumnOption::PrimaryKey(_)));
        let table_pk = single_pk.as_deref() == Some(col.name.value.as_str());
        if serial && (col_pk || table_pk) || (table_pk && is_integer(&pg)) {
            col.data_type = DataType::Custom(ObjectName::from(vec![Ident::new("INTEGER")]), vec![]);
            if !col_pk
                && let Some(TableConstraint::PrimaryKey(pk)) = ct
                    .constraints
                    .iter()
                    .find(|c| matches!(c, TableConstraint::PrimaryKey(_)))
                    .cloned()
            {
                col.options.push(ast::ColumnOptionDef {
                    name: None,
                    option: ColumnOption::PrimaryKey(pk),
                });
                moved_pk = true;
            }
        } else {
            map_column(col);
        }
        parenthesize_default(col);
    }
    if moved_pk {
        ct.constraints.retain(|c| !matches!(c, TableConstraint::PrimaryKey(_)));
    }
}

fn map_column(col: &mut ast::ColumnDef) {
    let pg = col.data_type.to_string();
    col.data_type = DataType::Custom(ObjectName::from(vec![Ident::new(types::sqlite_decl(&pg))]), vec![]);
}

/// SQLite takes an expression default only in parentheses.
fn parenthesize_default(col: &mut ast::ColumnDef) {
    for opt in &mut col.options {
        if let ColumnOption::Default(d) = &mut opt.option
            && !matches!(d, Expr::Value(_))
        {
            *d = Expr::Nested(Box::new(d.clone()));
        }
    }
}

/// ALTER TABLE: SQLite adds, renames and drops columns. A column's type or default
/// has no ALTER in SQLite; its type is only the name its OID comes from, so those are
/// left out, as is a column that is there already under IF NOT EXISTS. NOT NULL changes
/// would change what the table accepts: refused.
fn alter_table(at: &mut ast::AlterTable, catalog: &mut Catalog<'_>) -> Result<(), String> {
    let mut kept = Vec::new();
    for mut op in std::mem::take(&mut at.operations) {
        match &mut op {
            // SQLite has no ADD CONSTRAINT: a foreign key or a check added afterwards is
            // not enforced (one in CREATE TABLE is).
            ast::AlterTableOperation::AddConstraint { constraint, .. }
                if matches!(constraint, TableConstraint::ForeignKey(_) | TableConstraint::Check(_)) =>
            {
                log::warn!(
                    "bucketdb: {constraint} on {} is not enforced: SQLite adds constraints only in CREATE TABLE",
                    at.name
                );
                continue;
            }
            ast::AlterTableOperation::AddColumn {
                column_def,
                if_not_exists,
                ..
            } => {
                let table = object_text(&at.name);
                let table = table.strip_prefix("public.").unwrap_or(&table);
                let name = &column_def.name.value;
                let there = catalog.columns(table).iter().any(|c| c.name.eq_ignore_ascii_case(name));
                if std::mem::take(if_not_exists) && there {
                    continue;
                }
                map_column(column_def);
                parenthesize_default(column_def);
                // SQLite adds a generated column only as VIRTUAL: the same value, worked
                // out when read (an index on it keeps it).
                for o in &mut column_def.options {
                    if let ColumnOption::Generated {
                        generation_expr: Some(_),
                        generation_expr_mode,
                        ..
                    } = &mut o.option
                    {
                        *generation_expr_mode = Some(ast::GeneratedExpressionMode::Virtual);
                    }
                }
            }
            ast::AlterTableOperation::DropColumn {
                if_exists,
                column_names,
                ..
            } if *if_exists => {
                *if_exists = false;
                let table = object_text(&at.name);
                let table = table.strip_prefix("public.").unwrap_or(&table);
                let cols = catalog.columns(table);
                column_names.retain(|n| cols.iter().any(|c| c.name.eq_ignore_ascii_case(&n.value)));
                if column_names.is_empty() {
                    continue;
                }
            }
            ast::AlterTableOperation::AlterColumn { column_name, op } => match op {
                ast::AlterColumnOperation::SetDataType { .. }
                | ast::AlterColumnOperation::SetDefault { .. }
                | ast::AlterColumnOperation::DropDefault => {
                    log::debug!("bucketdb: ALTER COLUMN {column_name} {op} kept as a no-op");
                    continue;
                }
                _ => return Err(format!("ALTER COLUMN {column_name} {op} is not supported")),
            },
            _ => {}
        }
        kept.push(op);
    }
    at.operations = kept;
    Ok(())
}

fn is_integer(pg: &str) -> bool {
    matches!(
        pg.to_ascii_uppercase().as_str(),
        "INT" | "INTEGER" | "INT4" | "BIGINT" | "INT8"
    )
}

/// The column each `$n` meets: `col op $n`, `col IN ($n, ...)`, `col BETWEEN $n AND
/// $m`, an INSERT's column list against its VALUES, an UPDATE's SET.
fn param_columns(stmt: &Statement) -> Vec<Option<String>> {
    let mut found: HashMap<usize, String> = HashMap::new();
    let ph = placeholder;
    let col = column_name;
    let mut s = stmt.clone();
    let _ = visit_expressions_mut(&mut s, |e: &mut Expr| {
        match e {
            Expr::BinaryOp { left, op, right }
                if !matches!(op, ast::BinaryOperator::Arrow | ast::BinaryOperator::StringConcat) =>
            {
                if let (Some(c), Some(n)) = (col(left), ph(right)) {
                    found.entry(n).or_insert(c);
                } else if let (Some(n), Some(c)) = (ph(left), col(right)) {
                    found.entry(n).or_insert(c);
                }
            }
            Expr::In {
                expr,
                target: ast::InTarget::List(list),
                ..
            } => {
                if let Some(c) = col(expr) {
                    for item in list.iter() {
                        if let Some(n) = ph(item) {
                            found.entry(n).or_insert_with(|| c.clone());
                        }
                    }
                }
            }
            Expr::Between { expr, low, high, .. } => {
                if let Some(c) = col(expr) {
                    for b in [low, high] {
                        if let Some(n) = ph(b) {
                            found.entry(n).or_insert_with(|| c.clone());
                        }
                    }
                }
            }
            _ => {}
        }
        ControlFlow::<()>::Continue(())
    });
    let mut assigned = |assignments: &[ast::Assignment]| {
        for a in assignments {
            if let ast::AssignmentTarget::ColumnName(name) = &a.target {
                let c = object_text(name);
                stored(&a.value, c.rsplit('.').next().unwrap_or(&c), &mut found);
            }
        }
    };
    match stmt {
        Statement::Insert(ins) => {
            if let Some(ast::OnInsert::OnConflict(ast::OnConflict {
                action: ast::OnConflictAction::DoUpdate(up),
                ..
            })) = &ins.on
            {
                assigned(&up.assignments);
            }
            let cols: Vec<String> = ins.columns.iter().map(object_text).collect();
            match ins.source.as_ref().map(|src| src.body.as_ref()) {
                Some(ast::SetExpr::Values(v)) => {
                    for (c, e) in v.rows.iter().flat_map(|row| cols.iter().zip(row.iter())) {
                        stored(e, c, &mut found);
                    }
                }
                Some(ast::SetExpr::Select(select)) => {
                    for (c, item) in cols.iter().zip(&select.projection) {
                        if let ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } = item {
                            stored(e, c, &mut found);
                        }
                    }
                }
                _ => {}
            }
        }
        Statement::Update(up) => assigned(&up.assignments),
        _ => {}
    }
    let max = found.keys().copied().max().unwrap_or(0);
    (1..=max).map(|n| found.get(&n).cloned()).collect()
}

/// The `$n` whose value a column is given: on its own, or what COALESCE, GREATEST,
/// LEAST, NULLIF or a CASE comes to.
fn stored(e: &Expr, column: &str, found: &mut HashMap<usize, String>) {
    match e {
        Expr::Nested(e) => stored(e, column, found),
        Expr::Case {
            conditions,
            else_result,
            ..
        } => {
            for e in conditions.iter().map(|w| &w.result).chain(else_result.as_deref()) {
                stored(e, column, found);
            }
        }
        Expr::Function(f) => {
            let name = object_text(&f.name).to_ascii_lowercase();
            if let ast::FunctionArguments::List(list) = &f.args
                && matches!(
                    name.as_str(),
                    "coalesce" | "greatest" | "least" | "max" | "min" | "nullif"
                )
            {
                for a in &list.args {
                    if let ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) = a {
                        stored(e, column, found);
                    }
                }
            }
        }
        e => {
            if let Some(n) = placeholder(e) {
                found.entry(n).or_insert_with(|| column.to_string());
            }
        }
    }
}

/// The tables a statement names, for the declared types of its columns.
pub fn tables(sql: &str) -> Vec<String> {
    let Ok(mut stmts) = Parser::parse_sql(&PostgreSqlDialect {}, sql) else {
        return vec![];
    };
    let mut out = Vec::new();
    for s in &mut stmts {
        let _ = visit_relations_mut(s, |name: &mut ObjectName| {
            out.push(object_text(name));
            ControlFlow::<()>::Continue(())
        });
    }
    out
}
