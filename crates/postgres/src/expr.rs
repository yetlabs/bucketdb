//! The rewrites of expressions: casts, operators and functions that SQLite has under
//! another name, or that funcs.rs gives it.

use crate::catalog::Catalog;
use crate::sql::{cast_target, object_text, parse_expr};
use crate::types;
use sqlparser::ast::{self, BinaryOperator as B, CastKind, DataType, Expr, Ident, ObjectName, ObjectNamePart, Value};
use std::collections::HashMap;
use std::ops::ControlFlow;

/// How deep a function made with CREATE FUNCTION may call others.
const MAX_DEPTH: usize = 16;

pub fn call(name: &str, args: Vec<Expr>) -> Expr {
    Expr::Function(ast::Function {
        name: ObjectName::from(vec![Ident::new(name)]),
        uses_odbc_syntax: false,
        parameters: ast::FunctionArguments::None,
        args: ast::FunctionArguments::List(ast::FunctionArgumentList {
            duplicate_treatment: None,
            args: args
                .into_iter()
                .map(|e| ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)))
                .collect(),
            clauses: vec![],
        }),
        within_group: vec![],
        filter: None,
        null_treatment: None,
        over: None,
    })
}

fn text(s: &str) -> Expr {
    Expr::Value(Value::SingleQuotedString(s.to_string()).with_empty_span())
}

fn int(n: i64) -> Expr {
    Expr::Value(Value::Number(n.to_string(), false).with_empty_span())
}

/// A call's plain arguments.
pub fn args(f: &ast::Function) -> Vec<&Expr> {
    match &f.args {
        ast::FunctionArguments::List(l) => l
            .args
            .iter()
            .filter_map(|a| match a {
                ast::FunctionArg::Unnamed(ast::FunctionArgExpr::Expr(e)) => Some(e),
                _ => None,
            })
            .collect(),
        _ => vec![],
    }
}

/// A call's name in lower case, without the `public.` or `pg_catalog.` before it.
fn strip_schema(f: &mut ast::Function) -> String {
    if f.name.0.len() == 2
        && matches!(&f.name.0[0], ObjectNamePart::Identifier(s)
            if s.value.eq_ignore_ascii_case("pg_catalog") || s.value.eq_ignore_ascii_case("public"))
    {
        f.name.0.remove(0);
    }
    object_text(&f.name).to_ascii_lowercase()
}

/// Calls of functions made with CREATE FUNCTION become their bodies.
pub fn expand(node: &mut impl ast::VisitMut, catalog: &mut Catalog<'_>) -> Result<(), String> {
    for _ in 0..MAX_DEPTH {
        let (mut found, mut err) = (false, None);
        let _ = ast::visit_expressions_mut(node, |e: &mut Expr| {
            if let Expr::Function(f) = e {
                let name = strip_schema(f);
                let given: Vec<Expr> = args(f).into_iter().cloned().collect();
                if let Some(def) = catalog.function(&name, given.len()) {
                    found = true;
                    match body(&def, &given) {
                        Ok(x) => *e = x,
                        Err(m) => err = Some(m),
                    }
                }
            }
            ControlFlow::<()>::Continue(())
        });
        match err {
            Some(m) => return Err(m),
            None if !found => return Ok(()),
            None => {}
        }
    }
    Err("stack depth limit exceeded: a function calls itself".into())
}

fn body(def: &crate::catalog::Function, given: &[Expr]) -> Result<Expr, String> {
    let mut e = parse_expr(&def.body)?;
    let _ = ast::visit_expressions_mut(&mut e, |x: &mut Expr| {
        let n = match x {
            Expr::Value(v) => match &v.value {
                Value::Placeholder(p) => p
                    .strip_prefix('$')
                    .and_then(|n| n.parse::<usize>().ok())
                    .and_then(|n| n.checked_sub(1)),
                _ => None,
            },
            Expr::Identifier(i) => def
                .args
                .iter()
                .position(|a| !a.is_empty() && a.eq_ignore_ascii_case(&i.value)),
            _ => None,
        };
        if let Some(arg) = n.and_then(|n| given.get(n)) {
            *x = Expr::Nested(Box::new(arg.clone()));
        }
        ControlFlow::<()>::Continue(())
    });
    if def.strict && !given.is_empty() {
        let null: Vec<String> = given.iter().map(|a| format!("({a}) IS NULL")).collect();
        return parse_expr(&format!("(CASE WHEN {} THEN NULL ELSE {e} END)", null.join(" OR ")));
    }
    Ok(Expr::Nested(Box::new(e)))
}

/// `~`, `~*`, `!~`, `!~*`, also as `OPERATOR(pg_catalog.~)`: (negated, case-insensitive).
fn regex_op(op: &B) -> Option<(bool, bool)> {
    match op {
        B::PGRegexMatch => Some((false, false)),
        B::PGRegexIMatch => Some((false, true)),
        B::PGRegexNotMatch => Some((true, false)),
        B::PGRegexNotIMatch => Some((true, true)),
        B::PGCustomBinaryOperator(v) => match v.last()?.as_str() {
            "~" => Some((false, false)),
            "~*" => Some((false, true)),
            "!~" => Some((true, false)),
            "!~*" => Some((true, true)),
            _ => None,
        },
        _ => None,
    }
}

/// The catalog functions psql calls, as SQL over the catalog views (funcs::CATALOG).
/// None leaves the call as it is.
fn catalog_call(name: &str, f: &ast::Function) -> Option<String> {
    let args: Vec<String> = match &f.args {
        ast::FunctionArguments::List(l) => l.args.iter().map(ToString::to_string).collect(),
        _ => vec![],
    };
    let arg = |i: usize| args.get(i).cloned().unwrap_or_else(|| "NULL".into());
    Some(match name {
        "pg_table_is_visible" | "pg_relation_is_publishable" => "1".into(),
        "pg_get_userbyid" => "'postgres'".into(),
        "pg_encoding_to_char" => "'UTF8'".into(),
        "pg_get_expr" | "pg_partition_ancestors" => arg(0),
        "pg_get_indexdef" => format!(
            "pg_lookup('SELECT indexdef FROM pg_bucketdb_index WHERE oid = ?', {})",
            arg(0)
        ),
        "pg_get_constraintdef" => format!(
            "pg_lookup('SELECT condef FROM pg_constraint WHERE oid = ?', {})",
            arg(0)
        ),
        "obj_description" | "col_description" | "shobj_description" => "NULL".into(),
        // There are no arrays: psql joins role arrays of row policies, which are none.
        "array_to_string" | "pg_get_statisticsobjdef_columns" | "pg_get_triggerdef" => "NULL".into(),
        _ => return None,
    })
}

/// What a value is, as far as the operators that mean several things need it.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Json,
    Time,
    Interval,
}

pub struct Exprs<'a, 'b> {
    pub catalog: &'a mut Catalog<'b>,
    /// The tables the statement names.
    pub tables: Vec<String>,
    pub error: Option<String>,
}

impl ast::VisitorMut for Exprs<'_, '_> {
    type Break = ();

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        match self.rewrite(e) {
            Ok(Some(x)) => *e = x,
            Ok(None) => {}
            Err(m) => {
                self.error.get_or_insert(m);
            }
        }
        ControlFlow::Continue(())
    }
}

impl Exprs<'_, '_> {
    fn column(&mut self, name: &str) -> Option<u32> {
        let tables = std::mem::take(&mut self.tables);
        let c = self.catalog.column(&tables, name);
        self.tables = tables;
        c.map(|c| types::oid_of_decl(c.decl.as_deref()))
    }

    fn kind(&mut self, e: &Expr) -> Option<Kind> {
        match e {
            Expr::Nested(e) => self.kind(e),
            Expr::Identifier(i) => self.column_kind(&i.value),
            Expr::CompoundIdentifier(v) => self.column_kind(&v.last()?.value),
            Expr::BinaryOp {
                op: B::Arrow | B::HashArrow,
                ..
            } => Some(Kind::Json),
            Expr::Subquery(q) => match q.body.as_ref() {
                ast::SetExpr::Select(s) => match s.projection.first()? {
                    ast::SelectItem::UnnamedExpr(e) | ast::SelectItem::ExprWithAlias { expr: e, .. } => self.kind(e),
                    _ => None,
                },
                _ => None,
            },
            Expr::Function(f) => match object_text(&f.name).as_str() {
                "pg_jsonb" | "pg_json_path" | "pg_json_concat" | "pg_json_delete" | "pg_json_set" | "json_object"
                | "json_array" | "json_group_array" => Some(Kind::Json),
                "now" | "pg_timestamp" | "pg_date" | "date_trunc" => Some(Kind::Time),
                "pg_interval" | "pg_interval_mul" | "pg_time_diff" => Some(Kind::Interval),
                // A timestamp moved is one; two intervals added, an interval.
                "pg_time_add" => args(f).first().and_then(|a| self.kind(a)),
                "coalesce" | "min" | "max" | "greatest" | "least" => args(f).iter().find_map(|a| self.kind(a)),
                _ => None,
            },
            _ => None,
        }
    }

    fn column_kind(&mut self, name: &str) -> Option<Kind> {
        match self.column(name)? {
            types::JSON | types::JSONB => Some(Kind::Json),
            types::TIMESTAMP | types::TIMESTAMPTZ | types::DATE => Some(Kind::Time),
            _ => None,
        }
    }

    /// The expression e becomes, its parts rewritten already; None to keep it.
    fn rewrite(&mut self, e: &mut Expr) -> Result<Option<Expr>, String> {
        Ok(match e {
            Expr::Value(v) => {
                // E'...' and $$...$$ are plain strings by now.
                let s = match &v.value {
                    Value::EscapedStringLiteral(s) => s.clone(),
                    Value::DollarQuotedString(s) => s.value.clone(),
                    _ => return Ok(None),
                };
                Some(text(&s))
            }
            Expr::Cast {
                kind, expr, data_type, ..
            } => {
                let decl = types::sqlite_decl(&data_type.to_string());
                let to = match cast_target(data_type) {
                    Some("BOOLEAN") => "pg_bool",
                    Some(t) => {
                        *kind = CastKind::Cast;
                        *data_type = DataType::Custom(ObjectName::from(vec![Ident::new(t)]), vec![]);
                        return Ok(None);
                    }
                    None => match decl.as_str() {
                        "JSON" | "JSONB" => "pg_jsonb",
                        "TIMESTAMP" | "TIMESTAMPTZ" => "pg_timestamp",
                        "DATE" => "pg_date",
                        "UUID" => "pg_uuid",
                        "INTERVAL_TEXT" => "pg_interval",
                        _ => return Ok(Some(Expr::Nested(expr.clone()))),
                    },
                };
                Some(call(to, vec![(**expr).clone()]))
            }
            Expr::TypedString(ts) => {
                let value = Expr::Value(ts.value.clone());
                Some(match types::sqlite_decl(&ts.data_type.to_string()).as_str() {
                    "TIMESTAMP" | "TIMESTAMPTZ" => call("pg_timestamp", vec![value]),
                    "DATE" => call("pg_date", vec![value]),
                    "JSON" | "JSONB" => call("pg_jsonb", vec![value]),
                    "UUID" => call("pg_uuid", vec![value]),
                    _ => value,
                })
            }
            Expr::Interval(iv) => {
                let value = iv.value.to_string();
                let value = value.trim_matches('\'');
                let unit = iv.leading_field.as_ref().map(|f| format!(" {f}")).unwrap_or_default();
                Some(call("pg_interval", vec![text(&format!("{value}{unit}"))]))
            }
            Expr::Extract { field, expr, .. } => Some(call(
                "pg_extract",
                vec![text(&field.to_string().to_ascii_lowercase()), (**expr).clone()],
            )),
            // Times are kept in UTC, and no table of time zones is built in.
            Expr::AtTimeZone { timestamp, time_zone } => match time_zone.to_string().to_ascii_uppercase().as_str() {
                "'UTC'" | "'GMT'" | "'ETC/UTC'" | "'Z'" => Some(Expr::Nested(timestamp.clone())),
                other => return Err(format!("AT TIME ZONE {other} is not supported: only UTC is")),
            },
            // Postgres' LIKE escapes with a backslash unless told otherwise; SQLite's does not.
            Expr::Like {
                pattern, escape_char, ..
            } => {
                escape(pattern, escape_char);
                None
            }
            Expr::ILike {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                escape(pattern, escape_char);
                Some(Expr::Like {
                    negated: *negated,
                    any: *any,
                    expr: Box::new(call("pg_lower", vec![(**expr).clone()])),
                    pattern: Box::new(call("pg_lower", vec![(**pattern).clone()])),
                    escape_char: escape_char.clone(),
                })
            }
            // SQLite's collations are not Postgres': the default it is.
            Expr::Collate { expr, .. } => Some(Expr::Nested(expr.clone())),
            Expr::BinaryOp { left, op, right } => self.operator(left, op, right)?,
            // x = ANY(list): the catalogs keep lists as text ('{a,b}', int2vector's '1 2').
            Expr::AnyOp {
                left,
                compare_op: B::Eq,
                right,
                ..
            } => match right.as_ref() {
                Expr::Subquery(q) => Some(Expr::In {
                    expr: left.clone(),
                    target: ast::InTarget::Subquery(q.clone()),
                    negated: false,
                    global: false,
                }),
                _ => Some(call("pg_any", vec![(**left).clone(), (**right).clone()])),
            },
            Expr::Function(f) => function(f)?,
            _ => None,
        })
    }

    fn operator(&mut self, left: &Expr, op: &B, right: &Expr) -> Result<Option<Expr>, String> {
        let pair = || vec![left.clone(), right.clone()];
        if let Some((negated, ci)) = regex_op(op) {
            let m = call("pg_regex", vec![left.clone(), right.clone(), int(i64::from(ci))]);
            return Ok(Some(if negated {
                Expr::UnaryOp {
                    op: ast::UnaryOperator::Not,
                    expr: Box::new(m),
                }
            } else {
                m
            }));
        }
        Ok(match op {
            B::AtArrow => Some(call("pg_json_contains", pair())),
            B::ArrowAt => Some(call("pg_json_contains", vec![right.clone(), left.clone()])),
            B::Question => Some(call("pg_json_exists", pair())),
            B::QuestionPipe | B::QuestionAnd => {
                let name = if matches!(op, B::QuestionPipe) {
                    "pg_json_exists_any"
                } else {
                    "pg_json_exists_all"
                };
                Some(call(name, vec![left.clone(), text_list(right)]))
            }
            // SQLite's -> is Postgres'; its ->> keeps numbers as numbers, true as 1.
            B::LongArrow => Some(call(
                "pg_json_unquote",
                vec![Expr::Nested(Box::new(Expr::BinaryOp {
                    left: Box::new(left.clone()),
                    op: B::Arrow,
                    right: Box::new(right.clone()),
                }))],
            )),
            B::HashArrow => Some(call("pg_json_path", vec![left.clone(), text_list(right)])),
            B::HashLongArrow => Some(call(
                "pg_json_unquote",
                vec![call("pg_json_path", vec![left.clone(), text_list(right)])],
            )),
            B::StringConcat if self.kind(left) == Some(Kind::Json) || self.kind(right) == Some(Kind::Json) => {
                Some(call("pg_json_concat", pair()))
            }
            B::Minus | B::Plus | B::Multiply => {
                let (l, r) = (self.kind(left), self.kind(right));
                let sign = if matches!(op, B::Minus) { -1 } else { 1 };
                match (op, l, r) {
                    (B::Minus, Some(Kind::Json), _) => Some(call("pg_json_delete", pair())),
                    (B::Multiply, Some(Kind::Interval), _) => Some(call("pg_interval_mul", pair())),
                    (B::Multiply, _, Some(Kind::Interval)) => {
                        Some(call("pg_interval_mul", vec![right.clone(), left.clone()]))
                    }
                    (B::Plus | B::Minus, _, Some(Kind::Interval)) => {
                        Some(call("pg_time_add", vec![left.clone(), right.clone(), int(sign)]))
                    }
                    (B::Plus, Some(Kind::Interval), _) => {
                        Some(call("pg_time_add", vec![right.clone(), left.clone(), int(1)]))
                    }
                    (B::Minus, Some(Kind::Time), Some(Kind::Time)) => Some(call("pg_time_diff", pair())),
                    _ => None,
                }
            }
            _ => None,
        })
    }
}

/// The call f becomes, None when it stays (under another name, perhaps).
fn function(f: &mut ast::Function) -> Result<Option<Expr>, String> {
    let name = strip_schema(f);
    if let Some(sql) = catalog_call(&name, f) {
        return Ok(Some(Expr::Nested(Box::new(parse_expr(&sql)?))));
    }
    let to = match name.as_str() {
        // Under other names, so an index made on SQLite's own lower() stays what it was.
        "lower" => "pg_lower",
        "upper" => "pg_upper",
        "random" => "pg_random",
        "current_timestamp" | "clock_timestamp" | "statement_timestamp" | "transaction_timestamp" => {
            f.args = ast::FunctionArguments::List(ast::FunctionArgumentList {
                duplicate_treatment: None,
                args: vec![],
                clauses: vec![],
            });
            "now"
        }
        "char_length" | "character_length" => "length",
        "btrim" => "trim",
        "strpos" => "instr",
        "bool_or" => "max",
        "bool_and" | "every" => "min",
        "date_part" => "pg_extract",
        "jsonb_set" => "pg_json_set",
        "jsonb_typeof" | "json_typeof" => "pg_json_typeof",
        "jsonb_array_length" => "json_array_length",
        "jsonb_build_object" | "json_build_object" => "json_object",
        "jsonb_build_array" | "json_build_array" => "json_array",
        "jsonb_agg" | "json_agg" => "json_group_array",
        "percentile_cont" | "percentile_disc" => {
            let [of] = f.within_group.as_slice() else {
                return Err(format!("WITHIN GROUP is required for ordered-set aggregate {name}"));
            };
            let desc = matches!(of.options.sort, Some(ast::OrderBySort::Desc));
            let fraction = args(f).first().copied().cloned().unwrap_or_else(|| int(0));
            let Expr::Function(mut g) = call(
                &format!("pg_{name}"),
                vec![of.expr.clone(), fraction, int(i64::from(desc))],
            ) else {
                return Ok(None);
            };
            g.filter = f.filter.take();
            return Ok(Some(Expr::Function(g)));
        }
        _ => return Ok(None),
    };
    f.name = ObjectName::from(vec![Ident::new(to)]);
    Ok(None)
}

fn escape(pattern: &Expr, escape_char: &mut Option<Box<Expr>>) {
    let plain = matches!(pattern, Expr::Value(v)
        if matches!(&v.value, Value::SingleQuotedString(s) if !s.contains('\\')));
    match escape_char {
        None if !plain => *escape_char = Some(Box::new(text("\\"))),
        // ESCAPE '': none.
        Some(c) if c.to_string() == "''" => *escape_char = None,
        _ => {}
    }
}

/// `ARRAY['a', 'b']` of literals, as the text of an array; anything else as it is.
fn text_list(e: &Expr) -> Expr {
    let Expr::Array(a) = e else { return e.clone() };
    let mut out = Vec::new();
    for item in &a.elem {
        let Expr::Value(v) = item else { return e.clone() };
        let (Value::SingleQuotedString(s) | Value::Number(s, _)) = &v.value else {
            return e.clone();
        };
        out.push(format!("\"{}\"", s.replace('\\', "\\\\").replace('"', "\\\"")));
    }
    text(&format!("{{{}}}", out.join(",")))
}

/// Literals that meet a typed column take the form its values are kept in: a timestamp
/// in UTC, a UUID in lower case. One that is no value of the type is an error.
pub fn literals(
    stmt: &mut ast::Statement,
    catalog: &mut Catalog<'_>,
    tables: &[String],
) -> Result<(), (&'static str, String)> {
    let mut seen: HashMap<String, Option<u32>> = HashMap::new();
    let mut oid = |c: &str| {
        *seen.entry(c.to_string()).or_insert_with(|| {
            catalog
                .column(tables, c)
                .map(|c| types::oid_of_decl(c.decl.as_deref()))
                .filter(|o| {
                    matches!(
                        *o,
                        types::TIMESTAMP | types::TIMESTAMPTZ | types::DATE | types::UUID | types::BOOL
                    )
                })
        })
    };
    let mut fix = |e: &mut Expr, column: &str| -> Result<(), (&'static str, String)> {
        let Expr::Value(v) = e else { return Ok(()) };
        let Value::SingleQuotedString(s) = &v.value else {
            return Ok(());
        };
        if let Some(oid) = oid(column) {
            v.value = match types::param(Some(s.as_bytes()), oid, false)? {
                rusqlite::types::Value::Integer(n) => Value::Number(n.to_string(), false),
                rusqlite::types::Value::Text(t) => Value::SingleQuotedString(t),
                _ => return Ok(()),
            };
        }
        Ok(())
    };
    match stmt {
        ast::Statement::Insert(ins) => {
            let cols: Vec<String> = ins.columns.iter().map(object_text).collect();
            if let Some(src) = &mut ins.source
                && let ast::SetExpr::Values(v) = src.body.as_mut()
            {
                for row in &mut v.rows {
                    for (e, c) in row.iter_mut().zip(&cols) {
                        fix(e, c)?;
                    }
                }
            }
        }
        ast::Statement::Update(up) => {
            for a in &mut up.assignments {
                if let ast::AssignmentTarget::ColumnName(name) = &a.target {
                    let c = object_text(name);
                    fix(&mut a.value, c.rsplit('.').next().unwrap_or(&c))?;
                }
            }
        }
        _ => {}
    }
    let mut err = Ok(());
    let _ = ast::visit_expressions_mut(stmt, |e: &mut Expr| {
        if let Expr::BinaryOp {
            left,
            op: B::Eq | B::NotEq | B::Lt | B::LtEq | B::Gt | B::GtEq,
            right,
        } = e
            && let Some(c) = column_name(left)
            && let Err(e) = fix(right, &c)
        {
            err = Err(e);
        }
        ControlFlow::<()>::Continue(())
    });
    err
}

/// The column an expression is, without its table.
pub fn column_name(e: &Expr) -> Option<String> {
    match e {
        Expr::Identifier(i) => Some(i.value.clone()),
        Expr::CompoundIdentifier(v) => v.last().map(|i| i.value.clone()),
        _ => None,
    }
}
