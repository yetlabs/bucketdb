//! The rewrites that change a query's shape: DISTINCT ON, where NULLs sort, a table
//! alias with a column list, DELETE ... USING.

use crate::catalog::Catalog;
use crate::sql::{output_name, parse_expr, parse_query, relation};
use sqlparser::ast::{self, Expr, Ident, OrderByExpr, OrderByKind, Query, SelectItem, SetExpr, Statement, TableFactor};
use std::ops::ControlFlow;

pub struct Queries<'a, 'b> {
    pub catalog: &'a mut Catalog<'b>,
    pub error: Option<String>,
}

impl ast::VisitorMut for Queries<'_, '_> {
    type Break = ();

    fn post_visit_query(&mut self, q: &mut Query) -> ControlFlow<()> {
        if let Err(e) = distinct_on(q) {
            self.error.get_or_insert(e);
        }
        self.nulls(q);
        ControlFlow::Continue(())
    }

    fn post_visit_table_factor(&mut self, tf: &mut TableFactor) -> ControlFlow<()> {
        if let Err(e) = alias_columns(tf) {
            self.error.get_or_insert(e);
        }
        ControlFlow::Continue(())
    }

    fn post_visit_expr(&mut self, e: &mut Expr) -> ControlFlow<()> {
        if let Expr::Function(f) = e
            && let Some(ast::WindowType::WindowSpec(w)) = &mut f.over
        {
            for o in &mut w.order_by {
                place_nulls(o);
            }
        }
        ControlFlow::Continue(())
    }
}

/// NULLs sort as the largest value in Postgres, as the smallest in SQLite.
fn place_nulls(o: &mut OrderByExpr) {
    if o.options.nulls_first.is_none() {
        o.options.nulls_first = Some(matches!(o.options.sort, Some(ast::OrderBySort::Desc)));
    }
}

impl Queries<'_, '_> {
    /// Says where NULLs go in ORDER BY, but for a column that has none: SQLite then
    /// takes the order from an index more often.
    fn nulls(&mut self, q: &mut Query) {
        let Some(ast::OrderBy {
            kind: OrderByKind::Expressions(order),
            ..
        }) = &mut q.order_by
        else {
            return;
        };
        let tables = match q.body.as_ref() {
            SetExpr::Select(sel) => plain_tables(sel),
            _ => None,
        };
        for o in order {
            let column = match &o.expr {
                Expr::Identifier(i) => Some(&i.value),
                Expr::CompoundIdentifier(v) => v.last().map(|i| &i.value),
                _ => None,
            };
            let never = match (column, &tables) {
                (Some(c), Some(tables)) => {
                    // A name that is no table of the database (a CTE's) proves nothing.
                    tables.iter().all(|t| !self.catalog.columns(t).is_empty())
                        && self.catalog.column(tables, c).is_some_and(|c| c.not_null)
                }
                _ => false,
            };
            if !never {
                place_nulls(o);
            }
        }
    }
}

/// The tables of a FROM that has nothing else, and no outer join to make NULLs.
fn plain_tables(sel: &ast::Select) -> Option<Vec<String>> {
    let mut out = Vec::new();
    for t in &sel.from {
        out.push(relation(&t.relation)?);
        for j in &t.joins {
            if !matches!(
                j.join_operator,
                ast::JoinOperator::Join(_) | ast::JoinOperator::Inner(_) | ast::JoinOperator::CrossJoin(_)
            ) {
                return None;
            }
            out.push(relation(&j.relation)?);
        }
    }
    Some(out)
}

fn list<T: ToString>(items: &[T]) -> String {
    items.iter().map(ToString::to_string).collect::<Vec<_>>().join(", ")
}

/// An ORDER BY or DISTINCT ON term that is a position or an output name, as the
/// expression it stands for.
fn resolve(e: &Expr, projection: &[SelectItem]) -> Expr {
    let item = match e {
        Expr::Value(v) => match &v.value {
            ast::Value::Number(n, _) => n.parse::<usize>().ok().and_then(|n| projection.get(n.wrapping_sub(1))),
            _ => None,
        },
        Expr::Identifier(i) => projection
            .iter()
            .find(|item| matches!(item, SelectItem::ExprWithAlias { alias, .. } if alias.value == i.value)),
        _ => None,
    };
    match item {
        Some(SelectItem::UnnamedExpr(x) | SelectItem::ExprWithAlias { expr: x, .. }) => x.clone(),
        _ => e.clone(),
    }
}

/// `SELECT DISTINCT ON (a) ... ORDER BY a, b` is the first row of each a: the ones
/// row_number() numbers 1. The number must not show in the result, so the numbered
/// query goes inside: by its columns, or by rowid when the list is a `*`.
fn distinct_on(q: &mut Query) -> Result<(), String> {
    let SetExpr::Select(sel) = q.body.as_mut() else {
        return Ok(());
    };
    let Some(ast::Distinct::On(on)) = &sel.distinct else {
        return Ok(());
    };
    let order: Vec<OrderByExpr> = match &q.order_by {
        Some(ast::OrderBy {
            kind: OrderByKind::Expressions(o),
            ..
        }) => o
            .iter()
            .map(|o| {
                let mut o = o.clone();
                o.expr = resolve(&o.expr, &sel.projection);
                place_nulls(&mut o);
                o
            })
            .collect(),
        _ => vec![],
    };
    let on: Vec<Expr> = on.iter().map(|e| resolve(e, &sel.projection)).collect();
    let by = if order.is_empty() {
        String::new()
    } else {
        format!(" ORDER BY {}", list(&order))
    };
    let number = format!("row_number() OVER (PARTITION BY {}{by}) AS bucketdb_n", list(&on));
    let mut inner = sel.clone();
    inner.distinct = None;

    let star = |i: &SelectItem| matches!(i, SelectItem::Wildcard(_) | SelectItem::QualifiedWildcard(..));
    if sel.projection.iter().any(star) {
        let [
            ast::TableWithJoins {
                relation: TableFactor::Table { name, alias, .. },
                joins,
            },
        ] = sel.from.as_slice()
        else {
            return Err("DISTINCT ON with * takes one table: name the columns".into());
        };
        if !joins.is_empty() {
            return Err("DISTINCT ON with * takes one table, with no joins: name the columns".into());
        }
        let table = alias.as_ref().map_or_else(|| name.to_string(), |a| a.name.to_string());
        inner.projection = items(&format!("{table}.rowid AS bucketdb_row, {number}"))?;
        sel.selection = Some(parse_expr(&format!(
            "{table}.rowid IN (SELECT bucketdb_row FROM ({inner}) AS bucketdb_t WHERE bucketdb_n = 1)"
        ))?);
        sel.distinct = None;
        return Ok(());
    }

    let mut cols = Vec::new();
    let mut names = Vec::new();
    for (i, item) in sel.projection.iter().enumerate() {
        let (SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. }) = item else {
            return Err("this select list is not supported with DISTINCT ON".into());
        };
        cols.push(format!("{e} AS bucketdb_c{i}"));
        names.push(format!(
            "bucketdb_c{i} AS {}",
            Ident::with_quote('"', output_name(item))
        ));
    }
    let mut outer_order = Vec::new();
    for (i, o) in order.iter().enumerate() {
        cols.push(format!("{} AS bucketdb_o{i}", o.expr));
        let mut o = o.clone();
        o.expr = Expr::Identifier(Ident::new(format!("bucketdb_o{i}")));
        outer_order.push(o);
    }
    cols.push(number);
    inner.projection = items(&cols.join(", "))?;
    let outer = parse_query(&format!(
        "SELECT {} FROM ({inner}) AS bucketdb_t WHERE bucketdb_n = 1",
        names.join(", ")
    ))?;
    q.body = outer.body;
    if let Some(o) = &mut q.order_by {
        o.kind = OrderByKind::Expressions(outer_order);
    }
    Ok(())
}

fn items(list: &str) -> Result<Vec<SelectItem>, String> {
    match *parse_query(&format!("SELECT {list}"))?.body {
        SetExpr::Select(s) => Ok(s.projection),
        _ => Err("not a select list".into()),
    }
}

/// `(VALUES ...) AS v (a, b)`: SQLite has no column list there, so the columns are
/// named inside.
fn alias_columns(tf: &mut TableFactor) -> Result<(), String> {
    let TableFactor::Derived {
        subquery,
        alias: Some(alias),
        ..
    } = tf
    else {
        return Ok(());
    };
    if alias.columns.is_empty() {
        return Ok(());
    }
    let names: Vec<Ident> = alias.columns.iter().map(|c| c.name.clone()).collect();
    match subquery.body.as_mut() {
        SetExpr::Values(_) => {
            let cols: Vec<String> = names
                .iter()
                .enumerate()
                .map(|(i, n)| format!("column{} AS {n}", i + 1))
                .collect();
            **subquery = *parse_query(&format!("SELECT {} FROM ({subquery})", cols.join(", ")))?;
        }
        SetExpr::Select(sel) => {
            for (item, name) in sel.projection.iter_mut().zip(names) {
                match item {
                    SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                        *item = SelectItem::ExprWithAlias {
                            expr: e.clone(),
                            alias: name,
                        };
                    }
                    _ => return Err("a column list on a subquery that selects * is not supported".into()),
                }
            }
        }
        _ => return Err("a column list on this subquery is not supported".into()),
    }
    alias.columns.clear();
    Ok(())
}

/// What UPDATE and DELETE write otherwise in SQLite: `AS` before an alias, no USING,
/// and only bare columns in RETURNING.
pub fn write(stmt: &mut Statement) -> Result<(), String> {
    let (target, returning) = match stmt {
        Statement::Update(up) => (&mut up.table.relation, &mut up.returning),
        Statement::Delete(del) => {
            let (ast::FromTable::WithFromKeyword(from) | ast::FromTable::WithoutKeyword(from)) = &mut del.from;
            let Some(first) = from.first_mut() else {
                return Ok(());
            };
            if let Some(using) = del.using.take() {
                let table = first.relation.to_string();
                let name = match &first.relation {
                    TableFactor::Table { alias: Some(a), .. } => a.name.to_string(),
                    _ => table.clone(),
                };
                let filter = del.selection.take().map(|e| format!(" WHERE {e}")).unwrap_or_default();
                del.selection = Some(parse_expr(&format!(
                    "{name}.rowid IN (SELECT {name}.rowid FROM {table}, {}{filter})",
                    list(&using)
                ))?);
            }
            (&mut first.relation, &mut del.returning)
        }
        Statement::Insert(ins) => {
            // SQLite reads the ON of ON CONFLICT as a join's unless a WHERE ends the query.
            if ins.on.is_some()
                && let Some(src) = &mut ins.source
                && let SetExpr::Select(sel) = src.body.as_mut()
                && !sel.from.is_empty()
                && sel.selection.is_none()
            {
                sel.selection = Some(parse_expr("true")?);
            }
            bare(&mut ins.returning);
            return Ok(());
        }
        _ => return Ok(()),
    };
    if let TableFactor::Table { alias: Some(a), .. } = target {
        a.explicit = true;
    }
    bare(returning);
    Ok(())
}

fn bare(returning: &mut Option<Vec<SelectItem>>) {
    for item in returning.iter_mut().flatten() {
        match item {
            SelectItem::QualifiedWildcard(_, options) => *item = SelectItem::Wildcard(options.clone()),
            SelectItem::UnnamedExpr(e) | SelectItem::ExprWithAlias { expr: e, .. } => {
                if let Expr::CompoundIdentifier(v) = e
                    && let Some(last) = v.last()
                {
                    *e = Expr::Identifier(last.clone());
                }
            }
            _ => {}
        }
    }
}
