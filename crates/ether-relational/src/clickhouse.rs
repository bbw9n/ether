//! A ClickHouse table as a Scan resource, over ClickHouse's HTTP interface.
//!
//!   resource sales: Scan[{ day: String }, Sale] = clickhouse {
//!     service = "analytics.clickhouse"      // HOST:PORT of the HTTP interface (8123)
//!     table = "analytics.daily_sales"
//!     rename = { shop_id = "shopId" }       // ClickHouse column -> field
//!     maxRows = 100000
//!   }
//!
//! Each read is one `SELECT <columns used> FROM <table> WHERE <pushed filters> LIMIT n`.
//! ClickHouse applies comparisons of a column with a value, IN, BETWEEN, LIKE, IS NULL,
//! and AND/OR/NOT over those. A `GROUP BY` over plain columns with sum, count, min, max
//! or avg is sent whole when every filter under it is one of those; joins and everything
//! else run in Ether on the rows that come back. The fields of the Scan's filter type are the columns a query
//! must constrain (with =, a range, IN or BETWEEN); `Unit` means none.
//!
//! Values are sent as ClickHouse query parameters (`{p0:String}`), never written into
//! the SQL. Table and column names come from the catalog and are checked to be plain
//! identifiers.
//!
// ponytail: the declared columns are not compared with the table's real ones when the
// catalog is loaded (that would need ClickHouse at publish time); a wrong name or type
// is an error on the first read. Joins, HAVING, ORDER BY and aggregates of expressions
// are not sent to ClickHouse: when a whole query lives in one ClickHouse, a view there is
// the better tool. Plain HTTP only: the workspace's reqwest has no TLS.

use crate::{comparison, Agg, AggFn, R};
use datafusion::common::ScalarValue;
use datafusion::logical_expr::{Between, Expr, Like, Operator};
use ether_catalog::decl::{Decls, ResourceDecl};
use ether_catalog::ty::Ty;
use ether_core::{Caller, Value};
use futures::future::{BoxFuture, FutureExt};
use serde_json::Value as J;
use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

/// How to sign in, read from the environment by the server. Never logged.
#[derive(Clone, Default)]
pub struct Credentials {
    pub user: Option<String>,
    pub password: Option<String>,
}

pub struct ClickHouse {
    http: reqwest::Client,
    /// `http://host:port/`
    url: String,
    credentials: Credentials,
    /// Quoted, e.g. `` `analytics`.`daily_sales` ``.
    table: String,
    /// field -> ClickHouse column
    columns: BTreeMap<String, String>,
    /// field -> type, for the fields of the row.
    fields: BTreeMap<String, Ty>,
    required: Vec<String>,
    row: Ty,
    max_rows: usize,
    timeout: Duration,
}

fn identifier(s: &str) -> bool {
    let mut chars = s.chars();
    chars.next().is_some_and(|c| c.is_ascii_alphabetic() || c == '_') && chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
}

impl ClickHouse {
    pub fn from_decl(decl: &ResourceDecl, decls: &Decls, addr: &str, credentials: Credentials) -> R<ClickHouse> {
        let Some(Value::Str(table)) = decl.settings.get("table") else { return Err("a clickhouse resource needs `table`".into()) };
        let parts: Vec<&str> = table.split('.').collect();
        if parts.len() > 2 || !parts.iter().all(|p| identifier(p)) {
            return Err(format!("table {table:?} must be `table` or `database.table`, plain identifiers"));
        }
        let table = parts.iter().map(|p| format!("`{p}`")).collect::<Vec<_>>().join(".");
        let row = Ty::from_decl(decls, &decl.types[1])?;
        let Ty::Record(fields) = row.clone() else { return Err("the row type of a Scan must be a record".into()) };
        let mut columns: BTreeMap<String, String> = fields.keys().map(|f| (f.clone(), f.clone())).collect();
        match decl.settings.get("rename") {
            None => {}
            Some(Value::Record(m)) => {
                for (column, field) in m {
                    let Value::Str(field) = field else { return Err(format!("`rename.{column}` must be a field name")) };
                    *columns.get_mut(field).ok_or_else(|| format!("rename: the row type has no field {field}"))? = column.clone();
                }
            }
            Some(_) => return Err("`rename` must be a record".into()),
        }
        if let Some(bad) = columns.values().find(|c| !identifier(c)) {
            return Err(format!("column {bad:?} is not a plain identifier"));
        }
        let required = match Ty::from_decl(decls, &decl.types[0])? {
            Ty::Unit => vec![],
            Ty::Record(filter) => filter.into_keys().collect(),
            t => return Err(format!("the filter type lists the columns a query must constrain: a record or Unit, not {t}")),
        };
        if let Some(unknown) = required.iter().find(|f| !fields.contains_key(*f)) {
            return Err(format!("the filter type names {unknown}, which is not a field of the row"));
        }
        let Some(Value::Int(max_rows)) = decl.settings.get("maxRows") else { return Err("a Scan resource needs `maxRows`".into()) };
        let timeout = match decl.settings.get("timeout") {
            Some(Value::Int(ms)) if *ms > 0 => Duration::from_millis(*ms as u64),
            None => Duration::from_secs(10),
            Some(v) => return Err(format!("bad timeout {v:?}")),
        };
        Ok(ClickHouse { http: reqwest::Client::new(), url: format!("http://{addr}/"), credentials, table, columns, fields, required, row, max_rows: *max_rows as usize, timeout })
    }

    /// `e` as ClickHouse SQL, with its values added to `params`; `None` if ClickHouse
    /// cannot be given this filter as it is.
    fn sql(&self, e: &Expr, params: &mut Vec<(&'static str, String)>) -> Option<String> {
        let column = |e: &Expr| match e {
            Expr::Column(c) => self.columns.get(&c.name).map(|c| format!("`{c}`")),
            _ => None,
        };
        // A value becomes a typed parameter: ClickHouse parses it, nothing is spliced.
        fn value(v: &ScalarValue, params: &mut Vec<(&'static str, String)>) -> Option<String> {
            let (ty, text) = match v {
                ScalarValue::Int64(Some(n)) => ("Int64", n.to_string()),
                ScalarValue::Float64(Some(f)) if f.is_finite() => ("Float64", f.to_string()),
                ScalarValue::Boolean(Some(b)) => ("Bool", b.to_string()),
                // Escaped as ClickHouse reads parameter values (like a TSV field).
                ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => ("String", s.replace('\\', "\\\\").replace('\t', "\\t").replace('\n', "\\n").replace('\r', "\\r")),
                _ => return None,
            };
            params.push((ty, text));
            Some(format!("{{p{}:{ty}}}", params.len() - 1))
        }
        let literal = |e: &Expr, params: &mut Vec<(&'static str, String)>| match e {
            Expr::Literal(v, ..) => value(v, params),
            _ => None,
        };
        match e {
            Expr::BinaryExpr(b) if matches!(b.op, Operator::And | Operator::Or) => {
                let (l, r) = (self.sql(&b.left, params)?, self.sql(&b.right, params)?);
                Some(format!("({l} {} {r})", if b.op == Operator::And { "AND" } else { "OR" }))
            }
            Expr::BinaryExpr(_) => {
                let (name, op, v) = comparison(e)?;
                let op = match op {
                    Operator::Eq => "=",
                    Operator::NotEq => "!=",
                    Operator::Lt => "<",
                    Operator::LtEq => "<=",
                    Operator::Gt => ">",
                    Operator::GtEq => ">=",
                    _ => return None,
                };
                Some(format!("`{}` {op} {}", self.columns.get(name)?, value(v, params)?))
            }
            Expr::Not(inner) => Some(format!("NOT ({})", self.sql(inner, params)?)),
            Expr::IsNull(inner) => Some(format!("{} IS NULL", column(inner)?)),
            Expr::IsNotNull(inner) => Some(format!("{} IS NOT NULL", column(inner)?)),
            Expr::InList(list) if !list.list.is_empty() && list.list.len() <= 1000 => {
                let c = column(&list.expr)?;
                let values: Option<Vec<String>> = list.list.iter().map(|v| literal(v, params)).collect();
                Some(format!("{c} {}IN ({})", if list.negated { "NOT " } else { "" }, values?.join(", ")))
            }
            Expr::Between(Between { expr, negated, low, high }) => {
                let c = column(expr)?;
                let (low, high) = (literal(low, params)?, literal(high, params)?);
                Some(format!("{c} {}BETWEEN {low} AND {high}", if *negated { "NOT " } else { "" }))
            }
            Expr::Like(Like { negated, expr, pattern, escape_char: None, case_insensitive }) => {
                let c = column(expr)?;
                let pattern = literal(pattern, params)?;
                Some(format!("{c} {}{} {pattern}", if *negated { "NOT " } else { "" }, if *case_insensitive { "ILIKE" } else { "LIKE" }))
            }
            _ => None,
        }
    }

    /// The column a filter narrows, if it does: `c = v`, a range, IN or BETWEEN.
    fn constrains(e: &Expr) -> Option<&str> {
        match e {
            Expr::BinaryExpr(_) => comparison(e).filter(|(_, op, _)| *op != Operator::NotEq).map(|(name, ..)| name),
            Expr::InList(list) if !list.negated => match &*list.expr {
                Expr::Column(c) => Some(&c.name),
                _ => None,
            },
            Expr::Between(Between { expr, negated: false, .. }) => match &**expr {
                Expr::Column(c) => Some(&c.name),
                _ => None,
            },
            _ => None,
        }
    }

    /// The query for a read, and its parameters as (type, value).
    pub fn query(&self, filters: &[Expr], columns: &[String], limit: Option<usize>) -> R<(String, Vec<(&'static str, String)>)> {
        let mut params = Vec::new();
        let select: R<Vec<String>> = columns.iter().map(|f| self.columns.get(f).map(|c| format!("`{c}`")).ok_or_else(|| format!("no column for field {f}"))).collect();
        let mut sql = format!("SELECT {} FROM {}", select?.join(", "), self.table);
        let conditions: R<Vec<String>> = filters.iter().map(|f| self.sql(f, &mut params).ok_or_else(|| format!("cannot send the filter {f} to ClickHouse"))).collect();
        let conditions = conditions?;
        if !conditions.is_empty() {
            sql += &format!(" WHERE {}", conditions.join(" AND "));
        }
        // One more than the cap, to tell "exactly the cap" from "too many".
        sql += &format!(" LIMIT {} FORMAT JSONCompactEachRow", limit.unwrap_or(self.max_rows + 1).min(self.max_rows + 1));
        Ok((sql, params))
    }

    /// One cell of a result row as a value of type `ty`. ClickHouse writes 64-bit
    /// integers as strings unless told otherwise, and a Bool column may be a UInt8.
    fn cell(j: &J, ty: &Ty) -> Option<Value> {
        Some(match (ty, j) {
            (Ty::Id(_, base), _) => Self::cell(j, base)?,
            (Ty::Opt(_), J::Null) => Value::none(),
            (Ty::Opt(inner), _) => Value::some(Self::cell(j, inner)?),
            (Ty::Int, J::Number(n)) => Value::Int(n.as_i64()?),
            (Ty::Int, J::String(s)) => Value::Int(s.parse().ok()?),
            (Ty::Float, J::Number(n)) => Value::from(n.as_f64()?),
            (Ty::Float, J::String(s)) => Value::from(s.parse::<f64>().ok()?),
            (Ty::Str, J::String(s)) => Value::Str(s.clone()),
            (Ty::Bool, J::Bool(b)) => Value::Bool(*b),
            (Ty::Bool, J::Number(n)) => Value::Bool(n.as_i64()? != 0),
            _ => return None,
        })
    }
}

impl crate::Source for ClickHouse {
    fn row(&self) -> &Ty {
        &self.row
    }
    fn pushes(&self, filter: &Expr) -> bool {
        self.sql(filter, &mut Vec::new()).is_some()
    }
    fn check(&self, filters: &[Expr]) -> R<()> {
        let constrained: Vec<&str> = filters.iter().filter_map(Self::constrains).collect();
        match self.required.iter().find(|r| !constrained.contains(&r.as_str())) {
            Some(missing) => Err(format!("the query must constrain {missing} (with =, a range, IN or BETWEEN); the table cannot be read without it")),
            None => Ok(()),
        }
    }
    fn scan(&self, filters: &[Expr], columns: &[String], limit: Option<usize>, _caller: Arc<Caller>) -> BoxFuture<'static, R<Vec<Value>>> {
        let types = columns.iter().map(|c| (c.clone(), self.fields.get(c).cloned().unwrap_or(Ty::Never))).collect();
        self.run(self.query(filters, columns, limit), types, limit, "rows match; narrow the filter")
    }
    fn aggregates(&self) -> bool {
        true
    }
    fn aggregate(&self, filters: &[Expr], group: &[String], aggregates: &[Agg], types: &[Ty], _caller: Arc<Caller>) -> BoxFuture<'static, R<Vec<Value>>> {
        let types = types.iter().enumerate().map(|(i, t)| (format!("c{i}"), t.clone())).collect();
        self.run(self.aggregate_query(filters, group, aggregates), types, None, "groups; narrow the filter")
    }
}

impl ClickHouse {
    /// The query for a `GROUP BY` done by ClickHouse. `-OrNull` gives SQL's answer over
    /// no rows (null); a bare `sum` would say 0.
    pub fn aggregate_query(&self, filters: &[Expr], group: &[String], aggregates: &[Agg]) -> R<(String, Vec<(&'static str, String)>)> {
        let column = |f: &String| self.columns.get(f).map(|c| format!("`{c}`")).ok_or_else(|| format!("no column for field {f}"));
        let keys: Vec<String> = group.iter().map(column).collect::<R<_>>()?;
        let mut select = keys.clone();
        for a in aggregates {
            let argument = a.column.as_ref().map(column).transpose()?;
            select.push(match (a.func, argument, a.distinct) {
                (AggFn::Count, None, _) => "count()".to_string(),
                (AggFn::Count, Some(c), false) => format!("count({c})"),
                (AggFn::Count, Some(c), true) => format!("uniqExact({c})"),
                (AggFn::Sum, Some(c), _) => format!("sumOrNull({c})"),
                (AggFn::Min, Some(c), _) => format!("minOrNull({c})"),
                (AggFn::Max, Some(c), _) => format!("maxOrNull({c})"),
                (AggFn::Avg, Some(c), _) => format!("avgOrNull({c})"),
                (f, None, _) => return Err(format!("{f:?} needs a column")),
            });
        }
        let mut params = Vec::new();
        let mut sql = format!("SELECT {} FROM {}", select.join(", "), self.table);
        let conditions: R<Vec<String>> = filters.iter().map(|f| self.sql(f, &mut params).ok_or_else(|| format!("cannot send the filter {f} to ClickHouse"))).collect();
        let conditions = conditions?;
        if !conditions.is_empty() {
            sql += &format!(" WHERE {}", conditions.join(" AND "));
        }
        if !keys.is_empty() {
            sql += &format!(" GROUP BY {}", keys.join(", "));
        }
        sql += &format!(" LIMIT {} FORMAT JSONCompactEachRow", self.max_rows + 1);
        Ok((sql, params))
    }

    /// Sends one query and reads its rows as records with the given fields.
    fn run(&self, query: R<(String, Vec<(&'static str, String)>)>, types: Vec<(String, Ty)>, limit: Option<usize>, too_many: &'static str) -> BoxFuture<'static, R<Vec<Value>>> {
        let mut request = self.http.post(&self.url).timeout(self.timeout);
        if let Some(user) = &self.credentials.user {
            request = request.header("X-ClickHouse-User", user);
        }
        if let Some(password) = &self.credentials.password {
            request = request.header("X-ClickHouse-Key", password);
        }
        let (table, max_rows) = (self.table.clone(), self.max_rows);
        async move {
            let (sql, params) = query?;
            let params: Vec<(String, String)> = params.into_iter().enumerate().map(|(i, (_, v))| (format!("param_p{i}"), v)).collect();
            let response = request.query(&params).body(sql).send().await.map_err(|e| format!("ClickHouse: {}", e.without_url()))?;
            let status = response.status();
            let body = response.text().await.map_err(|e| format!("ClickHouse: {}", e.without_url()))?;
            if !status.is_success() {
                // ClickHouse explains itself in the body: `Code: 60. DB::Exception: ...`.
                return Err(format!("ClickHouse ({status}): {}", body.chars().take(300).collect::<String>().trim()));
            }
            let mut rows = Vec::new();
            for line in body.lines().filter(|l| !l.is_empty()) {
                let J::Array(cells) = serde_json::from_str(line).map_err(|e| format!("ClickHouse: unreadable row: {e}"))? else { return Err("ClickHouse: a row is not an array".into()) };
                if cells.len() != types.len() {
                    return Err(format!("ClickHouse: a row has {} columns, expected {}", cells.len(), types.len()));
                }
                let row = types.iter().zip(&cells).map(|((name, ty), j)| ClickHouse::cell(j, ty).map(|v| (name.clone(), v)).ok_or_else(|| format!("column {name}: declared as {ty}, but ClickHouse returned {j}")));
                rows.push(Value::Record(row.collect::<R<_>>()?));
            }
            if limit.is_none() && rows.len() > max_rows {
                return Err(format!("{table}: more than maxRows = {max_rows} {too_many}"));
            }
            rows.truncate(limit.unwrap_or(max_rows));
            Ok(rows)
        }
        .boxed()
    }
}
