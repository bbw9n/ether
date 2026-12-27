//! The relational backend (plan section 10.2): a resource whose value is the result of a
//! SQL query, planned and run by DataFusion.
//!
//!   resource largeOrders: Fetch[{ day: String, minTotal: Float64 }, Unit, Seq[Row]] = relational {
//!     tables = { orders = "orders" }        // a Scan resource
//!     sql = "SELECT id, total FROM orders WHERE day = $day AND total >= $minTotal"
//!     maxRows = 10000
//!   }
//!
//! - A table is a Scan resource, a keyed Fetch resource (below), or a field of the key
//!   that is a sequence of records (rows the query already holds). The key's other fields
//!   are the SQL's `$parameters`; values are always bound, never spliced into the text.
//! - A keyed resource cannot be listed, only looked up: it must be joined with
//!   `table._key = <expression>`. Before the query runs, the other side of that join is
//!   evaluated, its distinct keys are fetched in batches, and the rows found become the
//!   table. A key with no value has no row (null in a left join); a failed lookup fails
//!   the query.
//! - An ID type stays with its column: comparing or joining a `ProductId` column with a
//!   `ShopId` column is refused when the catalog is loaded.
//! - DataFusion's optimizer decides what reaches the source. `day = $day` is sent to the
//!   service because the Scan declares `day` as a filter; `total >= $minTotal` is not
//!   declared, so it runs here on the rows that come back. A LIMIT reaches the source
//!   only when no filter is left to run here.
//! - A required filter that the SQL does not pin with `=` is an error when the catalog
//!   is loaded. Nothing falls back to a wider scan.
//! - A source that can aggregate (ClickHouse) is given a whole `GROUP BY` when it sits
//!   directly on that source's table and every filter is one the source applies.
//! - More than `maxRows` result rows is an error, not a truncated answer.
//!
// ponytail: columns are Bool, Int64, Float64, String and IDs over them, optional or not;
// nested records and lists are refused (and left out of a keyed resource's table). The
// lookup join is done in stages around DataFusion, not as a streaming operator inside it:
// the other side is held in memory (bounded by the scans' caps and `maxRows` keys), and
// the lookups call the connector directly, so they share no memo with the rest of the
// request and are not in its rpc count. The ID check sees column-to-column comparisons
// only, not parameters, casts or subqueries.

use datafusion::arrow::array::{Array, ArrayRef, BooleanArray, BooleanBuilder, Float64Array, Float64Builder, Int64Array, Int64Builder, RecordBatch, StringArray, StringBuilder};
use datafusion::arrow::compute::cast;
use datafusion::arrow::datatypes::{DataType, Field, Schema, SchemaRef};
use datafusion::catalog::{Session, TableProvider};
use datafusion::common::tree_node::Transformed;
use datafusion::common::{Column, ExprSchema, ScalarValue};
use datafusion::datasource::{provider_as_source, MemTable, TableType};
use datafusion::execution::context::SQLOptions;
use datafusion::execution::runtime_env::RuntimeEnvBuilder;
use datafusion::common::tree_node::{TreeNode, TreeNodeRecursion};
use datafusion::dataframe::DataFrame;
use datafusion::logical_expr::{BinaryExpr, Expr, LogicalPlan, LogicalPlanBuilder, Operator, TableProviderFilterPushDown};
use datafusion::physical_plan::ExecutionPlan;
use datafusion::prelude::{SessionConfig, SessionContext};
use ether_catalog::adapter::Scanner;
use ether_catalog::ty::Ty;
use ether_core::{Call, Caller, Connector, Outcome, Value};
use futures::future::{BoxFuture, FutureExt};
use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

pub mod clickhouse;

type R<T> = Result<T, String>;
type DfResult<T> = datafusion::error::Result<T>;

fn df(e: impl std::fmt::Display) -> String {
    e.to_string()
}

// ------------------------------------------------------------------ Arrow bridge

/// The Arrow type of a column and whether it may be null.
fn column(ty: &Ty) -> R<(DataType, bool)> {
    Ok(match ty {
        Ty::Bool => (DataType::Boolean, false),
        Ty::Int | Ty::IntLit => (DataType::Int64, false),
        Ty::Float => (DataType::Float64, false),
        Ty::Str | Ty::StrLit => (DataType::Utf8, false),
        Ty::Id(_, base) => column(base)?,
        Ty::Opt(inner) => (column(inner)?.0, true),
        t => return Err(format!("{t} cannot be a column; use Bool, Int64, Float64, String or an ID, optional or not")),
    })
}

/// Field metadata naming the column's ID type, e.g. `commerce.ShopId`.
const ID: &str = "ether.id";

fn id_of(ty: &Ty) -> Option<&str> {
    match ty {
        Ty::Id(name, _) => Some(name),
        Ty::Opt(inner) => id_of(inner),
        _ => None,
    }
}

fn field(name: &str, ty: &Ty) -> R<Field> {
    let (t, nullable) = column(ty).map_err(|e| format!("column {name}: {e}"))?;
    let metadata: std::collections::HashMap<String, String> = id_of(ty).map(|id| (ID.to_string(), id.to_string())).into_iter().collect();
    Ok(Field::new(name, t, nullable).with_metadata(metadata))
}

/// The row type must be given as declared: `base()` would drop the ID types.
fn schema(row: &Ty) -> R<SchemaRef> {
    let Ty::Record(fields) = row else { return Err(format!("a table row must be a record, not {row}")) };
    let fields: R<Vec<Field>> = fields.iter().map(|(name, ty)| field(name, ty)).collect();
    Ok(Arc::new(Schema::new(fields?)))
}

fn batch(schema: &SchemaRef, rows: &[Value]) -> R<RecordBatch> {
    let mut columns: Vec<ArrayRef> = Vec::new();
    for field in schema.fields() {
        // An optional value is `Opt`; a missing field is null too.
        let cells = rows.iter().map(|row| match row.field(field.name()) {
            Ok(Value::Opt(None)) | Err(_) => None,
            Ok(Value::Opt(Some(v))) => Some(*v),
            Ok(v) => Some(v),
        });
        macro_rules! build {
            ($builder:ty, $variant:path, $get:expr) => {{
                let mut b = <$builder>::new();
                for cell in cells {
                    match cell {
                        Some($variant(v)) => b.append_value($get(v)),
                        None if field.is_nullable() => b.append_null(),
                        other => return Err(format!("column {}: unexpected value {other:?}", field.name())),
                    }
                }
                Arc::new(b.finish()) as ArrayRef
            }};
        }
        columns.push(match field.data_type() {
            DataType::Boolean => build!(BooleanBuilder, Value::Bool, |v| v),
            DataType::Int64 => build!(Int64Builder, Value::Int, |v| v),
            DataType::Float64 => build!(Float64Builder, Value::Float, |v: ether_core::value::F64| v.0),
            _ => build!(StringBuilder, Value::Str, |v: String| v),
        });
    }
    if columns.is_empty() {
        return Err("a table needs at least one column".into());
    }
    RecordBatch::try_new(schema.clone(), columns).map_err(df)
}

/// What a result column is read as. Anything else must be cast in the SQL.
fn canonical(t: &DataType) -> Option<(DataType, Ty)> {
    Some(match t {
        DataType::Boolean => (DataType::Boolean, Ty::Bool),
        t if t.is_integer() => (DataType::Int64, Ty::Int),
        t if t.is_floating() => (DataType::Float64, Ty::Float),
        DataType::Decimal128(..) | DataType::Decimal256(..) => (DataType::Float64, Ty::Float),
        DataType::Utf8 | DataType::LargeUtf8 | DataType::Utf8View => (DataType::Utf8, Ty::Str),
        _ => return None,
    })
}

fn rows(batches: &[RecordBatch]) -> R<Vec<Value>> {
    let mut out = Vec::new();
    for b in batches {
        let mut columns = Vec::new();
        for (field, array) in b.schema().fields().iter().zip(b.columns()) {
            let (to, _) = canonical(field.data_type()).ok_or_else(|| format!("column {} has type {}", field.name(), field.data_type()))?;
            columns.push((field.name().clone(), field.is_nullable(), cast(array, &to).map_err(df)?));
        }
        for i in 0..b.num_rows() {
            let cell = |(name, nullable, array): &(String, bool, ArrayRef)| {
                let any = array.as_any();
                let v = if array.is_null(i) {
                    None
                } else if let Some(a) = any.downcast_ref::<Int64Array>() {
                    Some(Value::Int(a.value(i)))
                } else if let Some(a) = any.downcast_ref::<Float64Array>() {
                    Some(Value::from(a.value(i)))
                } else if let Some(a) = any.downcast_ref::<BooleanArray>() {
                    Some(Value::Bool(a.value(i)))
                } else {
                    any.downcast_ref::<StringArray>().map(|a| Value::Str(a.value(i).to_string()))
                };
                let v = match (v, nullable) {
                    (Some(v), false) => v,
                    (Some(v), true) => Value::some(v),
                    (None, _) => Value::none(),
                };
                (name.clone(), v)
            };
            out.push(Value::Record(columns.iter().map(cell).collect()));
        }
    }
    Ok(out)
}

fn scalar(v: &Value, ty: &Ty) -> R<ScalarValue> {
    let (t, _) = column(ty)?;
    Ok(match (v, t) {
        (Value::Opt(Some(v)), _) => scalar(v, ty)?,
        (Value::Bool(b), _) => ScalarValue::Boolean(Some(*b)),
        (Value::Int(n), _) => ScalarValue::Int64(Some(*n)),
        (Value::Float(f), _) => ScalarValue::Float64(Some(f.0)),
        (Value::Str(s), _) => ScalarValue::Utf8(Some(s.clone())),
        (Value::Opt(None), t) => ScalarValue::try_from(&t).map_err(df)?,
        (v, _) => return Err(format!("{v:?} cannot be a SQL parameter")),
    })
}

fn from_scalar(s: &ScalarValue) -> Option<Value> {
    Some(match s {
        ScalarValue::Boolean(Some(b)) => Value::Bool(*b),
        ScalarValue::Int64(Some(n)) => Value::Int(*n),
        ScalarValue::Float64(Some(f)) => Value::from(*f),
        ScalarValue::Utf8(Some(s)) | ScalarValue::LargeUtf8(Some(s)) | ScalarValue::Utf8View(Some(s)) => Value::Str(s.clone()),
        _ => return None,
    })
}

// ------------------------------------------------------------- a Scan as a table

/// Something that can be listed with filters: what a Scan resource is to DataFusion.
/// A source says exactly which filters it applies itself; DataFusion applies the rest
/// to the rows that come back, and gives a limit only when there is no rest.
pub trait Source: Send + Sync + 'static {
    /// The declared row type.
    fn row(&self) -> &Ty;
    /// Whether the source applies this filter itself, exactly.
    fn pushes(&self, filter: &Expr) -> bool;
    /// Fails when `filters` (the ones `pushes` accepted) leave out something the source
    /// requires. Checked when the catalog is loaded and again before every read.
    fn check(&self, filters: &[Expr]) -> R<()>;
    /// The matching rows, with at least the fields in `columns`. Reading everything
    /// (`limit` is `None`) fails when there are more rows than the source's cap.
    fn scan(&self, filters: &[Expr], columns: &[String], limit: Option<usize>, caller: Arc<Caller>) -> BoxFuture<'static, R<Vec<Value>>>;
    /// Whether the source can group and aggregate itself.
    fn aggregates(&self) -> bool {
        false
    }
    /// One row per group of the rows matching `filters`: fields `c0`, `c1`, ... are the
    /// `group` columns and then the `aggregates`, with the given types. An aggregate over
    /// no rows is null, except a count, which is 0. More groups than the source's cap is
    /// an error.
    fn aggregate(&self, _filters: &[Expr], _group: &[String], _aggregates: &[Agg], _types: &[Ty], _caller: Arc<Caller>) -> BoxFuture<'static, R<Vec<Value>>> {
        futures::future::ready(Err("this source cannot aggregate".into())).boxed()
    }
}

#[derive(Clone, Copy, Debug, PartialEq)]
pub enum AggFn {
    Sum,
    Count,
    Min,
    Max,
    Avg,
}

/// One aggregate over a column; a count may have no column (`count(*)`).
#[derive(Clone, Debug)]
pub struct Agg {
    pub func: AggFn,
    pub column: Option<String>,
    /// Only for a count: `count(DISTINCT column)`.
    pub distinct: bool,
}

/// `GROUP BY` done by the source: stands where the Aggregate node stood in the plan.
struct AggTable {
    label: String,
    schema: SchemaRef,
    source: Arc<dyn Source>,
    filters: Vec<Expr>,
    group: Vec<String>,
    aggregates: Vec<Agg>,
    types: Vec<Ty>,
    caller: Option<Arc<Caller>>,
    /// Read once: a lookup join may evaluate this side before the query does.
    rows: Mutex<Option<Vec<Value>>>,
}

impl std::fmt::Debug for AggTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "AggTable({})", self.label)
    }
}

#[async_trait::async_trait]
impl TableProvider for AggTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, _filters: &[Expr], limit: Option<usize>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let fail = |e: String| datafusion::error::DataFusionError::Plan(format!("table {}: {e}", self.label));
        self.source.check(&self.filters).map_err(fail)?;
        let known = self.rows.lock().unwrap().clone();
        let rows = match (known, &self.caller) {
            (Some(rows), _) => rows,
            (None, None) => vec![],
            (None, Some(caller)) => {
                let rows = self.source.aggregate(&self.filters, &self.group, &self.aggregates, &self.types, caller.clone()).await.map_err(fail)?;
                *self.rows.lock().unwrap() = Some(rows.clone());
                rows
            }
        };
        mem_scan(&self.schema, &rows).map_err(fail)?.scan(state, projection, &[], limit).await
    }
}

/// The table an aggregate reads, if nothing but renaming stands between them.
fn base_scan(plan: &LogicalPlan) -> Option<&datafusion::logical_expr::TableScan> {
    match plan {
        LogicalPlan::TableScan(t) => Some(t),
        LogicalPlan::SubqueryAlias(a) => base_scan(&a.input),
        LogicalPlan::Projection(p) if p.expr.iter().all(|e| matches!(e, Expr::Column(_))) => base_scan(&p.input),
        _ => None,
    }
}

/// `sum(column)` and the like; `None` for anything a source is not asked to compute.
fn agg_of(e: &Expr) -> Option<Agg> {
    let e = match e {
        Expr::Alias(a) => &*a.expr,
        e => e,
    };
    let Expr::AggregateFunction(f) = e else { return None };
    let p = &f.params;
    if p.filter.is_some() || !p.order_by.is_empty() || p.null_treatment.is_some() {
        return None;
    }
    let func = match f.func.name() {
        "sum" => AggFn::Sum,
        "count" => AggFn::Count,
        "min" => AggFn::Min,
        "max" => AggFn::Max,
        "avg" => AggFn::Avg,
        _ => return None,
    };
    let column = match p.args.as_slice() {
        [Expr::Column(c)] => Some(c.name.clone()),
        // An average of integers arrives as an average of the column cast to a float,
        // which is what the source's own average computes.
        [Expr::Cast(cast)] if func == AggFn::Avg && matches!(&*cast.expr, Expr::Column(_)) => match &*cast.expr {
            Expr::Column(c) => Some(c.name.clone()),
            _ => None,
        },
        // `count(*)` arrives as a count of a constant.
        [] | [Expr::Literal(..)] if func == AggFn::Count && !p.distinct => None,
        _ => return None,
    };
    (!p.distinct || func == AggFn::Count).then_some(Agg { func, column, distinct: p.distinct })
}

/// `column <op> literal`, either way round.
fn comparison(e: &Expr) -> Option<(&str, Operator, &ScalarValue)> {
    let Expr::BinaryExpr(BinaryExpr { left, op, right }) = e else { return None };
    match (&**left, &**right) {
        (Expr::Column(c), Expr::Literal(v, ..)) => Some((&c.name, *op, v)),
        (Expr::Literal(v, ..), Expr::Column(c)) => Some((&c.name, op.swap()?, v)),
        _ => None,
    }
}

/// A listing RPC: equality on its declared filter fields, and a limit if it has one.
pub struct RpcScan(pub Arc<Scanner>);

impl RpcScan {
    fn pushed(&self, e: &Expr) -> Option<(String, Value)> {
        let (name, Operator::Eq, literal) = comparison(e)? else { return None };
        let filters = self.0.filters();
        let (ty, _) = filters.get(name)?;
        // The service gets the value only if it is the filter's own type.
        ty.base().coerce(from_scalar(literal)?).ok().map(|v| (name.to_string(), v))
    }
}

impl Source for RpcScan {
    fn row(&self) -> &Ty {
        &self.0.row
    }
    fn pushes(&self, filter: &Expr) -> bool {
        self.pushed(filter).is_some()
    }
    fn check(&self, filters: &[Expr]) -> R<()> {
        let pushed: BTreeMap<String, Value> = filters.iter().filter_map(|f| self.pushed(f)).collect();
        match self.0.filters().iter().find(|(name, (_, required))| *required && !pushed.contains_key(*name)) {
            Some((missing, _)) => Err(format!("the query must pin {missing} with `{missing} = ...`; the source cannot be read without it")),
            None => Ok(()),
        }
    }
    fn scan(&self, filters: &[Expr], _columns: &[String], limit: Option<usize>, caller: Arc<Caller>) -> BoxFuture<'static, R<Vec<Value>>> {
        self.0.scan(filters.iter().filter_map(|f| self.pushed(f)).collect(), limit, caller)
    }
}

/// A source as a DataFusion table. It reads the rows when the physical plan is made.
struct ScanTable {
    name: String,
    schema: SchemaRef,
    source: Arc<dyn Source>,
    /// Who is asking. `None` when the catalog is being checked: nothing is called.
    caller: Option<Arc<Caller>>,
    /// Rows already read in this run, by what was asked. A lookup join evaluates its
    /// other side before the query does, and the service must not be asked twice.
    memo: Mutex<BTreeMap<String, Vec<Value>>>,
}

impl std::fmt::Debug for ScanTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "ScanTable({})", self.name)
    }
}

#[async_trait::async_trait]
impl TableProvider for ScanTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    fn supports_filters_pushdown(&self, filters: &[&Expr]) -> DfResult<Vec<TableProviderFilterPushDown>> {
        Ok(filters.iter().map(|f| if self.source.pushes(f) { TableProviderFilterPushDown::Exact } else { TableProviderFilterPushDown::Unsupported }).collect())
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, filters: &[Expr], limit: Option<usize>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let fail = |e: String| datafusion::error::DataFusionError::Plan(format!("table {}: {e}", self.name));
        let filters: Vec<Expr> = filters.iter().filter(|f| self.source.pushes(f)).cloned().collect();
        self.source.check(&filters).map_err(fail)?;
        // Only the columns the query uses are read; `count(*)` uses none, so read one.
        let all: Vec<usize> = (0..self.schema.fields().len()).collect();
        let wanted = match projection {
            Some([]) => &all[..1],
            Some(p) => p,
            None => &all[..],
        };
        let schema = Arc::new(self.schema.project(wanted)?);
        let columns: Vec<String> = schema.fields().iter().map(|f| f.name().clone()).collect();
        // DataFusion gives a limit only when every filter above was pushed down.
        let memo_key = format!("{filters:?} {columns:?} {limit:?}");
        let known = self.memo.lock().unwrap().get(&memo_key).cloned();
        let rows = match (known, &self.caller) {
            (Some(rows), _) => rows,
            (None, None) => vec![],
            (None, Some(caller)) => {
                let rows = self.source.scan(&filters, &columns, limit, caller.clone()).await.map_err(fail)?;
                self.memo.lock().unwrap().insert(memo_key, rows.clone());
                rows
            }
        };
        let none: &[usize] = &[];
        mem_scan(&schema, &rows).map_err(fail)?.scan(state, matches!(projection, Some([])).then_some(none), &[], limit).await
    }
}

fn mem_scan<'a>(schema: &'a SchemaRef, rows: &'a [Value]) -> R<MemTable> {
    MemTable::try_new(schema.clone(), vec![vec![batch(schema, rows)?]]).map_err(df)
}

/// A keyed Fetch resource as a table: its value's fields and `_key`. It has rows only
/// once `Relational::resolve` has looked up the keys its join needs.
pub struct LookupSource {
    /// The table's name in the SQL.
    pub table: String,
    pub resource: String,
    pub key: Ty,
    pub value: Ty,
    pub connector: Arc<dyn Connector>,
    pub max_batch: usize,
}

struct LookupTable {
    source: Arc<LookupSource>,
    schema: SchemaRef,
    rows: Mutex<Option<Vec<Value>>>,
}

impl std::fmt::Debug for LookupTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "LookupTable({})", self.source.table)
    }
}

fn lookup_schema(source: &LookupSource) -> R<SchemaRef> {
    let at = |e: String| format!("table {}: {e}", source.table);
    let mut fields = vec![field("_key", &source.key).map_err(at)?];
    let Ty::Record(value) = &source.value else { return Err(at(format!("{} does not return a record", source.resource))) };
    // A value has the shape its service gives it; what cannot be a column is left out.
    fields.extend(value.iter().filter(|(name, _)| *name != "_key").filter_map(|(name, ty)| field(name, ty).ok()));
    Ok(Arc::new(Schema::new(fields)))
}

impl LookupTable {
    /// The values of `keys`, each with its key as `_key`. One call per `max_batch` keys.
    async fn fetch(&self, keys: Vec<Value>, caller: &Arc<Caller>) -> R<Vec<Value>> {
        let s = &self.source;
        let name: Arc<str> = s.resource.as_str().into();
        let calls = keys.chunks(s.max_batch.max(1)).map(|chunk| {
            let requests = chunk.iter().map(|k| (name.clone(), k.clone())).collect();
            s.connector.fetch_many(Call { caller: caller.clone(), view: Value::Unit, requests })
        });
        let replies = futures::future::try_join_all(calls).await.map_err(|e| format!("{}: {e}", s.resource))?;
        let mut rows = Vec::new();
        for (key, outcome) in keys.into_iter().zip(replies.into_iter().flatten()) {
            match outcome {
                Outcome::Found(Value::Record(mut fields)) => {
                    fields.insert("_key".into(), key);
                    rows.push(Value::Record(fields));
                }
                Outcome::Found(_) => return Err(format!("{}: not a record", s.resource)),
                Outcome::Missing => {}
                // Never treated as missing.
                Outcome::Failed(e) => return Err(format!("{}: {e}", s.resource)),
            }
        }
        Ok(rows)
    }
}

#[async_trait::async_trait]
impl TableProvider for LookupTable {
    fn schema(&self) -> SchemaRef {
        self.schema.clone()
    }
    fn table_type(&self) -> TableType {
        TableType::Base
    }
    async fn scan(&self, state: &dyn Session, projection: Option<&[usize]>, _filters: &[Expr], limit: Option<usize>) -> DfResult<Arc<dyn ExecutionPlan>> {
        let table = &self.source.table;
        let fail = |e: String| datafusion::error::DataFusionError::Plan(format!("table {table}: {e}"));
        let rows = self.rows.lock().unwrap().clone().ok_or_else(|| fail(format!("it is read by key and cannot be listed; join it with `{table}._key = <expression>`")))?;
        mem_scan(&self.schema, &rows).map_err(fail)?.scan(state, projection, &[], limit).await
    }
}

/// Lookup joins in `plan`, deepest first: (the other side, the key expression on that
/// side, the lookup table).
fn lookup_joins(plan: &LogicalPlan, lookups: &[Arc<LookupTable>], out: &mut Vec<(LogicalPlan, Expr, Arc<LookupTable>)>) {
    fn side(plan: &LogicalPlan, lookups: &[Arc<LookupTable>]) -> Option<Arc<LookupTable>> {
        match plan {
            LogicalPlan::TableScan(t) => lookups.iter().find(|l| l.source.table == t.table_name.table()).cloned(),
            LogicalPlan::SubqueryAlias(a) => side(&a.input, lookups),
            LogicalPlan::Projection(p) => side(&p.input, lookups),
            LogicalPlan::Filter(f) => side(&f.input, lookups),
            _ => None,
        }
    }
    for input in plan.inputs() {
        lookup_joins(input, lookups, out);
    }
    let LogicalPlan::Join(join) = plan else { return };
    let is_key = |e: &Expr| matches!(e, Expr::Column(c) if c.name == "_key");
    if let Some(table) = side(&join.right, lookups) {
        if let Some((key, _)) = join.on.iter().find(|(_, r)| is_key(r)) {
            out.push(((*join.left).clone(), key.clone(), table));
        }
    } else if let Some(table) = side(&join.left, lookups) {
        if let Some((_, key)) = join.on.iter().find(|(l, _)| is_key(l)) {
            out.push(((*join.right).clone(), key.clone(), table));
        }
    }
}

fn lookup_scans(plan: &LogicalPlan, lookups: &[Arc<LookupTable>]) -> usize {
    let here = matches!(plan, LogicalPlan::TableScan(t) if lookups.iter().any(|l| l.source.table == t.table_name.table())) as usize;
    here + plan.inputs().iter().map(|i| lookup_scans(i, lookups)).sum::<usize>()
}

/// Refuses a comparison or join between columns of two different ID types.
fn check_ids(plan: &LogicalPlan) -> R<()> {
    for input in plan.inputs() {
        check_ids(input)?;
    }
    let schemas: Vec<_> = plan.inputs().iter().map(|i| i.schema()).chain([plan.schema()]).collect();
    let id = |e: &Expr| match e {
        Expr::Column(c) => schemas.iter().find_map(|s| s.field_from_column(c).ok()).and_then(|f| f.metadata().get(ID).cloned()),
        _ => None,
    };
    let mut pairs: Vec<(Expr, Expr)> = match plan {
        LogicalPlan::Join(j) => j.on.clone(),
        _ => vec![],
    };
    for e in plan.expressions() {
        e.apply(|sub| {
            if let Expr::BinaryExpr(b) = sub {
                if matches!(b.op, Operator::Eq | Operator::NotEq | Operator::Lt | Operator::LtEq | Operator::Gt | Operator::GtEq | Operator::IsDistinctFrom | Operator::IsNotDistinctFrom) {
                    pairs.push(((*b.left).clone(), (*b.right).clone()));
                }
            }
            Ok(TreeNodeRecursion::Continue)
        })
        .map_err(df)?;
    }
    for (l, r) in pairs {
        if let (Some(a), Some(b)) = (id(&l), id(&r)) {
            if a != b {
                return Err(format!("{l} is a {a} and {r} is a {b}: they cannot be compared"));
            }
        }
    }
    Ok(())
}

// --------------------------------------------------------------- the connector

/// A relational resource. Each key is one run of the SQL.
#[derive(Clone)]
pub struct Relational {
    sql: String,
    scans: Vec<(String, Arc<dyn Source>, SchemaRef)>,
    lookups: Vec<(Arc<LookupSource>, SchemaRef)>,
    /// Key fields that are tables, with their schema.
    given: Vec<(String, SchemaRef)>,
    /// Key fields that are SQL parameters.
    params: Vec<(String, Ty)>,
    max_rows: usize,
    memory: usize,
}

impl Relational {
    /// Plans `sql` against the tables, without calling anything, and returns the
    /// connector with the type of its value (`Seq` of the result row).
    pub fn new(sql: &str, key: &Ty, scans: Vec<(String, Arc<dyn Source>)>, lookups: Vec<LookupSource>, max_rows: usize, memory: usize) -> R<(Relational, Ty)> {
        let lookups = lookups.into_iter().map(|l| lookup_schema(&l).map(|schema| (Arc::new(l), schema))).collect::<R<Vec<_>>>()?;
        let scans = scans.into_iter().map(|(name, s)| schema(s.row()).map(|schema| (name.clone(), s, schema)).map_err(|e| format!("table {name}: {e}"))).collect::<R<Vec<_>>>()?;
        let (mut given, mut params) = (Vec::new(), Vec::new());
        match key.clone() {
            Ty::Unit => {}
            Ty::Record(fields) => {
                for (name, ty) in fields {
                    match ty {
                        Ty::Seq(row) => given.push((name.clone(), schema(&row).map_err(|e| format!("table {name}: {e}"))?)),
                        ty => {
                            column(&ty).map_err(|e| format!("parameter ${name}: {e}"))?;
                            params.push((name, ty));
                        }
                    }
                }
            }
            t => return Err(format!("the key of a relational resource is a record of parameters and tables, not {t}")),
        }
        let this = Relational { sql: sql.to_string(), scans, lookups, given, params, max_rows, memory };
        // A dry run: plan with stand-in parameters. This is where a missing required
        // filter, an unknown column or a statement that is not a SELECT is found. The
        // stand-ins are not null: the optimizer would fold `day > NULL` away, scan and all.
        let stand_in = |ty: &Ty| match column(ty)?.0 {
            DataType::Boolean => Ok::<_, String>(ScalarValue::Boolean(Some(false))),
            DataType::Int64 => Ok(ScalarValue::Int64(Some(0))),
            DataType::Float64 => Ok(ScalarValue::Float64(Some(0.0))),
            _ => Ok(ScalarValue::Utf8(Some(String::new()))),
        };
        let nulls = this.params.iter().map(|(name, ty)| Ok((name.clone(), stand_in(ty)?))).collect::<R<Vec<_>>>()?;
        let empty: Vec<(String, Vec<Value>)> = this.given.iter().map(|(name, _)| (name.clone(), vec![])).collect();
        // Planning awaits nothing that needs a runtime.
        let (frame, ctx, plan) = futures::executor::block_on(async {
            let (frame, ctx, tables) = this.frame(nulls, &empty, None).await?;
            let plan = this.resolve(&ctx, &frame, &tables, None).await?;
            Ok::<_, String>((frame, ctx, plan))
        })?;
        let mut row = BTreeMap::new();
        for field in frame.schema().fields() {
            let (_, ty) = canonical(field.data_type()).ok_or_else(|| format!("result column {} has type {}; cast it to a number, string or boolean", field.name(), field.data_type()))?;
            // A column that is still an ID says so.
            let ty = field.metadata().get(ID).map_or(ty.clone(), |id| Ty::Id(id.clone(), Box::new(ty)));
            let ty = if field.is_nullable() { Ty::Opt(Box::new(ty)) } else { ty };
            if row.insert(field.name().clone(), ty).is_some() {
                return Err(format!("two result columns are named {}; give one an alias", field.name()));
            }
        }
        futures::executor::block_on(DataFrame::new(ctx.state(), plan).create_physical_plan()).map_err(df)?;
        Ok((this, Ty::Seq(Box::new(Ty::Record(row)))))
    }

    async fn frame(&self, params: Vec<(String, ScalarValue)>, given: &[(String, Vec<Value>)], caller: Option<Arc<Caller>>) -> R<(DataFrame, SessionContext, Vec<Arc<LookupTable>>)> {
        let mut config = SessionConfig::new().with_target_partitions(1).with_information_schema(false);
        // Column names are camelCase: keep identifiers as written.
        config.options_mut().sql_parser.enable_ident_normalization = false;
        let runtime = RuntimeEnvBuilder::new().with_memory_limit(self.memory, 1.0).build_arc().map_err(df)?;
        let ctx = SessionContext::new_with_config_rt(config, runtime);
        for (name, source, schema) in &self.scans {
            let table = ScanTable { name: name.clone(), schema: schema.clone(), source: source.clone(), caller: caller.clone(), memo: Default::default() };
            ctx.register_table(name.as_str(), Arc::new(table)).map_err(df)?;
        }
        let mut tables = Vec::new();
        for (source, schema) in &self.lookups {
            let table = Arc::new(LookupTable { source: source.clone(), schema: schema.clone(), rows: Mutex::new(None) });
            ctx.register_table(source.table.as_str(), table.clone()).map_err(df)?;
            tables.push(table);
        }
        for ((name, schema), (_, rows)) in self.given.iter().zip(given) {
            let table = mem_scan(schema, rows).map_err(|e| format!("table {name}: {e}"))?;
            ctx.register_table(name.as_str(), Arc::new(table)).map_err(df)?;
        }
        // Queries only: no DDL, no DML, no SET.
        let options = SQLOptions::new().with_allow_ddl(false).with_allow_dml(false).with_allow_statements(false);
        let frame = ctx.sql_with_options(&self.sql, options).await.map_err(df)?;
        let frame = if params.is_empty() { frame } else { frame.with_param_values(params).map_err(df)? };
        // One more than the cap, to tell "exactly the cap" from "too many".
        Ok((frame.limit(0, Some(self.max_rows + 1)).map_err(df)?, ctx, tables))
    }

    /// Replaces each aggregate that its source can compute by a read of the result.
    /// That is: grouped by plain columns, over one table, with every filter one the
    /// source applies, and only sum, count, min, max and avg of plain columns.
    fn push_aggregates(&self, plan: LogicalPlan, caller: Option<&Arc<Caller>>) -> R<LogicalPlan> {
        let mut count = 0;
        let mut pushed = |agg: &datafusion::logical_expr::Aggregate| -> Option<DfResult<LogicalPlan>> {
            let scan = base_scan(&agg.input).filter(|scan| scan.fetch.is_none())?;
            let (_, source, _) = self.scans.iter().find(|(name, ..)| name == scan.table_name.table())?;
            if !source.aggregates() || !scan.filters.iter().all(|f| source.pushes(f)) {
                return None;
            }
            let column = |e: &Expr| if let Expr::Column(c) = e { Some(c.name.clone()) } else { None };
            let group: Vec<String> = agg.group_expr.iter().map(column).collect::<Option<_>>()?;
            let aggregates: Vec<Agg> = agg.aggr_expr.iter().map(agg_of).collect::<Option<_>>()?;
            count += 1;
            let label = format!("{}_aggregate_{count}", scan.table_name.table());
            // The replacement gives the same columns, under the same names, as the
            // aggregate did, so the rest of the plan does not change.
            let (mut fields, mut types, mut exprs) = (Vec::new(), Vec::new(), Vec::new());
            for (i, (qualifier, field)) in agg.schema.iter().enumerate() {
                let (as_read, ty) = canonical(field.data_type()).filter(|(t, _)| t == field.data_type())?;
                fields.push(field.as_ref().clone().with_name(format!("c{i}")).with_data_type(as_read));
                types.push(if field.is_nullable() { Ty::Opt(Box::new(ty)) } else { ty });
                exprs.push(Expr::Column(Column::new(Some(label.clone()), format!("c{i}"))).alias_qualified(qualifier.cloned(), field.name()));
            }
            let table = AggTable { label: label.clone(), schema: Arc::new(Schema::new(fields)), source: source.clone(), filters: scan.filters.clone(), group, aggregates, types, caller: caller.cloned(), rows: Mutex::new(None) };
            Some(LogicalPlanBuilder::scan(label, provider_as_source(Arc::new(table)), None).and_then(|b| b.project(exprs)).and_then(|b| b.build()))
        };
        let rewritten = plan.transform_up(|node| match &node {
            LogicalPlan::Aggregate(agg) => match pushed(agg) {
                Some(replacement) => Ok(Transformed::yes(replacement?)),
                None => Ok(Transformed::no(node)),
            },
            _ => Ok(Transformed::no(node)),
        });
        rewritten.map(|t| t.data).map_err(df)
    }

    /// Checks the plan, hands sources the aggregates they can do, and gives every lookup
    /// table its rows. Returns the plan to run. With no caller (the catalog is being
    /// checked) the tables are left empty and nothing is called.
    async fn resolve(&self, ctx: &SessionContext, frame: &DataFrame, tables: &[Arc<LookupTable>], caller: Option<&Arc<Caller>>) -> R<LogicalPlan> {
        let plan = frame.clone().into_optimized_plan().map_err(df)?;
        check_ids(&plan)?;
        let plan = self.push_aggregates(plan, caller)?;
        let mut joins = Vec::new();
        lookup_joins(&plan, tables, &mut joins);
        if joins.len() != lookup_scans(&plan, tables) {
            let names: Vec<&str> = tables.iter().map(|t| t.source.table.as_str()).collect();
            return Err(format!("a table that is read by key ({}) cannot be listed; join it with `<table>._key = <expression>`", names.join(", ")));
        }
        for (other, key, table) in joins {
            let mut found = Vec::new();
            if let Some(caller) = caller {
                // The other side runs here, exactly as it will inside the query (same
                // filters, same columns), so its scans are read once and remembered. Only
                // a key that is an expression needs a pass of its own.
                let other = DataFrame::new(ctx.state(), other);
                let batches = if let Expr::Column(c) = &key {
                    let index = other.schema().index_of_column(c).map_err(df)?;
                    let batches = other.collect().await.map_err(df)?;
                    let column = |b: &RecordBatch| RecordBatch::try_new(Arc::new(Schema::new(vec![b.schema().field(index).clone().with_name("k")])), vec![b.column(index).clone()]).map_err(df);
                    batches.iter().map(column).collect::<R<Vec<_>>>()?
                } else {
                    other.select(vec![key.clone().alias("k")]).map_err(df)?.distinct().map_err(df)?.collect().await.map_err(df)?
                };
                let keys: std::collections::BTreeSet<Value> = rows(&batches)?.into_iter().filter_map(|row| match row.field("k") {
                    Ok(Value::Opt(Some(k))) => Some(*k),
                    Ok(Value::Opt(None)) | Err(_) => None,
                    Ok(k) => Some(k),
                }).collect();
                let keys: Vec<Value> = keys.into_iter().collect();
                if keys.len() > self.max_rows {
                    return Err(format!("table {}: more than maxRows = {} keys to look up", table.source.table, self.max_rows));
                }
                found = table.fetch(keys, caller).await?;
            }
            table.rows.lock().unwrap().get_or_insert_with(Vec::new).extend(found);
        }
        Ok(plan)
    }

    async fn run(&self, key: &Value, caller: Arc<Caller>) -> R<Value> {
        let params = self.params.iter().map(|(name, ty)| scalar(&key.field(name).map_err(|e| e.to_string())?, ty).map(|s| (name.clone(), s))).collect::<R<Vec<_>>>()?;
        let mut given = Vec::new();
        for (name, _) in &self.given {
            let Ok(Value::Seq(rows)) = key.field(name) else { return Err(format!("table {name}: not a sequence")) };
            given.push((name.clone(), rows));
        }
        let (frame, ctx, tables) = self.frame(params, &given, Some(caller.clone())).await?;
        let plan = self.resolve(&ctx, &frame, &tables, Some(&caller)).await?;
        let batches = DataFrame::new(ctx.state(), plan).collect().await.map_err(df)?;
        let out = rows(&batches)?;
        if out.len() > self.max_rows {
            return Err(format!("the result has more than maxRows = {} rows", self.max_rows));
        }
        Ok(Value::Seq(out))
    }
}

impl Connector for Relational {
    fn fetch_many(&self, call: Call) -> BoxFuture<'static, R<Vec<Outcome>>> {
        let this = self.clone();
        async move {
            let mut out = Vec::new();
            for (_, key) in &call.requests {
                out.push(match this.run(key, call.caller.clone()).await {
                    Ok(v) => Outcome::Found(v),
                    Err(e) => Outcome::Failed(e),
                });
            }
            Ok(out)
        }
        .boxed()
    }
}
