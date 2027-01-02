use super::*;
use super::{follow::Statements, vocab::*};
use crate::datum::RowImage;
use crate::dialect::text::Template;

impl std::fmt::Display for Mode {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Mode::Spj => f.write_str("incremental (select/join)"),
            Mode::Grouped => f.write_str("incremental (grouped)"),
            Mode::Global => f.write_str("incremental (single-row aggregate)"),
            Mode::Full(r) => write!(f, "full rebuild ({r})"),
        }
    }
}

/// Classification of a view.
#[derive(Debug, Clone, PartialEq)]
pub enum Mode {
    /// Select/project/join; unit = anchor (first table) primary key.
    Spj,
    /// GROUP BY; unit = group expressions.
    Grouped,
    /// Aggregates without GROUP BY: a single row recomputed on any change.
    Global,
    /// Unsupported for incremental maintenance; rebuilt on any change.
    Full(String),
}

/// Per table occurrence (alias) in the FROM clause.
#[derive(Debug, Clone)]
pub struct AliasPlan {
    /// Name the query uses to qualify this table's columns.
    pub name: String,
    pub table: Arc<TableInfo>,
    /// Columns used anywhere in the query.
    pub referenced: Vec<bool>,
    /// Columns that decide which unit a row contributes to (ON / WHERE / GROUP BY).
    pub membership: Vec<bool>,
    /// For each unit expression, the column of this table that equals it on every row this table
    /// contributes to. When set, units come straight from binlog images (no lookup query).
    pub direct_unit: Option<Vec<usize>>,
    /// Columns carried in literal row images for lookups (membership columns, ordinal order).
    pub image_cols: Vec<usize>,
    /// Position in the FROM clause: (table index, join index).
    pub pos: (usize, Option<usize>),
    /// The table of a semi-/anti-join subquery (not in FROM): the subquery, in
    /// [`ViewPlan::semis`].
    pub semi: Option<usize>,
    /// Lookups of this alias use [`ViewPlan::lookup_where`] (semi-join tables, and NULL-side
    /// tables whose WHERE conjuncts keep NULL-extended rows).
    pub lookup_where: bool,
}

/// A constant filter of an alias (see `const_filters`): a row of its table is that alias's row
/// in some row of the query only if column `col` holds one of `values`, as decoded from the row
/// image ([`RowImage::datum`], which for a binlog row is `Datum::from_binlog`).
#[derive(Debug, Clone, PartialEq)]
pub struct ConstFilter {
    pub col: usize,
    pub values: Vec<Datum>,
}

impl ConstFilter {
    /// Whether `row`, an image of `table`, can be a row of the alias pinned by `filters`:
    /// a few comparisons of decoded integers, no allocation. A row that is not a full image,
    /// or lacks the value, passes.
    pub fn passes(filters: &[ConstFilter], row: RowImage<'_>, table: &TableInfo) -> bool {
        filters.is_empty()
            || row.len() != table.columns.len()
            || filters.iter().all(|f| {
                !row.present_at(f.col)
                    || f.values.contains(&row.datum(f.col, &table.columns[f.col]))
            })
    }
}

/// A child alias of a cascade pinned by its constant filters to some values of the FK (see
/// [`CascadeRoute::pinned`]): the parent column and, per value, its presence column.
#[derive(Debug, Clone, PartialEq)]
pub struct Pinned {
    pub parent_col: usize,
    pub values: Vec<(Datum, usize)>,
}

/// A hidden materialized column telling which units hold rows of a pinned cascade child alias
/// (see `cascade_derivations`): a grouped view counts the alias's rows with one FK value per
/// group (`counts`), a select/join view carries the alias's FK value. The units a cascade from
/// a parent key changes are the materialized units it marks for that key ([`Self::marks`]),
/// plus, for a key update into a pinned value, the units holding such rows now
/// ([`Self::holds`]).
#[derive(Debug, Clone, PartialEq)]
pub struct Presence {
    /// Materialized column name, `_lv_c<k>`.
    pub name: String,
    /// The SELECT expression computing it.
    pub expr: Expr,
    /// The alias's FK column, as an expression of the view's FROM clause, in the plan's family.
    pub fk: String,
    /// Grouped views: the FK value it counts.
    pub counts: Option<Datum>,
}

impl Presence {
    /// Predicate on the materialized table: the units holding the alias's rows with FK `value`.
    pub fn marks(&self, value: &Datum) -> String {
        match self.counts {
            Some(_) => format!("{} > 0", quote_ident(&self.name)),
            None => format!("{} = {}", quote_ident(&self.name), int_sql(value)),
        }
    }

    /// Predicate on the sources: the rows of the alias with FK `value`.
    pub fn holds(&self, value: &Datum) -> String {
        format!("{} = {}", self.fk, int_sql(value))
    }
}

/// An integer datum (constant filters hold only integers) as an SQL literal.
pub(crate) fn int_sql(d: &Datum) -> String {
    match d {
        Datum::Int(i) => i.to_string(),
        Datum::UInt(u) => u.to_string(),
        other => unreachable!("non-integer filter value {other:?}"),
    }
}

/// Partial direct units (see `partial_units`): aliases whose rows give part of the unit.
#[derive(Debug, Clone, Default, PartialEq)]
pub struct PartialUnits {
    /// The distinct sets of unit positions (ascending) some alias gives.
    pub sets: Vec<Vec<usize>>,
    /// Per alias of the FROM clause (aliases past the end have none): the set it gives and, per
    /// position of the set, its column equal to that unit expression.
    pub aliases: Vec<Option<(usize, Vec<usize>)>>,
}

/// Lineage of a lookup-resolved alias (select/join views): hidden, indexed materialized columns
/// carrying the primary key of that alias's row in each materialized row. A changed row of the
/// table maps to the materialized rows it is part of by an index lookup on the materialized
/// table, never by joining its old image with the current state of the other tables (which may
/// have changed too, in a transaction not read from the binlog yet).
#[derive(Debug, Clone, PartialEq)]
pub struct LineageKey {
    pub alias: usize,
    /// Materialized column names, `_lv_a<alias>_pk<j>`, one per primary-key column.
    pub cols: Vec<String>,
    /// The primary-key columns as source expressions (`c`.`id`).
    pub keys: Vec<Expr>,
    /// The text of `keys` in the plan's family: the pieces a key filter over them is written of.
    pub exprs: Vec<String>,
}

/// A parent table whose deletes/updates change rows of a table the view reads through a
/// cascading foreign key (such changes never reach the binlog).
#[derive(Debug, Clone)]
pub struct CascadeRoute {
    pub parent: Arc<TableInfo>,
    /// Ordinals of the referenced parent columns.
    pub parent_cols: Vec<usize>,
    pub on_delete: FkAction,
    pub on_update: FkAction,
    /// Parent column giving each unit value (the child's unit columns are the FK columns).
    /// `None`: affected units are unknown, the view is rebuilt (unless `traced`).
    pub unit_from_parent: Option<Vec<usize>>,
    /// The child table and its FK column ordinals (constraint order, matching `parent_cols`).
    pub child: TableRef,
    pub child_cols: Vec<usize>,
    /// The view reads the parent through a lineage or direct-unit alias that every alias of the
    /// child is joined to on the whole FK, in a shape where a child row's presence in a
    /// materialized row implies that alias carries its parent (`cascade_joined`), and the same
    /// holds down every further cascade out of the child: the parent's own rows (routed to that
    /// alias) find every materialized row the cascade changes, so the parent needs no route of
    /// its own.
    pub traced: bool,
    /// Why the route is neither unit-derived, traced nor `derived` (the view rebuilds on the
    /// parent's deletes / key updates).
    pub untraced: Option<String>,
    /// The parent's row gives the units the cascade can change, alias by alias of the child
    /// (`cascade_derivations`), never a rebuild: `partial_from_parent` gives partial unit keys
    /// (set of `ViewPlan::partial`, the parent column for each position); each entry of
    /// `pinned` is an alias the constant filters pin to some values of the (single-column) FK:
    /// a parent key among them names the materialized units holding that alias's rows through
    /// a presence column (`ViewPlan::presence`), any other key reaches nothing.
    pub derived: bool,
    pub partial_from_parent: Vec<(usize, Vec<usize>)>,
    pub pinned: Vec<Pinned>,
    /// Every alias of the child pins its (single-column) FK with constant filters: the parent
    /// column and the values they allow. A parent key outside them is the FK of no alias's
    /// row, before or after the change, so the cascade changes nothing the view reads,
    /// whatever the route (`cascade_reach`).
    pub reach: Option<(usize, Vec<Datum>)>,
    /// The child table itself (its columns, keys and cascades).
    pub child_table: Arc<TableInfo>,
    /// An untraced route of a select/join or grouped view keeps the child's rows in the
    /// in-memory cascade cache (`crate::cascade`): a parent change replays them as the child row
    /// changes the storage engine made, through every route of the child table
    /// (`cascade_maps`). `None`: traced, unit, derived, another mode, or a child without a key
    /// (named in `untraced`).
    pub map: Option<MapPlan>,
    /// A plan fact of a `map` route whose vanished children the refresh can NAME from the
    /// materialized table instead of refreshing the whole view (`accumulate`'s gap-window
    /// `mark_all`). `Some(cols)`: the view is a select/join whose rows are each one child row
    /// (one alias, no grouping), and `cols` are the materialized column names, one per FK column
    /// of `child_cols` (same order), that carry the child's FK value. A parent that vanished its
    /// children (a delete, or SET NULL / SET DEFAULT) leaves the child rows stale at the parent's
    /// OLD key; one bounded `SELECT DISTINCT <units> ... WHERE <cols> = <old key>` names exactly
    /// the units `mark_all` would have refreshed — every materialized row under the parent is a
    /// child row still holding that FK, and each unit is one child row, so the read is complete
    /// (and never over-wide: a row whose FK is `old` is a child of this parent). The FK columns are
    /// the leading row-key columns as a SET (compared sorted in `build.rs`, so the FK's declared order
    /// is irrelevant): each read tuple binds every FK column to a constant, so the read filters the
    /// row-key (`_lv_row` / PRIMARY) index as an index range, never a full scan of the materialized
    /// table (EXPLAIN-pinned on every family by `reg_cascade_window_named_branch_two_col`). `None`
    /// (every other map route): the children cannot be named (or cannot be named by an indexed read)
    /// and the window keeps its whole-view refresh.
    pub name_cols: Option<Vec<String>>,
}

/// What the cascade map keeps of a child's rows (see [`CascadeRoute::map`]).
#[derive(Debug, Clone, PartialEq)]
pub struct MapPlan {
    /// The child's key columns: its primary key, else its shortest NOT NULL unique key.
    pub key: Vec<usize>,
    /// The stored columns (ascending): every column a route of the child table takes values
    /// from (its aliases' images, units, partial units and filters; the parent columns of the
    /// cascades out of it; the FK columns of the cascades into it) and the key. A replayed
    /// update differs from its old row in FK columns only, so what else the aliases read
    /// (`AliasPlan::referenced`) compares equal on both sides without being stored.
    pub cols: Vec<usize>,
    /// Per alias of the child: its constant filters. A row is kept when it passes those of some
    /// alias (rows of no alias never reach the view). No alias (a level the view does not
    /// read): every row is kept.
    pub filters: Vec<Vec<ConstFilter>>,
}

impl MapPlan {
    /// Whether the map keeps `row` (an image of the child).
    pub fn keeps(&self, row: RowImage<'_>, table: &TableInfo) -> bool {
        self.filters.is_empty()
            || self
                .filters
                .iter()
                .any(|f| ConstFilter::passes(f, row, table))
    }
}

/// An equality between two alias columns, valid on every view row when `only_with` is `None`
/// (a WHERE conjunct or an inner-join ON) and, when `Some(j)`, only on the rows where the
/// alias `j` participates (its own LEFT-join ON). The hop paths of `crate::access` walk them.
#[derive(Debug, Clone)]
pub struct Edge {
    pub a: (usize, usize),
    pub b: (usize, usize),
    pub only_with: Option<usize>,
}

/// The subquery of a semi-/anti-join, for the lookups of its tables.
#[derive(Debug, Clone, PartialEq)]
pub struct SemiJoin {
    /// Its tables, as aliases of the plan.
    pub aliases: std::ops::Range<usize>,
    /// What relates rows of them to a row of the view's FROM clause.
    pub on: Option<Expr>,
}

/// Query-local proofs that a set of visible output columns identifies at most one row.
///
/// Each inner vector is one alternative set of positions in the visible SELECT projection. The
/// outer vector is empty when the query does not provide a proof. These positions deliberately do
/// not include hidden unit or lineage columns. The metadata is computed only while planning or
/// replanning, from the SELECT expressions and the existing catalog/FD analysis: it sends no query,
/// reads no rows, and does no per-event or flush work. The retained sets are linear in the SELECT
/// expressions and candidate keys and are never recomputed per row.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct QueryProof {
    pub alternatives: Vec<Vec<usize>>,
}

impl QueryProof {
    /// Makes a canonical set of alternatives, ignoring column order within each set.
    pub fn new(alternatives: Vec<Vec<usize>>) -> Self {
        let mut alternatives = alternatives;
        for set in &mut alternatives {
            set.sort_unstable();
            set.dedup();
        }
        alternatives.retain(|set| !set.is_empty());
        alternatives.sort();
        alternatives.dedup();
        Self { alternatives }
    }

    pub fn is_empty(&self) -> bool {
        self.alternatives.is_empty()
    }
}

/// The original top-level query shape needed by the proof rules.
///
/// This is separate from `Block::distinct_was`: normalization also records DISTINCTs in nested
/// relations, while these flags describe only the query whose output the plan materializes.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(crate) struct QueryShape {
    pub was_distinct: bool,
    pub had_explicit_group_by: bool,
}

impl QueryShape {
    pub(crate) fn of_query(query: &Query) -> Self {
        fn top_select(query: &Query) -> Option<&Select> {
            match query.body.as_ref() {
                SetExpr::Select(select) => Some(select),
                SetExpr::Query(inner) => top_select(inner),
                _ => None,
            }
        }
        top_select(query).map_or_else(Self::default, Self::of_select)
    }

    pub(crate) fn of_select(select: &Select) -> Self {
        Self {
            was_distinct: matches!(&select.distinct, Some(sqlparser::ast::Distinct::Distinct)),
            had_explicit_group_by: matches!(
                &select.group_by,
                GroupByExpr::Expressions(expressions, _) if !expressions.is_empty()
            ),
        }
    }
}

/// The branch plans of one UNION ALL view. A synthetic [`ViewPlan`] carries this value; each
/// branch plan used by the engine also carries its zero-based `branch` number.
#[derive(Debug, Clone)]
pub struct UnionBranches {
    /// The statement used to probe the visible columns of the whole UNION.
    pub probe_sql: String,
    pub plans: Vec<ViewPlan>,
}

#[derive(Clone)]
pub struct ViewPlan {
    /// The server family the statements of this plan are for: the definition's.
    pub family: crate::dialect::Family,
    pub schema: String,
    pub name: String,
    pub hash: String,
    pub mode: Mode,
    /// Whether the SELECT contains a window function, including inline `OVER` and `OVER w`.
    /// A named `WINDOW` clause alone does not set this; [`Self::named_windows`] includes it.
    pub windowed: bool,
    pub tables: Vec<TableRef>,
    /// Full-refresh plans: per entry of `tables`, the columns the statement may read (`None`:
    /// any). An UPDATE that changes none of them cannot change the view.
    pub table_columns: Vec<Option<Vec<bool>>>,
    pub aliases: Vec<AliasPlan>,
    /// The view's SELECT: an incremental plan's flat one, every column that is not in the row
    /// images inlined, ORDER BY and LIMIT only of a top-N view; a full plan's as it was parsed.
    /// On the heap, like `lookup_where`: the engine holds a plan by value while it plans one, and
    /// in line the two trees made the plan about 2 KB larger, and each future holding it too.
    pub query: Box<Query>,
    /// Per projection item of `query`, the operator's own text where the server names the column
    /// after it.
    pub written: Vec<Option<String>>,
    /// The statement of a full plan, as the operator wrote it.
    pub full_select: Option<String>,
    /// Unit expressions over base tables (empty for Global / Full).
    pub units: Vec<Expr>,
    /// The text of `units` in the plan's family, printed once when it was planned: the pieces a
    /// key filter over the units is written of ([`crate::accumulate::UnitChunk::filter_in`]).
    pub unit_exprs: Vec<String>,
    /// Projection index that already yields each unit expression, if any.
    pub unit_in_projection: Vec<Option<usize>>,
    /// Query-local uniqueness alternatives over visible output positions (empty when unknown).
    /// This is not [`ViewPlan::rows_identified`], which describes join/lineage identity.
    pub unique_proof: QueryProof,
    /// Whether one unit maps to at most one materialized row.
    pub unit_unique: bool,
    /// Lineage keys of the lookup-resolved aliases that have a primary key (select/join views).
    /// Their images carry only the primary key (`image_cols`).
    pub lineage: Vec<LineageKey>,
    pub cascades: Vec<CascadeRoute>,
    /// Column names from `CREATE VIEW v (a, b, ...)`, applied positionally to the materialized
    /// table (the SELECT itself keeps its own aliases so GROUP BY / HAVING resolve as written).
    /// The list half of `analyze::decls::view_column_names` (#543): the parse check and
    /// the target's declaration check both answer from the names this renames the layout with.
    pub output_names: Option<Vec<String>>,
    /// WHERE of the lookups of the aliases marked `lookup_where`: the view's own without the
    /// subquery predicates (evaluated on the substituted rows instead) and without conjuncts that
    /// keep NULL-extended rows.
    pub lookup_where: Option<Box<Expr>>,
    /// The semi-/anti-join subqueries, whose tables are the last aliases.
    pub semis: Vec<SemiJoin>,
    /// Per alias of the FROM clause: its constant filters (aliases past the end have none).
    pub alias_filters: Vec<Vec<ConstFilter>>,
    /// Aliases traced by partial units instead of lookups.
    pub partial: PartialUnits,
    /// Hidden presence columns of pinned cascade children (after the lineage columns).
    pub presence: Vec<Presence>,
    /// The equality edges between alias columns ([`Edge`]).
    pub edges: Vec<Edge>,
    /// Per reduced unit expression: the alias columns it reads.
    pub unit_refs: Vec<Vec<(usize, usize)>>,
    /// Whether the definition spells a `COLLATE` of its own anywhere ([`has_collate`], the
    /// statement as written and as the lookups see it). The lookup of an incremental view then
    /// binds its string parameters without one: a `COLLATE` clause is EXPLICIT, and the view's own
    /// would meet the parameter's in an error ("Illegal mix of collations", 1267). See the lookup
    /// in `engine`.
    pub has_explicit_collate: bool,
    /// The finished statements of the refreshes.
    pub sql: Statements,
    /// `Some` on the synthetic plan of a UNION ALL maintained as branch plans.
    pub branches: Option<UnionBranches>,
    /// The zero-based branch of a plan borrowed from [`Self::branches`]. Ordinary plans and the
    /// synthetic UNION plan have `None`; a branch clone has `Some(branch)`.
    pub branch: Option<usize>,
}

/// The debug shape is the upstream shape for ordinary plans. UNION metadata is appended only when
/// present, so a non-UNION golden dump remains byte-identical to the base planner.
impl std::fmt::Debug for ViewPlan {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let mut debug = f.debug_struct("ViewPlan");
        debug
            .field("family", &self.family)
            .field("schema", &self.schema)
            .field("name", &self.name)
            .field("hash", &self.hash)
            .field("mode", &self.mode)
            .field("tables", &self.tables)
            .field("table_columns", &self.table_columns)
            .field("aliases", &self.aliases)
            .field("query", &self.query)
            .field("written", &self.written)
            .field("full_select", &self.full_select)
            .field("units", &self.units)
            .field("unit_exprs", &self.unit_exprs)
            .field("unit_in_projection", &self.unit_in_projection)
            .field("unit_unique", &self.unit_unique)
            .field("lineage", &self.lineage)
            .field("cascades", &self.cascades)
            .field("output_names", &self.output_names)
            .field("lookup_where", &self.lookup_where)
            .field("semis", &self.semis)
            .field("alias_filters", &self.alias_filters)
            .field("partial", &self.partial)
            .field("presence", &self.presence)
            .field("edges", &self.edges)
            .field("unit_refs", &self.unit_refs)
            .field("has_explicit_collate", &self.has_explicit_collate)
            .field("sql", &self.sql);
        if self.branches.is_some() {
            debug.field("branches", &self.branches);
        }
        if self.branch.is_some() {
            debug.field("branch", &self.branch);
        }
        debug.finish()
    }
}

impl ViewPlan {
    pub fn is_incremental(&self) -> bool {
        self.branches.is_some() || matches!(self.mode, Mode::Spj | Mode::Grouped)
    }

    /// The one SELECT of an incremental plan.
    pub(crate) fn select(&self) -> &Select {
        match self.query.body.as_ref() {
            SetExpr::Select(s) => s,
            _ => unreachable!("an incremental plan is one SELECT"),
        }
    }

    /// Whether the view is a top-N: its rows are cut by ORDER BY and LIMIT.
    pub fn top_n(&self) -> bool {
        !matches!(self.mode, Mode::Full(_)) && self.query.order_by.is_some()
    }

    /// Whether the view has a window function or a named `WINDOW` clause. The legacy name is kept
    /// for the existing read-site callers; inline `OVER` is included through [`Self::windowed`].
    /// Cost (guard R3): every call is O(1): `select()` is one enum match, `named_window.is_empty()`
    /// and the stored `windowed` flag are O(1). `whole_read_reason` calls it per route decision or
    /// refresh round, and `streamable` at layout/cursor setup (including vanished chunk setup);
    /// no collection walk, allocation, or SQL. Planning stores the flag once, not an AST rescan.
    pub fn named_windows(&self) -> bool {
        !matches!(self.mode, Mode::Full(_))
            && (self.windowed || !self.select().named_window.is_empty())
    }

    /// Whether this is the global-window shape that needs the whole-read warning: an actual window
    /// function, a `Mode::Global` plan, and not a top-N. A named `WINDOW` clause alone is not a
    /// window function and therefore is not this shape. The bounded shadow refresh remains a
    /// follow-up; inline HAVING with a shared partition instead uses the bounded unit sweep.
    /// Cost (guard R3): called only by `note_whole_read_size`, once per non-swept whole-read size
    /// check until `said` is set; the mode flag, `top_n()`'s mode/order-by checks and `windowed`
    /// are O(1), with no collection walk, allocation, or SQL.
    pub fn global_window(&self) -> bool {
        self.windowed && matches!(self.mode, Mode::Global) && !self.top_n()
    }

    /// SELECT producing materialized rows (projection, hidden unit columns, then the lineage
    /// columns), optionally restricted by `filter` (a predicate over `unit_exprs`), in the plan's
    /// family. Printed anew: a refresh fills [`crate::mv::Layout`]'s.
    pub fn select_sql(&self, hidden_units: &[usize], filter: Option<&str>) -> String {
        self.rows_template(hidden_units, &[], filter.is_some())
            .expect("the plan's rows were printed in its family when it was planned")
            .with_keys(filter.unwrap_or_default())
    }

    /// [`Self::select_sql`] with the epoch of each TIMESTAMP column of `epochs` in front, for a
    /// key filter if `keyed`. A full plan's is the operator's own statement: the definition's
    /// text, of the plan's family.
    pub(crate) fn rows_template(
        &self,
        hidden: &[usize],
        epochs: &[usize],
        keyed: bool,
    ) -> Result<Template, crate::dialect::rewrite::Unsupported> {
        match &self.full_select {
            Some(sql) => Ok(Template::fixed(sql.clone())),
            None => follow::rows(self, hidden, epochs, keyed).template(&[]),
        }
    }

    /// `node`, a part of this plan's tree, as its family's text ([`crate::dialect::text::print`]).
    /// The plan's statements were printed when it was planned, so a part of them prints too.
    pub(crate) fn text<N>(&self, node: &N) -> String
    where
        N: sqlparser::ast::VisitMut + Clone + std::fmt::Display,
    {
        crate::dialect::text::print(self.family, node)
            .expect("the plan's statements were printed in its family when it was planned")
    }

    /// How a changed row of each table maps to the materialized rows it affects, for logs:
    /// `alias:unit` (straight from the row image), `alias:lineage` (old rows by the hidden key
    /// columns, new rows by key), `alias:partial` (part of the unit from the row image, every unit
    /// matching it refreshed), `alias:lookup` (images joined with the current state) or, for
    /// full-refresh views, `rebuild`; parents of cascading foreign keys as `^parent:unit|rebuild`.
    pub fn tracing(&self) -> String {
        if !self.is_incremental() && !matches!(self.mode, Mode::Global) {
            return "rebuild".into();
        }
        let mut parts: Vec<String> = self
            .aliases
            .iter()
            .enumerate()
            .map(|(i, a)| {
                let how = if matches!(self.mode, Mode::Global) {
                    "recompute"
                } else if a.direct_unit.is_some() {
                    "unit"
                } else if self.lineage_of(i).is_some() {
                    "lineage"
                } else if self.partial_of(i).is_some() {
                    "partial"
                } else {
                    "lookup"
                };
                format!("{}:{how}", a.name)
            })
            .collect();
        parts.extend(self.cascades.iter().map(|c| {
            let how = if c.unit_from_parent.is_some() {
                "unit"
            } else if c.traced {
                "traced"
            } else if c.derived {
                "derived"
            } else if c.map.is_some() {
                "map"
            } else {
                "rebuild"
            };
            format!("^{}:{how}", c.parent.name)
        }));
        parts.join(",")
    }

    /// Number of lineage columns (they follow the hidden unit columns).
    pub fn lineage_width(&self) -> usize {
        self.lineage.iter().map(|k| k.cols.len()).sum()
    }

    /// The lineage key of `alias`, if it has one.
    pub fn lineage_of(&self, alias: usize) -> Option<&LineageKey> {
        self.lineage.iter().find(|k| k.alias == alias)
    }

    /// Whether the unit and the lineage keys together identify each materialized row of a
    /// select/join view: the first table has a row key (its primary key or a UNIQUE NOT NULL
    /// key, which is then the unit) and every other table of the FROM clause carries its row
    /// key as a lineage key. A row of such a view is one combination of rows of these tables
    /// (with NULLs for the unmatched side of a LEFT JOIN), so no two rows agree on all of them.
    /// Tables of semi- and anti-join subqueries and of ORDER BY subqueries contribute no rows
    /// of their own. A first table without a row key (equal rows share their unit), a table
    /// mapped to units straight from its images (no lineage columns), one without a row key
    /// (lineage by the whole row: duplicates) and any other table without lineage leave the
    /// rows unidentified. Grouped views and single-table views are identified by the unit
    /// alone (`unit_unique`).
    pub fn rows_identified(&self) -> bool {
        let keyed = |a: usize| self.aliases[a].table.row_key().map(<[usize]>::len);
        self.mode == Mode::Spj
            && !self.unit_exprs.is_empty()
            && !self.aliases.is_empty()
            && keyed(0).is_some()
            && (1..self.aliases.len()).all(|a| {
                let ap = &self.aliases[a];
                ap.semi.is_some()
                    || ap.pos.0 == usize::MAX
                    // A unit carried by a lineage alias identifies its rows as the alias's own
                    // row does: when the unit's value is the alias's row key — every row-key
                    // column of the alias is one of the unit's own columns (see
                    // `AliasPlan::direct_unit`) — the unit has at most that one row of the
                    // alias, so the keyed chunk write, which keeps every row of a changed unit
                    // materialized until its replacements are in (the unit is never absent
                    // mid-write, #399), is available for it.
                    || ap.table.row_key().is_some_and(|rk| {
                        !rk.is_empty()
                            && ap
                                .direct_unit
                                .as_ref()
                                .is_some_and(|du| rk.iter().all(|c| du.contains(c)))
                    })
                    || keyed(a)
                        .is_some_and(|n| self.lineage_of(a).is_some_and(|k| k.cols.len() == n))
            })
    }

    /// The constant filters of `alias`: a row failing one is never that alias's row.
    pub fn filters_of(&self, alias: usize) -> &[ConstFilter] {
        self.alias_filters.get(alias).map_or(&[], Vec::as_slice)
    }

    /// Derivation site `site`: a table and the columns whose values the refresh may have to
    /// compute from base columns. Alias `a` is site `a`: its unit columns or, without them, its
    /// image columns. Cascade `ci` is site `aliases.len() + ci`: the parent's unit columns
    /// (`CascadeRoute::unit_from_parent`). `None`: no such site.
    pub(crate) fn site(&self, site: usize) -> Option<(&TableInfo, &[usize])> {
        match self.aliases.get(site) {
            Some(a) => Some((&*a.table, a.direct_unit.as_deref().unwrap_or(&a.image_cols))),
            None => {
                let c = self.cascades.get(site - self.aliases.len())?;
                Some((&*c.parent, c.unit_from_parent.as_deref()?))
            }
        }
    }

    /// Every table a change of which the view must see, once each, in a stable order: the tables
    /// of its statement ([`Self::tables`], for a full plan every table it reads, SQL views
    /// expanded), then those its cascade routes read (each route's parent, and the child a cascade
    /// map keeps), and those of its UNION ALL branches. What a source streams for the view.
    pub fn watched_tables(&self) -> Vec<TableRef> {
        let mut out: Vec<TableRef> = Vec::new();
        let mut add = |t: &TableRef| {
            if !out.contains(t) {
                out.push(t.clone());
            }
        };
        let mut walk = |p: &ViewPlan| {
            p.tables.iter().for_each(&mut add);
            for c in &p.cascades {
                add(&(c.parent.schema.clone(), c.parent.name.clone()));
                if c.map.is_some() {
                    add(&c.child);
                }
            }
        };
        walk(self);
        for b in self.branches.iter().flat_map(|b| &b.plans) {
            walk(b);
        }
        out
    }

    /// Whether the plan answers a change of `table` from its OLD row: a route of the table maps
    /// the row it had before an UPDATE or a DELETE to the units it was part of. Read from the
    /// plan's route facts, never from its SQL: an alias of the table with a unit, lineage, partial
    /// or lookup route (each reads the old row's columns), a cascade route out of it as the parent
    /// (unit, traced, derived or mapped: the parent's old key), or the child a cascade map keeps.
    /// A full or single-row plan rebuilds or recomputes, and reads no old row. `Err`: a table of
    /// the plan whose route the plan does not name (an alias with nothing to look up by, or a
    /// table no route reads), refused rather than guessed.
    pub fn reads_old_row(&self, table: &TableRef) -> std::result::Result<bool, String> {
        if let Some(b) = &self.branches {
            let mut any = false;
            for p in &b.plans {
                if p.watched_tables().contains(table) {
                    any |= p.reads_old_row(table)?;
                }
            }
            return Ok(any);
        }
        if !self.is_incremental() {
            return Ok(false);
        }
        let named = |schema: &str, name: &str| (schema, name) == (&table.0[..], &table.1[..]);
        let mut found = false;
        for (i, a) in self.aliases.iter().enumerate() {
            if !named(&a.table.schema, &a.table.name) {
                continue;
            }
            let routed = a.direct_unit.is_some()
                || self.lineage_of(i).is_some()
                || self.partial_of(i).is_some()
                || !a.image_cols.is_empty();
            if !routed {
                return Err(format!(
                    "the alias `{}` of `{}`.`{}` has no column to look its rows up by",
                    a.name, table.0, table.1
                ));
            }
            found = true;
        }
        for c in &self.cascades {
            let routed = c.unit_from_parent.is_some() || c.traced || c.derived || c.map.is_some();
            if named(&c.parent.schema, &c.parent.name) && routed {
                found = true;
            }
            if c.child == *table && c.map.is_some() {
                found = true;
            }
        }
        match found {
            true => Ok(true),
            false
                if self
                    .cascades
                    .iter()
                    .any(|c| named(&c.parent.schema, &c.parent.name)) =>
            {
                // A parent whose cascade rebuilds the view: no old row is read.
                Ok(false)
            }
            false => Err(format!(
                "no route of the plan reads `{}`.`{}`",
                table.0, table.1
            )),
        }
    }

    /// The partial unit of `alias`: the index of its set in `partial.sets` and its column for
    /// each position of the set.
    pub fn partial_of(&self, alias: usize) -> Option<(usize, &[usize])> {
        let (set, cols) = self.partial.aliases.get(alias)?.as_ref()?;
        Some((*set, cols))
    }

    /// `SELECT DISTINCT <units> FROM ... WHERE ... AND <filter>`: the units of the current rows
    /// that `filter` (over a lineage alias's primary key) selects.
    pub fn key_lookup_sql(&self, filter: &str) -> String {
        self.sql.keys.with_keys(filter)
    }

    /// The clauses of an incremental plan's SELECT as text, to read a plan by.
    pub fn clauses(&self) -> Clauses {
        if self.full_select.is_some() {
            return Clauses::default();
        }
        let text = |e: &Option<Expr>| e.as_ref().map(|e| self.text(e));
        let s = self.select();
        let list = |es: Vec<String>| (!es.is_empty()).then(|| es.join(", "));
        Clauses {
            projection: follow::items(self).map(|i| self.text(&i)).collect(),
            from_sql: list(s.from.iter().map(|t| self.text(t)).collect()).unwrap_or_default(),
            where_sql: text(&s.selection),
            group_sql: list(follow::group_by(s).iter().map(|e| self.text(e)).collect()),
            having_sql: text(&s.having),
            window_sql: list(s.named_window.iter().map(|w| self.text(w)).collect())
                .map(|w| format!("WINDOW {w}")),
            lookup_where_sql: self.lookup_where.as_deref().map(|e| self.text(e)),
        }
    }
}

/// See [`ViewPlan::clauses`].
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Clauses {
    pub projection: Vec<String>,
    pub from_sql: String,
    pub where_sql: Option<String>,
    pub group_sql: Option<String>,
    pub having_sql: Option<String>,
    pub window_sql: Option<String>,
    pub lookup_where_sql: Option<String>,
}
