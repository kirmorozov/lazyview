//! Materialized tables: layout (from a probe view on the source), shadow builds by streaming
//! non-locking reads, per-unit diff refreshes and atomic swaps.
//!
//! Sources are only ever read with plain SELECTs (never INSERT ... SELECT), so the service takes
//! no locks on source rows; all writes go to the target tables.

use std::collections::{HashMap, HashSet};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use mysql_async::prelude::*;
use mysql_async::{BinaryProtocol, Conn, QueryResult, Row, Value};

use crate::accumulate::{UnitChunk, UnitKind};
use crate::analyze::{follow, qident, quote_ident as q, Mode, ParsedDef, QueryProof, ViewPlan};
use crate::datum::{Datum, Key};
use crate::dialect::text::{Statement, Template};
use crate::metrics::Metrics;
use crate::target;
use crate::target::Kind;
use sqlparser::ast::{Expr, SelectItem, SetExpr, Value as SqlValue};

// The JSON canonical form is the dialect's answer (A4); the forwarder keeps the old path (the ADDED
// rule for the files in flight), `crate::dialect::mysql` is the owner.
pub use crate::dialect::mysql::json_canonical;

mod collate;
mod order;
// #661: the writes an ordered chunk was refused for a duplicate key, which its writer runs again.
// `pub(crate)` because both families' flush writers run the same rules (`crate::target::postgres`).
pub(crate) mod defer;

/// Maximum placeholders per statement (server limit is 65535). `Kind::Postgres` has a hard
/// ceiling of 65535; this cap is below it for both families.
pub(crate) const MAX_PARAMS: usize = 60_000;
/// Name of the unique index over the row identity (see [`Layout::row_key`]).
pub(crate) const ROW_INDEX: &str = "_lv_row";
/// Estimated bytes per write statement unless configured (`LAZYVIEW_WRITE_BATCH_BYTES`).
pub const DEFAULT_WRITE_BATCH_BYTES: usize = 4 << 20;

#[derive(Debug, Clone, PartialEq)]
pub struct MvCol {
    pub name: String,
    /// Name in the source SELECT (differs from `name` with a view column list).
    pub src_name: String,
    pub column_type: String,
    pub data_type: String,
    pub charset: Option<String>,
    pub collation: Option<String>,
    pub nullable: bool,
}

#[derive(Debug, Clone, PartialEq)]
pub struct Layout {
    /// Projection columns followed by hidden unit columns.
    pub cols: Vec<MvCol>,
    pub n_visible: usize,
    /// Unit indices materialized as hidden columns `_lv_u<i>`.
    pub hidden: Vec<usize>,
    /// For each unit expression, its column index in `cols`.
    pub unit_pos: Vec<usize>,
    pub primary: bool,
    /// Lineage keys, in the order of the plan's: per key, the positions in `cols` of its hidden
    /// `_lv_a<alias>_pk<j>` columns (after the hidden unit columns).
    pub lineage: Vec<Vec<usize>>,
    /// TIMESTAMP columns (positions in `cols`), read from the source as epochs and written in a
    /// `+00:00` session (see [`Layout::source_sql`]). Empty when the view has none or one cannot
    /// be read that way.
    pub epoch: Vec<usize>,
    /// The finished reads of the source ([`Layout::finish`]), on the heap: the engine's futures
    /// hold layouts by value, and in line these five lists made each of them 120 bytes larger
    /// for every layout it holds (a clone shares them).
    pub reads: Arc<Reads>,
    /// Columns no two rows agree on (positions in `cols`): the unit columns of views with at most
    /// one row per unit, followed by the lineage columns for select/join views whose rows they
    /// identify (see [`ViewPlan::rows_identified`]). Empty when rows have no identity. Rows are
    /// upserted by it when it can be a unique index (see [`Layout::row_key`]).
    pub identity: Vec<usize>,
    /// Query-local UNIQUE proof alternatives over visible output positions, copied from the plan.
    /// Empty when the query has no proof; these are not the join/lineage [`Layout::identity`].
    pub unique_proof: QueryProof,
    /// Sets of unit positions refreshed by partial unit keys (the plan's `partial.sets`): each
    /// gets an index unless the unit index starts with it.
    pub partial: Vec<Vec<usize>>,
    /// Key bytes an index of this view's tables may use: the tightest of its targets' limits
    /// (`crate::target::min_key_budget`, T3.1), which is what every index of the view is sized
    /// with. `crate::engine` sets it when the layout is probed for a build; a layout that never
    /// saw a target (a probe on the source, a test) carries the MySQL family's 3072, which is
    /// what every build used before PostgreSQL targets existed.
    pub key_budget: u64,
    /// The declared UNIQUE indexes the table carries besides the engine's keys (#278, #463, #650),
    /// resolved to positions in `cols`. Two things follow from a non-empty list:
    ///
    /// * MySQL's `ON DUPLICATE KEY UPDATE` fires on a collision in ANY unique index: the upsert of
    ///   a row whose key is NOT in the table yet can only collide through such an index, and would
    ///   then overwrite the other row, keys included — a row of the view silently replaced by
    ///   another. Rows with a new key are therefore written as plain INSERTs there
    ///   ([`Diff::inserts_new`]), where the collision is the server's refusal naming the index.
    /// * A chunk's writes, keyed or keyless, are ordered so that no statement takes a unique value
    ///   another row of the same chunk still holds: frees before takes, a changed row that keeps a
    ///   unique value moved in place (#650, see [`order`]).
    ///
    /// Empty (the usual case) changes nothing. `crate::engine` sets it from the view's
    /// declarations ([`crate::target::decls::unique_cols`]).
    pub declared_unique: Vec<UniqueCols>,
    /// The PRIMARY KEY the view's definition declares, resolved against this layout (owner ruling
    /// of 2026-12-03, [`crate::target::decls::plan_pk`]): the same columns as
    /// [`Layout::unit_pos`], in the order the statement wrote. `crate::engine` sets it after the
    /// probe, once the declaration has been validated; `None` (the usual case) leaves every key of
    /// the table exactly as the engine derives it. Nothing else reads a declaration: the one
    /// consumer is [`crate::target::unit_index`], and `row_index`, `row_index_name` and both
    /// families' inline `PRIMARY KEY (...)` of `create_table_sql` all render through it, so the
    /// physical key, the upsert's conflict target and the resume check cannot disagree about which
    /// key the table has.
    pub decl_pk: Option<DeclPk>,
    /// Structural metadata of a UNION ALL layout. `None` for an ordinary plan.
    pub union: Option<UnionLayout>,
}

/// The statements that read a view from its source and depend on the types of its columns.
#[derive(Debug, Clone, PartialEq, Default)]
pub struct Reads {
    /// The rows of the whole view, and those of some units.
    whole: Template,
    keyed: Template,
    /// How each unit comes back from the units cursor, in the plan's order.
    unit: Vec<UnitRead>,
    /// The units of the whole view, and those of a chunk that still have rows.
    units: Template,
    chunk_units: Template,
}

/// One declared UNIQUE index of a view as positions in [`Layout::cols`] (see
/// [`Layout::declared_unique`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueCols {
    /// The name the declaration gives the index: what the ERROR of a write order no autocommit
    /// statement can apply names (see [`order`]).
    pub name: String,
    /// The declared columns: positions in [`Layout::cols`].
    pub pos: Vec<usize>,
}

/// A view's declared PRIMARY KEY as positions in [`Layout::cols`] (see [`Layout::decl_pk`]). The
/// columns are the unit columns — that is what [`crate::target::decls::plan_pk`] accepted it for —
/// so this only carries what the layout cannot derive on its own: the ORDER the user wrote, and the
/// name `ADD CONSTRAINT` gave the key.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclPk {
    /// The unit columns, in the declared order: positions in [`Layout::cols`].
    pub pos: Vec<usize>,
    /// The name `ADD CONSTRAINT <name> PRIMARY KEY` gave the key, if it gave one. It is **recorded**
    /// — the failed/satisfied record and `/stats` name the key by it — and never rendered: the
    /// physical key keeps lazyview's own name on every family, because that name is the engine's to
    /// recognise, a PostgreSQL index name is schema-wide, and a name the server truncates at 63
    /// bytes could never be recognised again (lv-super ruling of 2026-12-04).
    pub name: Option<String>,
}

impl Layout {
    pub fn col_list(&self) -> String {
        self.cols
            .iter()
            .map(|c| crate::dialect::mysql::quote_ident(&c.name))
            .collect::<Vec<_>>()
            .join(", ")
    }

    pub fn unit_cols(&self) -> Vec<String> {
        self.unit_pos
            .iter()
            .map(|&p| crate::dialect::mysql::quote_ident(&self.cols[p].name))
            .collect()
    }

    /// The columns of the table's own key, in the order its DDL writes them: the declared order
    /// when the view declares a key ([`Layout::decl_pk`], whose columns plan_pk checked against the
    /// unit set), else the unit order. Same SET either way, so nothing that asks "is this column
    /// part of the key" changes; only the physical order and the clustering do.
    pub(crate) fn key_cols(&self) -> &[usize] {
        match &self.decl_pk {
            Some(d) => &d.pos,
            None => &self.unit_pos,
        }
    }

    pub fn create_sql(&self, kind: Kind, schema: &str, table: &str) -> String {
        self.create_sql_marked(kind, schema, table, None)
    }

    /// The table DDL of a fresh build for the target family `kind`, with an optional ownership
    /// marker as the table comment (see [`crate::target::marker`]). The family is the target's, never decided
    /// here: the engine passes its target's kind (S4's staged seam, closed by T3).
    pub fn create_sql_marked(
        &self,
        kind: Kind,
        schema: &str,
        table: &str,
        marker: Option<&str>,
    ) -> String {
        crate::target::create_table_sql(kind, self, schema, table, marker)
    }

    /// The row key changed rows are upserted by (positions in `cols`; see [`Layout::identity`]),
    /// when the table has a unique index over it. None: changed units are deleted and their
    /// rows inserted again.
    pub fn row_key(&self) -> Option<&[usize]> {
        self.row_key_for(self.key_kind())
    }

    /// As [`Layout::row_key`], for the table or the write of the family `dialect`: its key parts
    /// are quoted there, while the widths stay the view's (one row key for all its targets).
    ///
    /// When the row key IS the table's key (`RowIndex::Primary`), it is returned in the order the
    /// key's DDL writes it — the declared order when the view declares a PRIMARY KEY. That is not
    /// cosmetics: PostgreSQL's `ON CONFLICT (cols)` matches its target against an index column by
    /// column, position by position, so a conflict target in the unit order would name no index at
    /// all on a table whose key the view reordered, and every upsert of the view would die with
    /// "no unique or exclusion constraint matching the ON CONFLICT specification". The SET is the
    /// same either way ([`crate::target::decls::plan_pk`] checked it against the unit), so nothing
    /// that asks which columns the key holds changes. `_lv_row` keeps the identity order, which is
    /// the order its own index is built in.
    pub fn row_key_for(&self, dialect: Kind) -> Option<&[usize]> {
        match crate::target::row_index(self, &crate::target::KeyPlan::for_layout(self, dialect))? {
            crate::target::RowIndex::Primary => Some(self.key_cols()),
            crate::target::RowIndex::Unique(_) => Some(self.identity.as_slice()),
        }
    }

    /// The family a view-level index decision is made for: the most restrictive of its targets,
    /// read back from the key budget (see [`crate::target::Kind::from_key_budget`]).
    fn key_kind(&self) -> Kind {
        Kind::from_key_budget(self.key_budget)
    }

    /// How the values of `cols` are bound in a filter of a write (see [`write_diff`]): JSON as
    /// JSON values, TIMESTAMPs read in the session's time zone by local time (in a `+00:00`
    /// write session they are exact UTC datetimes).
    pub(crate) fn write_kinds(&self, cols: &[usize]) -> Vec<UnitKind> {
        cols.iter()
            .map(|&p| match self.cols[p].data_type.as_str() {
                "timestamp" if !self.epoch_timestamps() => UnitKind::Timestamp,
                "json" => UnitKind::Json,
                _ => UnitKind::Plain,
            })
            .collect()
    }

    /// Whether TIMESTAMP columns are read as epochs and written as UTC datetimes in a `+00:00`
    /// session, so that instants in a DST fall-back hour survive the round trip (read as local
    /// datetimes and written back in the same zone, the second 02:30 became the first).
    pub(crate) fn epoch_timestamps(&self) -> bool {
        !self.epoch.is_empty()
    }

    /// Finishes the reads of the source for `plan`, once the layout is known: printed here, once,
    /// in the plan's family. `Err`: a form the family cannot say, named.
    pub fn finish(&mut self, plan: &ViewPlan) -> Result<()> {
        let rows = |keyed| plan.rows_template(&self.hidden, &self.epoch, keyed);
        let mut reads = Reads {
            whole: rows(false)?,
            keyed: rows(true)?,
            ..Reads::default()
        };
        if streamable(plan, self).is_ok() {
            let (cols, unit) = unit_cols(plan, self);
            let units = |keyed| follow::units(plan, &cols, keyed).template(&[]);
            reads.units = units(false)?;
            reads.chunk_units = units(true)?;
            reads.unit = unit;
        }
        self.reads = Arc::new(reads);
        Ok(())
    }

    /// The SELECT that reads the source rows (filtered by a unit predicate): the plan's SELECT
    /// with the epoch columns in front of its select list.
    pub fn source_sql(&self, filter: Option<&str>) -> String {
        match filter {
            Some(f) => self.reads.keyed.with_keys(f),
            None => self.reads.whole.with_keys(""),
        }
    }

    /// The source read of one borrowed UNION branch. Ordinary plans use [`Self::source_sql`]'s
    /// finished templates; a branch needs its own hidden-column projection and `_lv_branch` scope.
    pub fn source_sql_for_plan(&self, plan: &ViewPlan, filter: Option<&str>) -> String {
        let Some(branch) = plan.branch else {
            return self.source_sql(filter);
        };
        let hidden: Vec<String> = self
            .cols
            .iter()
            .skip(self.n_visible + 1)
            .map(|c| c.name.clone())
            .collect();
        let select = branch_select(plan, &hidden, branch);
        match filter {
            Some(filter) => format!("SELECT * FROM ({select}) AS _lv_branch_scope WHERE {filter}"),
            None => select,
        }
    }

    /// The SELECT a build read runs on a source of `family` — the family branch this layout's
    /// MySQL-only [`Layout::source_sql`] predates (PR S3b). The MySQL arm is that answer exactly;
    /// the PostgreSQL one is the plan's text requoted and every item cast to `text` and named by
    /// **this layout's own column names** ([`crate::dialect::postgres::source_select_labeled`]: an item
    /// written without `AS` is named from the layout, every label is quoted so a mixed-case name
    /// survives the server's fold, and the read maps cells by position). A PostgreSQL layout
    /// carries no epochs (D1), so none is read.
    ///
    /// A `Result` because the PostgreSQL answer refuses a plan it cannot render as text rather
    /// than handing back the plan's own (the other family's quoting on its way to this family's
    /// server); the caller names the view in its context. One call per build read, never per
    /// chunk or event — see [`crate::pgsrc::build`] for the once-per-build rule that keeps the
    /// requote off every hot path.
    pub fn source_sql_family(
        &self,
        family: crate::dialect::Family,
        plan: &ViewPlan,
        filter: Option<&str>,
    ) -> Result<String> {
        if plan.branch.is_some() {
            if family == crate::dialect::Family::Mysql {
                return Ok(self.source_sql_for_plan(plan, filter));
            }
            bail!("a UNION ALL branch read on a PostgreSQL source is not supported")
        }
        match family {
            crate::dialect::Family::Mysql => Ok(self.source_sql(filter)),
            crate::dialect::Family::Postgres => crate::dialect::postgres::source_select_labeled(
                &plan.select_sql(&self.hidden, filter),
                &[],
                &self.column_labels(),
            ),
        }
    }

    /// Every column's own name, in column order: the labels [`Layout::source_sql_family`] puts
    /// on the PostgreSQL read, and the order the read's cells are mapped by (position — the
    /// read never reads by name, so two items may share a label).
    pub fn column_labels(&self) -> Vec<String> {
        self.cols.iter().map(|c| c.name.clone()).collect()
    }

    /// Column list that reads a materialized table (TIMESTAMP columns as epochs,
    /// [`crate::dialect::mysql::read_list`]).
    fn read_list(&self) -> String {
        let names: Vec<String> = self.cols.iter().map(|c| c.name.clone()).collect();
        crate::dialect::mysql::read_list(&names, &self.epoch)
    }

    /// Brings a row read with [`Layout::source_sql`] into the form of [`Layout::normalize`]: the
    /// leading epochs replace the TIMESTAMP values (the dialect's answer,
    /// [`crate::dialect::mysql::normalize_source_row`]).
    pub fn normalize_source(&self, row: Vec<Value>) -> Vec<Value> {
        let row = crate::dialect::mysql::normalize_source_row(
            self.epoch.iter().copied(),
            self.epoch.len(),
            self.cols.len(),
            self.epoch_timestamps(),
            row,
        );
        self.normalize(row)
    }

    /// Brings a row read with [`Layout::read_list`] (or [`Layout::normalize_source`]) into the
    /// form that is compared and written back: the dialect's [`crate::dialect::mysql::normalize_row`]
    /// with this layout's column types and TIMESTAMP columns, the epochs through
    /// [`crate::dialect::mysql::epoch_to_utc`].
    pub fn normalize(&self, mut row: Vec<Value>) -> Vec<Value> {
        crate::dialect::mysql::normalize_row(
            self.cols.iter().map(|c| c.data_type.as_str()),
            self.epoch.iter().copied(),
            &mut row,
            crate::dialect::mysql::epoch_to_utc,
        );
        row
    }

    /// Whether the table has an index on the unit columns (PRIMARY KEY or `_lv_unit`, see
    /// [`Layout::create_sql`]). Without one, unit DELETEs scan the table and concurrent writes of
    /// disjoint units would wait on each other's row locks.
    pub fn has_unit_index(&self) -> bool {
        if let Some(union) = &self.union {
            return union
                .columns
                .iter()
                .any(|(_, kind)| matches!(kind, HiddenKind::Unit(_)));
        }
        let plan = crate::target::KeyPlan::for_layout(self, self.key_kind());
        crate::target::unit_index(self, &plan).is_some()
    }

    /// How each unit column's keys are bound in a filter (see [`UnitChunk::filter_typed`]), from
    /// the probed column type: TIMESTAMP keys by local time, JSON keys (MySQL/Percona; MariaDB's
    /// JSON is LONGTEXT) as JSON values.
    pub fn unit_kinds(&self) -> Vec<UnitKind> {
        self.unit_pos
            .iter()
            .map(|&p| match self.cols[p].data_type.as_str() {
                "timestamp" => UnitKind::Timestamp,
                "json" => UnitKind::Json,
                _ => UnitKind::Plain,
            })
            .collect()
    }

    pub fn unit_key(&self, row: &[Datum]) -> Key {
        union_branch_col(self)
            .into_iter()
            .map(|p| row[p].clone())
            .chain(self.unit_pos.iter().map(|&p| row[p].clone()))
            .collect()
    }
}

/// Whether a collation this [`MvCol`] carries makes accents irrelevant — `'café'` and `'cafe'` are
/// ONE value for a UNIQUE of a column that has it.
///
/// It answers for the names whose meaning is written INTO the name (`utf8mb4_0900_ai_ci` of MySQL
/// 8.0.1+, `uca1400_ai_ci` of MariaDB 11.4+, and their `as_cs`/`as_cs` variants: `ai` is the
/// server's own word for accent-insensitive), and for two names whose accent folding the servers
/// have been asked to confirm (`tests/indexes.rs`'s probe compares `'café' = 'cafe'` under every
/// name this fn accepts, on every flavor a run uses, so a name that stopped folding accents fails
/// there rather than here). Anything else — a binary, a Japanese, a `_as_cs` accent-SENSITIVE name,
/// or no name at all — is answered `false`, and a hand-over of values that are equal only under it
/// is left to the refusal and the wait of [`defer`]. Guessing the other way would be the worse
/// error: a folding the server does not make can order a chunk against an equality that does not
/// exist and report a swap that is not one.
pub fn is_accent_insensitive(collation: Option<&str>) -> bool {
    // A collation's name is a catalog VALUE naming the comparison rule the server implements, which
    // is why reading it is what this crate already does for the other collation fact it needs:
    // `collate::rule` (merged, #331) reads `_0900_`, `_520_`, `_bin` and `_cs` out of the same
    // string to order a chunk's rows as the index keeps them. S3b keeps behavior from the text of an
    // OBJECT's name — a table, a column, an alias, which are the user's words; a collation name is
    // the server's, and the two names below are additionally confirmed by the servers themselves in
    // `tests/indexes.rs`, on every flavor a run uses.
    let Some(c) = collation else {
        return false;
    };
    // `_ai_` in a MySQL/MariaDB name: `utf8mb4_0900_ai_ci`, `utf8mb4_0900_ai_as_cs`,
    // `uca1400_ai_ci`, `uca1400_ai_as_cs`. `_ai` at the end is not a name either family gives, and
    // a name that ends in it is not one this claims to know.
    if c.contains("_ai_") {
        return true;
    }
    // Verified by the servers themselves in `tests/indexes.rs`: both are the UCA-based default of
    // an older MySQL/MariaDB, and both deem an accented letter and its plain letter one value.
    c == "utf8mb4_unicode_ci" || c == "utf8mb4_general_ci"
}

/// The letter `c` is written as when the marks over and under it are not written at all — `é` → `e`,
/// `Ñ` → `n`, `ё` → `e`, and a letter with no marks over it as itself.
///
/// Exactly the letters whose Unicode canonical decomposition is a base letter plus combining marks
/// are mapped, which is the case a collation that ignores marks treats as one value: a combining
/// mark carries no primary weight, so `é` and `e` are the same key. A letter that is NOT of that
/// shape is left alone even when a collation may still compare it to something else, because those
/// equalities are the collation's own and not the character's: `ø`, `đ` and `ł` are letters of their
/// own (no decomposition), `æ` and `ß` are written as one character for two letters (an expansion,
/// which `utf8mb4_german2_ci` does and `utf8mb4_general_ci` does not), and mapping those from a name
/// would be a guess.
const fn base_letter(c: char) -> char {
    match c {
        'À' | 'Á' | 'Â' | 'Ã' | 'Ä' | 'Å' | 'à' | 'á' | 'â' | 'ã' | 'ä' | 'å' => 'a',
        'Ç' | 'ç' => 'c',
        'È' | 'É' | 'Ê' | 'Ë' | 'è' | 'é' | 'ê' | 'ë' => 'e',
        'Ì' | 'Í' | 'Î' | 'Ï' | 'ì' | 'í' | 'î' | 'ï' => 'i',
        'Ñ' | 'ñ' => 'n',
        'Ò' | 'Ó' | 'Ô' | 'Õ' | 'Ö' | 'ò' | 'ó' | 'ô' | 'õ' | 'ö' => 'o',
        'Û' | 'Ü' | 'û' | 'ü' => 'u',
        'Ý' | 'ý' | 'ÿ' => 'y',
        'Ё' | 'ё' => 'e',
        c => c,
    }
}

/// `_lv_a<alias>_pk<j>` (a lineage column) → `(alias, j)`.
fn lineage_col(name: &str) -> Option<(usize, usize)> {
    let (alias, j) = name.strip_prefix("_lv_a")?.split_once("_pk")?;
    let digits = |s: &str| !s.is_empty() && s.bytes().all(|b| b.is_ascii_digit());
    if !digits(alias) || !digits(j) {
        return None;
    }
    Some((alias.parse().ok()?, j.parse().ok()?))
}

pub(crate) fn lineage_alias(name: &str) -> Option<usize> {
    lineage_col(name).map(|(a, _)| a)
}

/// Positions of the lineage columns `cols[from..]`, grouped into keys (consecutive columns of
/// one alias, `_pk0` first). None if one of them is not a lineage column.
fn lineage_keys(cols: &[MvCol], from: usize) -> Option<Vec<Vec<usize>>> {
    let mut keys: Vec<(usize, Vec<usize>)> = Vec::new();
    for (p, c) in cols.iter().enumerate().skip(from) {
        let (alias, j) = lineage_col(&c.src_name)?;
        match keys.last_mut() {
            Some((a, key)) if *a == alias && key.len() == j => key.push(p),
            _ if j == 0 => keys.push((alias, vec![p])),
            _ => return None,
        }
    }
    Some(keys.into_iter().map(|(_, k)| k).collect())
}

/// The TIMESTAMP columns of a probed layout (see [`Layout::epoch`]), or none unless each is an
/// expression of the plan.
fn epoch_cols(plan: &ViewPlan, cols: &[MvCol], hidden: &[usize]) -> Vec<usize> {
    // A PostgreSQL source's TIMESTAMP is `timestamptz` read as text in a UTC session: exact, with
    // no fall-back hour to tell apart, so its layout reads no epoch (D1 of the source plan).
    if matches!(plan.mode, Mode::Full(_)) || plan.family == crate::dialect::Family::Postgres {
        return Vec::new();
    }
    let ts: Vec<usize> = (0..cols.len())
        .filter(|&p| cols[p].data_type == "timestamp")
        .collect();
    let known = |&p: &usize| follow::column(plan, hidden, p).is_some();
    if ts.iter().all(known) {
        ts
    } else {
        Vec::new()
    }
}

/// Derives the materialized layout by creating a temporary view on the source and reading its
/// column types from `information_schema`.
pub async fn probe(src: &mut Conn, src_schema: &str, plan: &ViewPlan) -> Result<Layout> {
    if plan.branches.is_some() {
        return probe_union(src, src_schema, plan).await;
    }
    let cols = probe_columns(src, src_schema, plan).await?;
    layout_from(plan, cols)
}

/// The layout of `plan` on a PostgreSQL source (E3a): read-only, nothing created on the source.
///
/// The server describes the plan's own whole-rows statement (B2's tree, printed in the plan's family
/// when it was planned, every hidden column included) without running it: `PREPARE` answers each
/// column's name, type and type modifier. One `pg_catalog.format_type` read turns those pairs into
/// the text the source's catalog loader reads for a table column, and the loader's own type map
/// ([`crate::pgsrc::catalog::catalog_types`]) makes them a layout's types — one map for a table
/// column and a view column alike. Nullability is not the server's to say (it answers NULL-able for
/// every column of a statement): it is the plan's and the catalog's
/// ([`crate::analyze::follow::not_null_at`]). Two columns of one name are refused by name, as
/// PostgreSQL's own `CREATE VIEW` refuses them: a target table cannot hold both.
///
/// No probe view, no `information_schema`, and no definition read check: those are the MySQL
/// family's reading of a view (`VIEW_DEFINITION`), which this server does not have. Cost: two
/// statements per build or resume, never per event.
pub async fn probe_pg(client: &tokio_postgres::Client, plan: &ViewPlan) -> Result<Layout> {
    let hidden: Vec<usize> = (0..plan.unit_exprs.len())
        .filter(|&u| plan.unit_in_projection[u].is_none())
        .collect();
    let select = plan
        .rows_template(&hidden, &[], false)
        .map_err(|e| anyhow::anyhow!("view `{}`: {e}", plan.name))?
        .with_keys("");
    let described = client
        .prepare(&select)
        .await
        .with_context(|| format!("view SELECT is invalid: {select}"))?;
    let columns = described.columns();
    let mut seen = HashSet::new();
    for c in columns {
        if !seen.insert(c.name()) {
            bail!(
                "view `{}` has two columns named `{}`: a table cannot hold both, so give each its \
                 own name with AS",
                plan.name,
                c.name()
            );
        }
    }
    let oids: Vec<u32> = columns.iter().map(|c| c.type_().oid()).collect();
    let mods: Vec<i32> = columns.iter().map(|c| c.type_modifier()).collect();
    let printed = crate::pgsrc::read::type_names(client, &oids, &mods)
        .await
        .with_context(|| format!("reading the column types of view `{}`", plan.name))?;
    let mut cols = Vec::with_capacity(columns.len());
    for (at, (c, pg_type)) in columns.iter().zip(&printed).enumerate() {
        let (data_type, column_type) = crate::pgsrc::catalog::catalog_types(pg_type);
        cols.push(MvCol {
            name: c.name().to_string(),
            src_name: c.name().to_string(),
            column_type,
            data_type,
            charset: None,
            collation: None,
            nullable: !follow::not_null_at(plan, &hidden, at),
        });
    }
    layout_from(plan, cols)
}

/// The server round trip of [`probe_select`]: create a temporary view, read its columns from
/// `information_schema`, and drop it. Keeping this SQL-text entry point separate lets the UNION
/// probe use the same server facts as an ordinary plan.
#[allow(clippy::type_complexity)] // probe_select: the probe row has six fixed columns, including nullable charset and collation.
async fn probe_select(
    src: &mut Conn,
    src_schema: &str,
    select: &str,
    probe: &str,
) -> Result<Vec<MvCol>> {
    src.query_drop(format!(
        "CREATE OR REPLACE VIEW {}.{} AS {select}",
        q(src_schema),
        q(probe)
    ))
    .await
    .with_context(|| format!("view SELECT is invalid: {select}"))?;
    let rows: Result<Vec<(String, String, String, String, Option<String>, Option<String>)>> = src
        .exec(
            "SELECT CAST(COLUMN_NAME AS CHAR), CAST(COLUMN_TYPE AS CHAR), CAST(DATA_TYPE AS CHAR), CAST(IS_NULLABLE AS CHAR), \
             CAST(CHARACTER_SET_NAME AS CHAR), CAST(COLLATION_NAME AS CHAR) \
             FROM information_schema.COLUMNS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY ORDINAL_POSITION",
            (src_schema, probe),
        )
        .await
        .map_err(Into::into);
    src.query_drop(format!(
        "DROP VIEW IF EXISTS {}.{}",
        q(src_schema),
        q(probe)
    ))
    .await?;
    Ok(rows?
        .into_iter()
        .map(
            |(name, column_type, data_type, nullable, charset, collation)| MvCol {
                src_name: name.clone(),
                name,
                column_type,
                data_type: data_type.to_ascii_lowercase(),
                charset,
                collation,
                nullable: nullable.eq_ignore_ascii_case("YES"),
            },
        )
        .collect())
}

/// The server round trip of [`probe`].
async fn probe_columns(src: &mut Conn, src_schema: &str, plan: &ViewPlan) -> Result<Vec<MvCol>> {
    let hidden: Vec<usize> = (0..plan.unit_exprs.len())
        .filter(|&u| plan.unit_in_projection[u].is_none())
        .collect();
    let probe = format!("_lv_probe_{}", plan.hash);
    let select = plan.select_sql(&hidden, None);
    probe_select(src, src_schema, &select, &probe).await
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HiddenKind {
    Unit(usize),
    Lineage { alias: usize, index: usize },
    Presence(usize),
}

/// Structural metadata of the hidden columns following `_lv_branch` in a common UNION layout.
/// The vector order is the column order after `branch_col`; each entry carries its branch and
/// kind, so no behavior is inferred by parsing a column name.
#[derive(Debug, Clone, PartialEq)]
pub struct UnionLayout {
    pub branch_col: usize,
    /// Number of analyzer branches, including branches with no hidden unit columns.
    pub branch_count: usize,
    pub columns: Vec<(usize, HiddenKind)>,
}

fn hidden_name(branch: usize, kind: HiddenKind) -> String {
    match kind {
        HiddenKind::Unit(i) => format!("_lv_b{branch}_u{i}"),
        HiddenKind::Lineage { alias, index } => {
            format!("_lv_b{branch}_a{alias}_pk{index}")
        }
        HiddenKind::Presence(i) => format!("_lv_b{branch}_c{i}"),
    }
}

fn append_hidden_names(plan: &ViewPlan, branch: usize, out: &mut Vec<String>) {
    out.extend((0..plan.unit_exprs.len()).map(|i| hidden_name(branch, HiddenKind::Unit(i))));
    for key in &plan.lineage {
        for j in 0..key.keys.len() {
            out.push(hidden_name(
                branch,
                HiddenKind::Lineage {
                    alias: key.alias,
                    index: j,
                },
            ));
        }
    }
    out.extend((0..plan.presence.len()).map(|i| hidden_name(branch, HiddenKind::Presence(i))));
}

fn hidden_names(plans: &[ViewPlan]) -> Vec<String> {
    let mut out = Vec::new();
    for (b, plan) in plans.iter().enumerate() {
        append_hidden_names(plan, b, &mut out);
    }
    out
}

fn hidden_metadata(plans: &[ViewPlan]) -> Vec<(usize, HiddenKind)> {
    let mut out = Vec::new();
    for (b, plan) in plans.iter().enumerate() {
        out.extend((0..plan.unit_exprs.len()).map(|i| (b, HiddenKind::Unit(i))));
        for key in &plan.lineage {
            for j in 0..key.keys.len() {
                out.push((
                    b,
                    HiddenKind::Lineage {
                        alias: key.alias,
                        index: j,
                    },
                ));
            }
        }
        out.extend((0..plan.presence.len()).map(|i| (b, HiddenKind::Presence(i))));
    }
    out
}

/// One branch SELECT with the visible columns, `_lv_branch`, and every branch's hidden columns
/// in the same order. Other branches' hidden columns are NULL, which preserves bag multiplicity
/// and lets one physical table serve all branches.
fn branch_select(plan: &ViewPlan, hidden: &[String], branch: usize) -> String {
    let mut own: HashMap<String, Expr> = HashMap::new();
    for (i, expr) in plan.units.iter().enumerate() {
        own.insert(hidden_name(branch, HiddenKind::Unit(i)), expr.clone());
    }
    for key in &plan.lineage {
        for (j, expr) in key.keys.iter().enumerate() {
            own.insert(
                hidden_name(
                    branch,
                    HiddenKind::Lineage {
                        alias: key.alias,
                        index: j,
                    },
                ),
                expr.clone(),
            );
        }
    }
    for (i, p) in plan.presence.iter().enumerate() {
        own.insert(hidden_name(branch, HiddenKind::Presence(i)), p.expr.clone());
    }
    let hidden_items = || {
        hidden
            .iter()
            .map(|name| SelectItem::ExprWithAlias {
                expr: own
                    .get(name)
                    .cloned()
                    .unwrap_or_else(|| Expr::value(SqlValue::Null)),
                alias: qident(name),
            })
            .collect::<Vec<_>>()
    };
    if matches!(plan.mode, Mode::Full(_)) {
        let full = plan
            .full_select
            .clone()
            .unwrap_or_else(|| plan.query.to_string());
        let mut items = vec!["*".to_string(), format!("{branch} AS {}", q("_lv_branch"))];
        items.extend(hidden_items().iter().map(ToString::to_string));
        return format!(
            "SELECT {} FROM ({}) AS {}",
            items.join(", "),
            full,
            q(&format!("_lv_branch_{branch}"))
        );
    }
    let mut query = plan.query.clone();
    let SetExpr::Select(select) = query.body.as_mut() else {
        unreachable!("an incremental UNION branch is one SELECT")
    };
    let mut items: Vec<SelectItem> = follow::items(plan).collect();
    items.push(SelectItem::ExprWithAlias {
        expr: Expr::value(SqlValue::Number(branch.to_string(), false)),
        alias: qident("_lv_branch"),
    });
    items.extend(hidden_items());
    select.projection = items;
    query.to_string()
}

fn union_select(plan: &ViewPlan) -> String {
    let branches = plan.branches.as_ref().expect("UNION plan without branches");
    let hidden = hidden_names(&branches.plans);
    branches
        .plans
        .iter()
        .enumerate()
        .map(|(b, p)| branch_select(p, &hidden, b))
        .collect::<Vec<_>>()
        .join(" UNION ALL ")
}

/// The common physical layout of a UNION ALL view. `unit_pos` is deliberately empty here: each
/// branch layout made by [`branch_layout`] carries its own unit positions. The branch column is
/// recognised by its position/name, so no second layout shape is needed by the target writers.
fn union_layout_from(plan: &ViewPlan, visible: Vec<MvCol>, mut cols: Vec<MvCol>) -> Result<Layout> {
    let branches = plan.branches.as_ref().expect("UNION plan without branches");
    let hidden = hidden_names(&branches.plans);
    let expected = visible.len() + 1 + hidden.len();
    if cols.len() != expected {
        bail!(
            "UNION ALL probe of view `{}` has {} columns, expected {expected}",
            plan.name,
            cols.len()
        );
    }
    let mut out = Vec::with_capacity(expected);
    for (i, mut c) in cols.drain(..visible.len()).enumerate() {
        // The whole-union probe owns the visible names and types; the generated branch probe
        // owns the source names used by the branch SELECT renderer.
        let source_name = c.src_name.clone();
        c.name = visible[i].name.clone();
        c.src_name = source_name;
        c.column_type = visible[i].column_type.clone();
        c.data_type = visible[i].data_type.clone();
        c.charset = visible[i].charset.clone();
        c.collation = visible[i].collation.clone();
        c.nullable = visible[i].nullable;
        out.push(c);
    }
    let mut branch = cols.remove(0);
    branch.name = "_lv_branch".into();
    branch.src_name = "_lv_branch".into();
    branch.column_type = "tinyint unsigned".into();
    branch.data_type = "tinyint".into();
    branch.charset = None;
    branch.collation = None;
    branch.nullable = false;
    out.push(branch);
    for name in hidden {
        let mut c = cols.remove(0);
        c.name = name.clone();
        c.src_name = name;
        out.push(c);
    }
    Ok(Layout {
        cols: out,
        n_visible: visible.len(),
        hidden: Vec::new(),
        unit_pos: Vec::new(),
        primary: false,
        lineage: Vec::new(),
        epoch: Vec::new(),
        reads: Arc::default(),
        identity: Vec::new(),
        unique_proof: plan.unique_proof.clone(),
        partial: Vec::new(),
        key_budget: crate::target::MY_KEY_BYTES,
        declared_unique: Vec::new(),
        decl_pk: None,
        union: Some(UnionLayout {
            branch_col: visible.len(),
            branch_count: branches.plans.len(),
            columns: hidden_metadata(&branches.plans),
        }),
    })
}

async fn probe_union(src: &mut Conn, src_schema: &str, plan: &ViewPlan) -> Result<Layout> {
    let branches = plan.branches.as_ref().expect("UNION plan without branches");
    let visible = probe_select(
        src,
        src_schema,
        &branches.probe_sql,
        &format!("_lv_probe_v_{}", plan.hash),
    )
    .await?;
    let select = union_select(plan);
    let cols = probe_select(
        src,
        src_schema,
        &select,
        &format!("_lv_probe_u_{}", plan.hash),
    )
    .await?;
    union_layout_from(plan, visible, cols)
}

/// A branch's view of the common layout: its unit and lineage positions, with no row key. The
/// keyless diff is intentional: equal rows from different branches, and duplicate rows within a
/// branch, remain distinct multiplicities.
pub(crate) fn branch_layout(layout: &Layout, plan: &ViewPlan, branch: usize) -> Layout {
    let branches = plan.branches.as_ref().expect("UNION plan without branches");
    let bp = &branches.plans[branch];
    let mut out = layout.clone();
    let start = layout.n_visible + 1;
    let union = layout
        .union
        .as_ref()
        .expect("branch layout without UNION metadata");
    let mut units = Vec::new();
    let mut lineage: Vec<(usize, Vec<usize>)> = Vec::new();
    for (i, (b, kind)) in union.columns.iter().enumerate() {
        if *b != branch {
            continue;
        }
        let p = start + i;
        match *kind {
            HiddenKind::Unit(_) => units.push(p),
            HiddenKind::Lineage { alias, index } => {
                if lineage
                    .last()
                    .is_some_and(|(a, key)| *a == alias && key.len() == index)
                {
                    lineage.last_mut().expect("lineage key").1.push(p);
                } else {
                    lineage.push((alias, vec![p]));
                }
            }
            HiddenKind::Presence(_) => {}
        }
    }
    out.hidden = units.clone();
    out.unit_pos = units;
    out.lineage = lineage.into_iter().map(|(_, key)| key).collect();
    out.partial = bp.partial.sets.clone();
    out.primary = false;
    out.identity = Vec::new();
    out.epoch = Vec::new();
    out.declared_unique = Vec::new();
    out.decl_pk = None;
    out
}

/// Is this a common UNION ALL layout (the hidden branch column immediately follows the visible
/// columns)?
pub(crate) fn union_branch_col(layout: &Layout) -> Option<usize> {
    layout.union.as_ref().map(|u| u.branch_col)
}

/// Branch and unit positions of the hidden columns of one branch.
pub(crate) fn union_unit_positions(layout: &Layout, branch: usize) -> Vec<usize> {
    let Some(union) = &layout.union else {
        return Vec::new();
    };
    union
        .columns
        .iter()
        .enumerate()
        .filter_map(|(i, (b, kind))| {
            (*b == branch && matches!(kind, HiddenKind::Unit(_)))
                .then_some(union.branch_col + 1 + i)
        })
        .collect()
}

/// Every analyzer branch, including a Full or Global branch with no hidden unit columns. Each
/// one still needs its own `_lv_branch` index for branch-scoped reads and writes.
pub(crate) fn union_branches(layout: &Layout) -> Vec<usize> {
    let Some(union) = &layout.union else {
        return Vec::new();
    };
    (0..union.branch_count).collect()
}

/// The server's own reading of a definition, for [`crate::analyzer::validate`]: a view created
/// from the statement as written (its column list included), its `VIEW_DEFINITION` read back, the
/// view dropped. Run by the first build of a plan right after its [`probe`], on the same session
/// and off the engine's loop: one catalog read per planned definition, never per event. The view's
/// name is not the probe's, so a build's probe and this read never take each other's view.
/// `Ok(Err(why))`: the server answered without a text to compare (it refused the statement or a
/// grant, or it showed no text); a connection that failed is an `Err` like any other read.
pub async fn server_reading(
    src: &mut Conn,
    src_schema: &str,
    def: &ParsedDef,
) -> Result<std::result::Result<String, String>> {
    let view = format!("_lv_probe_{}_def", def.hash);
    let columns = if def.columns.is_empty() {
        String::new()
    } else {
        let names: Vec<String> = def.columns.iter().map(|c| q(c)).collect();
        format!(" ({})", names.join(", "))
    };
    let create = format!(
        "CREATE OR REPLACE VIEW {}.{}{columns} AS {}",
        q(src_schema),
        q(&view),
        def.query_sql
    );
    match src.query_drop(create).await {
        Ok(()) => {}
        Err(mysql_async::Error::Server(e)) => {
            return Ok(Err(format!(
                "the server answered `CREATE VIEW {view}` from the statement as written with: {e}"
            )))
        }
        Err(e) => return Err(e.into()),
    }
    let text: Result<Option<Option<String>>> = src
        .exec_first(
            "SELECT CAST(VIEW_DEFINITION AS CHAR) FROM information_schema.VIEWS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (src_schema, &view),
        )
        .await
        .map_err(Into::into);
    src.query_drop(format!(
        "DROP VIEW IF EXISTS {}.{}",
        q(src_schema),
        q(&view)
    ))
    .await?;
    Ok(text?
        .flatten()
        .filter(|t| !t.trim().is_empty())
        .ok_or_else(|| format!("the server shows no `VIEW_DEFINITION` for `{view}`")))
}

/// The pure layout computation of [`probe`]: derive the [`Layout`] from the columns
/// [`probe_columns`] read back, unit-testable without a server. A PostgreSQL source reaches the
/// same function from its own catalog read — its columns come from `pg_catalog`, not from the
/// MySQL probe view, and its epoch list is empty (D1) — which is what makes the first PostgreSQL
/// build (PR S3b, [`crate::pgsrc::build`]) share every layout rule with the MySQL family rather
/// than carry a second copy of them.
pub fn layout_from(plan: &ViewPlan, cols: Vec<MvCol>) -> Result<Layout> {
    let hidden: Vec<usize> = (0..plan.unit_exprs.len())
        .filter(|&u| plan.unit_in_projection[u].is_none())
        .collect();
    // Projection, hidden unit columns, then lineage columns (incremental plans).
    let n_visible = match plan.mode {
        Mode::Full(_) => cols.len().saturating_sub(hidden.len()),
        _ => plan.select().projection.len(),
    };
    if n_visible + hidden.len() > cols.len() {
        bail!(
            "probe of view `{}` has {} columns, expected at least {}",
            plan.name,
            cols.len(),
            n_visible + hidden.len()
        );
    }
    // (The presence columns of pinned cascade children close the list.)
    let lineage_end = cols.len().saturating_sub(plan.presence.len());
    if cols[lineage_end..]
        .iter()
        .zip(&plan.presence)
        .any(|(c, p)| c.src_name != p.name)
    {
        bail!(
            "probe of view `{}`: unexpected columns where the presence columns belong",
            plan.name
        );
    }
    let lineage =
        lineage_keys(&cols[..lineage_end], n_visible + hidden.len()).with_context(|| {
            format!(
                "probe of view `{}`: unexpected columns after the hidden unit columns",
                plan.name
            )
        })?;
    let epoch = epoch_cols(plan, &cols, &hidden);
    let mut cols = cols;
    if let Some(names) = &plan.output_names {
        // `CREATE VIEW v (a, b) AS ...`: the view's column names, applied positionally. This is
        // the layout side of `analyze::decls::view_column_names` (#543): the parse check and the
        // target's declaration check below answer from these names, so they cannot drift.
        for (c, n) in cols.iter_mut().zip(names) {
            c.name = n.clone();
        }
    }
    if n_visible == 0 {
        bail!("view has no columns");
    }
    let unit_pos: Vec<usize> = (0..plan.unit_exprs.len())
        .map(|u| match plan.unit_in_projection[u] {
            Some(p) => p,
            None => n_visible + hidden.iter().position(|&h| h == u).unwrap(),
        })
        .collect();
    // (A PRIMARY KEY needs NOT NULL, and MariaDB rejects INVISIBLE NOT NULL columns without a
    // DEFAULT: hidden unit columns get a plain index instead.)
    let primary = plan.unit_unique
        && !unit_pos.is_empty()
        && unit_pos.iter().all(|&p| p < n_visible)
        && unit_pos.iter().all(|&p| {
            let c = &cols[p];
            !c.nullable
                && !c.data_type.contains("text")
                && !c.data_type.contains("blob")
                && c.data_type != "json"
        });
    let identity: Vec<usize> = if plan.unit_unique {
        unit_pos.clone()
    } else if plan.rows_identified() {
        unit_pos
            .iter()
            .chain(lineage.iter().flatten())
            .copied()
            .collect()
    } else {
        Vec::new()
    };
    let mut layout = Layout {
        cols,
        n_visible,
        hidden,
        unit_pos,
        primary,
        lineage,
        epoch,
        reads: Arc::default(),
        identity,
        unique_proof: plan.unique_proof.clone(),
        partial: plan.partial.sets.clone(),
        key_budget: crate::target::MY_KEY_BYTES,
        declared_unique: Vec::new(),
        decl_pk: None,
        union: None,
    };
    layout.finish(plan)?;
    Ok(layout)
}

/// Session time zone in which TIMESTAMPs are written (see [`Layout::epoch_timestamps`]).
use crate::target::mysql::UTC_SESSION;

pub(crate) fn rows_per_insert(layout: &Layout, batch_rows: usize) -> usize {
    (MAX_PARAMS / layout.cols.len().max(1)).clamp(1, batch_rows.max(1))
}

/// How a target server takes upserts.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Upsert {
    /// `INSERT ... VALUES (...) AS new ON DUPLICATE KEY UPDATE c = new.c` (MySQL and Percona
    /// from 8.0.19, where `VALUES(c)` is deprecated).
    RowAlias,
    /// `... ON DUPLICATE KEY UPDATE c = VALUES(c)` (MariaDB, which has no row alias; older MySQL).
    Values,
    /// `INSERT ... ON CONFLICT (<row key>) DO UPDATE SET ...` (PostgreSQL; rendered by
    /// `src/target/postgres.rs`, PR T4).
    OnConflict,
}

/// Statement limits and upsert syntax of the writes to one server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct WriteOpts {
    /// Rows per INSERT (`LAZYVIEW_WRITE_BATCH_ROWS`), also bounded by the placeholder limit.
    pub batch_rows: usize,
    /// Estimated bytes per statement (`LAZYVIEW_WRITE_BATCH_BYTES`, at most half the server's
    /// `max_allowed_packet`). A larger row goes alone.
    pub batch_bytes: usize,
    pub upsert: Upsert,
    /// The target family this connection speaks (statement shapes, caps). Set once when the
    /// connection is made and carried by every write (see [`crate::target::Kind`]).
    pub kind: crate::target::Kind,
}

impl WriteOpts {
    /// For a server reporting `version` (`@@version`) and `max_packet`
    /// (`@@max_allowed_packet`); the target module decides the upsert form of both families (see
    /// [`crate::target::mysql::for_server`]).
    pub fn for_server(
        kind: crate::target::Kind,
        version: &str,
        max_packet: u64,
        batch_rows: usize,
        batch_bytes: usize,
    ) -> WriteOpts {
        crate::target::mysql::for_server(kind, version, max_packet, batch_rows, batch_bytes)
    }
}

/// Estimated bytes a value takes in a statement.
pub(crate) fn value_bytes(v: &Value) -> usize {
    match v {
        Value::Bytes(b) => b.len() + 9,
        Value::NULL => 1,
        _ => 13,
    }
}

pub(crate) fn datum_bytes(d: &Datum) -> usize {
    match d {
        Datum::Bytes(b) => b.len() + 9,
        _ => 13,
    }
}

/// Consecutive runs of `items` with at most `max_items` items and `max_bytes` estimated bytes
/// each (at least one item per run).
pub(crate) fn batches<T>(
    items: &[T],
    max_items: usize,
    max_bytes: usize,
    bytes: impl Fn(&T) -> usize,
) -> Vec<&[T]> {
    let mut out = Vec::new();
    let (mut start, mut size) = (0, 0);
    for (i, it) in items.iter().enumerate() {
        let b = bytes(it);
        if i > start && (i - start >= max_items.max(1) || size + b > max_bytes) {
            out.push(&items[start..i]);
            (start, size) = (i, 0);
        }
        size += b;
    }
    if start < items.len() {
        out.push(&items[start..]);
    }
    out
}

/// The statement a lock conflict ended (ERROR 1213, a deadlock; 1205, a lock wait timeout),
/// attached to that error only, so the retry's WARN can say which of a chunk's statements it was
/// (#331; `supervisor::note_overload`). Nothing on the success path. The text carries no row
/// values (they are bound); the literals a unit filter inlines are key values. It is cut to
/// [`LockConflict::SHOWN`] characters.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct LockConflict(pub(crate) String);

impl LockConflict {
    /// The characters of a statement the note keeps.
    const SHOWN: usize = 300;

    /// `e` with the statement `sql` attached when `e` is a lock conflict; any other `e` as it is.
    pub(crate) fn attach(sql: &str, e: anyhow::Error) -> anyhow::Error {
        if !crate::source::server_errors(&e).any(|se| matches!(se.code, 1205 | 1213)) {
            return e;
        }
        let text = match sql.char_indices().nth(Self::SHOWN) {
            Some((cut, _)) => format!("{}… ({} bytes)", &sql[..cut], sql.len()),
            None => sql.to_string(),
        };
        e.context(LockConflict(text))
    }
}

impl std::fmt::Display for LockConflict {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "lock conflict in the statement `{}`", self.0)
    }
}

/// The leadership gate a write statement asks right before it is issued (#580, lv-super's ruling
/// on its option 2): a statement that writes view rows goes out only while this instance can still
/// prove it holds the lock. The gate a write op passed at its admission says nothing about its later
/// statements: a freeze between them (`SIGSTOP`, a paused VM, a starved host) wakes the op with its
/// read answered and its writes still to issue, after the replacement took the lease, and the beat
/// task that would end it is only just rescheduled itself. So every statement asks again, and the
/// engine's predicate behind it reads the lease's own deadline from the clock (`Active { until }`
/// against now, `LeaderState::allows_writes`), not only the verdict the beat task published, which a
/// woken process has not had the chance to update.
///
/// What it guarantees is exactly this: no write statement is issued after the instance can know its
/// gate is closed. What is left, a statement between this check and the server receiving it, or one
/// already on the wire when the freeze came, is the zombie fence's (`Endpoint::fence`, which kills
/// the session and waits until the server no longer lists it).
///
/// Cost: one call through this reference per write statement, behind which the engine's gate is one
/// `watch` borrow and one monotonic clock read: no allocation and no round trip, never per row or per
/// event. A refusal is an error, the op's statements stop there, and the chunk is left half written,
/// which `write_tx_mysql` already makes safe (the position is saved only after a whole chunk).
#[derive(Clone, Copy)]
pub struct Gate<'a>(&'a (dyn Fn() -> Result<()> + Sync));

impl<'a> Gate<'a> {
    /// The gate `check` keeps: `Ok(())` while a write may go out, the refusal otherwise.
    pub fn new(check: &'a (dyn Fn() -> Result<()> + Sync)) -> Gate<'a> {
        Gate(check)
    }

    /// The gate of a writer that holds no leadership lock at all: the tests and tools that drive
    /// the writes directly. Every write path of the engine hands over the engine's own gate.
    pub const OPEN: Gate<'static> = Gate(&open_gate);

    /// Asks the gate: `Err` is the refusal, and the statement must not be issued.
    pub fn check(self) -> Result<()> {
        (self.0)()
    }
}

/// [`Gate::OPEN`]'s answer.
fn open_gate() -> Result<()> {
    Ok(())
}

/// One write statement of a chunk; a lock conflict it ends with names it ([`LockConflict`]).
///
/// The gate is asked between the prepare and the execute (#580): the prepare is a round trip of its
/// own whenever the connection's statement cache does not hold the text yet, and a freeze in it would
/// otherwise send the execute out on the wake unasked. The two steps are the ones `exec_drop` took on
/// a text: the cached statement, prepared and cached if it was not, then its execute. Split, they
/// cost one more boxed future of the driver per statement (`prep`'s), and nothing per row. A
/// statement of more parameters than [`PREPARED_PARAMS_KEPT`] is closed after it, refused, failed
/// or done, so a burst's large batches do not stay prepared on the target.
///
/// Cost per write statement (one per batch of a flush chunk): at most 64 parameters, unchanged.
/// More: the same prepare and execute, the prepare a round trip because a closed text is never
/// cached (an identical large batch is no longer reused), then the close: one COM_STMT_CLOSE the
/// server does not answer (no round trip), the driver's O(1) cache removal (one hash of the text,
/// as its insert did) and its boxed future; nothing per row.
async fn exec_write<C: Queryable>(
    conn: &mut C,
    sql: String,
    params: Vec<Value>,
    gate: Gate<'_>,
) -> Result<()> {
    let keep = keeps_prepared(params.len());
    let stmt = conn
        .prep(sql.as_str())
        .await
        .map_err(|e| LockConflict::attach(&sql, e.into()))?;
    let done = match gate.check() {
        Ok(()) => conn
            .exec_drop(&stmt, params)
            .await
            .map_err(|e| LockConflict::attach(&sql, e.into())),
        Err(refused) => Err(refused),
    };
    if keep {
        return done;
    }
    let closed = conn.close(stmt).await;
    done?;
    Ok(closed?)
}

/// Multi-row parameterized INSERTs (upserts with `upsert`, see [`Layout::row_key`]), at most
/// `w.batch_rows` rows and about `w.batch_bytes` bytes each.
#[allow(clippy::too_many_arguments)] // insert_rows: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub async fn insert_rows<C: Queryable>(
    conn: &mut C,
    schema: &str,
    table: &str,
    layout: &Layout,
    rows: &[Vec<Value>],
    w: &WriteOpts,
    upsert: bool,
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<()> {
    insert_rows_each(
        conn, schema, table, layout, rows, w, upsert, metrics, None, gate,
    )
    .await
}

/// [`insert_rows`], with the writes a refused statement answers to (#661, see [`defer`]). The
/// statements are the same and so is their number while the target accepts them; a statement the
/// target refuses for a value another row holds is written again one row at a time (the statement
/// rolled back as a whole, so every row of THAT statement goes, and no row of one it had already
/// written — a keyless chunk has no row key to recognize a duplicate by), and each row it refuses
/// again waits for the chunk's later statements. `None` is the shape of every write that has no
/// declared UNIQUE to refuse it: one statement per batch, the failure returned as it came.
#[allow(clippy::too_many_arguments)]
async fn insert_rows_each<C: Queryable>(
    conn: &mut C,
    schema: &str,
    table: &str,
    layout: &Layout,
    rows: &[Vec<Value>],
    w: &WriteOpts,
    upsert: bool,
    metrics: &Metrics,
    mut park: Option<&mut defer::Parked<'_>>,
    gate: Gate<'_>,
) -> Result<()> {
    for chunk in insert_batches(layout, rows, w) {
        let Err(e) =
            insert_batch(conn, schema, table, layout, chunk, w, upsert, metrics, gate).await
        else {
            continue;
        };
        let Some(park) = park.as_deref_mut() else {
            return Err(e);
        };
        if !park.is_refusal(layout, &e) {
            return Err(e);
        }
        for r in chunk {
            if let Err(e) = insert_batch(
                conn,
                schema,
                table,
                layout,
                std::slice::from_ref(r),
                w,
                upsert,
                metrics,
                gate,
            )
            .await
            {
                let write = if upsert {
                    defer::Write::Upsert(r.clone())
                } else {
                    defer::Write::Insert(r.clone())
                };
                if let Some(e) = park.wait(layout, write, e) {
                    return Err(e);
                }
            }
        }
    }
    Ok(())
}

/// The statements of [`insert_rows`]: runs of at most `w.batch_rows` rows (and the placeholder
/// limit) and about `w.batch_bytes` bytes.
fn insert_batches<'a>(
    layout: &Layout,
    rows: &'a [Vec<Value>],
    w: &WriteOpts,
) -> Vec<&'a [Vec<Value>]> {
    let per = rows_per_insert(layout, w.batch_rows);
    let text = 3 + 2 * layout.cols.len();
    let row_bytes = |r: &Vec<Value>| text + r.iter().map(value_bytes).sum::<usize>();
    batches(rows, per, w.batch_bytes, row_bytes)
}

/// One multi-row INSERT (an upsert with `upsert`) of [`insert_rows`].
#[allow(clippy::too_many_arguments)] // insert_batch: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn insert_batch<C: Queryable>(
    conn: &mut C,
    schema: &str,
    table: &str,
    layout: &Layout,
    chunk: &[Vec<Value>],
    w: &WriteOpts,
    upsert: bool,
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<()> {
    let sql = crate::target::insert_sql(
        w.kind,
        schema,
        table,
        layout,
        chunk.len(),
        upsert.then_some(w.upsert),
        upsert.then(|| layout.row_key_for(w.kind)).flatten(),
    );
    let params: Vec<Value> = chunk.iter().flatten().cloned().collect();
    exec_write(conn, sql, params, gate).await?;
    Metrics::add(&metrics.mv_queries, 1);
    Metrics::add(&metrics.mv_rows_inserted, chunk.len() as u64);
    if upsert {
        Metrics::add(&metrics.mv_rows_upserted, chunk.len() as u64);
    }
    Ok(())
}

/// The MySQL family's plain INSERTs of [`Diff::inserts_new`] (a declared UNIQUE only, #463). The
/// diff compares key bytes, so a key changed only to a spelling its collation deems equal
/// ('abc' to 'ABC' in a `_ci` column) is a new key there, while the table still holds that row
/// under the old spelling (its vanished key is deleted last, #399). Its plain INSERT is then
/// refused with a 1062 on the row's own key, which is not a new row and not a broken index
/// (lv-super ruling 2026-12-02, #469): a statement refused that way is written again one row
/// at a time, and each row the server refuses on its own key (the index the server names, see
/// [`crate::target::mysql::row_key_collision`]) goes back to the upsert, which updates the row
/// in place, its key taking the new bytes (`target::mysql::insert_sql`). Bounded: once per
/// row, no loop, nothing recorded or rebuilt. A 1062 that names a declared UNIQUE is #661's
/// refusal instead: the row waits for the chunk's later statements ([`defer`]), and any other
/// failure fails the write as before.
///
/// The server checks its unique indexes in table order and names the first it hits: the row
/// key first (`PRIMARY` is the clustered index; `_lv_row` is created with the table, the
/// declared ones after it), so a row whose old spelling also holds the same declared values is
/// still reported on its own key.
#[allow(clippy::too_many_arguments)] // insert_new_rows: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn insert_new_rows<C: Queryable>(
    conn: &mut C,
    schema: &str,
    table: &str,
    layout: &Layout,
    rows: &[Vec<Value>],
    w: &WriteOpts,
    metrics: &Metrics,
    park: &mut defer::Parked<'_>,
    gate: Gate<'_>,
) -> Result<()> {
    for chunk in insert_batches(layout, rows, w) {
        let Err(e) =
            insert_batch(conn, schema, table, layout, chunk, w, false, metrics, gate).await
        else {
            continue;
        };
        if !crate::target::mysql::row_key_collision(layout, &e) && !park.is_refusal(layout, &e) {
            return Err(e);
        }
        // Each row once. InnoDB rolled the refused statement back; a row it had written would
        // only come back as its own row-key collision and be upserted unchanged.
        let mut held = Vec::new();
        for r in chunk {
            match insert_batch(
                conn,
                schema,
                table,
                layout,
                std::slice::from_ref(r),
                w,
                false,
                metrics,
                gate,
            )
            .await
            {
                Ok(()) => {}
                Err(e) if crate::target::mysql::row_key_collision(layout, &e) => {
                    held.push(r.clone())
                }
                Err(e) => {
                    if let Some(e) = park.wait(layout, defer::Write::Insert(r.clone()), e) {
                        return Err(e);
                    }
                }
            }
        }
        tracing::debug!(
            table,
            rows = chunk.len(),
            upserted = held.len(),
            "new-key rows the table holds under a collation-equal key: upserted in place"
        );
        insert_rows_each(
            conn,
            schema,
            table,
            layout,
            &held,
            w,
            true,
            metrics,
            Some(park),
            gate,
        )
        .await?;
    }
    Ok(())
}

/// Deletes the rows whose row key (see [`Layout::row_key`]) is one of `keys`, in statements of
/// at most the placeholder limit and about `w.batch_bytes` bytes.
#[allow(clippy::too_many_arguments)] // delete_keys: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn delete_keys<C: Queryable>(
    conn: &mut C,
    schema: &str,
    table: &str,
    layout: &Layout,
    key: &[usize],
    keys: &[Key],
    kind: Kind,
    w: &WriteOpts,
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<()> {
    let cols: Vec<String> = key.iter().map(|&p| q(&layout.cols[p].name)).collect();
    let kinds = layout.write_kinds(key);
    let per = MAX_PARAMS / cols.len().max(1);
    let key_bytes = |k: &Key| 4 + k.iter().map(datum_bytes).sum::<usize>();
    for piece in batches(keys, per, w.batch_bytes, key_bytes) {
        let chunk = keys_chunk(piece);
        let (f, p) = crate::target::unit_filter(kind, &chunk, &cols, &kinds);
        exec_write(
            conn,
            format!("DELETE FROM {}.{} WHERE {f}", q(schema), q(table)),
            p,
            gate,
        )
        .await?;
        Metrics::add(&metrics.mv_queries, 1);
    }
    Ok(())
}

/// Whether `data_type` holds text compared under a collation (the byte comparison of
/// [`exact_conj`] applies; `binary`/`varbinary`/BLOBs have the binary collation already).
fn is_text_type(data_type: &str) -> bool {
    matches!(
        data_type,
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext" | "enum" | "set"
    )
}

/// The AND of null-safe comparisons of `datums[i]` against `positions[i]` of `layout`, for a
/// DELETE that must match exactly the rows [`diff`] saw and no others. Text columns compare by
/// their bytes (in the column's character set, so a value that is valid there still matches
/// itself): these deletes run after the chunk's own inserts, and a collation equality would
/// take the new row with the old one when the server deems two byte-different spellings equal
/// (case, trailing spaces). JSON compares as a JSON value and a TIMESTAMP of a local-time
/// session keeps the hour-widening of [`crate::accumulate::UnitChunk::filter_typed`], whose
/// null-key form (`IS NULL`, never `<=> ?`) this shares. Every other column compares by value,
/// which is as exact as the diff only because the diff compares values the same way ([`compared`]):
/// a DECIMAL by its value (the `0` the server sent for `IF(c IS NULL, 0, c)` and the `0.00` the
/// column holds are one value on both sides), a float zero as `0` whatever its sign. Where the two
/// ever disagree, the row loss of a keyless rewrite follows (its new rows go in first, then this
/// delete takes them with the old ones), and [`row_deletes`]' cap bounds it.
fn exact_conj(layout: &Layout, positions: &[usize], datums: &[Datum]) -> (String, Vec<Value>) {
    let mut parts: Vec<String> = Vec::with_capacity(positions.len());
    let mut params: Vec<Value> = Vec::new();
    for (i, &p) in positions.iter().enumerate() {
        let col = &layout.cols[p];
        let name = q(&col.name);
        let d = &datums[i];
        match d {
            Datum::Null => parts.push(format!("({name}) IS NULL")),
            _ if is_text_type(&col.data_type) && col.charset.as_deref() != Some("binary") => {
                // The parameter arrives as utf8mb4 bytes (the session's character set); the
                // double CAST is the conversion to the column's bytes that `CAST(... USING)`
                // would corrupt on MariaDB (issue #25, see `crate::catalog::text_param`).
                let cs = col.charset.clone().unwrap_or_else(|| "utf8mb4".to_string());
                parts.push(format!(
                    "(CAST({name} AS BINARY) <=> CAST(CAST(? AS CHAR CHARACTER SET {cs}) AS BINARY))"
                ));
                params.push(d.to_value());
            }
            Datum::Bytes(_) if col.data_type == "json" => {
                parts.push(format!("({name} <=> CAST(? AS JSON))"));
                params.push(d.to_value());
            }
            Datum::Date(y, m, ..)
                if col.data_type == "timestamp"
                    && !layout.epoch_timestamps()
                    && (*y != 0 || *m != 0) =>
            {
                parts.push(format!(
                    "({name} BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR \
                     AND CAST({name} AS DATETIME(6)) = ?)"
                ));
                params.extend([d.to_value(), d.to_value(), d.to_value()]);
            }
            d => {
                parts.push(format!("({name} <=> ?)"));
                params.push(d.to_value());
            }
        }
    }
    (parts.join(" AND "), params)
}

/// Deletes the rows whose row key is one of the vanished `keys`, after the chunk's upserts (see
/// [`write_tx_mysql`], #399). The statement keeps the plain key filter of [`delete_keys`] — that
/// is what uses the `_lv_row` index and takes the row locks in the one sorted key order of #331 —
/// and adds the byte-exact disjunction of [`exact_conj`]: the collation match alone could take a
/// row the chunk has just upserted, whose key the server deems equal to the vanished one.
#[allow(clippy::too_many_arguments)] // delete_vanished_keys: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn delete_vanished_keys<C: Queryable>(
    conn: &mut C,
    schema: &str,
    table: &str,
    layout: &Layout,
    key: &[usize],
    keys: &[Key],
    kind: Kind,
    w: &WriteOpts,
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<()> {
    if keys.is_empty() {
        return Ok(());
    }
    let cols: Vec<String> = key.iter().map(|&p| q(&layout.cols[p].name)).collect();
    let kinds = layout.write_kinds(key);
    // The key filter binds one parameter per key and column and the exact match up to three
    // (the hour-widening of a TIMESTAMP of a local-time session), so a key budgets four.
    let per = MAX_PARAMS / cols.len().max(1) / 4;
    let key_bytes = |k: &Key| 4 + k.iter().map(datum_bytes).sum::<usize>();
    for piece in batches(keys, per, w.batch_bytes, key_bytes) {
        let chunk = keys_chunk(piece);
        let (f, mut p) = crate::target::unit_filter(kind, &chunk, &cols, &kinds);
        let mut exact: Vec<String> = Vec::with_capacity(piece.len());
        for k in piece {
            let (e, ep) = exact_conj(layout, key, k);
            exact.push(format!("({e})"));
            p.extend(ep);
        }
        exec_write(
            conn,
            format!(
                "DELETE FROM {}.{} WHERE ({f}) AND ({})",
                q(schema),
                q(table),
                exact.join(" OR ")
            ),
            p,
            gate,
        )
        .await?;
        Metrics::add(&metrics.mv_queries, 1);
    }
    Ok(())
}

/// Deletes the surplus old copies of a keyless chunk (see [`write_tx_mysql`], #399), one
/// statement per [`row_deletes`] step: the unit filter (which takes the row locks in the unit
/// order and uses the unit index) ANDed with the exact whole-row match of [`exact_conj`] of the
/// step's values, capped by `LIMIT` at the copies the step deletes. The chunk's new copies are
/// already in the table, and a value of a step that keeps no copies is one no new row carries as
/// the server compares (the diff compares as it does), so the delete reaches only the old ones;
/// the cap bounds it to the surplus all the same.
async fn delete_rows_exact<C: Queryable>(
    conn: &mut C,
    schema: &str,
    table: &str,
    layout: &Layout,
    plan: &[RowDelete<'_>],
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<()> {
    let all: Vec<usize> = (0..layout.cols.len()).collect();
    for step in plan {
        let (assist, mut p) = if layout.unit_pos.is_empty() {
            ("TRUE".to_string(), Vec::new())
        } else {
            UnitChunk::Keys(vec![step.unit.clone()])
                .filter_typed(&layout.unit_cols(), &layout.unit_kinds())
        };
        let mut exact: Vec<String> = Vec::with_capacity(step.rows.len());
        for s in &step.rows {
            let (e, ep) = exact_conj(layout, &all, &s.row);
            exact.push(format!("({e})"));
            p.extend(ep);
        }
        let limit = step
            .limit
            .map(|c| format!(" LIMIT {c}"))
            .unwrap_or_default();
        exec_write(
            conn,
            format!(
                "DELETE FROM {}.{} WHERE ({assist}) AND ({}){limit}",
                q(schema),
                q(table),
                exact.join(" OR ")
            ),
            p,
            gate,
        )
        .await?;
        Metrics::add(&metrics.mv_queries, 1);
    }
    Ok(())
}

/// One target of a build: its connection by family (the `target::Conn` enum, no trait
/// object; T6), so one build fills MySQL and PostgreSQL shadows side by side from one read.
/// `opts` and `kind` dial the target again for the liveness probe of [`fill`] (#379).
pub struct BuildTarget<'a> {
    pub conn: &'a mut crate::target::Conn,
    pub schema: String,
    pub write: WriteOpts,
    pub opts: &'a crate::target::Opts,
    pub kind: crate::target::Kind,
}

/// Why a build's fill stopped on the leadership gate, in the one wording every refusal of this gate
/// shares: the words are the engine's [`crate::engine::LEADER_HOLD_WORDS`], so the sites cannot drift
/// from what `is_leader_hold` matches (the engine's unit test
/// `our_own_refusal_is_not_reported_as_a_peer_that_does_not_answer` binds them). That match is by
/// **type** — the error is a [`crate::engine::LeaderHold`], and `is_leader_hold` downcasts for it — so
/// a `.context()` on the path never hides a refusal. The match is what keeps a refusal out of
/// `Lag::failures`, which reports a peer that does not answer and takes a healthy target down at
/// `LAG_MAX_FAILURES`.
pub(crate) fn fill_hold(name: &str, at: &str) -> anyhow::Error {
    anyhow::Error::new(crate::engine::LeaderHold::said(format!(
        "{}; the fill of `{name}` {at}",
        crate::engine::LEADER_HOLD_WORDS
    )))
}

/// What [`fill`] did: the rows it read, and the targets whose OWN writes failed on the way —
/// their index in the `targets` it was given, with the error. Each of those is that target's
/// failure alone, exactly like a target the build task could not prepare: the build reports it,
/// and the view goes live on the rest (issue #439).
#[derive(Default)]
pub struct Filled {
    pub rows: u64,
    pub failed: Vec<(usize, anyhow::Error)>,
}

/// Fills each target's shadow table from one streaming, non-locking read of the source.
///
/// A failure is the fill's only when every target shares it: the source read, and the leadership
/// gate. A target whose own statement fails (its link is cut mid-fill, its server refuses the
/// INSERT) is set aside with its error in [`Filled::failed`], and the fill goes on for the others
/// — the contract the build task already keeps for a target it cannot prepare ("one that fails is
/// reported, the others built"). Before #439 one target's INSERT error failed the whole build: a
/// routine rebuild of a Full-mode view whose `t1` link dropped mid-fill ended the view in `error` on
/// EVERY target (the healthy ones included) and turned the maintained `t1` into a `Down` target the
/// next re-plan rebuilt onto, instead of the lagging target that owes the whole view (#214) — and a
/// `Down` target pins no position, so `applied()` passed changes `t1` did not have (CHAOS-mysql80,
/// seed 667477900067: `w_union_kinds` on t1 at 56 rows of 126 after the catch-up). When every target
/// has failed there is nothing left to write: the fill ends with the first error, as before.
///
/// `hold` is the engine's one leadership gate (the build task's `leader_holds`, handed over as a
/// closure so this module stays free of the lock's types). It is asked once before the read and again
/// before every chunk of INSERTs, because the shadow table IS a write to the target: a replaced
/// instance that kept filling `<name>__lv_new` collides with the new leader's own build of that very
/// table, and "no new writes until the lock is confirmed again" makes no exception for rows no reader
/// can see yet. The swap under the fill always asked (ruling 2, A-06); the fill did not, and CI's
/// `chaos_lock_blackhole_takeover` at seed 318559673185 caught the hole — that instance's streamed
/// lag catch-up built and filled `w_total_amount@source` AFTER its lock had refused four lag
/// refreshes (`mv_rows_inserted: 1`, `full_rebuilds: 1`). A refusal is an error rather than a partial
/// fill: the caller records it as that target's failure and the lag path keeps the whole view owed, so
/// the catch-up runs again once the lock answers.
///
/// `bound` is the target's statement bound (`LAZYVIEW_TARGET_TIMEOUT_MS`), used as a liveness
/// probe period (#379). Each target's write of each chunk runs for as long as the target answers
/// a connect of its own ([`crate::target::while_answering`]). A slow target, such as a
/// starved link, is waited for, because failing its build would only start the whole fill again.
/// A target that answers nothing has failed this fill, like one whose INSERT failed. The fill never
/// waits on it again: its statement may still be on the connection, and the build drops that
/// connection.
///
/// The read is the source's half of the same rule (#531), and `src_opts` dials the source for its
/// probe. The `SELECT`, and then each chunk of its rows, runs for as long as the source answers a
/// connect of its own. A slow source is waited for. A silent one fails the fill, a failure every
/// target shares, and the build drops the connection the read was on. Cost: one timer per chunk,
/// as each target's write of it pays, and a probe only for a chunk that takes longer than `bound`.
///
/// [`leader_holds`]: crate::engine::leader_holds
#[allow(clippy::too_many_arguments)] // fill: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub async fn fill(
    src: &mut Conn,
    src_opts: &crate::target::Opts,
    layout: &Layout,
    targets: &mut [BuildTarget<'_>],
    name: &str,
    batch_rows: usize,
    bound: std::time::Duration,
    metrics: &Metrics,
    hold: &(dyn Fn() -> bool + Sync),
) -> Result<Filled> {
    fill_inner(
        src,
        src_opts,
        None,
        layout,
        targets,
        name,
        batch_rows,
        bound,
        metrics,
        hold,
        &HashSet::new(),
    )
    .await
}

/// [`fill`] over a PostgreSQL source (E3a): the same shadow writes, the same gates and the same
/// per-target failure contract, with the rows taken from the build's exported-snapshot read
/// ([`crate::pgsrc::build::BuildRead`], already open on its snapshot) in chunks of the rows one batch
/// writes. Its cells are the row values the target's own decoder made of the read's text, so no
/// MySQL normalization applies. Cost: [`fill_rows`]'s, with one Bind/Execute of the read's prepared
/// `FETCH FORWARD` per chunk; the chunk's rows are the batch the targets write, so memory stays one
/// batch. Called once per build of the first wave (`engine::build::build_task`); a PostgreSQL build
/// outside it is refused before its read starts.
#[allow(clippy::too_many_arguments)] // fill_pg: the same call-site contract as `fill`.
pub async fn fill_pg(
    read: &mut crate::pgsrc::build::BuildRead<'_>,
    src_opts: &crate::target::Opts,
    layout: &Layout,
    targets: &mut [BuildTarget<'_>],
    name: &str,
    batch_rows: usize,
    bound: std::time::Duration,
    metrics: &Metrics,
    hold: &(dyn Fn() -> bool + Sync),
) -> Result<Filled> {
    fill_rows(
        FillSource::Postgres(read),
        src_opts,
        layout,
        targets,
        name,
        batch_rows,
        bound,
        metrics,
        hold,
        &HashSet::new(),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn fill_inner(
    src: &mut Conn,
    src_opts: &crate::target::Opts,
    plan: Option<&ViewPlan>,
    layout: &Layout,
    targets: &mut [BuildTarget<'_>],
    name: &str,
    batch_rows: usize,
    bound: std::time::Duration,
    metrics: &Metrics,
    hold: &(dyn Fn() -> bool + Sync),
    skip: &HashSet<usize>,
) -> Result<Filled> {
    let sql = match plan {
        Some(plan) => layout.source_sql_for_plan(plan, None),
        None => layout.source_sql(None),
    };
    fill_rows(
        FillSource::Mysql { conn: src, sql },
        src_opts,
        layout,
        targets,
        name,
        batch_rows,
        bound,
        metrics,
        hold,
        skip,
    )
    .await
}

/// Where a fill's rows come from: the MySQL family's one `SELECT`, or a PostgreSQL build read.
enum FillSource<'a, 'c> {
    Mysql { conn: &'a mut Conn, sql: String },
    Postgres(&'a mut crate::pgsrc::build::BuildRead<'c>),
}

/// The rows of a started [`FillSource`].
enum FillRows<'a, 'c> {
    Mysql(mysql_async::QueryResult<'a, 'static, mysql_async::BinaryProtocol>),
    Postgres(&'a mut crate::pgsrc::build::BuildRead<'c>),
}

impl FillRows<'_, '_> {
    /// Tops `buf` up to `per` rows in the form [`Layout::normalize`] gives; `true` when the read is
    /// over. `buf` is empty at every call of [`fill_rows`] (written and recycled), so a chunk is
    /// `per` rows.
    ///
    /// - MySQL family (unchanged from main, moved here): one `next()` of the open binary result per
    ///   row, no query; per row the driver's row vector, which [`Layout::normalize_source`] keeps.
    /// - PostgreSQL: one Bind/Execute of the read's prepared `FETCH FORWARD per`
    ///   ([`crate::pgsrc::build::BuildRead::next_chunk`]), its rows appended to `buf` in row
    ///   vectors the read takes back in [`Self::recycle`]. A cursor answers fewer rows than asked
    ///   only at its end.
    async fn chunk(
        &mut self,
        layout: &Layout,
        buf: &mut Vec<Vec<Value>>,
        per: usize,
    ) -> Result<bool> {
        match self {
            FillRows::Mysql(res) => {
                while buf.len() < per {
                    let Some(r) = res.next().await? else {
                        return Ok(true);
                    };
                    buf.push(layout.normalize_source(r.unwrap()));
                }
                Ok(false)
            }
            FillRows::Postgres(read) => {
                let want = per - buf.len();
                let got = read
                    .next_chunk(crate::pgsrc::build::ChunkRows::new(want)?, buf)
                    .await?;
                Ok(got < want)
            }
        }
    }

    /// Empties `buf` once every target has written it. A PostgreSQL read takes the row vectors
    /// back for its next chunk; the MySQL family's rows are the driver's own, so they are dropped.
    /// O(rows of the chunk), no allocation after a read's first chunk.
    fn recycle(&mut self, buf: &mut Vec<Vec<Value>>) {
        match self {
            FillRows::Mysql(_) => buf.clear(),
            FillRows::Postgres(read) => read.recycle(buf),
        }
    }
}

/// The fill loop both families share: read a chunk, write it to every live target's shadow, hand
/// its rows back. Once per whole-view read: a build ([`fill`], [`fill_pg`]), a branch refresh
/// ([`refresh_branch`]) or a union branch ([`fill_union`]).
///
/// Per chunk: one [`FillRows::chunk`] (PostgreSQL one `FETCH`, MySQL family no statement: the rows
/// stream on the one `exec_iter`); one `hold()` ask; per live target one `insert_rows` of the chunk,
/// split by that target's `WriteOpts` limits into its own INSERT statements; per target a scan of
/// `failed` (failed targets only, empty in a healthy fill) and one `skip` lookup, so
/// O(targets × failed); then [`FillRows::recycle`]. Allocations of the
/// loop's own per chunk: none (`buf` has capacity `per`, made once per fill; `failed` grows only
/// when a target fails). Bounds: a chunk is `per` = [`rows_per_insert`] = `MAX_PARAMS / columns`
/// capped by `batch_rows` (`LAZYVIEW_WRITE_BATCH_ROWS`, `Config::write_batch_rows`, default 500),
/// at least 1; `targets` is the view's target list, fixed when the build starts.
#[allow(clippy::too_many_arguments)]
async fn fill_rows(
    source: FillSource<'_, '_>,
    src_opts: &crate::target::Opts,
    layout: &Layout,
    targets: &mut [BuildTarget<'_>],
    name: &str,
    batch_rows: usize,
    bound: std::time::Duration,
    metrics: &Metrics,
    hold: &(dyn Fn() -> bool + Sync),
    skip: &HashSet<usize>,
) -> Result<Filled> {
    if hold() {
        return Err(fill_hold(
            name,
            "is left to the instance that holds the lock",
        ));
    }
    let shadow = crate::target::shadow_name(name);
    // #580: the per-chunk ask below is the fill's; this one is every INSERT's own, asked by the
    // statement itself between its prepare and its execute ([`exec_write`] and its PostgreSQL twin).
    // A freeze inside a target's write of a chunk (a statement on the wire, its prepare, or between
    // two targets) otherwise wakes with that chunk's remaining statements unasked. A refusal is that
    // target's failure, a typed [`crate::engine::LeaderHold`], and the next ask of the chunk loop ends
    // the fill for every target.
    let refused = || {
        if hold() {
            Err(fill_hold(
                name,
                "stopped before a statement it may no longer issue",
            ))
        } else {
            Ok(())
        }
    };
    let gate = Gate::new(&refused);
    // Read in pieces of a batch; each target splits them by its own limits.
    let per = rows_per_insert(layout, batch_rows);
    let mut failed: Vec<(usize, anyhow::Error)> = Vec::new();
    if layout.epoch_timestamps() {
        // The build's own connections: they only insert from here on. A PostgreSQL session
        // needs no UTC block: its connect-time `session_setup` (T1.4) already pins
        // `TimeZone='UTC'`, so the MySQL session dance is skipped for it (T4.7).
        for (k, t) in targets.iter_mut().enumerate() {
            let (opts, kind) = (t.opts, t.kind);
            if let crate::target::Conn::Mysql(c) = &mut t.conn {
                let set = async { Ok(c.query_drop(format!("SET {UTC_SESSION}")).await?) };
                if let Err(e) =
                    crate::target::while_answering(opts, kind, bound, metrics, set).await
                {
                    failed.push((k, e));
                }
            }
        }
    }
    let n = targets.len();
    let active = (0..n).filter(|k| !skip.contains(k)).count();
    if active == 0 {
        return Ok(Filled::default());
    }
    // The source's half (#531), under the rule of the targets' half below: the statement, then
    // each chunk of its rows, runs while the source answers a connect of its own.
    let src_kind = src_opts.kind();
    let mut res = match source {
        FillSource::Mysql { conn, sql } => {
            let started = async move { Ok(conn.exec_iter(sql, ()).await?) };
            FillRows::Mysql(
                crate::target::while_answering(src_opts, src_kind, bound, metrics, started)
                    .await
                    .context("the source read stopped after 0 row(s)")?,
            )
        }
        // Its statement already ran: `BuildRead::start` declared the cursor on its snapshot.
        FillSource::Postgres(read) => FillRows::Postgres(read),
    };
    Metrics::add(&metrics.source_queries, 1);
    let mut buf: Vec<Vec<Value>> = Vec::with_capacity(per);
    let mut total = 0u64;
    let mut last_log = std::time::Instant::now();
    loop {
        let chunk = res.chunk(layout, &mut buf, per);
        let done = crate::target::while_answering(src_opts, src_kind, bound, metrics, chunk)
            .await
            .with_context(|| format!("the source read stopped after {total} row(s)"))?;
        if !buf.is_empty() {
            // Asked again for every chunk, not only once for the build: the gate can close in the
            // middle of a fill (the beat that finds the lock gone arrives on its own task), and a
            // fill that started while the lock was believed must not put one more row into the
            // shadow after that. The read itself is not a write and never was gated; every INSERT
            // into `<name>__lv_new` is (ruling 1/A-06, and lv-super's order of 2026-11-28).
            if hold() {
                return Err(fill_hold(name, &format!("stopped after {total} row(s)")));
            }
            for (k, t) in targets.iter_mut().enumerate() {
                if failed.iter().any(|(f, _)| *f == k) || skip.contains(&k) {
                    continue;
                }
                // Plain INSERTs into the shadow, in the target's own dialect (T4.7): MySQL's
                // `insert_rows` or the same statement bound by `PgConn::insert_rows` (T4.1).
                let (opts, kind) = (t.opts, t.kind);
                let write = async {
                    match &mut t.conn {
                        crate::target::Conn::Mysql(c) => {
                            insert_rows(
                                c, &t.schema, &shadow, layout, &buf, &t.write, false, metrics, gate,
                            )
                            .await
                        }
                        crate::target::Conn::Postgres(c) => {
                            c.insert_rows(
                                &t.schema, &shadow, layout, &buf, &t.write, false, metrics, gate,
                            )
                            .await
                        }
                    }
                };
                let r = crate::target::while_answering(opts, kind, bound, metrics, write).await;
                if let Err(e) = r {
                    failed.push((
                        k,
                        e.context(format!("the fill stopped after {total} row(s)")),
                    ));
                }
            }
            if failed.len() == active {
                // No target is left to take a row: the rest of the read would be thrown away.
                return Err(failed.remove(0).1);
            }
            total += buf.len() as u64;
            res.recycle(&mut buf);
            if last_log.elapsed() >= std::time::Duration::from_secs(10) {
                tracing::info!(view = %name, rows = total, "building: rows copied so far");
                last_log = std::time::Instant::now();
            }
        }
        if done {
            break;
        }
    }
    Ok(Filled {
        rows: total,
        failed,
    })
}

/// The result of one branch-local, streaming refresh. Only the live table's writes are counted;
/// the temporary shadow used to stream the source is an implementation detail.
#[derive(Default)]
pub struct BranchFilled {
    pub inserted: u64,
    pub deleted: u64,
    pub failed: Vec<(usize, anyhow::Error)>,
    pub source_queries: u64,
}

#[allow(clippy::too_many_arguments)] // branch_sql_count: the target, statement bound and metrics are explicit call-site inputs.
async fn branch_sql_count(
    conn: &mut crate::target::Conn,
    kind: Kind,
    schema: &str,
    table: &str,
    branch: usize,
    opts: &crate::target::Opts,
    bound: std::time::Duration,
    metrics: &Metrics,
) -> Result<u64> {
    let sql = format!(
        "SELECT COUNT(*) FROM {}.{} WHERE {} = {branch}",
        crate::target::quote_ident(kind, schema),
        crate::target::quote_ident(kind, table),
        crate::target::quote_ident(kind, "_lv_branch")
    );
    Metrics::add(&metrics.mv_queries, 1);
    target::while_answering(opts, kind, bound, metrics, async {
        match conn {
            crate::target::Conn::Mysql(c) => {
                let n = c.exec_first::<i64, _, _>(sql, ()).await?.unwrap_or(0);
                Ok(n as u64)
            }
            crate::target::Conn::Postgres(c) => {
                let row = c.client.query_one(&sql, &[]).await?;
                let n: i64 = row.get(0);
                Ok(n as u64)
            }
        }
    })
    .await
}

async fn branch_sql_execute(
    conn: &mut crate::target::Conn,
    kind: Kind,
    sql: String,
    opts: &crate::target::Opts,
    bound: std::time::Duration,
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<()> {
    Metrics::add(&metrics.mv_queries, 1);
    target::while_answering(opts, kind, bound, metrics, async {
        match conn {
            crate::target::Conn::Mysql(c) => {
                gate.check()?;
                c.query_drop(sql).await?;
                Ok(())
            }
            crate::target::Conn::Postgres(c) => {
                gate.check()?;
                c.client.batch_execute(&sql).await?;
                Ok(())
            }
        }
    })
    .await
}

/// Copy one already-filled branch shadow into the live table in bounded INSERT batches. The temp
/// identity column makes OFFSET pagination stable without ordering by JSON/BLOB values. The source
/// was streamed into the shadow by `fill_inner`; neither side is collected in this process.
#[allow(clippy::too_many_arguments)]
async fn copy_branch(
    target: &mut BuildTarget<'_>,
    live_name: &str,
    temp_base: &str,
    layout: &Layout,
    branch: usize,
    batch_rows: usize,
    bound: std::time::Duration,
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<(u64, u64)> {
    let kind = target.kind;
    let schema = target.schema.clone();
    let temp = crate::target::shadow_name(temp_base);
    let deleted = branch_sql_count(
        target.conn,
        kind,
        &schema,
        live_name,
        branch,
        target.opts,
        bound,
        metrics,
    )
    .await?;
    let inserted = branch_sql_count(
        target.conn,
        kind,
        &schema,
        &temp,
        branch,
        target.opts,
        bound,
        metrics,
    )
    .await?;
    let live = format!(
        "{}.{}",
        crate::target::quote_ident(kind, &schema),
        crate::target::quote_ident(kind, live_name)
    );
    let remote = format!(
        "{}.{}",
        crate::target::quote_ident(kind, &schema),
        crate::target::quote_ident(kind, &temp)
    );
    let branch_col = crate::target::quote_ident(kind, "_lv_branch");
    branch_sql_execute(
        target.conn,
        kind,
        format!("DELETE FROM {live} WHERE {branch_col} = {branch}"),
        target.opts,
        bound,
        metrics,
        gate,
    )
    .await?;
    let cols = layout
        .cols
        .iter()
        .map(|c| crate::target::quote_ident(kind, &c.name))
        .collect::<Vec<_>>()
        .join(",");
    let identity = crate::target::quote_ident(kind, "_lv_temp_id");
    let batch = batch_rows.max(1) as u64;
    let mut offset = 0u64;
    while offset < inserted {
        branch_sql_execute(
            target.conn,
            kind,
            format!(
                "INSERT INTO {live} ({cols}) SELECT {cols} FROM {remote} \
                 WHERE {branch_col} = {branch} ORDER BY {identity} LIMIT {batch} OFFSET {offset}"
            ),
            target.opts,
            bound,
            metrics,
            gate,
        )
        .await?;
        offset += batch;
    }
    Ok((inserted, deleted))
}

/// Stream one Full (or branch-all) UNION branch through per-target shadow tables, then copy only
/// that branch into the live table in bounded batches. No branch or UNION rows are collected in
/// engine memory. Target-local failures are returned by index so the caller can retain branch debt.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn refresh_branch(
    src: &mut Conn,
    src_opts: &crate::target::Opts,
    plan: &ViewPlan,
    layout: &Layout,
    targets: &mut [BuildTarget<'_>],
    live_name: &str,
    branch: usize,
    batch_rows: usize,
    bound: std::time::Duration,
    metrics: &Metrics,
    hold: &(dyn Fn() -> bool + Sync),
) -> Result<BranchFilled> {
    let temp_base = format!("{live_name}__lv_branch_{branch}");
    let marker = crate::target::marker(live_name, 0);
    let temp = crate::target::shadow_name(&temp_base);
    let refused = || {
        if hold() {
            Err(fill_hold(
                live_name,
                "is left to the instance that holds the lock",
            ))
        } else {
            Ok(())
        }
    };
    let gate = Gate::new(&refused);
    let mut out = BranchFilled::default();
    let mut active = Vec::new();
    let mut original = Vec::new();

    for (i, t) in targets.iter_mut().enumerate() {
        if hold() {
            out.failed.push((
                i,
                fill_hold(live_name, "is left to the instance that holds the lock"),
            ));
            continue;
        }
        let prepared = async {
            crate::target::create_shadow_marked(
                t.conn, t.kind, &t.schema, &temp_base, layout, &marker, metrics,
            )
            .await?;
            let remote = format!(
                "{}.{}",
                crate::target::quote_ident(t.kind, &t.schema),
                crate::target::quote_ident(t.kind, &temp)
            );
            let id = crate::target::quote_ident(t.kind, "_lv_temp_id");
            let alter = match t.kind {
                Kind::Mysql => format!(
                    "ALTER TABLE {remote} ADD COLUMN {id} BIGINT UNSIGNED NOT NULL \
                     AUTO_INCREMENT, ADD UNIQUE KEY {id} ({id})"
                ),
                Kind::Postgres => format!(
                    "ALTER TABLE {remote} ADD COLUMN {id} BIGINT GENERATED BY DEFAULT AS IDENTITY"
                ),
            };
            branch_sql_execute(t.conn, t.kind, alter, t.opts, bound, metrics, gate).await
        }
        .await;
        match prepared {
            Ok(()) => {
                original.push(i);
                active.push(BuildTarget {
                    conn: &mut *t.conn,
                    schema: t.schema.clone(),
                    write: t.write,
                    opts: t.opts,
                    kind: t.kind,
                });
            }
            Err(e) => out.failed.push((i, e)),
        }
    }
    if active.is_empty() {
        return Ok(out);
    }

    // The shadow fill is deliberately metered separately: its INSERTs are not writes to the live
    // view. The one source stream and the live copy below are the work reported to the engine.
    let fill_metrics = Metrics::default();
    let filled = fill_inner(
        src,
        src_opts,
        Some(plan),
        layout,
        &mut active,
        &temp_base,
        batch_rows,
        bound,
        &fill_metrics,
        hold,
        &HashSet::new(),
    )
    .await?;
    out.source_queries = 1;
    Metrics::add(&metrics.source_queries, 1);
    for (j, e) in filled.failed {
        out.failed.push((original[j], e));
    }

    for j in 0..active.len() {
        let original_index = original[j];
        let schema = active[j].schema.clone();
        if !out.failed.iter().any(|(i, _)| *i == original_index) {
            match copy_branch(
                &mut active[j],
                live_name,
                &temp_base,
                layout,
                branch,
                batch_rows,
                bound,
                metrics,
                gate,
            )
            .await
            {
                Ok((inserted, deleted)) => {
                    out.inserted += inserted;
                    out.deleted += deleted;
                }
                Err(e) => out.failed.push((original_index, e)),
            }
        }
        // A failed copy leaves the live branch owing a fresh attempt; the next attempt drops and
        // recreates this shadow. Best-effort cleanup must not hide the original write error.
        let _ = active[j]
            .conn
            .drop_table(&schema, &temp, &marker, metrics)
            .await;
    }
    Ok(out)
}

/// Fill every branch of a UNION ALL into the one shadow table. Each branch uses the common column
/// layout with its own unit positions; a target that failed one branch is skipped for the others.
#[allow(clippy::too_many_arguments)]
pub async fn fill_union(
    src: &mut Conn,
    src_opts: &crate::target::Opts,
    plan: &ViewPlan,
    layout: &Layout,
    targets: &mut [BuildTarget<'_>],
    name: &str,
    batch_rows: usize,
    bound: std::time::Duration,
    metrics: &Metrics,
    hold: &(dyn Fn() -> bool + Sync),
) -> Result<Filled> {
    let branches = plan.branches.as_ref().expect("UNION plan without branches");
    let mut out = Filled::default();
    let mut skip = HashSet::new();
    for (b, branch) in branches.plans.iter().enumerate() {
        let mut bp = branch.clone();
        bp.branches = None;
        bp.branch = Some(b);
        let branch_layout = branch_layout(layout, plan, b);
        let filled = fill_inner(
            src,
            src_opts,
            Some(&bp),
            &branch_layout,
            targets,
            name,
            batch_rows,
            bound,
            metrics,
            hold,
            &skip,
        )
        .await?;
        out.rows += filled.rows;
        for (k, e) in filled.failed {
            skip.insert(k);
            out.failed.push((k, e));
        }
    }
    Ok(out)
}

/// Current source rows for a chunk of units, grouped by unit (`None` = whole view). `fresh`:
/// see [`exec_source`].
pub async fn read_source(
    src: &mut Conn,
    plan: &ViewPlan,
    layout: &Layout,
    chunk: Option<&UnitChunk>,
    metrics: &Metrics,
    fresh: bool,
) -> Result<Vec<Vec<Value>>> {
    let scoped = UnitChunk::scoped(plan, chunk.cloned());
    let chunk = scoped.as_ref();
    match chunk {
        Some(c) => {
            // A branch SELECT is wrapped in a subquery so its hidden columns and `_lv_branch`
            // can be filtered from the outside. The unit expressions therefore name the hidden
            // columns, not the source tables of the branch.
            let exprs = if plan.branch.is_some() {
                layout.unit_cols()
            } else {
                plan.unit_exprs.clone()
            };
            let (f, p) = c.filter_typed(&exprs, &layout.unit_kinds());
            read_source_filtered_for_plan(src, plan, layout, Some(&f), p, metrics, fresh).await
        }
        None => {
            read_source_filtered_for_plan(src, plan, layout, None, Vec::new(), metrics, fresh).await
        }
    }
}

/// The statement of [`read_source`] on a PostgreSQL source (E3b): the plan's own family template
/// ([`Layout::source_sql`], B2) with the chunk's key filter in that family, numbered from `$1`, and
/// the values it binds. `None` reads the whole view, as [`read_source`] does for a plan the caller
/// reads whole. A borrowed UNION branch is refused by name, as the build read refuses it
/// ([`Layout::source_sql_family`]): no MySQL renderer stands in for it.
pub(crate) fn read_source_pg(
    plan: &ViewPlan,
    layout: &Layout,
    chunk: Option<&UnitChunk>,
) -> Result<(String, Vec<Value>)> {
    anyhow::ensure!(
        plan.family == crate::dialect::Family::Postgres,
        "view `{}` was planned as {:?} SQL: a PostgreSQL source reads only a plan of its own family",
        plan.name,
        plan.family
    );
    if plan.branch.is_some() || plan.branches.is_some() {
        bail!(
            "view `{}`: a UNION ALL read on a PostgreSQL source is not supported",
            plan.name
        );
    }
    let scoped = UnitChunk::scoped(plan, chunk.cloned());
    match scoped.as_ref() {
        Some(c) => {
            let (f, p) = c
                .filter_in(plan.family, &plan.unit_exprs, &layout.unit_kinds(), 1)
                .map_err(|e| anyhow::anyhow!("view `{}`: {e}", plan.name))?;
            Ok((layout.source_sql(Some(&f)), p))
        }
        None => Ok((layout.source_sql(None), Vec::new())),
    }
}

/// The most parameters a statement may bind and still stay prepared on its connection once it has
/// run ([`keeps_prepared`]).
///
/// The driver keeps the last 32 statements of a connection prepared on the server (its statement
/// cache), and the server holds each one's whole parse tree for as long as it stays prepared: about
/// 0.6 KB per parameter of an `IN` list and 4.8 to 10.8 KB per row of a lookup's changed-rows table
/// (one to six columns), so 7.2 MB for a lookup of one chunk of 1,000 three-column rows
/// (`Prepared_statement::main_mem_root`, measured on MySQL 8.0.46 and 8.4.13). Those statements are
/// as many texts as there are chunk lengths and alias sets, so a burst filled the cache with its
/// largest ones and the session held them all: 410 MB on one source session after a burst of 2,000
/// parent rows of the shape `reg_prepared_statement_memory_is_bounded_under_a_burst`
/// (tests/regressions/stmt_memory.rs) loads, 2.2 GB in the report it reproduces. Bound by this,
/// what a connection keeps is at most 32 statements
/// of the view's own size plus this many parameters each, whatever the burst; a statement with more
/// is prepared, run once and closed. That costs no round trip (the close is a packet the server
/// does not answer), only the reuse of the same large text, which a statement of more than this
/// many parameters pays for with as many keys. The one-row changes of a steady stream bind far
/// fewer and stay cached.
pub(crate) const PREPARED_PARAMS_KEPT: usize = 64;

/// Whether a statement binding `params` parameters stays prepared on its connection once it has run
/// (see [`PREPARED_PARAMS_KEPT`]); otherwise it is closed right after its execution.
pub(crate) fn keeps_prepared(params: usize) -> bool {
    params <= PREPARED_PARAMS_KEPT
}

/// Runs a read of the sources. `fresh` (MariaDB): the statement is prepared for this execution
/// only and closed after it. MariaDB returns a stale result for a re-executed prepared statement
/// with `NOT IN (subquery)` once the subquery's result changes between empty and non-empty (it
/// keeps answering as before; docs/server-setup.md). A statement of more parameters than
/// [`PREPARED_PARAMS_KEPT`] is closed after it too, on every server, so a burst's large lookups
/// do not stay prepared. Any other statement is cached. Cost: [`exec_rows`]'s, nothing more.
pub async fn exec_source<T>(
    src: &mut Conn,
    sql: String,
    params: Vec<Value>,
    fresh: bool,
) -> Result<Vec<T>>
where
    T: FromRow + Send + 'static,
{
    exec_rows(src, sql, params, !fresh).await
}

/// [`exec_source`] with each row turned into the caller's form by `f` as the driver reads it: one
/// walk of the result set into the one returned `Vec`, with no `Vec` of the driver's rows beside
/// it. Cost: [`exec_rows_map`]'s.
pub(crate) async fn exec_source_map<T, U, F>(
    src: &mut Conn,
    sql: String,
    params: Vec<Value>,
    fresh: bool,
    f: F,
) -> Result<Vec<U>>
where
    T: FromRow + Send + 'static,
    F: FnMut(T) -> U + Send,
    U: Send,
{
    exec_rows_map(src, sql, params, !fresh, f).await
}

/// The rows of `sql` run once on `conn` with `params`: [`exec_rows_map`] keeping each row as the
/// driver decodes it.
pub(crate) async fn exec_rows<C, T>(
    conn: &mut C,
    sql: String,
    params: Vec<Value>,
    cache: bool,
) -> Result<Vec<T>>
where
    C: Queryable,
    T: FromRow + Send + 'static,
{
    exec_rows_map(conn, sql, params, cache, |row: T| row).await
}

/// The rows of `sql` run once on `conn` with `params`, each handed to `f` as it is read and its
/// answer pushed into the returned `Vec`. With `cache`, a statement [`keeps_prepared`] allows is
/// run through the connection's statement cache; any other is prepared for this execution only and
/// closed after it, failed or not.
///
/// Cost per call (once per source read: lookup, derivation, chunk read, vanished check; and once
/// per [`read_old`]): cached and at most 64 parameters: the cached statement (a prepare round trip
/// only on a cache miss) and one execute, one call of `f` per row into the one returned `Vec`
/// (O(rows), bounded by the statement's result). Otherwise one prepare (a round trip: a closed
/// text is never cached), one execute and one COM_STMT_CLOSE the server does not answer (no round
/// trip), plus the driver's O(1) cache removal (one hash of the text); nothing more per row. The
/// prepare caches the text first, so in a full cache it pushes out the least recently used
/// statement, as any new text did before; the close frees that slot again, so large statements
/// evict at most one cached statement per refill of the cache instead of one each.
pub(crate) async fn exec_rows_map<C, T, U, F>(
    conn: &mut C,
    sql: String,
    params: Vec<Value>,
    cache: bool,
    f: F,
) -> Result<Vec<U>>
where
    C: Queryable,
    T: FromRow + Send + 'static,
    F: FnMut(T) -> U + Send,
    U: Send,
{
    if cache && keeps_prepared(params.len()) {
        return Ok(conn.exec_map(sql, params, f).await?);
    }
    let stmt = conn.prep(sql).await?;
    let rows = conn.exec_map(&stmt, params, f).await;
    let closed = conn.close(stmt).await;
    let rows = rows?;
    closed?;
    Ok(rows)
}

/// Runs a source statement and hands each row to `on_row` as it arrives. Unlike
/// [`exec_source`], this does not collect the result set: the hop-answer cache uses it to keep
/// only its bounded input chunk and the cache entries admitted by the byte pot.
///
/// With `fresh`, the prepared statement stays open until the stream is exhausted and is closed
/// afterwards, preserving MariaDB's fresh-statement rule. A stream error is returned after the
/// statement close; the connection's other bounded-read error handling remains unchanged.
pub async fn exec_source_rows<F>(
    src: &mut Conn,
    sql: String,
    params: Vec<Value>,
    fresh: bool,
    mut on_row: F,
) -> Result<()>
where
    F: FnMut(Row),
{
    if !fresh {
        let mut result = src.exec_iter(sql, params).await?;
        while let Some(row) = result.next().await? {
            on_row(row);
        }
        return Ok(());
    }

    let stmt = src.prep(sql).await?;
    let mut result = match src.exec_iter(&stmt, params).await {
        Ok(result) => result,
        Err(e) => {
            let closed = src.close(stmt).await;
            closed?;
            return Err(e.into());
        }
    };
    let streamed = async {
        while let Some(row) = result.next().await? {
            on_row(row);
        }
        Ok::<(), mysql_async::Error>(())
    }
    .await;
    drop(result);
    let closed = src.close(stmt).await;
    streamed?;
    closed?;
    Ok(())
}

/// Current source rows matching `filter` (any predicate over the view's FROM clause, with
/// `params`), in the form [`diff`] and [`insert_rows`] expect (see [`Layout::normalize_source`]).
pub async fn read_source_filtered(
    src: &mut Conn,
    layout: &Layout,
    filter: Option<&str>,
    params: Vec<Value>,
    metrics: &Metrics,
    fresh: bool,
) -> Result<Vec<Vec<Value>>> {
    let sql = layout.source_sql(filter);
    let rows = exec_source_map(src, sql, params, fresh, |r: Row| {
        layout.normalize_source(r.unwrap())
    })
    .await?;
    Metrics::add(&metrics.source_queries, 1);
    Ok(rows)
}

/// The plan-aware form of [`read_source_filtered`]. Ordinary plans delegate to the upstream
/// template read unchanged; only a borrowed UNION branch needs its own SELECT renderer.
async fn read_source_filtered_for_plan(
    src: &mut Conn,
    plan: &ViewPlan,
    layout: &Layout,
    filter: Option<&str>,
    params: Vec<Value>,
    metrics: &Metrics,
    fresh: bool,
) -> Result<Vec<Vec<Value>>> {
    if plan.branch.is_none() {
        return read_source_filtered(src, layout, filter, params, metrics, fresh).await;
    }
    let sql = layout.source_sql_for_plan(plan, filter);
    let rows = exec_source_map(src, sql, params, fresh, |r: Row| {
        layout.normalize_source(r.unwrap())
    })
    .await?;
    Metrics::add(&metrics.source_queries, 1);
    Ok(rows)
}

/// How one unit column of [`units_sql`] comes back from the server, and what turns it into the
/// [`Datum`] the unit keys of [`read_source`]'s rows are made of (see [`to_datums`]): the two
/// must agree, or a chunk the cursor handed out would match nothing.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum UnitRead {
    /// As read.
    Raw,
    /// A TIMESTAMP unit: `UNIX_TIMESTAMP(<expression>)`, the epoch [`Layout::source_sql`] reads
    /// its epoch columns as, then the same UTC datetime of the `+00:00` session.
    Epoch,
    /// A JSON unit of the MySQL family (MariaDB's JSON is LONGTEXT, so it reads as
    /// [`UnitRead::Raw`]): `CAST(<expression> AS CHAR)`, the text [`to_datums`] canonicalizes.
    /// (`SELECT DISTINCT` cannot group a JSON column, and the server's JSON text is the text a
    /// plain read of the column gives.)
    Json,
}

/// Whether a view's rows are the set of units a cursor can walk, and its chunks can be written
/// unit by unit: the guard of both unit cursors ([`units_sql`] and [`target_units`], and their
/// PostgreSQL twin [`crate::target::postgres::TargetUnitsPg`]) and of the existence read
/// ([`vanished`]). `Err` for the views that have no such unit list: a non-incremental plan (its
/// SELECT is the user's text: there is no FROM clause of our own to project, and its `dirty.all`
/// is a rebuild), a plan without units, or a view whose rows are not a set of units — a top-N,
/// or a window with no unit that keeps its partitions whole. There the unit list is wider than
/// the view, and a chunk of it would delete rows the view keeps, so the caller keeps the read it
/// has today.
///
/// A window whose plan is `Mode::Grouped` IS streamable: the analyzer makes the PARTITION BY the
/// windows share the unit (`analyze/build.rs`, "filtering on them keeps whole partitions"), so a
/// chunk filter selects whole partitions and each chunk read computes the window values over
/// exactly the rows the whole view computes them over — the same read the incremental unit path
/// already performs for these views. A `HAVING` on such a plan takes it back out (a row of a
/// partition, not the partition, is what it drops). A window with no shared partition is
/// `Mode::Global` (one unit, its read the whole statement) and a top-N is one too: neither
/// reaches this guard as a sweep candidate.
pub(crate) fn streamable(plan: &ViewPlan, layout: &Layout) -> Result<()> {
    if plan.branches.is_some() || plan.branch.is_some() {
        bail!("UNION ALL plans use branch-scoped refreshes, not unit cursors")
    }
    if !plan.is_incremental() {
        bail!(
            "view `{}`: the unit cursor reads an incremental plan's FROM clause",
            plan.name
        );
    }
    if plan.unit_exprs.is_empty() {
        bail!("view `{}`: the unit cursor needs a unit", plan.name);
    }
    if plan.top_n() {
        bail!(
            "view `{}`: a top-N view has no unit list to stream",
            plan.name
        );
    }
    if plan.named_windows() {
        if !matches!(plan.mode, Mode::Grouped) {
            bail!(
                "view `{}`: its window partitions are not a unit a chunk keeps whole",
                plan.name
            );
        }
        // The unit IS the partition the windows share, so a chunk filter selects whole partitions
        // and each chunk read computes the window over exactly the rows the whole view computes it
        // over. A `HAVING` is the one thing that breaks that: it can drop rows INSIDE a partition
        // (the incremental unit path has the same dependence today, the cursors must not add a
        // worse one — and a units statement projects the unit expressions only, so a HAVING
        // written against a window alias would name a column the server never heard of).
        if plan.clauses().having_sql.is_some() {
            bail!(
                "view `{}`: its HAVING filters rows of a window partition",
                plan.name
            );
        }
    }
    if layout.unit_pos.len() != plan.unit_exprs.len() {
        bail!(
            "view `{}`: the layout has {} unit columns for {} unit expressions",
            plan.name,
            layout.unit_pos.len(),
            plan.unit_exprs.len()
        );
    }
    Ok(())
}

/// The source side of a units cursor: how each unit is read, and how it comes back from the server
/// (see [`UnitRead`]).
pub(crate) fn unit_cols(plan: &ViewPlan, layout: &Layout) -> (Vec<Expr>, Vec<UnitRead>) {
    let units = plan.units.iter().zip(&layout.unit_pos);
    units
        .map(|(e, p)| match follow::column(plan, &layout.hidden, *p) {
            // (The very expression `source_sql` reads, so the key of a TIMESTAMP unit is the key
            // a chunk read gives.)
            Some(read) if layout.epoch.contains(p) => {
                (follow::epoch(plan.family, read), UnitRead::Epoch)
            }
            _ if layout.cols[*p].data_type == "json" => {
                (follow::json_text(plan.family, e), UnitRead::Json)
            }
            _ => (e.clone(), UnitRead::Raw),
        })
        .unzip()
}

/// The target side of a units cursor: one projection item per unit *column* of the materialized
/// table, each read exactly as [`read_old`] reads it (see [`Layout::read_list`], which is where
/// `UNIX_TIMESTAMP` and the plain quoted name come from). That is the whole contract: a key the
/// target cursor hands out is the key of the rows `read_old` answers for it, and the same datum a
/// chunk read of the source gives for the same unit — which is what lets [`vanished`] compare the
/// two sides at all.
fn target_unit_cols(layout: &Layout) -> (Vec<String>, Vec<UnitRead>) {
    let mut cols: Vec<String> = Vec::with_capacity(layout.unit_pos.len());
    let mut read: Vec<UnitRead> = Vec::with_capacity(layout.unit_pos.len());
    for name in layout.unit_cols() {
        let p = layout.unit_pos[cols.len()];
        let item = if layout.epoch.contains(&p) {
            read.push(UnitRead::Epoch);
            format!("UNIX_TIMESTAMP({name})")
        } else if layout.cols[p].data_type == "json" {
            read.push(UnitRead::Json);
            format!("CAST({name} AS CHAR)")
        } else {
            read.push(UnitRead::Raw);
            name
        };
        cols.push(item);
    }
    (cols, read)
}

/// The target unit expressions as a tree for the owned page cursor. The string-returning
/// [`target_unit_cols`] remains the byte-identity reference of the streaming cursor; this tree is
/// the same epoch/JSON read in the plan's family.
fn target_unit_exprs(plan: &ViewPlan, layout: &Layout) -> (Vec<Expr>, Vec<UnitRead>) {
    let mut exprs = Vec::with_capacity(layout.unit_pos.len());
    let mut read = Vec::with_capacity(layout.unit_pos.len());
    for &p in &layout.unit_pos {
        let col = Expr::Identifier(crate::dialect::qident(plan.family, &layout.cols[p].name));
        if layout.epoch.contains(&p) {
            read.push(UnitRead::Epoch);
            exprs.push(follow::epoch(plan.family, &col));
        } else if layout.cols[p].data_type == "json" {
            read.push(UnitRead::Json);
            exprs.push(follow::json_text(plan.family, &col));
        } else {
            read.push(UnitRead::Raw);
            exprs.push(col);
        }
    }
    (exprs, read)
}

/// The data type of each unit column, in the unit order: what [`unit_datums`] normalizes and
/// compares a cursor's row by, the same names [`Layout::unit_kinds`] classifies. Both cursors read
/// the same unit columns, so one list serves the source's expressions and the target's columns.
fn unit_types(layout: &Layout) -> Vec<String> {
    layout
        .unit_pos
        .iter()
        .map(|&p| layout.cols[p].data_type.clone())
        .collect()
}

/// The statement of [`source_units`]: the plan's own unit expressions over its own FROM clause,
/// with the plan's `WHERE`, `GROUP BY` and `HAVING` ([`follow::units`]). The cursor answers "which
/// units are there", the per-unit chunk reads do the work, so refreshing a whole view is a
/// sequence of chunks and never one collected view.
pub(crate) fn units_sql(plan: &ViewPlan, layout: &Layout) -> Result<(String, Vec<UnitRead>)> {
    streamable(plan, layout)?;
    let sql = layout.reads.units.with_keys("");
    Ok((sql, layout.reads.unit.clone()))
}

/// The statement of [`vanished`]: [`units_sql`] for the units of `chunk` alone, with its parameters,
/// in the plan's family (its key filter numbered from 1: the template has no parameter of its own).
/// The caller has checked [`streamable`]. `Err`: a key the family has no certain way to match.
pub(crate) fn chunk_units_sql(
    plan: &ViewPlan,
    layout: &Layout,
    chunk: &UnitChunk,
) -> std::result::Result<(String, Vec<Value>), crate::dialect::Unsupported> {
    let kinds = layout.unit_kinds();
    let (filter, params) = chunk.filter_in(plan.family, &plan.unit_exprs, &kinds, 1)?;
    Ok((layout.reads.chunk_units.with_keys(&filter), params))
}

/// The unit key of one row of a units cursor ([`units_sql`], [`target_units_sql`], the existence
/// read of [`vanished`]): the same [`Datum`]s [`to_datums`] gives for those columns of a
/// [`read_source`] or [`read_old`] row, so a chunk the cursor handed out matches the rows of its
/// unit on both sides. `types` are the unit columns' data types ([`unit_types`]): [`to_datums`]
/// sees them through [`crate::dialect::mysql::normalize_row`], which a cursor's row goes through
/// here too (a BIT comes back as the integer the row holds, a TIME as the text every server
/// accepts as its parameter), and the epoch, JSON and other entries then compare as they do
/// there ([`compared`]: a DECIMAL by its value, a float zero as `0`).
fn unit_datums(read: &[UnitRead], types: &[String], vals: Vec<Value>) -> Key {
    let mut row = vals;
    crate::dialect::mysql::normalize_row(
        types.iter().map(String::as_str),
        read.iter()
            .enumerate()
            .filter(|(_, r)| **r == UnitRead::Epoch)
            .map(|(i, _)| i),
        &mut row,
        crate::dialect::mysql::epoch_to_utc,
    );
    read.iter()
        .zip(types)
        .zip(row)
        .map(|((r, t), v)| match r {
            // (The epoch is the UTC datetime `normalize_row` made of it, as in `to_datums`.)
            UnitRead::Epoch => Datum::from_value(v),
            UnitRead::Json => match v {
                Value::Bytes(b) => Datum::Bytes(json_canonical(&b)),
                v => Datum::from_value(v),
            },
            UnitRead::Raw => compared(t, v),
        })
        .collect()
}

/// The owned state of one keyset page walk. It owns the last page's raw values and the page size;
/// it borrows neither a driver result nor a connection. A caller supplies a connection for each
/// individual page, which is what lets B2 release a pool permit between pages.
pub(crate) struct PageCursor<V> {
    after: Option<Vec<V>>,
    limit: usize,
    done: bool,
    seen: usize,
}

impl<V> PageCursor<V> {
    pub(crate) fn new(n_units: usize, chunk: usize) -> Self {
        Self {
            after: None,
            limit: chunk_limit(n_units, chunk),
            done: false,
            seen: 0,
        }
    }

    pub(crate) fn after(&self) -> Option<&[V]> {
        self.after.as_deref()
    }

    pub(crate) fn limit(&self) -> usize {
        self.limit
    }

    pub(crate) fn complete(&mut self, after: Vec<V>, count: usize) {
        self.seen += count;
        self.done = count < self.limit;
        self.after = (count > 0).then_some(after);
    }

    pub(crate) fn seen(&self) -> usize {
        self.seen
    }

    pub(crate) fn is_exhausted(&self) -> bool {
        self.done
    }
}

fn ensure_page_unit_types(plan: &ViewPlan, layout: &Layout) -> Result<()> {
    if plan.family != crate::dialect::Family::Mysql {
        return Ok(());
    }
    for &p in &layout.unit_pos {
        let col = &layout.cols[p];
        if col.data_type == "json" {
            bail!(
                "view `{}`: a MySQL JSON unit cannot be proven equivalent to the chunk filter's JSON-value matching; use the bounded fallback",
                plan.name
            );
        }
        if col.data_type == "timestamp" && !layout.epoch.contains(&p) {
            bail!(
                "view `{}`: a MySQL TIMESTAMP unit without its epoch read cannot be proven equivalent across a DST fold; use the bounded fallback",
                plan.name
            );
        }
    }
    Ok(())
}

/// A keyset-paged unit cursor for the MySQL family. The statement and decoders are owned; the
/// connection is passed to [`Self::next_keys`] only for the duration of one page.
pub struct UnitPages {
    statement: Statement,
    units: Vec<Expr>,
    read: Vec<UnitRead>,
    types: Vec<String>,
    cursor: PageCursor<Value>,
    source: bool,
}

impl UnitPages {
    /// The source units of `plan`, in the same read expressions and order as [`source_units`].
    pub fn source(plan: &ViewPlan, layout: &Layout, chunk: usize) -> Result<Self> {
        if plan.family != crate::dialect::Family::Mysql {
            bail!("a MySQL unit page requires a MySQL-family plan")
        }
        streamable(plan, layout)?;
        ensure_page_unit_types(plan, layout)?;
        let (units, read) = unit_cols(plan, layout);
        Ok(Self {
            statement: follow::units(plan, &units, false),
            units,
            read,
            types: unit_types(layout),
            cursor: PageCursor::new(plan.unit_exprs.len(), chunk),
            source: true,
        })
    }

    /// The units held by one MySQL-family materialized table, in the same order and read form as
    /// [`target_units`]. No source plan text enters this statement.
    pub fn target(
        plan: &ViewPlan,
        layout: &Layout,
        schema: &str,
        table: &str,
        chunk: usize,
    ) -> Result<Self> {
        if plan.family != crate::dialect::Family::Mysql {
            bail!("a MySQL unit page requires a MySQL-family plan")
        }
        streamable(plan, layout)?;
        ensure_page_unit_types(plan, layout)?;
        let (units, read) = target_unit_exprs(plan, layout);
        Ok(Self {
            statement: follow::target_units(plan.family, schema, table, &units, &units, false),
            units,
            read,
            types: unit_types(layout),
            cursor: PageCursor::new(layout.unit_pos.len(), chunk),
            source: false,
        })
    }

    /// How many unit keys have been handed out.
    pub fn units(&self) -> usize {
        self.cursor.seen()
    }

    /// Whether this walk has handed out its last page.
    pub fn is_exhausted(&self) -> bool {
        self.cursor.is_exhausted()
    }

    fn page_params(&self) -> Result<(String, Vec<Value>)> {
        let max_resume_params = self
            .units
            .len()
            .saturating_mul(self.units.len().saturating_add(1))
            / 2;
        if max_resume_params > MAX_PARAMS {
            bail!(
                "view has {} unit columns: its keyset resume predicate exceeds the {} parameter bound; use the bounded fallback",
                self.units.len(),
                MAX_PARAMS
            );
        }
        let values = self.cursor.after();
        if let Some(values) = values {
            if values.len() != self.units.len() {
                bail!(
                    "a page cursor holds {} components for {} unit expressions",
                    values.len(),
                    self.units.len()
                );
            }
        }
        let after = values.map(|values| {
            values
                .iter()
                .enumerate()
                .map(|(i, value)| (!matches!(value, Value::NULL)).then_some(i))
                .collect::<Vec<_>>()
        });
        let mut order = Vec::new();
        let sql = follow::page_sql(
            &self.statement,
            &self.units,
            after.as_deref(),
            self.cursor.limit(),
            follow::NullOrder::First,
            None,
            |i| {
                order.push(i);
                Expr::value(SqlValue::Placeholder("?".into()))
            },
        )?;
        let params = match values {
            Some(values) => order
                .into_iter()
                .map(|i| Datum::from_value(values[i].clone()).to_value())
                .collect(),
            None => Vec::new(),
        };
        Ok((sql, params))
    }

    /// Read one page on `conn`; no result set or connection is retained between calls.
    pub async fn next_keys(
        &mut self,
        conn: &mut Conn,
        metrics: &Metrics,
    ) -> Result<Option<Vec<Key>>> {
        if self.cursor.is_exhausted() {
            return Ok(None);
        }
        let (sql, params) = self.page_params()?;
        let rows: Vec<Row> = exec_source(conn, sql, params, false).await?;
        if self.source {
            Metrics::add(&metrics.source_queries, 1);
        } else {
            Metrics::add(&metrics.mv_queries, 1);
        }
        self.decode_page(rows)
    }

    /// The same page as [`UnitChunk`]s, with the integer fast path of [`keys_chunk`].
    pub async fn next_chunk(
        &mut self,
        conn: &mut Conn,
        metrics: &Metrics,
    ) -> Result<Option<UnitChunk>> {
        Ok(self.next_keys(conn, metrics).await?.map(|k| keys_chunk(&k)))
    }

    fn decode_page(&mut self, rows: Vec<Row>) -> Result<Option<Vec<Key>>> {
        if rows.is_empty() {
            self.cursor.complete(Vec::new(), 0);
            return Ok(None);
        }
        let n = self.units.len();
        let mut keys = Vec::with_capacity(rows.len());
        let mut last = Vec::with_capacity(n);
        for row in rows {
            let values = row.unwrap();
            if values.len() < n {
                bail!(
                    "a units page answered {} columns for {n} unit expressions",
                    values.len()
                );
            }
            let raw = values[..n].to_vec();
            keys.push(unit_datums(&self.read, &self.types, raw.clone()));
            last = raw;
        }
        let count = keys.len();
        self.cursor.complete(last, count);
        Ok(Some(keys))
    }
}

/// The units of a plan's source, streamed: one server cursor over [`units_sql`], handed out as
/// [`UnitChunk`]s of at most `chunk` keys in the unit's own order, the integer fast path of
/// [`keys_chunk`] included. The whole-view refresh of a unit-based view is then the per-unit
/// chunk path (`read_source` + `read_old` + `diff` + `write_diff`) walked over every unit of the
/// source, so its memory is a chunk's and not the view's (R-02).
///
/// The cursor *is* the connection's open result set: while it lives, that connection answers no
/// other query. A sweep therefore streams the units on a connection of its own and reads and
/// writes the chunks on the ones the refresh already uses. It is started once per whole refresh,
/// never per binlog event; it allocates one chunk of keys at a time; and its state is
/// engine memory only — a restart re-runs the sweep from the start, which is idempotent.
///
/// MySQL family only, as `Conn` is: a PostgreSQL source streams through its own client.
pub struct UnitStream<'a> {
    res: QueryResult<'a, 'static, BinaryProtocol>,
    /// How each column of the statement is read, in the plan's unit order (see [`units_sql`]).
    read: Vec<UnitRead>,
    /// The unit columns' data types, in the same order (see [`unit_datums`]).
    types: Vec<String>,
    /// Unit keys per chunk, clamped by [`source_units`] to what a chunk filter can bind.
    chunk: usize,
    /// Keys handed out so far.
    seen: usize,
    /// The cursor's last chunk has been handed out.
    done: bool,
}

impl<'a> UnitStream<'a> {
    /// The next chunk of units, `None` when the source has no more. A single integer unit comes
    /// back as [`UnitChunk::Ints`] (the fast path every chunk filter already takes), anything
    /// else as [`UnitChunk::Keys`].
    pub async fn next_chunk(&mut self) -> Result<Option<UnitChunk>> {
        Ok(self.next_keys().await?.map(|k| keys_chunk(&k)))
    }

    /// As [`Self::next_chunk`] with the keys as the cursor read them, for a caller that groups
    /// or compares them itself.
    pub async fn next_keys(&mut self) -> Result<Option<Vec<Key>>> {
        if self.done {
            return Ok(None);
        }
        let mut out: Vec<Key> = Vec::with_capacity(self.chunk);
        while out.len() < self.chunk {
            let Some(r) = self.res.next().await? else {
                self.done = true;
                break;
            };
            out.push(unit_datums(&self.read, &self.types, r.unwrap()));
        }
        if out.is_empty() {
            self.done = true;
            return Ok(None);
        }
        self.seen += out.len();
        Ok(Some(out))
    }

    /// How many units have been handed out (a sweep logs it, a test counts on it).
    pub fn units(&self) -> usize {
        self.seen
    }

    /// Whether the source has no more units for the cursor.
    pub fn is_exhausted(&self) -> bool {
        self.done
    }

    /// Closes the cursor, dropping whatever rows are left, so the connection is clean for the
    /// next query. A sweep that stops early (a failure, a budget spent) calls this; dropping the
    /// stream instead leaves the rows to be discarded by the connection's next command.
    pub async fn finish(self) -> Result<()> {
        if self.done {
            return Ok(());
        }
        let Self { res, .. } = self;
        res.drop_result().await?;
        Ok(())
    }
}

/// Unit keys a chunk of a cursor may hold: the caller's `cfg.query_chunk`, at least one and at
/// most what a chunk filter can bind (one parameter per key column of every key in it, the bound
/// [`read_source`] binds under). Also clamps the PostgreSQL leg's chunks
/// ([`crate::target::postgres::TargetUnitsPg`]), which hand the same chunks on.
pub(crate) fn chunk_limit(n_units: usize, chunk: usize) -> usize {
    chunk.max(1).min(MAX_PARAMS / n_units.max(1))
}

/// The units of `plan`'s source rows as a streamed cursor (see [`UnitStream`]).
///
/// `chunk` is the caller's `cfg.query_chunk`: the unit keys one chunk holds, clamped to what a
/// chunk filter's parameters allow (the same bound [`read_source`] binds under). `Err` for a plan
/// the cursor cannot stream, which keeps the whole read it has today (see [`units_sql`]).
pub async fn source_units<'a>(
    src: &'a mut Conn,
    plan: &ViewPlan,
    layout: &Layout,
    chunk: usize,
    metrics: &Metrics,
) -> Result<UnitStream<'a>> {
    let (sql, read) = units_sql(plan, layout)?;
    let chunk = chunk_limit(plan.unit_exprs.len(), chunk);
    // (A plain statement, not a prepared one: the cursor runs once, and MariaDB's answer for a
    // re-executed prepared statement cannot apply to it — see [`exec_source`].)
    let res = src.exec_iter(sql, ()).await?;
    Metrics::add(&metrics.source_queries, 1);
    Ok(UnitStream {
        res,
        read,
        types: unit_types(layout),
        chunk,
        seen: 0,
        done: false,
    })
}

/// The statement of [`target_units`]: `SELECT DISTINCT <unit columns> FROM <schema>.<table>`,
/// ordered by the same expressions. It is the target's twin of [`units_sql`] with no plan in it:
/// the units the view *holds*, which is what the vanished-unit pass of a whole refresh walks
/// (R-02). The caller has checked [`streamable`], so the unit list is the view's own.
fn target_units_sql(layout: &Layout, schema: &str, table: &str) -> (String, Vec<UnitRead>) {
    let (cols, read) = target_unit_cols(layout);
    let sql = format!(
        "SELECT DISTINCT {} FROM {}.{} ORDER BY {}",
        cols.join(", "),
        q(schema),
        q(table),
        cols.join(", ")
    );
    (sql, read)
}

/// The units the materialized table `schema`.`table` holds, as a streamed cursor (see
/// [`UnitStream`]): the target's twin of [`source_units`], same chunking, same keys.
///
/// This is the second cursor of a whole-view refresh. The first ([`source_units`]) covers the
/// units the source has now; this one covers the units the *view* has, so the refresh also sees the
/// units that vanished from the source while the view was behind (#167's gap windows): for a chunk
/// of them [`vanished`] asks the source once, and the units it no longer answers for have their
/// rows deleted by the ordinary chunk path ([`read_old`] + [`diff`] against an empty [`Prepared`] +
/// [`write_diff`]). Nothing is held: as in [`source_units`], one chunk of keys exists at a time,
/// and the cursor is the connection's open result set — a sweep streams it on a connection of its
/// own and reads and writes the chunks on the ones the refresh already uses. Started once per whole
/// refresh, never per binlog event; its state is engine memory only, so a restart re-runs the sweep
/// from the start, which is idempotent.
///
/// `chunk` is the caller's `cfg.query_chunk` (lv-super's ruling 6: no new setting), clamped to what
/// a chunk filter's parameters allow — the same bound [`read_old`] and [`vanished`] bind under, so
/// a chunk this cursor hands out is a chunk both can use. `Err` for a view whose rows are not a set
/// of units, which keeps the whole read it has today (see [`streamable`]).
///
/// MySQL family targets, as `Conn` is: a PostgreSQL target is read by its own client and walks
/// its units by keyset pagination instead of an open result set
/// ([`crate::target::postgres::TargetUnitsPg`], #588's chunked whole-read task), the same chunks
/// and the same keys.
pub async fn target_units<'a>(
    conn: &'a mut Conn,
    schema: &str,
    table: &str,
    plan: &ViewPlan,
    layout: &Layout,
    chunk: usize,
    metrics: &Metrics,
) -> Result<UnitStream<'a>> {
    streamable(plan, layout)?;
    let (sql, read) = target_units_sql(layout, schema, table);
    let chunk = chunk_limit(layout.unit_pos.len(), chunk);
    // (A plain statement, as in [`source_units`]: the cursor runs once per whole refresh.)
    let res = conn.exec_iter(sql, ()).await?;
    Metrics::add(&metrics.mv_queries, 1);
    Ok(UnitStream {
        res,
        read,
        types: unit_types(layout),
        chunk,
        seen: 0,
        done: false,
    })
}

/// What [`vanished`] concluded about one chunk of the target's units.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Vanished {
    /// These of the chunk's units have no row left in the source: their target rows may go, and
    /// the ordinary chunk path deletes them ([`read_old`] + [`diff`] with an empty [`Prepared`]).
    Keys(Vec<Key>),
    /// The source answered for the chunk with a key that is not one of the chunk's own: under a
    /// case-insensitive collation the two are the same unit, and only the server can tell. Do not
    /// delete from this chunk: refresh it from the source instead ([`read_source`] +
    /// [`apply_prepared`]), which reaches the same end state and lets the server do the comparison
    /// (a unit the source really has keeps its rows, rewritten to the source's own text; a unit it
    /// has lost loses them in the diff). Returned for a chunk the equality fast path cannot settle
    /// — the integer chunks of an `Ints` cursor always can.
    Ambiguous,
}

/// Which units of one target chunk the source no longer has: ONE read of the source, the shape of
/// [`units_sql`] with the chunk's filter AND-ed onto the plan's `WHERE` — the keys only, never a
/// view row (the unit expressions lead the projection, so at most `chunk` rows come back and the
/// loose index scan answers it as an index lookup per unit; a grouped plan's own items ride along
/// at the end, where the read never looks, only to keep its `GROUP BY` aliases defined).
/// `fresh`: see [`read_source`].
///
/// This is the pass that makes the target's cursor safe to delete from: the units the source still
/// answers for are left to their own chunk refresh, and only the units it is silent about are
/// deleted. The comparison is exact on purpose, and [`Vanished::Ambiguous`] is how the function
/// says "not by me": a chunk whose answers are the chunk's own keys matches key for key, so a key
/// with no answer has no source rows; an answer that is some other text (a case variant of a key,
/// under a CI collation) breaks that argument, and guessing from here would delete a live unit's
/// rows. The plan's cost note (lv-super's ruling 2): one such read per chunk of the target's units,
/// which is what a merge-join of the two cursors across servers would cost in state instead.
///
/// A unit whose rows are gone *and* whose text the source no longer spells the same way is answered
/// for by nothing, so it is deleted whether or not the chunk is ambiguous; the ambiguity only ever
/// withholds a delete, never causes one.
pub async fn vanished(
    src: &mut Conn,
    plan: &ViewPlan,
    layout: &Layout,
    chunk: &UnitChunk,
    metrics: &Metrics,
    fresh: bool,
) -> Result<Vanished> {
    let (sql, params, keys) = vanished_statement(plan, layout, chunk)?;
    let rows: Vec<Row> = exec_source(src, sql, params, fresh).await?;
    Metrics::add(&metrics.source_queries, 1);
    let types = unit_types(layout);
    let answers: HashSet<Key> = rows
        .into_iter()
        .map(|r| unit_datums(&layout.reads.unit, &types, r.unwrap()))
        .collect();
    Ok(vanished_of(keys, &answers))
}

/// The checks and the statement of [`vanished`], in the plan's family, with the chunk's keys the
/// answer is compared with ([`vanished_of`]). A PostgreSQL source runs the same statement on its
/// own session (`crate::pgsrc::read`, E3b) and keys its answers with the stream's decoder.
pub(crate) fn vanished_statement(
    plan: &ViewPlan,
    layout: &Layout,
    chunk: &UnitChunk,
) -> Result<(String, Vec<Value>, Vec<Key>)> {
    streamable(plan, layout)?;
    let n_units = plan.unit_exprs.len();
    // (The chunk filter binds a parameter per key column, as `read_source` does. A chunk of its own
    // comes from [`target_units`], which clamps it to this budget; a caller-built one is refused.)
    if chunk.len().saturating_mul(n_units).saturating_add(n_units) > MAX_PARAMS {
        bail!(
            "view `{}`: a chunk of {} units of {n_units} columns binds more than the {} parameters \
             a statement holds; take the chunk from `target_units`",
            plan.name,
            chunk.len(),
            MAX_PARAMS
        );
    }
    let Some(keys) = chunk.whole_keys() else {
        bail!(
            "view `{}`: the vanished-unit read needs a whole unit chunk, not a partial one",
            plan.name
        )
    };
    let (sql, params) = chunk_units_sql(plan, layout, chunk)?;
    Ok((sql, params, keys))
}

/// What [`vanished`] answers for the chunk `keys` given the unit keys the source `answers` with.
pub(crate) fn vanished_of(keys: Vec<Key>, answers: &HashSet<Key>) -> Vanished {
    // (Every answer that is one of the chunk's own keys settles that key: it has rows. An answer
    // that is none of them is a key the server matched to a chunk key without spelling it the same
    // way — a collation variant — and no key of this chunk can be trusted to be absent then.)
    let asked: HashSet<&Key> = keys.iter().collect();
    if answers.iter().any(|a| !asked.contains(a)) {
        return Vanished::Ambiguous;
    }
    Vanished::Keys(keys.into_iter().filter(|k| !answers.contains(k)).collect())
}

/// The datums a row is compared and grouped by in [`diff`]: JSON values (MySQL/Percona `json`
/// columns) as [`json_canonical`] text, everything else as [`compared`] reads it.
fn to_datums(layout: &Layout, r: &[Value]) -> Vec<Datum> {
    r.iter()
        .zip(&layout.cols)
        .map(|(v, c)| match v {
            Value::Bytes(b) if c.data_type == "json" => Datum::Bytes(json_canonical(b)),
            v => compared(&c.data_type, v.clone()),
        })
        .collect()
}

/// A value of a column of type `data_type` as the diff compares it: as the server does in the
/// exact match of a keyless delete ([`exact_conj`]'s `<=>`), which runs after the chunk's new rows
/// are in, so a value the diff tells apart from an old one must not be the old one to the server
/// (and its rows go with it, #399's order). Both sides of a diff come through here, the rows the
/// source sends and those a target reads back, on either family.
///
/// * A DECIMAL by its value ([`decimal_value`]): the server sends a DECIMAL expression's value in
///   the text of the operand it took, not at the expression's scale — `IF(c IS NULL, 0, c)` and
///   `CASE WHEN c IS NULL THEN 0 ELSE c END` send `0` for a `DECIMAL(20,6)` the column holds as
///   `0.000000` (`IFNULL` and `COALESCE` send `0.000000`; measured on mysql 8.4.13). The value
///   never has more fraction digits than its type's scale (the server sizes the type to its
///   operands), so two texts of one value are the one value the column holds.
/// * A FLOAT or DOUBLE zero as `0`: the server holds `-0` and `0` apart but deems them equal
///   (`-0 <=> 0`), so a row whose zero only changed its sign is unchanged (the sign flip alone is
///   not written: the value is equal).
///
/// Everything else as [`Datum::from_value`] reads it. Cost: one match per value. For a DECIMAL
/// text of B bytes, at most four linear scans over it (the point, the digit check, the leading
/// and the trailing zeros): O(B). One allocation and copy of at most B bytes, only when the text
/// is not already its value's text. B is bounded by the column type: MySQL `DECIMAL(65,30)` has at
/// most 67 bytes; PostgreSQL `numeric(p,s)` at most p + 2; unconstrained `numeric` at most 147,457
/// (PostgreSQL's 131,072 digits before the point and 16,383 after, plus sign and point).
fn compared(data_type: &str, v: Value) -> Datum {
    match (data_type, v) {
        ("decimal", Value::Bytes(b)) => Datum::Bytes(decimal_value(&b).unwrap_or(b)),
        (_, v) => match Datum::from_value(v) {
            Datum::Float(b) if f64::from_bits(b) == 0.0 => Datum::Float(0f64.to_bits()),
            d => d,
        },
    }
}

/// The text of a DECIMAL's value: no trailing zero in the fraction, no fraction left empty, no
/// leading zero but the one before the point, no sign on a zero (`0.000000`, `0` and `-0.00` are
/// `0`; `2.500000` is `2.5`; `-0.50` is `-0.5`). `None`: the text is that already, or is not a plain
/// decimal text (kept as it is). The same notation on both families (PostgreSQL prints `numeric`
/// as MySQL prints DECIMAL).
fn decimal_value(text: &[u8]) -> Option<Vec<u8>> {
    let (neg, body) = match text.split_first() {
        Some((b'-', rest)) => (true, rest),
        _ => (false, text),
    };
    let (int, frac) = match body.iter().position(|&b| b == b'.') {
        Some(i) => (&body[..i], &body[i + 1..]),
        None => (body, &body[body.len()..]),
    };
    if int.is_empty() || !int.iter().chain(frac).all(u8::is_ascii_digit) {
        return None;
    }
    let int = &int[int.iter().position(|&b| b != b'0').unwrap_or(int.len() - 1)..];
    let frac = &frac[..frac.iter().rposition(|&b| b != b'0').map_or(0, |i| i + 1)];
    let sign = neg && !(int == b"0" && frac.is_empty());
    let point = !frac.is_empty();
    // The value's text only drops characters of the text, so one of the same length is the text.
    if usize::from(sign) + int.len() + usize::from(point) + frac.len() == text.len() {
        return None;
    }
    let mut out = Vec::with_capacity(text.len());
    if sign {
        out.push(b'-');
    }
    out.extend_from_slice(int);
    if point {
        out.push(b'.');
        out.extend_from_slice(frac);
    }
    Some(out)
}

/// Rows of one or more units, grouped by unit key: `(datums, original values)` per row.
type Groups = HashMap<Key, Vec<(Vec<Datum>, Vec<Value>)>>;

fn group(layout: &Layout, rows: Vec<(Vec<Datum>, Vec<Value>)>) -> Groups {
    let mut m: HashMap<Key, Vec<_>> = HashMap::new();
    for r in rows {
        m.entry(layout.unit_key(&r.0)).or_default().push(r);
    }
    m
}

#[derive(Debug, Default, Clone, Copy)]
pub struct Applied {
    pub units_changed: u64,
    pub deleted: u64,
    /// Rows written by INSERTs (upserts included).
    pub inserted: u64,
    /// Of `inserted`, rows that replace an old row with the same row key in place.
    pub updated: u64,
    /// Old rows compared and found equal (not written).
    pub unchanged: u64,
}

/// New (source) rows of a chunk, converted and grouped by unit once and shared by every target.
#[derive(Debug, Default)]
pub struct Prepared {
    groups: Groups,
    /// Number of rows / datums (to decide whether a diff runs off the async threads).
    pub rows: usize,
    pub datums: usize,
}

/// Converts and groups source rows (see [`read_source`]) for [`diff`].
pub fn prepare(layout: &Layout, rows: Vec<Vec<Value>>) -> Prepared {
    let n = rows.len();
    let datums = rows.iter().map(Vec::len).sum();
    Prepared {
        groups: group(
            layout,
            rows.into_iter()
                .map(|v| (to_datums(layout, &v), v))
                .collect(),
        ),
        rows: n,
        datums,
    }
}

/// What a target table needs so that the chunk's units match the new rows. The writes are
/// autocommit statements and a crash can land between them, so their order keeps the #399
/// invariant: no statement that commits on its own may remove the last materialized row of a
/// unit before the rows that replace it are written (the replay from the saved position
/// resolves the chunk's units through the materialized rows and the source; a unit absent from
/// both is lost for good).
///
/// With a row key (see [`Layout::row_key`]) only the rows of changed units that differ are
/// written: the old rows of the keys replaced in place (`delete_keys`: their new row carries the
/// same identity, lineage values included, so the source half of a replay lookup still finds
/// the unit), then the `inserts` as upserts, then the vanished keys (`delete_vanished`: keys
/// absent from the upsert set, deleted last, so a crash between the statements leaves the old
/// row with its lineage for the replay to resolve the units through; a key deleted and
/// re-inserted in one chunk keeps its new row).
///
/// Without a row key, the unit is written as a multiset: the surplus new copies (`inserts`)
/// first, then the surplus old copies deleted one per copy by their exact values (`delete_rows`,
/// see [`write_tx_mysql`]); rows equal in old and new are left alone. The unit is never absent
/// from the view, and a reader may briefly see the old and the new row together (owner ruling,
/// 2026-11-26).
///
/// A table with a declared UNIQUE ([`Layout::declared_unique`]) keeps its order per statement
/// group, and its writes are planned so that no statement takes a unique value another row of the
/// chunk still holds (#650, see [`order`]): a changed row that keeps a unique value — a re-keyed
/// row, or a keyless row whose other columns changed — is moved in place (`moves`, after the
/// inserts of its group), and a write that takes a value an earlier-running kind does not free
/// first goes to a later group (`later`). Of the rows a keyed diff writes, those whose key the
/// table does not hold (`inserts_new`) go after the upserts as plain INSERTs on the MySQL family
/// (#463: an upsert there would overwrite the row holding the unique value). A row value the
/// declaration refuses — a duplicate the new rows themselves hold, or a cycle no order applies
/// (`cycle`) — is the server's refusal, which the engine answers by dropping and recording the
/// index (owner 2026-12-02: "creating broken index fails which is fine, user problem").
#[derive(Debug, Default)]
pub struct Diff {
    /// Units with a row that differs.
    pub changed: Vec<Key>,
    /// Written per unit (no row key).
    pub by_unit: bool,
    /// Row keys deleted before the upserts: the old rows of a changed key with a NULL (a NULL
    /// never conflicts in a unique index, so it cannot be upserted) or held more than once.
    pub delete_keys: Vec<Key>,
    /// Row keys that vanished (no new row carries them), deleted after the upserts (#399).
    pub delete_vanished: Vec<Key>,
    /// Surplus old rows of a keyless diff, deleted after the inserts: per row value equal to
    /// neither an old nor a new copy in full, its whole-row datums, the copies to delete and the
    /// copies the new state keeps (multiset, one row per copy, see [`write_tx_mysql`]).
    pub delete_rows: Vec<Surplus>,
    /// Old rows deleted.
    pub deleted_rows: u64,
    /// Of `inserts`, rows that replace the old row of their row key in place.
    pub updated_rows: u64,
    /// Old rows equal to their new row (not written).
    pub unchanged_rows: u64,
    /// New rows written: inserted (per unit) or upserted (by row key).
    pub inserts: Vec<Vec<Value>>,
    /// With a declared UNIQUE ([`Layout::declared_unique`]) only, by row key: the new rows whose
    /// key the table does not hold when they are written — a key no old row carries, or one
    /// whose old rows `delete_keys` removes first (a NULL in it, or held twice). They are plain
    /// INSERTs on the MySQL family (see [`write_tx_mysql`]; a key new only by its bytes, which
    /// the table holds under a collation-equal spelling, goes back to the upsert there, see
    /// [`insert_new_rows`]) and upserts on PostgreSQL, whose conflict target is the row key alone
    /// and whose keys compare by their bytes. Empty for every other table.
    pub inserts_new: Vec<Vec<Value>>,
    /// With a declared UNIQUE only (#650, see [`order`]): the changed rows of the first group that
    /// keep a unique value, each moved in place by one UPDATE, after its inserts and before its
    /// vanished keys (keyless: its surplus old copies).
    pub moves: Vec<Move>,
    /// With a declared UNIQUE only (#650): the groups after the first, each written in the first
    /// group's order once the groups before it are. Empty unless a write takes a unique value
    /// that a statement of a later-running kind gives up.
    pub later: Vec<Step>,
    /// With a declared UNIQUE only (#650): the cycle of writes no order of autocommit statements
    /// applies while the index stands. The writers attach it to the server's refusal, so the ERROR
    /// that retires the index names it.
    pub cycle: Option<UniqueCycle>,
    /// With a declared UNIQUE only (#661, see [`order`] and [`defer`]): the units of the chunk that
    /// one of its writes deletes a row of. A new row the target refuses for a duplicate key waits
    /// for the chunk's later statements only when its unit is none of these: writing it last would
    /// leave a unit this chunk empties without rows until the flush (#399), so such a take meets the
    /// refusal as before — the same case the plan already names a cycle for a value its own
    /// comparison sees. Every other refused new row, upsert and move waits ([`defer`]).
    pub(crate) locked_units: HashSet<Key>,
}

/// One changed row of a table with a declared UNIQUE (#650, see [`order`]): the old row, found by
/// its exact row key (keyed) or its exact values (keyless), rewritten in place as the new row
/// (every column, the key's too).
#[derive(Debug, Clone, PartialEq)]
pub struct Move {
    /// The vanished row key; in a keyless diff the old row's values, every column of the layout.
    pub from: Key,
    /// The new row, every column of the layout.
    pub row: Vec<Value>,
}

/// A later group of a write (#650, see [`Diff::later`]): its statements run in the order of the
/// first group's fields.
#[derive(Debug, Default, Clone, PartialEq)]
pub struct Step {
    pub delete_keys: Vec<Key>,
    pub inserts: Vec<Vec<Value>>,
    pub inserts_new: Vec<Vec<Value>>,
    pub moves: Vec<Move>,
    pub delete_vanished: Vec<Key>,
    pub delete_rows: Vec<Surplus>,
}

impl Step {
    fn is_empty(&self) -> bool {
        self.delete_keys.is_empty()
            && self.inserts.is_empty()
            && self.inserts_new.is_empty()
            && self.moves.is_empty()
            && self.delete_vanished.is_empty()
            && self.delete_rows.is_empty()
    }
}

/// The statements of one group of a write, borrowed from a [`Diff`] (its first group) or a
/// [`Step`] (a later one), in the order they run: keyed `delete_keys`, `inserts` (upserts),
/// `inserts_new`, `moves`, `delete_vanished`; keyless `inserts`, `moves`, `delete_rows`.
pub(crate) struct Group<'a> {
    pub(crate) delete_keys: &'a [Key],
    pub(crate) inserts: &'a [Vec<Value>],
    pub(crate) inserts_new: &'a [Vec<Value>],
    pub(crate) moves: &'a [Move],
    pub(crate) delete_vanished: &'a [Key],
    pub(crate) delete_rows: &'a [Surplus],
}

impl Diff {
    /// The groups of a write, first to last.
    pub(crate) fn groups(&self) -> impl Iterator<Item = Group<'_>> {
        std::iter::once(Group {
            delete_keys: &self.delete_keys,
            inserts: &self.inserts,
            inserts_new: &self.inserts_new,
            moves: &self.moves,
            delete_vanished: &self.delete_vanished,
            delete_rows: &self.delete_rows,
        })
        .chain(self.later.iter().map(|s| Group {
            delete_keys: &s.delete_keys,
            inserts: &s.inserts,
            inserts_new: &s.inserts_new,
            moves: &s.moves,
            delete_vanished: &s.delete_vanished,
            delete_rows: &s.delete_rows,
        }))
    }

    /// New rows written: inserted, upserted or moved in place, every group.
    pub(crate) fn rows_written(&self) -> u64 {
        self.groups()
            .map(|g| (g.inserts.len() + g.inserts_new.len() + g.moves.len()) as u64)
            .sum()
    }

    /// `e` with the cycle attached when the server refused a write through a declared UNIQUE
    /// (#650): the engine's ERROR then names the cycle instead of the view's rows.
    pub(crate) fn explain(&self, e: anyhow::Error) -> anyhow::Error {
        match &self.cycle {
            Some(c) if crate::target::decls::collision_index(&e).is_some() => e.context(c.clone()),
            _ => e,
        }
    }
}

/// A cycle of a chunk's writes that no order of autocommit statements applies while a declared
/// UNIQUE stands (#650, see [`order`]): the text the ERROR that retires the index carries.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct UniqueCycle(pub String);

impl std::fmt::Display for UniqueCycle {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

/// One surplus old row value of a keyless chunk (see [`write_tx_mysql`], #399): what the unit
/// loses when it is rewritten as a multiset.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Surplus {
    /// The row's values for every column of the layout, the hidden unit and lineage columns
    /// included: the byte-exact match of the delete, and where the unit filter reads from.
    pub row: Vec<Datum>,
    /// Old copies beyond the new ones: the rows of this value that go.
    pub copies: u64,
    /// Copies of this value the new state keeps. `0` says no new row carries it, so the delete
    /// takes every copy and one statement can cover a whole unit's values, capped at their copies
    /// together (see [`row_deletes`]).
    pub keeps: u64,
}

/// One statement of the keyless surplus delete (see [`row_deletes`]): the unit's whole values
/// (empty for a global aggregate, whose one unit is the whole table), the row values it deletes,
/// and the cap: the copies they lose, the most rows the statement may remove.
pub(crate) struct RowDelete<'a> {
    pub(crate) unit: Key,
    pub(crate) rows: Vec<&'a Surplus>,
    pub(crate) limit: Option<u64>,
}

/// The plan of the surplus deletes of a keyless chunk (see [`write_tx_mysql`] and
/// `crate::target::postgres::PgConn::write_tx`), one [`RowDelete`] per statement:
///
/// * the values no new row carries (`keeps == 0`) share one statement per unit: every copy of
///   such a value is surplus, so the unit's whole surplus is one DELETE, bounded by the parameter
///   budget the way [`delete_vanished_keys`] bounds its own, and capped at the copies its values
///   have — exactly the rows it is meant to reach. The cap changes nothing while the diff compares
///   as the server does ([`exact_conj`]); it is the bound that keeps a value the two ever see
///   apart from taking the chunk's own new rows with the old ones: a statement never removes
///   more rows than the surplus it deletes (the rows of a unit could be lost that way, #399's
///   order puts the new copies in first);
/// * a value the new state keeps copies of stands alone, capped at its copies: the statement has
///   to leave `keeps` copies in the table, and one cap cannot say that per value.
///
/// Statements run in the unit order of `Diff::delete_rows` and each takes the rows of one unit,
/// so two chunks that touch the same units queue their locks in the one order of #331.
pub(crate) fn row_deletes<'a>(
    layout: &Layout,
    w: &WriteOpts,
    rows: &'a [Surplus],
) -> Vec<RowDelete<'a>> {
    // A row value binds one parameter per column, up to three for the hour-widening of a
    // TIMESTAMP of a local-time session (see [`exact_conj`]), so a row budgets three.
    let per = (MAX_PARAMS / (3 * layout.cols.len().max(1))).max(1);
    let row_bytes = |s: &Surplus| 4 + s.row.iter().map(datum_bytes).sum::<usize>();
    let same_unit =
        |a: &Surplus, b: &Surplus| layout.unit_pos.iter().all(|&p| a.row[p] == b.row[p]);
    let mut out: Vec<RowDelete<'a>> = Vec::new();
    let mut at = 0;
    while at < rows.len() {
        // `diff` sorted the surplus by unit first, so a unit's values are one run.
        let mut end = at + 1;
        while end < rows.len() && same_unit(&rows[at], &rows[end]) {
            end += 1;
        }
        let group = &rows[at..end];
        let unit: Key = layout
            .unit_pos
            .iter()
            .map(|&p| group[0].row[p].clone())
            .collect();
        // In the sorted order of the group: each value the new state keeps copies of is one
        // statement of its own, a run of values it keeps none of shares statements by budget.
        let mut i = 0;
        while i < group.len() {
            if group[i].keeps > 0 {
                out.push(RowDelete {
                    unit: unit.clone(),
                    rows: vec![&group[i]],
                    limit: Some(group[i].copies),
                });
                i += 1;
                continue;
            }
            let mut stop = i + 1;
            while stop < group.len() && group[stop].keeps == 0 {
                stop += 1;
            }
            out.extend(
                batches(&group[i..stop], per, w.batch_bytes, row_bytes)
                    .into_iter()
                    .map(|piece| RowDelete {
                        unit: unit.clone(),
                        rows: piece.iter().collect(),
                        limit: Some(piece.iter().map(|s| s.copies).sum()),
                    }),
            );
            i = stop;
        }
        at = end;
    }
    out
}

/// Current MV rows of the units in `chunk` (all rows when `None`).
///
/// Cost per call (once per flush chunk; `chunk` holds at most `query_chunk` units, `None` is the
/// whole-view refresh): one statement through [`exec_rows`] (its cost there; the close only when
/// the unit filter binds more than 64 parameters), then the walk as before: [`Layout::normalize`]
/// of each row read, O(columns), collected into the returned `Vec`, as many rows as the chunk's
/// units hold; nothing added per row.
pub async fn read_old(
    conn: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    kind: Kind,
    chunk: Option<&UnitChunk>,
    metrics: &Metrics,
) -> Result<Vec<Vec<Value>>> {
    let unit_cols = layout.unit_cols();
    let (filter, params) = match chunk {
        Some(c) => crate::target::unit_filter(kind, c, &unit_cols, &layout.unit_kinds()),
        None => ("TRUE".to_string(), Vec::new()),
    };
    let sql = format!(
        "SELECT {} FROM {}.{} WHERE {filter}",
        layout.read_list(),
        q(schema),
        q(table)
    );
    // A chunk's read stays prepared only while it is small (see [`PREPARED_PARAMS_KEPT`]).
    let old: Vec<Row> = exec_rows(conn, sql, params, true).await?;
    Metrics::add(&metrics.mv_queries, 1);
    Ok(old
        .into_iter()
        .map(|r| layout.normalize(r.unwrap()))
        .collect())
}

type Row2 = (Vec<Datum>, Vec<Value>);

/// Whether two sets of rows are equal as multisets.
fn same_rows(a: &[&Row2], b: &[&Row2]) -> bool {
    if a.len() != b.len() {
        return false;
    }
    let mut a: Vec<&Vec<Datum>> = a.iter().map(|r| &r.0).collect();
    let mut b: Vec<&Vec<Datum>> = b.iter().map(|r| &r.0).collect();
    a.sort();
    b.sort();
    a == b
}

/// Compares old MV rows with the prepared new rows per unit, and within a changed unit per row
/// key when the layout has one (pure CPU work).
///
/// Cost (guard R3; file:line references are to 043f9634): `diff` itself does 0 queries and runs
/// once per apply/diff chunk invocation, never per binlog event (`src/mv.rs:3271-3273`). Let R =
/// old + new rows of the chunk, m = the diff's row-level ops (`ops.len()` when `order::plan` runs),
/// U = the target's declared UNIQUE sets, E = the edges `order::plan` builds, and B = bytes of
/// values read by an operation; B_row is the combined bytes of the values inspected in two compared
/// rows and B_key that of a compared/hashed key. `Datum::Bytes(Vec<u8>)` ordering/hash
/// (`src/datum.rs:18-28`) and collate's text walk (`src/mv/collate.rs:46-65,197-225`) make the
/// value walk of one row comparison O(B_row), not O(W) columns, and one key hash O(B_key).
/// ENUM/SET label lookup can additionally scan the column's `column_type` string
/// (`src/mv/collate.rs:325-373`), so that schema-dependent cost is separate.
///
/// Grouping old rows at `src/mv.rs:2049-2054,2424-2429`, the unit lookups at
/// `src/mv.rs:2442-2448`, and new rows in `prepare` at `src/mv.rs:2079-2091` perform O(R) expected
/// HashMap operations, with key construction/hash costing O(B_key) (O(B_row) for a whole-row key).
/// The keyless counts/left maps and keyed `by_key` maps (`src/mv.rs:2461-2466,2500-2506,2565-2572`)
/// add O(R) expected inserts/lookups, with whole-row hashes O(B_row) or row-key hashes O(B_key).
/// `same_rows` (`src/mv.rs:2402-2410`) sorts two
/// vectors in O(k log k) comparisons for a unit with k rows, plus O(k) equality comparisons; the
/// unit and row-key calls at `src/mv.rs:2449,2587,2633` sum to O(R log R) comparisons, each
/// O(B_row). The other diff/result sorts at `src/mv.rs:2475-2476,2540-2554` are O(R log R)
/// comparisons, or O(m log m) for planned op/result vectors, with the same byte-aware cost.
/// One keyless planned Delete does `o.iter().filter(...).take(1)` per surplus value
/// (`src/mv.rs:2486`), so that nested scan can cost O(R*m) row comparisons (O(R^2) since m=O(R)).
///
/// `order::plan` (`src/mv/order.rs:132-227`) has O(m) passes over ops in `pair_moves`
/// (`src/mv/order.rs:265-330`), `locked_units` (`src/mv/order.rs:144-148`), the `by_unit`/`after`
/// pass (`src/mv/order.rs:151-169`), and `emit` (`src/mv/order.rs:545-553`). `pair_moves` and
/// `frees_before_takes` also iterate the U sets (`src/mv/order.rs:282-297,343-388`), hence O(U*m)
/// op iterations; the latter also visits old-row values, at most R per set. HashMap inserts and
/// lookups are expected O(1) each: an ordinary pass has O(m) expected map work for the by-unit/left
/// maps, and the per-set maps together have O(U*(m+R)) entries/operations (including old-row
/// values) (`src/mv/order.rs:279-285,304-315,344-378`), with each key hash O(B_key). The `.find`
/// over a takers vector (`src/mv/order.rs:290-297`) can scan O(U*m^2) entries in the worst case.
/// Keyless pair sorts (`src/mv/order.rs:317-318`) and emit's per-group key/row/move/delete sorts
/// (`src/mv/order.rs:557-597`) take O(m log m) comparisons in total, each O(B_row) or O(B_key).
///
/// `after` edges and the two per-unit barriers add O(m) edges (`src/mv/order.rs:154-192`).
/// `frees_before_takes` expands a free list only for a singleton taker
/// (`src/mv/order.rs:376-387`), so its edges are bounded by the per-set free-entry count; with at
/// most R old-row references, E is O(m + U*(m+R)) (the R term is needed because an op can carry
/// multiple old rows). `levels` (`src/mv/order.rs:393-413`) is a topological traversal in
/// O(n+E)=O(m+E) node/edge operations per call, n=O(m), called once and again after cycle removal;
/// its `step` callback can add O(E) byte-aware comparisons. `emit` (`src/mv/order.rs:543-621`)
/// allocates O(m) group/output vectors and does the sorts above. Cycle-only `describe`
/// (`src/mv/order.rs:418-539`) adds an O(E) edge pass, an O(m) op scan/min, an O(c log c) row sort
/// for c<=m, O(m*U) name-list checks, and byte-proportional error formatting.
///
/// Allocation counts (entries, not cloned byte payloads): diff's individual vectors/maps are O(R);
/// plan's per-pass vectors/maps are O(m), while the combined per-set maps (including `takers`) are
/// O(U*(m+R)) and edge/adjacency/cycle-map storage is O(E). Cloned keys/rows also allocate their
/// byte payloads. All these passes, sorts, maps, edges, and levels/emit are pre-existing on main;
/// this change is comment-only.
pub fn diff(layout: &Layout, old: Vec<Vec<Value>>, new: &Prepared) -> Diff {
    let old = group(
        layout,
        old.into_iter()
            .map(|v| (to_datums(layout, &v), v))
            .collect(),
    );
    let row_key = layout.row_key();
    let mut d = Diff {
        by_unit: row_key.is_none(),
        ..Default::default()
    };
    let none: Vec<Row2> = Vec::new();
    // New rows in the order the writes take their locks (see [`write_tx_mysql`]).
    let mut ins: Vec<&Row2> = Vec::new();
    // With a declared UNIQUE (#650): the chunk's row-level writes, ordered by [`order::plan`] once
    // every unit is compared.
    let planned = !layout.declared_unique.is_empty();
    let mut ops: Vec<order::Op<'_>> = Vec::new();
    let units = new
        .groups
        .keys()
        .chain(old.keys().filter(|k| !new.groups.contains_key(*k)));
    for k in units {
        let o: Vec<&Row2> = old.get(k).unwrap_or(&none).iter().collect();
        let n: Vec<&Row2> = new.groups.get(k).unwrap_or(&none).iter().collect();
        if same_rows(&o, &n) {
            d.unchanged_rows += o.len() as u64;
            continue;
        }
        d.changed.push(k.clone());
        match row_key {
            None => {
                // A changed unit is written as a multiset (#399): of each row value, the copies
                // beyond what the other side holds are what gets written, and the copies both
                // sides hold are left alone. The inserts go first and the surplus old copies
                // are deleted after them (see [`write_tx_mysql`]), so the unit is never absent
                // from the view mid-write.
                let mut counts: HashMap<&Vec<Datum>, (usize, usize)> = HashMap::new();
                for r in &o {
                    counts.entry(&r.0).or_default().0 += 1;
                }
                for r in &n {
                    counts.entry(&r.0).or_default().1 += 1;
                }
                let mut surplus: Vec<(&Vec<Datum>, usize, usize)> = counts
                    .iter()
                    .filter_map(|(v, (oc, nc))| {
                        d.unchanged_rows += (*oc).min(*nc) as u64;
                        (*oc > *nc).then(|| (*v, oc - nc, *nc))
                    })
                    .collect();
                surplus
                    .sort_unstable_by(|a, b| a.0.cmp(b.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));
                for (v, copies, keeps) in surplus {
                    d.deleted_rows += copies as u64;
                    if planned {
                        // The value as the plan's `Delete`, its whole row standing for the key a
                        // keyless row does not have (see [`order::Op::key`]).
                        ops.push(order::Op {
                            kind: order::OpKind::Delete,
                            unit: k,
                            key: v.clone().into_boxed_slice(),
                            old: o.iter().copied().filter(|r| &r.0 == v).take(1).collect(),
                            new: None,
                            after: None,
                            surplus: Some((copies as u64, keeps as u64)),
                        });
                        continue;
                    }
                    d.delete_rows.push(Surplus {
                        row: v.clone(),
                        copies: copies as u64,
                        keeps: keeps as u64,
                    });
                }
                // The surplus new copies, in the new rows' own order.
                let mut left: HashMap<&Vec<Datum>, usize> = counts
                    .iter()
                    .filter(|&(_v, (oc, nc))| *nc > *oc)
                    .map(|(v, (oc, nc))| (*v, nc - oc))
                    .collect();
                for &r in &n {
                    if let Some(s) = left.get_mut(&r.0).filter(|s| **s > 0) {
                        *s -= 1;
                        if planned {
                            ops.push(order::Op {
                                kind: order::OpKind::Insert,
                                unit: k,
                                key: r.0.clone().into_boxed_slice(),
                                old: Vec::new(),
                                new: Some(r),
                                after: None,
                                surplus: None,
                            });
                        } else {
                            ins.push(r);
                        }
                    }
                }
            }
            Some(key) if planned => diff_ops(key, k, o, n, &mut d, &mut ops),
            Some(key) => diff_rows(key, o, n, &mut d, &mut ins),
        }
    }
    // One order for every writer: two chunks that touch the same keys take their row locks in
    // the same order, so their statements queue instead of deadlocking (#331). It is the order of
    // the target's index ([`collate`]): an upsert locks its rows in the order of its VALUES, a
    // delete or an update by key in the order its index scan meets them, and the two must agree.
    // Unit (or row key) first, then the whole row: a total order, so the same on every writer even
    // when the view's row key is none for its most restrictive target (a keyless diff still goes
    // out in one order; a target that upserts uses the same identity columns, see `row_key_for`).
    let order = row_key.unwrap_or(&layout.unit_pos[..]);
    let cols = &layout.cols[..];
    if planned {
        order::plan(layout, ops, &mut d, order);
    } else {
        ins.sort_by(|a, b| row_order(cols, order, a, b));
        d.inserts = ins.iter().map(|r| r.1.clone()).collect();
        d.delete_keys
            .sort_unstable_by(|a, b| collate::cmp_keys(cols, order, a, b));
        d.delete_vanished
            .sort_unstable_by(|a, b| collate::cmp_keys(cols, order, a, b));
    }
    // The same unit-first order for the surplus deletes, so [`row_deletes`] sees one unit per
    // run and its statements take their locks in that order.
    d.delete_rows.sort_unstable_by(|a, b| {
        collate::cmp_rows(cols, order, &a.row, &b.row)
            .then_with(|| a.row.cmp(&b.row))
            .then(a.copies.cmp(&b.copies))
    });
    d.changed.sort_unstable();
    d
}

/// The order of the rows of one statement (see [`diff`]): by `order`'s positions (the row key, or
/// the unit) as the target's index orders them ([`collate`]), then the whole row.
fn row_order(cols: &[MvCol], order: &[usize], a: &Row2, b: &Row2) -> std::cmp::Ordering {
    collate::cmp_rows(cols, order, &a.0, &b.0).then_with(|| a.0.cmp(&b.0))
}

/// Rows grouped by their row key (`key`: its positions).
fn by_key<'a>(key: &[usize], rows: Vec<&'a Row2>) -> HashMap<Key, Vec<&'a Row2>> {
    let mut m: HashMap<Key, Vec<&Row2>> = HashMap::new();
    for r in rows {
        m.entry(key.iter().map(|&p| r.0[p].clone()).collect())
            .or_default()
            .push(r);
    }
    m
}

/// The rows of one changed unit, compared per row key (see [`diff`]), for a table without a
/// declared UNIQUE: every new row is upserted.
fn diff_rows<'a>(
    key: &[usize],
    old: Vec<&Row2>,
    new: Vec<&'a Row2>,
    d: &mut Diff,
    ins: &mut Vec<&'a Row2>,
) {
    let mut old = by_key(key, old);
    for (k, n) in by_key(key, new) {
        let o = old.remove(&k).unwrap_or_default();
        if same_rows(&o, &n) {
            d.unchanged_rows += o.len() as u64;
            continue;
        }
        let null = crate::datum::key_has_null(&k);
        debug_assert!(
            null || n.len() <= 1,
            "internal: {} rows of the view share the row key {k:?}; the table's unique index \
             `{ROW_INDEX}` cannot hold them",
            n.len()
        );
        // An old row with the same key is replaced in place, unless the key has a NULL (or the
        // table holds it more than once): those are deleted before the upsert (the new row
        // carries the same identity, lineage values included). A vanished key is deleted after
        // the upserts instead, in `delete_vanished` (#399).
        if !o.is_empty() && (null || o.len() > 1) {
            d.delete_keys.push(k);
            d.deleted_rows += o.len() as u64;
        } else if !o.is_empty() {
            d.updated_rows += 1;
        }
        ins.extend(n.iter().copied());
    }
    for (k, o) in old {
        d.delete_vanished.push(k);
        d.deleted_rows += o.len() as u64;
    }
}

/// [`diff_rows`] for a table with a declared UNIQUE (#278, #463, #650): the same comparison and
/// the same counts, as row-level writes for [`order::plan`]. A key the table holds once, without
/// a NULL, is upserted in place; every other new row is one the table will not hold when it is
/// written ([`Diff::inserts_new`]: no old row carries its key, or its old rows go first); a key
/// no new row carries vanished.
fn diff_ops<'a>(
    key: &[usize],
    unit: &'a Key,
    old: Vec<&'a Row2>,
    new: Vec<&'a Row2>,
    d: &mut Diff,
    ops: &mut Vec<order::Op<'a>>,
) {
    use order::{Op, OpKind};
    let mut old = by_key(key, old);
    for (k, n) in by_key(key, new) {
        let o = old.remove(&k).unwrap_or_default();
        if same_rows(&o, &n) {
            d.unchanged_rows += o.len() as u64;
            continue;
        }
        let null = crate::datum::key_has_null(&k);
        debug_assert!(
            null || n.len() <= 1,
            "internal: {} rows of the view share the row key {k:?}; the table's unique index \
             `{ROW_INDEX}` cannot hold them",
            n.len()
        );
        let after = if !o.is_empty() && (null || o.len() > 1) {
            d.deleted_rows += o.len() as u64;
            ops.push(Op {
                kind: OpKind::Replace,
                unit,
                key: k.clone(),
                old: o,
                new: None,
                after: None,
                surplus: None,
            });
            Some(ops.len() - 1)
        } else if !o.is_empty() {
            d.updated_rows += 1;
            ops.push(Op {
                kind: OpKind::Upsert,
                unit,
                key: k,
                old: o,
                new: n.first().copied(),
                after: None,
                surplus: None,
            });
            continue;
        } else {
            None
        };
        for r in n {
            ops.push(Op {
                kind: OpKind::Insert,
                unit,
                key: k.clone(),
                old: Vec::new(),
                new: Some(r),
                after,
                surplus: None,
            });
        }
    }
    for (k, o) in old {
        d.deleted_rows += o.len() as u64;
        ops.push(Op {
            kind: OpKind::Delete,
            unit,
            key: k,
            old: o,
            new: None,
            after: None,
            surplus: None,
        });
    }
}

/// Writes a diff as autocommit statements (see [`Diff`], [`write_tx_mysql`]). `began` is set
/// before the first statement (from then on a lost connection may still have applied some: see
/// the supervisor's zombie fence).
#[allow(clippy::too_many_arguments)] // write_diff: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub async fn write_diff(
    conn: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    d: &Diff,
    w: &WriteOpts,
    metrics: &Metrics,
    began: &AtomicBool,
    gate: Gate<'_>,
) -> Result<Applied> {
    if d.changed.is_empty() {
        return Ok(Applied {
            unchanged: d.unchanged_rows,
            ..Default::default()
        });
    }
    began.store(true, Ordering::SeqCst);
    let utc = layout.epoch_timestamps();
    if utc {
        // TIMESTAMPs (also as keys of the DELETEs) are UTC datetimes; the session's own time
        // zone is restored for the unit filters of the next read.
        conn.query_drop(format!("SET @lv_tz = @@SESSION.time_zone, {UTC_SESSION}"))
            .await?;
    }
    // The transaction's open/commit stays with the family (one dispatch per write, never per
    // row). The PostgreSQL flush is `postgres::PgConn::write_tx` (T4.5), which opens its own
    // transaction; this arm is unreachable because the connection here is a MySQL one and the
    // pool that hands a write a `PgConn` is PR T5.
    let r = match w.kind {
        Kind::Mysql => write_tx_mysql(conn, schema, table, layout, d, w, metrics, gate).await,
        Kind::Postgres => unreachable!(
            "the PostgreSQL write transaction runs on the target's own connection (PgConn::write_tx)"
        ),
    };
    if utc {
        let restored = conn.query_drop("SET SESSION time_zone = @lv_tz").await;
        if r.is_ok() {
            restored?;
        }
    }
    r
}

/// The MySQL statements of [`write_diff`] (the family's own arm; the PostgreSQL arm is
/// `PgConn::write_tx`).
#[allow(clippy::too_many_arguments)] // write_tx_mysql: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn write_tx_mysql(
    conn: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    d: &Diff,
    w: &WriteOpts,
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<Applied> {
    let out = Applied {
        units_changed: d.changed.len() as u64,
        deleted: d.deleted_rows,
        inserted: d.rows_written(),
        updated: d.updated_rows,
        unchanged: d.unchanged_rows,
    };
    // No transaction (owner, #331): a transaction held every row lock of a chunk until its COMMIT,
    // so two chunks touching the same rows in different orders deadlocked (ERROR 1213). Each
    // statement below is its own autocommit and releases its locks at once; keys and rows are
    // sorted (see [`diff`]), so one statement never waits on another that waits on it. A crash or
    // a failure between statements leaves the chunk half written, which is safe: the position is
    // saved only after the whole chunk succeeded, and the replay re-reads the target, so its diff
    // is exactly what is still missing. What may never happen between two statements is a unit
    // missing from the view (#399): the replay resolves the chunk's units through the
    // materialized rows and the source, and a unit neither holds is lost for good.
    let tx = conn;
    // #661 (see [`defer`]): the writes this chunk was refused for a value another of its rows
    // holds. Empty unless a statement of an ordered write meets such a refusal.
    let mut park = defer::Parked::new(layout, d, w.kind, metrics);
    Metrics::add(&metrics.mv_rows_deleted, d.deleted_rows);
    if d.by_unit {
        // A keyless unit is written as a multiset and is never absent in between (the #399
        // invariant, owner ruling 2026-11-26): the surplus new copies are inserted first, then
        // the surplus old copies are deleted one per copy by their exact values; a reader may
        // briefly see the old and the new row together (accepted). Deleting the unit first (the
        // shape until #399) lost every unit that only a lineage lookup could reach once the
        // lineage row itself was gone. With a declared UNIQUE (#650, see [`order`]) a changed row
        // that keeps a unique value is moved in place between the two, and a value one unit gives
        // up is taken in a later group; without one there is one group and no moves.
        for g in d.groups() {
            write_rows_mysql(
                tx, schema, table, layout, d, &g, w, metrics, &mut park, gate,
            )
            .await
            .map_err(|e| d.explain(e))?;
        }
    } else {
        // Keyed, one group after the other (a table without a declared UNIQUE has one group and
        // no moves): the keys the diff replaces in place (a NULL in them, or the table holding
        // them twice) go first — their delete must not take the upsert's new row with it, and
        // their new row carries the same identity, lineage values included, so a replay still
        // finds the unit. The upserts follow, then the keys that vanished — deleted last, so a
        // crash between the statements leaves the old row (with its lineage) for the replay to
        // resolve the units through (#399), and a key deleted and re-inserted in one chunk keeps
        // its new row.
        // `by_unit` is false only when the layout has a row key (see [`diff`]), so the caller
        // holds it already: `delete_keys` does not re-check it.
        let key = layout
            .row_key_for(w.kind)
            .expect("internal: rows of a by-row diff have no row key");
        for g in d.groups() {
            write_group_mysql(
                tx, schema, table, layout, key, &g, w, metrics, &mut park, gate,
            )
            .await
            .map_err(|e| d.explain(e))?;
        }
    }
    // #661 (see [`defer`]): the writes the target refused for a value another row of this chunk
    // holds, run again now that every statement that could free such a value has run. Nothing
    // waits for a chunk whose every statement was accepted, so this is one branch and no
    // statement. What the target still refuses after the chunk is its own answer: the same refusal
    // the write met before #661, with the cycle the plan named attached to it (#650).
    if !park.empty() {
        let key = (!d.by_unit).then(|| layout.row_key_for(w.kind)).flatten();
        flush_parked_mysql(tx, schema, table, layout, key, w, metrics, &mut park, gate)
            .await
            .map_err(|e| d.explain(e))?;
    }
    Metrics::add(&metrics.units_changed, out.units_changed);
    Ok(out)
}

/// The statements of one keyless group (see [`write_tx_mysql`], [`Group`]), in their order: the
/// surplus new copies, the moves, then the surplus old copies.
#[allow(clippy::too_many_arguments)]
async fn write_rows_mysql(
    tx: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    d: &Diff,
    g: &Group<'_>,
    w: &WriteOpts,
    metrics: &Metrics,
    park: &mut defer::Parked<'_>,
    gate: Gate<'_>,
) -> Result<()> {
    insert_rows_each(
        tx,
        schema,
        table,
        layout,
        g.inserts,
        w,
        false,
        metrics,
        Some(park),
        gate,
    )
    .await?;
    move_rows_exact(tx, schema, table, layout, g.moves, metrics, park, gate).await?;
    if !g.delete_rows.is_empty() {
        let plan = row_deletes(layout, w, g.delete_rows);
        // The cost line per chunk: the row-value deletes are the price of the order, and
        // one statement per unit (not per value) is what keeps it at the chunk's size.
        tracing::debug!(
            table,
            units = d.changed.len(),
            values = g.delete_rows.len(),
            statements = plan.len(),
            rows = d.deleted_rows,
            "keyless chunk: row-value deletes after the inserts"
        );
        delete_rows_exact(tx, schema, table, layout, &plan, metrics, gate).await?;
    }
    Ok(())
}

/// The moves of a keyless group (#650, [`Move`], its `from` the old row's values): per row one
/// `UPDATE` that sets every column to the new row's value, its old row found as
/// [`delete_rows_exact`] finds a surplus copy — the unit filter ANDed with the byte-exact
/// whole-row match — and capped at that one row (`LIMIT 1`). One statement per moved row (cost
/// line: changed rows of a keyless table with a declared UNIQUE only, bounded by the chunk; each
/// replaces its row's share of an INSERT and a DELETE).
///
/// #661: a move the target refuses for a value another row holds waits ([`defer`]) and is counted
/// as not written; the count is what a pass of the flush runs again to know whether it progressed.
#[allow(clippy::too_many_arguments)] // move_rows_exact: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn move_rows_exact(
    tx: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    moves: &[Move],
    metrics: &Metrics,
    park: &mut defer::Parked<'_>,
    gate: Gate<'_>,
) -> Result<usize> {
    let mut wrote = 0;
    if moves.is_empty() {
        return Ok(wrote);
    }
    let all: Vec<usize> = (0..layout.cols.len()).collect();
    let set = layout
        .cols
        .iter()
        .map(|c| format!("{} = ?", q(&c.name)))
        .collect::<Vec<_>>()
        .join(", ");
    for m in moves {
        let (assist, fp) = if layout.unit_pos.is_empty() {
            ("TRUE".to_string(), Vec::new())
        } else {
            let unit: Key = layout.unit_pos.iter().map(|&p| m.from[p].clone()).collect();
            UnitChunk::Keys(vec![unit]).filter_typed(&layout.unit_cols(), &layout.unit_kinds())
        };
        let (e, ep) = exact_conj(layout, &all, &m.from);
        let mut params: Vec<Value> = m.row.clone();
        params.extend(fp);
        params.extend(ep);
        // #751's `exec_write`: a lock conflict this statement meets names it. The error stays a
        // value rather than a `?`, because #661 gets to ask it what it was before the chunk gives up.
        let r = exec_write(
            tx,
            format!(
                "UPDATE {}.{} SET {set} WHERE ({assist}) AND ({e}) LIMIT 1",
                q(schema),
                q(table)
            ),
            params,
            gate,
        )
        .await;
        Metrics::add(&metrics.mv_queries, 1);
        if let Err(e) = r {
            if let Some(e) = park.wait(layout, defer::Write::Move(m.clone()), e) {
                return Err(e);
            }
            continue;
        }
        Metrics::add(&metrics.mv_rows_inserted, 1);
        wrote += 1;
    }
    Ok(wrote)
}

/// The statements of one keyed group (see [`write_tx_mysql`], [`Group`]), in their order.
#[allow(clippy::too_many_arguments)]
async fn write_group_mysql(
    tx: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    key: &[usize],
    g: &Group<'_>,
    w: &WriteOpts,
    metrics: &Metrics,
    park: &mut defer::Parked<'_>,
    gate: Gate<'_>,
) -> Result<()> {
    delete_keys(
        tx,
        schema,
        table,
        layout,
        key,
        g.delete_keys,
        w.kind,
        w,
        metrics,
        gate,
    )
    .await?;
    insert_rows_each(
        tx,
        schema,
        table,
        layout,
        g.inserts,
        w,
        true,
        metrics,
        Some(park),
        gate,
    )
    .await?;
    // #278, #463 (a declared UNIQUE only; empty otherwise, so no statement): a row whose key the
    // table does not hold can only collide through a declared index, where the upsert's `ON
    // DUPLICATE KEY UPDATE` would overwrite the other row, keys included. A plain INSERT makes
    // that collision the server's 1062 naming the index, which the engine answers
    // (`Engine::declared_collision`): the index is dropped and recorded, the view stays correct.
    // A row whose key the table holds keeps the upsert above: its row-key conflict updates its
    // own row, and a value another row holds then fails the same way. After the upserts, so a
    // unique value an upserted row gives up is free; a value a vanished row or a move gives up
    // was freed by an earlier group ([`order`], #650). A key new only by its bytes, which the
    // table holds under a collation-equal spelling, is refused on the row's own key and goes back
    // to the upsert ([`insert_new_rows`], #469).
    insert_new_rows(
        tx,
        schema,
        table,
        layout,
        g.inserts_new,
        w,
        metrics,
        park,
        gate,
    )
    .await?;
    // #650: a re-keyed row, moved in place after its unit's inserts and before its vanished keys.
    move_rows(
        tx, schema, table, layout, key, g.moves, w, metrics, park, gate,
    )
    .await?;
    delete_vanished_keys(
        tx,
        schema,
        table,
        layout,
        key,
        g.delete_vanished,
        w.kind,
        w,
        metrics,
        gate,
    )
    .await
}

/// The moves of a keyed group (#650, [`Move`]): per row one `UPDATE` that sets every column to
/// the new row's value, filtered as [`delete_vanished_keys`] filters a vanished key (the plain key
/// filter that uses the row index, ANDed with the byte-exact match). One statement per moved row
/// (cost line: re-keyed rows of a table with a declared UNIQUE only, bounded by the chunk).
///
/// The new row key is one no old row carries, so the update can meet the row index only where the
/// table holds a collation-equal spelling of it under another old row (#469). That row vanishes
/// in the same chunk, and the write falls back to the one order there: the new row upserted
/// (taking the other row's key bytes in place), then the moved row's old key deleted.
///
/// #661: a move the target refuses for a value another row holds waits ([`defer`], and see
/// [`defer::Parked::may_wait`] for the one move shape that keeps meeting the refusal). The count
/// is the rows it wrote, which is what tells a pass of the flush whether it progressed.
#[allow(clippy::too_many_arguments)]
async fn move_rows(
    tx: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    key: &[usize],
    moves: &[Move],
    w: &WriteOpts,
    metrics: &Metrics,
    park: &mut defer::Parked<'_>,
    gate: Gate<'_>,
) -> Result<usize> {
    let mut wrote = 0;
    if moves.is_empty() {
        return Ok(wrote);
    }
    let cols: Vec<String> = key.iter().map(|&p| q(&layout.cols[p].name)).collect();
    let kinds = layout.write_kinds(key);
    let set = layout
        .cols
        .iter()
        .map(|c| format!("{} = ?", q(&c.name)))
        .collect::<Vec<_>>()
        .join(", ");
    for m in moves {
        let (f, fp) = crate::target::unit_filter(
            w.kind,
            &keys_chunk(std::slice::from_ref(&m.from)),
            &cols,
            &kinds,
        );
        let (e, ep) = exact_conj(layout, key, &m.from);
        let mut params: Vec<Value> = m.row.clone();
        params.extend(fp);
        params.extend(ep);
        let r = exec_write(
            tx,
            format!(
                "UPDATE {}.{} SET {set} WHERE ({f}) AND ({e})",
                q(schema),
                q(table)
            ),
            params,
            gate,
        )
        .await;
        Metrics::add(&metrics.mv_queries, 1);
        match r {
            Ok(()) => {
                Metrics::add(&metrics.mv_rows_inserted, 1);
                // The count is what tells a pass of the flush that this write progressed (#661).
                wrote += 1;
            }
            Err(e) if crate::target::mysql::row_key_collision(layout, &e) => {
                insert_rows_each(
                    tx,
                    schema,
                    table,
                    layout,
                    std::slice::from_ref(&m.row),
                    w,
                    true,
                    metrics,
                    Some(park),
                    gate,
                )
                .await?;
                delete_vanished_keys(
                    tx,
                    schema,
                    table,
                    layout,
                    key,
                    std::slice::from_ref(&m.from),
                    w.kind,
                    w,
                    metrics,
                    gate,
                )
                .await?;
                wrote += 1;
            }
            Err(e) => {
                if let Some(e) = park.wait(layout, defer::Write::Move(m.clone()), e) {
                    return Err(e);
                }
            }
        }
    }
    Ok(wrote)
}

/// One pass over the writes the chunk was refused (#661, see [`defer`]): every one of them its own
/// statement, in the order the chunk would have written them, and the pass runs again while it
/// still writes a row — each pass is one more set of values freed by the statements that ran since
/// the row was refused. A pass that writes nothing means nothing left in the chunk frees these
/// values: the target's own refusal answers, as it did before #661, and the engine retires the
/// index with the one ERROR ([`Diff::explain`]).
#[allow(clippy::too_many_arguments)] // flush_parked_mysql: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn flush_parked_mysql(
    tx: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    key: Option<&[usize]>,
    w: &WriteOpts,
    metrics: &Metrics,
    park: &mut defer::Parked<'_>,
    gate: Gate<'_>,
) -> Result<()> {
    while !park.empty() {
        let mut wrote = 0usize;
        for wt in park.pass() {
            // One pass runs every write that waits with the statement its own writer would have
            // used for it, in the order the chunk would have written it.
            let r = match &wt.write {
                defer::Write::Upsert(r) => insert_batch(
                    tx,
                    schema,
                    table,
                    layout,
                    std::slice::from_ref(r),
                    w,
                    true,
                    metrics,
                    gate,
                )
                .await
                .map(|()| true),
                defer::Write::Insert(r) => {
                    match insert_batch(
                        tx,
                        schema,
                        table,
                        layout,
                        std::slice::from_ref(r),
                        w,
                        false,
                        metrics,
                        gate,
                    )
                    .await
                    {
                        Ok(()) => Ok(true),
                        // The key turned out to be one the table holds under a collation-equal
                        // spelling after all: the same answer `insert_new_rows` gives it (#469).
                        Err(e) if crate::target::mysql::row_key_collision(layout, &e) => {
                            insert_rows_each(
                                tx,
                                schema,
                                table,
                                layout,
                                std::slice::from_ref(r),
                                w,
                                true,
                                metrics,
                                Some(park),
                                gate,
                            )
                            .await
                            .map(|()| true)
                        }
                        Err(e) => Err(e),
                    }
                }
                defer::Write::Move(m) => match key {
                    Some(key) => move_rows(
                        tx,
                        schema,
                        table,
                        layout,
                        key,
                        std::slice::from_ref(m),
                        w,
                        metrics,
                        park,
                        gate,
                    )
                    .await
                    .map(|n| n > 0),
                    None => move_rows_exact(
                        tx,
                        schema,
                        table,
                        layout,
                        std::slice::from_ref(m),
                        metrics,
                        park,
                        gate,
                    )
                    .await
                    .map(|n| n > 0),
                },
            };
            match r {
                Ok(true) => wrote += 1,
                // Already put back for the next pass (a refused row, or a move the writer parked).
                Ok(false) => {}
                Err(e) => {
                    if let Some(e) = park.wait(layout, wt.write, e) {
                        return Err(e);
                    }
                }
            }
        }
        if wrote == 0 {
            return Err(defer::Parked::first(park.pass()));
        }
    }
    Ok(())
}

/// Brings `table` in line with the already-converted new rows of a chunk, for the units in
/// `chunk` (all rows when `None`), writing only units whose rows differ. `new` comes from
/// [`prepare`] and is immutable ([`diff`] only reads it), so one chunk prepares once and every
/// target of the chunk shares it.
#[allow(clippy::too_many_arguments)] // apply_prepared: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub async fn apply_prepared(
    conn: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    chunk: Option<&UnitChunk>,
    new: &Prepared,
    w: &WriteOpts,
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<Applied> {
    let old = read_old(conn, schema, table, layout, w.kind, chunk, metrics).await?;
    let d = diff(layout, old, new);
    write_diff(
        conn,
        schema,
        table,
        layout,
        &d,
        w,
        metrics,
        &AtomicBool::new(false),
        gate,
    )
    .await
}

/// [`apply_prepared`] on a target connection of either family (the unsupervised refresh, M-02):
/// the MySQL arm is [`apply_prepared`] itself; the PostgreSQL arm is the same read-diff-write on
/// the target's own connection - [`crate::target::postgres::PgConn::read_old`], [`diff`],
/// [`crate::target::postgres::PgConn::write_tx`] - the shape `supervisor::write_once` already
/// uses for one op. One dispatch per chunk, never per row; the diff and the batches are the same
/// allocations the MySQL arm makes, so a PostgreSQL chunk costs what a MySQL one does.
#[allow(clippy::too_many_arguments)] // apply_prepared_on: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub async fn apply_prepared_on(
    conn: &mut crate::target::Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    plan: &ViewPlan,
    chunk: Option<&UnitChunk>,
    new: &Prepared,
    w: &WriteOpts,
    metrics: &Metrics,
    gate: Gate<'_>,
) -> Result<Applied> {
    let scoped = UnitChunk::scoped(plan, chunk.cloned());
    let chunk = scoped.as_ref();
    match conn {
        crate::target::Conn::Mysql(c) => {
            apply_prepared(c, schema, table, layout, chunk, new, w, metrics, gate).await
        }
        crate::target::Conn::Postgres(c) => {
            let old = c.read_old(schema, table, layout, chunk, metrics).await?;
            let d = diff(layout, old, new);
            if d.changed.is_empty() {
                // Nothing differs: no statement at all, as `write_diff` does for the MySQL family.
                return Ok(Applied {
                    unchanged: d.unchanged_rows,
                    ..Default::default()
                });
            }
            c.write_tx(
                schema,
                table,
                layout,
                &d,
                w,
                metrics,
                &AtomicBool::new(false),
                gate,
            )
            .await
        }
    }
}

/// Builds a chunk from arbitrary keys (sorted integers when possible).
pub(crate) fn keys_chunk(keys: &[Key]) -> UnitChunk {
    let ints: Option<Vec<i64>> = keys
        .iter()
        .map(|k| match &**k {
            [Datum::Int(i)] => Some(*i),
            _ => None,
        })
        .collect();
    match ints {
        Some(mut v) => {
            v.sort_unstable();
            v.dedup();
            UnitChunk::Ints(v)
        }
        None => UnitChunk::Keys(keys.to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;
    use std::sync::Arc;

    use super::*;
    use crate::analyze::{parse_definition, plan};
    use crate::catalog::{Column, TableInfo};

    fn col(name: &str, data_type: &str, column_type: &str, charset: Option<&str>) -> MvCol {
        MvCol {
            name: name.into(),
            src_name: name.into(),
            column_type: column_type.into(),
            data_type: data_type.into(),
            charset: charset.map(Into::into),
            collation: None,
            nullable: true,
        }
    }

    fn layout(cols: Vec<MvCol>, n_visible: usize, unit_pos: Vec<usize>, primary: bool) -> Layout {
        Layout {
            hidden: (0..cols.len() - n_visible).collect(),
            cols,
            n_visible,
            unit_pos,
            primary,
            lineage: Vec::new(),
            epoch: Vec::new(),
            reads: Default::default(),
            identity: Vec::new(),
            partial: Vec::new(),
            key_budget: crate::target::MY_KEY_BYTES,
            declared_unique: Vec::new(),
            unique_proof: Default::default(),
            decl_pk: None,
            union: None,
        }
    }

    /// Partial unit sets get an index of their own unless the unit index starts with them.
    #[test]
    fn partial_sets_are_indexed() {
        let cols = vec![
            col("g", "int", "int", None),
            col("o", "int", "int", None),
            col("v", "int", "int", None),
        ];
        let mut l = layout(cols, 3, vec![0, 1], true);
        l.partial = vec![vec![1], vec![0]];
        let sql = l.create_sql(Kind::Mysql, "s", "t");
        assert!(sql.contains("PRIMARY KEY (`g`, `o`)"), "{sql}");
        assert!(sql.contains("KEY `_lv_p0` (`o`)"), "{sql}");
        assert!(!sql.contains("_lv_p1"), "a prefix of the unit index: {sql}");
    }

    fn ev_plan(sql: &str) -> ViewPlan {
        let t = TableInfo {
            schema: "db".into(),
            name: "ev".into(),
            columns: vec![
                Column::simple("id", "int"),
                Column::simple("g", "int"),
                Column::new("ts", "timestamp", "timestamp(6)", None, None, None, false),
            ],
            pk: vec![0],
            unique_keys: vec![],
            cascades: vec![],
            is_view: false,
            view_bases: vec![],
        };
        let tables: HashMap<_, _> = [(("db".to_string(), "ev".to_string()), Arc::new(t))]
            .into_iter()
            .collect();
        plan(&parse_definition(sql).unwrap(), "db", &tables).unwrap()
    }

    /// [`ev_plan`] on the PostgreSQL profile (E3a): the plan a PostgreSQL source makes.
    fn ev_plan_pg(sql: &str) -> ViewPlan {
        let t = TableInfo {
            schema: "db".into(),
            name: "ev".into(),
            columns: vec![
                Column::simple("id", "int"),
                Column::simple("g", "int"),
                Column::new("ts", "timestamp", "timestamp", None, None, None, false),
            ],
            pk: vec![0],
            unique_keys: vec![],
            cascades: vec![],
            is_view: false,
            view_bases: vec![],
        };
        let tables: HashMap<_, _> = [(("db".to_string(), "ev".to_string()), Arc::new(t))]
            .into_iter()
            .collect();
        let def =
            crate::analyze::parse_definition_in(crate::dialect::Family::Postgres, sql).unwrap();
        plan(&def, "db", &tables).unwrap()
    }

    /// E3a: a PostgreSQL plan's layout reads no epoch (its `timestamptz` is exact text in a UTC
    /// session), and its build read is the plan's own whole-rows statement, read by position as
    /// each column's output text (E3b, `crate::pgsrc::read::text_read`) under the layout's names —
    /// no epoch, no requote, nothing MySQL's.
    #[test]
    fn a_postgres_layout_reads_no_epoch_and_its_build_read_wraps_the_plan() {
        let p = ev_plan_pg("CREATE VIEW v AS SELECT g, MAX(ts) AS mx, COUNT(*) FROM ev GROUP BY g");
        let cols = vec![
            col("g", "int", "int", None),
            col("mx", "timestamp", "timestamp", None),
            col("count", "bigint", "bigint", None),
        ];
        let l = layout_from(&p, cols).unwrap();
        assert!(l.epoch.is_empty(), "no epoch on a PostgreSQL plan");
        let rows = l.source_sql(None);
        assert!(!rows.contains("EXTRACT") && !rows.contains('`'), "{rows}");
        let read = crate::pgsrc::build::build_read_sql(&l, &p).unwrap();
        let item = |c: &str, label: &str| {
            format!(
                "CASE WHEN _lv_read.{c} IS NULL THEN NULL ELSE pg_catalog.format('%s', \
                 _lv_read.{c}) END AS \"{label}\""
            )
        };
        assert_eq!(
            read,
            format!(
                "SELECT {}, {}, {} FROM ({rows}) AS _lv_read(c1, c2, c3)",
                item("c1", "g"),
                item("c2", "mx"),
                item("c3", "count")
            )
        );
        // A plan of the other family is not this source's to read.
        let my = ev_plan("CREATE VIEW v AS SELECT g, COUNT(*) AS n FROM ev GROUP BY g");
        let lm = layout_from(
            &my,
            vec![
                col("g", "int", "int", None),
                col("n", "bigint", "bigint", None),
            ],
        )
        .unwrap();
        let e = crate::pgsrc::build::build_read_sql(&lm, &my).unwrap_err();
        assert!(e.to_string().contains("planned as Mysql SQL"), "{e:#}");
    }

    /// E3a: a fill over a PostgreSQL build read never asks its cursor for zero rows — the count is
    /// the rows of one insert batch, which is at least one whatever the batch setting says.
    #[test]
    fn a_postgres_fill_never_asks_for_zero_rows() {
        let l = layout(vec![col("id", "int", "int", None)], 1, vec![0], true);
        for batch in [0, 1, 5000] {
            let per = rows_per_insert(&l, batch);
            assert!(per >= 1, "batch {batch}: {per}");
            crate::pgsrc::build::ChunkRows::new(per).expect("a chunk");
        }
        assert!(crate::pgsrc::build::ChunkRows::new(0).is_err());
    }

    /// `l` with the reads of `p`.
    fn finished(l: &Layout, p: &ViewPlan) -> Layout {
        let mut l = l.clone();
        l.finish(p).unwrap();
        l
    }

    /// TIMESTAMP columns are read as `UNIX_TIMESTAMP` of their own expressions, in front of the
    /// plan's select list (never through a derived table), and the epochs replace the values.
    #[test]
    fn timestamp_columns_read_as_epochs() {
        let p =
            ev_plan("CREATE VIEW v AS SELECT g, MAX(ts) AS mx, COUNT(*) AS n FROM ev GROUP BY g");
        let cols = vec![
            col("g", "int", "int", None),
            col("mx", "timestamp", "timestamp(6)", None),
            col("n", "bigint", "bigint", None),
        ];
        let mut l = layout(cols, 3, vec![0], true);
        l.epoch = epoch_cols(&p, &l.cols, &[]);
        l.finish(&p).unwrap();
        assert_eq!(l.epoch, vec![1]);
        let plain = p.select_sql(&[], Some("(g) IN (1)"));
        let sql = l.source_sql(Some("(g) IN (1)"));
        assert_eq!(
            sql,
            format!(
                "SELECT UNIX_TIMESTAMP(MAX(ts)) AS `_lv_ts0`, {}",
                plain.strip_prefix("SELECT ").unwrap()
            )
        );
        assert_eq!(
            l.read_list(),
            "`g`, UNIX_TIMESTAMP(`mx`), `n`",
            "materialized rows: epochs in place"
        );
        // 2021-10-31 01:30:00.25 UTC, the second 02:30:00.25 in Europe/Berlin.
        let row = vec![
            Value::Bytes(b"1635643800.250000".to_vec()),
            Value::Int(7),
            Value::Date(2021, 10, 31, 2, 30, 0, 250_000),
            Value::Int(2),
        ];
        assert_eq!(
            l.normalize_source(row),
            vec![
                Value::Int(7),
                Value::Date(2021, 10, 31, 1, 30, 0, 250_000),
                Value::Int(2)
            ]
        );
        assert_eq!(
            l.normalize(vec![Value::Int(7), Value::Int(1635640200), Value::NULL]),
            vec![
                Value::Int(7),
                Value::Date(2021, 10, 31, 0, 30, 0, 0),
                Value::NULL
            ]
        );
        assert_eq!(
            l.normalize(vec![Value::Int(7), Value::Int(0), Value::NULL])[1],
            Value::Date(0, 0, 0, 0, 0, 0, 0),
            "zero TIMESTAMP"
        );

        // Hidden unit columns use the unit expression; select/join views the column itself.
        let p = ev_plan("CREATE VIEW v AS SELECT COUNT(*) AS n FROM ev GROUP BY ts");
        let cols = vec![
            col("n", "bigint", "bigint", None),
            col("_lv_u0", "timestamp", "timestamp(6)", None),
        ];
        assert_eq!(epoch_cols(&p, &cols, &[0]), vec![1]);
        let p = ev_plan("CREATE VIEW v AS SELECT id, ts FROM ev");
        let cols = vec![
            col("id", "int", "int", None),
            col("ts", "timestamp", "timestamp(6)", None),
        ];
        assert_eq!(epoch_cols(&p, &cols, &[]), vec![1]);
        // A TIMESTAMP lineage column has no known expression: no epochs at all.
        let cols = vec![
            col("id", "int", "int", None),
            col("ts", "timestamp", "timestamp(6)", None),
            col("_lv_a1_pk0", "timestamp", "timestamp", None),
        ];
        assert!(epoch_cols(&p, &cols, &[]).is_empty());
    }

    /// The family branch of the first build read (PR S3b): the MySQL arm is `source_sql`
    /// byte for byte — epochs and quoting and all — and the PostgreSQL arm is the plan's text
    /// requoted with every item cast to `text` and named by **this layout's own column names**:
    /// the labels are quoted (the server folds an unquoted alias, the layout keeps the case),
    /// and an item written without `AS` — which the unlabeled read refuses — takes its name from
    /// the layout. Epochs belong to the MySQL arm alone: a PostgreSQL source has no counterpart
    /// to read them through (D1).
    #[test]
    fn source_sql_family_labels_the_postgres_read_and_keeps_the_mysql_one() {
        // The MySQL arm: byte-identical to `source_sql`, epochs included.
        let p =
            ev_plan("CREATE VIEW v AS SELECT g, MAX(ts) AS mx, COUNT(*) AS n FROM ev GROUP BY g");
        let cols = vec![
            col("g", "int", "int", None),
            col("mx", "timestamp", "timestamp(6)", None),
            col("n", "bigint", "bigint", None),
        ];
        let mut l = layout(cols, 3, vec![0], true);
        l.epoch = epoch_cols(&p, &l.cols, &[]);
        l.finish(&p).unwrap();
        assert!(!l.epoch.is_empty(), "the fixture carries epochs");
        assert_eq!(
            l.source_sql_family(crate::dialect::Family::Mysql, &p, Some("(g) IN (1)"))
                .unwrap(),
            l.source_sql(Some("(g) IN (1)"))
        );
        let pg = l
            .source_sql_family(crate::dialect::Family::Postgres, &p, Some("(g) IN (1)"))
            .unwrap();
        assert!(
            !pg.contains("UNIX_TIMESTAMP"),
            "no epochs on the PostgreSQL read: {pg}"
        );
        for name in ["\"g\"", "\"mx\"", "\"n\""] {
            assert!(pg.contains(&format!("AS {name}")), "{pg}");
        }
        // The layout labels: a view whose second item is written without `AS` (its probe names
        // it from the source server). The unlabeled read refuses that item — the shape has no
        // name in the text — and the build read names it with the layout's column, quoted.
        let p = ev_plan("CREATE VIEW v AS SELECT id, g+1 FROM ev");
        let cols = vec![
            col("id", "int", "int", None),
            col("expr", "int", "int", None),
        ];
        let l = layout(cols, 2, vec![0], true);
        assert!(
            crate::dialect::postgres::source_select(&p.select_sql(&[], None), &[]).is_err(),
            "the plan's text carries an item with no name of its own"
        );
        let pg = l
            .source_sql_family(crate::dialect::Family::Postgres, &p, None)
            .unwrap();
        assert!(
            pg.contains(&format!(
                "({})::text AS \"expr\"",
                p.clauses().projection[1]
            )),
            "the layout names the item the plan left nameless: {pg}"
        );
    }

    #[test]
    fn lineage_columns_and_indexes() {
        let mut cols = vec![
            col("id", "int", "int", None),
            col("v", "varchar", "varchar(10)", Some("utf8mb4")),
            col("_lv_u0", "int", "int", None),
            col("_lv_a1_pk0", "int", "int", None),
            col("_lv_a1_pk1", "varchar", "varchar(20)", Some("utf8mb4")),
            col("_lv_a2_pk0", "bigint", "bigint", None),
        ];
        assert_eq!(lineage_keys(&cols, 3), Some(vec![vec![3, 4], vec![5]]));
        assert_eq!(lineage_keys(&cols, 6), Some(vec![]));
        assert_eq!(
            lineage_keys(&cols, 2),
            None,
            "a hidden unit column is no lineage column"
        );
        assert_eq!(lineage_col("_lv_a12_pk3"), Some((12, 3)));
        assert_eq!(lineage_col("_lv_a_pk0"), None);
        assert_eq!(lineage_col("_lv_u0"), None);
        let mut l = layout(cols.clone(), 2, vec![0], true);
        l.hidden = vec![];
        l.unit_pos = vec![0];
        l.lineage = vec![vec![3, 4], vec![5]];
        let sql = l.create_sql(Kind::Mysql, "s", "t");
        assert!(
            sql.contains("KEY `_lv_a1` (`_lv_a1_pk0`, `_lv_a1_pk1`)"),
            "{sql}"
        );
        assert!(sql.contains("KEY `_lv_a2` (`_lv_a2_pk0`)"), "{sql}");
        assert!(sql.contains("`_lv_a1_pk0` int NULL INVISIBLE"), "{sql}");
        // Out of order key columns are rejected.
        cols.swap(3, 4);
        assert_eq!(lineage_keys(&cols, 3), None);
    }

    /// Unit indexes within InnoDB's 3072-byte key limit.
    #[test]
    fn unit_index_fits_key_limits() {
        let l = layout(
            vec![
                col("k", "varchar", "varchar(768)", Some("utf8mb4")),
                col("v", "int", "int", None),
            ],
            2,
            vec![0],
            true,
        );
        assert!(l
            .create_sql(Kind::Mysql, "s", "t")
            .contains("PRIMARY KEY (`k`)"));
        let l = layout(
            vec![
                col("k", "varchar", "varchar(1000)", Some("utf8mb4")),
                col("v", "int", "int", None),
            ],
            2,
            vec![0],
            true,
        );
        let sql = l.create_sql(Kind::Mysql, "s", "t");
        assert!(!sql.contains("PRIMARY KEY"), "{sql}");
        assert!(sql.contains("KEY `_lv_unit` (`k`(768))"), "{sql}");
        assert!(sql.contains("`k` varchar(1000) NULL"), "{sql}");
        let texts: Vec<MvCol> = (1..=4)
            .map(|i| col(&format!("t{i}"), "text", "text", Some("utf8mb4")))
            .collect();
        let l = layout(texts, 4, vec![0, 1, 2, 3], false);
        let sql = l.create_sql(Kind::Mysql, "s", "t");
        assert!(
            sql.contains("KEY `_lv_unit` (`t1`(192), `t2`(192), `t3`(192), `t4`(192))"),
            "{sql}"
        );
        let l = layout(vec![col("j", "json", "json", None)], 1, vec![0], false);
        assert!(
            !l.create_sql(Kind::Mysql, "s", "t").contains("KEY"),
            "JSON units get no index"
        );
        assert!(!l.has_unit_index());
    }

    /// The diff compares JSON columns as stored: a DECIMAL computed into JSON is rewritten
    /// once, not on every refresh; JSON unit keys group by the stored value too.
    #[test]
    fn diff_compares_json_columns_as_stored() {
        let l = layout(
            vec![
                col("g", "int", "int", None),
                col("amts", "json", "json", None),
                col("k", "json", "json", None),
            ],
            3,
            vec![0, 2],
            true,
        );
        let row = |g: i64, amts: &str, k: &str| {
            vec![
                Value::Int(g),
                Value::Bytes(amts.as_bytes().to_vec()),
                Value::Bytes(k.as_bytes().to_vec()),
            ]
        };
        let source = vec![
            row(1, "[10.00, 20.50]", r#"{"x": 1.50}"#),
            row(2, "[3.25]", "[1, 2]"),
        ];
        let stored = vec![
            row(1, "[10.0, 20.5]", r#"{"x": 1.5}"#),
            row(2, "[3.25]", "[1, 2]"),
        ];
        let d = diff(&l, stored.clone(), &prepare(&l, source.clone()));
        assert!(d.changed.is_empty(), "rewrote equal units: {:?}", d.changed);
        // A real change of one unit rewrites that unit only.
        let mut changed = source.clone();
        changed[1] = row(2, "[3.26]", "[1, 2]");
        let d = diff(&l, stored.clone(), &prepare(&l, changed));
        assert_eq!(d.changed.len(), 1);
        assert_eq!(
            d.changed[0][1],
            Datum::Bytes(b"[1,2]".to_vec()),
            "the key binds as canonical JSON"
        );
        assert_eq!(
            d.inserts,
            vec![row(2, "[3.26]", "[1, 2]")],
            "inserts keep the source text"
        );
        // An integer becoming a double is a change of the stored value.
        let d = diff(
            &l,
            stored,
            &prepare(&l, vec![source[0].clone(), row(2, "[3.25]", "[1, 2.0]")]),
        );
        assert_eq!(d.changed.len(), 2, "old [1,2] and new [1,2.0] units");
    }

    /// Row keys: the unit's PRIMARY KEY, else `_lv_row` over the whole identity columns (it
    /// replaces `_lv_unit`, whose columns it starts with); none when a column cannot be indexed
    /// whole, the key is too long, or TIMESTAMPs are read in the session's time zone.
    #[test]
    fn row_keys_and_their_indexes() {
        let mut l = layout(
            vec![
                col("g", "int", "int", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        l.identity = vec![0];
        assert_eq!(l.row_key(), Some(&[0][..]));
        let sql = l.create_sql(Kind::Mysql, "s", "t");
        assert!(
            sql.contains("PRIMARY KEY (`g`)") && !sql.contains("UNIQUE"),
            "{sql}"
        );
        // Select/join view: unit + lineage columns.
        let mut l = layout(
            vec![
                col("id", "int", "int", None),
                col("v", "varchar", "varchar(10)", Some("utf8mb4")),
                col("_lv_a1_pk0", "int", "int", None),
                col("_lv_a2_pk0", "varchar", "varchar(20)", Some("utf8mb4")),
            ],
            2,
            vec![0],
            false,
        );
        l.hidden = vec![];
        l.lineage = vec![vec![2], vec![3]];
        l.identity = vec![0, 2, 3];
        assert_eq!(l.row_key(), Some(&[0, 2, 3][..]));
        let sql = l.create_sql(Kind::Mysql, "s", "t");
        assert!(
            sql.contains("UNIQUE KEY `_lv_row` (`id`, `_lv_a1_pk0`, `_lv_a2_pk0`)"),
            "{sql}"
        );
        assert!(
            !sql.contains("`_lv_unit`"),
            "_lv_row serves unit filters: {sql}"
        );
        assert!(sql.contains("KEY `_lv_a1` (`_lv_a1_pk0`)"), "{sql}");
        assert!(l.has_unit_index());
        // Nullable grouped keys (no PRIMARY KEY possible): `_lv_row` over the unit.
        let mut l = layout(
            vec![
                col("g", "varchar", "varchar(10)", Some("utf8mb4")),
                col("n", "int", "int", None),
            ],
            2,
            vec![0],
            false,
        );
        l.identity = vec![0];
        assert!(l
            .create_sql(Kind::Mysql, "s", "t")
            .contains("UNIQUE KEY `_lv_row` (`g`)"));
        // A column that can only be indexed by a prefix: no row key, `_lv_unit` stays.
        let mut l = layout(
            vec![
                col("k", "varchar", "varchar(1000)", Some("utf8mb4")),
                col("n", "int", "int", None),
            ],
            2,
            vec![0],
            false,
        );
        l.identity = vec![0];
        assert_eq!(l.row_key(), None);
        let sql = l.create_sql(Kind::Mysql, "s", "t");
        assert!(
            sql.contains("KEY `_lv_unit` (`k`(768))") && !sql.contains("UNIQUE"),
            "{sql}"
        );
        let mut l = layout(
            vec![
                col("t", "text", "text", Some("utf8mb4")),
                col("n", "int", "int", None),
            ],
            2,
            vec![0],
            false,
        );
        l.identity = vec![0];
        assert_eq!(l.row_key(), None);
        // TIMESTAMPs: only when read as epochs (exact UTC values).
        let mut l = layout(
            vec![
                col("ts", "timestamp", "timestamp(6)", None),
                col("n", "int", "int", None),
            ],
            2,
            vec![0],
            true,
        );
        l.identity = vec![0];
        assert_eq!(l.row_key(), None, "local TIMESTAMPs");
        assert!(l
            .create_sql(Kind::Mysql, "s", "t")
            .contains("PRIMARY KEY (`ts`)"));
        l.epoch = vec![0];
        assert_eq!(l.row_key(), Some(&[0][..]));
        // No identity: no row key.
        let l = layout(vec![col("v", "int", "int", None)], 1, vec![], false);
        assert_eq!(l.row_key(), None);
    }

    #[test]
    fn upsert_syntax_and_packet_limits() {
        let w = |v: &str, p: u64| {
            WriteOpts::for_server(Kind::Mysql, v, p, 500, DEFAULT_WRITE_BATCH_BYTES)
        };
        assert_eq!(w("8.4.11", 64 << 20).upsert, Upsert::RowAlias);
        assert_eq!(w("26.7.0", 64 << 20).upsert, Upsert::RowAlias);
        assert_eq!(w("8.0.19", 64 << 20).upsert, Upsert::RowAlias);
        assert_eq!(w("8.0.18-log", 64 << 20).upsert, Upsert::Values);
        assert_eq!(w("5.7.44", 64 << 20).upsert, Upsert::Values);
        assert_eq!(
            w("10.11.19-MariaDB-ubu2204-log", 16 << 20).upsert,
            Upsert::Values
        );
        assert_eq!(w("5.5.5-10.6.1-MariaDB", 16 << 20).upsert, Upsert::Values);
        assert_eq!(w("13.0.2-MariaDB", 16 << 20).upsert, Upsert::Values);
        assert_eq!(w("8.4.11", 64 << 20).batch_bytes, 4 << 20);
        assert_eq!(
            w("8.4.11", 1 << 20).batch_bytes,
            512 << 10,
            "half of max_allowed_packet"
        );
        assert_eq!(w("8.4.11", 1024).batch_bytes, 1024, "floor");
    }

    #[test]
    fn upsert_statements() {
        let l = layout(
            vec![
                col("g", "int", "int", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        assert_eq!(
            crate::target::insert_sql(Kind::Mysql, "s", "t", &l, 2, None, None),
            "INSERT INTO `s`.`t` (`g`, `n`) VALUES (?,?),(?,?)"
        );
        assert_eq!(
            crate::target::insert_sql(Kind::Mysql, "s", "t", &l, 1, Some(Upsert::RowAlias), None),
            "INSERT INTO `s`.`t` (`g`, `n`) VALUES (?,?) AS `_lv_new` \
             ON DUPLICATE KEY UPDATE `g` = `_lv_new`.`g`, `n` = `_lv_new`.`n`"
        );
        assert_eq!(
            crate::target::insert_sql(Kind::Mysql, "s", "t", &l, 1, Some(Upsert::Values), None),
            "INSERT INTO `s`.`t` (`g`, `n`) VALUES (?,?) \
             ON DUPLICATE KEY UPDATE `g` = VALUES(`g`), `n` = VALUES(`n`)"
        );
        assert!(
            crate::target::insert_sql(
                Kind::Mysql,
                "s",
                "_LV_NEW",
                &l,
                1,
                Some(Upsert::RowAlias),
                None
            )
            .contains("AS `_lv_new_`"),
            "the row alias differs from the table name"
        );
    }

    #[test]
    fn statement_batches_by_rows_and_bytes() {
        let sizes = [10usize, 10, 10, 50, 10, 200, 10];
        let lens = |b: Vec<&[usize]>| b.iter().map(|x| x.len()).collect::<Vec<_>>();
        assert_eq!(lens(batches(&sizes, 100, 1000, |&b| b)), vec![7]);
        assert_eq!(lens(batches(&sizes, 3, 1000, |&b| b)), vec![3, 3, 1]);
        assert_eq!(
            lens(batches(&sizes, 100, 60, |&b| b)),
            vec![3, 2, 1, 1],
            "a big item alone"
        );
        assert_eq!(lens(batches(&sizes, 100, 1, |&b| b)), vec![1; 7]);
        assert!(batches::<usize>(&[], 10, 10, |&b| b).is_empty());
        let total: usize = batches(&sizes, 2, 25, |&b| b).iter().map(|b| b.len()).sum();
        assert_eq!(total, sizes.len(), "every item exactly once");
    }

    /// The row-level diff of upserting layouts: unchanged rows and units are never written, a
    /// changed row is one upsert, vanished rows are deleted by key, keys with a NULL are deleted
    /// and inserted again, rows move between units and units grow and shrink.
    #[test]
    fn row_level_diffs() {
        // An SPJ layout: unit `id`, value `v`, lineage `_lv_a1_pk0` (NULL: LEFT JOIN unmatched).
        let mut l = layout(
            vec![
                col("id", "int", "int", None),
                col("v", "varchar", "varchar(10)", Some("utf8mb4")),
                col("_lv_a1_pk0", "int", "int", None),
            ],
            2,
            vec![0],
            false,
        );
        l.hidden = vec![];
        l.lineage = vec![vec![2]];
        l.identity = vec![0, 2];
        assert!(l.row_key().is_some());
        let r = |id: i64, v: &str, a: Option<i64>| {
            vec![
                Value::Int(id),
                Value::Bytes(v.as_bytes().to_vec()),
                a.map(Value::Int).unwrap_or(Value::NULL),
            ]
        };
        let k = |id: i64, a: Option<i64>| -> Key {
            Box::new([Datum::Int(id), a.map(Datum::Int).unwrap_or(Datum::Null)])
        };
        let old = vec![
            r(1, "a", Some(10)),
            r(1, "b", Some(11)),
            r(1, "c", Some(12)),
            r(2, "x", None),
            r(3, "y", Some(30)),
        ];
        let sorted = |mut v: Vec<Key>| {
            v.sort();
            v
        };
        // Nothing changed: nothing written.
        let d = diff(&l, old.clone(), &prepare(&l, old.clone()));
        assert!(d.changed.is_empty() && d.inserts.is_empty() && d.delete_keys.is_empty());
        // One row of a 3-row unit changes: one upsert, no delete, unit counted once.
        let mut new = old.clone();
        new[1] = r(1, "B", Some(11));
        let d = diff(&l, old.clone(), &prepare(&l, new));
        assert!(!d.by_unit);
        assert_eq!(d.changed.len(), 1);
        assert_eq!(d.inserts, vec![r(1, "B", Some(11))]);
        assert!(d.delete_keys.is_empty());
        assert_eq!(d.deleted_rows, 0);
        // Row kinds: the changed row replaces its old one in place, the other rows are equal
        // (the unit's two other rows, units 2 and 3).
        assert_eq!((d.updated_rows, d.unchanged_rows), (1, 4));
        // The unit shrinks (12 vanishes) and grows (13 appears); unit 3 vanishes entirely. The
        // vanished keys are deleted after the upserts (`delete_vanished`, #399), never before.
        let new = vec![
            r(1, "a", Some(10)),
            r(1, "b", Some(11)),
            r(1, "d", Some(13)),
            r(2, "x", None),
        ];
        let d = diff(&l, old.clone(), &prepare(&l, new));
        assert_eq!(d.changed.len(), 2);
        assert_eq!(d.inserts, vec![r(1, "d", Some(13))]);
        assert!(d.delete_keys.is_empty());
        assert_eq!(
            sorted(d.delete_vanished),
            vec![k(1, Some(12)), k(3, Some(30))]
        );
        assert_eq!(d.deleted_rows, 2);
        // A row with a NULL in its key changes: the old row is deleted before the upsert (a
        // NULL never conflicts in a unique index, so the upsert cannot replace it).
        let mut new = old.clone();
        new[3] = r(2, "X", None);
        let d = diff(&l, old.clone(), &prepare(&l, new));
        assert_eq!(d.delete_keys, vec![k(2, None)]);
        assert!(d.delete_vanished.is_empty());
        assert_eq!(d.inserts, vec![r(2, "X", None)]);
        assert_eq!(d.deleted_rows, 1);
        // The unmatched row gets a match: its NULL-key row vanishes (the new row carries a
        // different key) and is deleted after the upsert of the new key.
        let mut new = old.clone();
        new[3] = r(2, "x", Some(20));
        let d = diff(&l, old.clone(), &prepare(&l, new));
        assert!(d.delete_keys.is_empty());
        assert_eq!(d.delete_vanished, vec![k(2, None)]);
        assert_eq!(d.inserts, vec![r(2, "x", Some(20))]);
        // A row moves from unit 3 to unit 1 (another unit's lineage now): both units change;
        // the moved-away key of unit 3 vanishes and is deleted after the upsert.
        let mut new = old.clone();
        new[4] = r(1, "y", Some(30));
        let d = diff(&l, old.clone(), &prepare(&l, new));
        assert_eq!(d.changed.len(), 2);
        assert!(d.delete_keys.is_empty());
        assert_eq!(d.delete_vanished, vec![k(3, Some(30))]);
        assert_eq!(d.inserts, vec![r(1, "y", Some(30))]);
        // A collation-equal key with other bytes is a different key: the old one vanishes and
        // is deleted after the upsert of the new one (`delete_vanished`, #399); its byte-exact
        // match keeps the new row (see `delete_vanished_keys`).
        let mut l2 = layout(
            vec![
                col("g", "varchar", "varchar(10)", Some("utf8mb4")),
                col("n", "int", "int", None),
            ],
            2,
            vec![0],
            true,
        );
        l2.identity = vec![0];
        let g = |s: &str, n: i64| vec![Value::Bytes(s.as_bytes().to_vec()), Value::Int(n)];
        let d = diff(&l2, vec![g("a", 1)], &prepare(&l2, vec![g("A", 1)]));
        assert!(d.delete_keys.is_empty());
        assert_eq!(
            d.delete_vanished,
            vec![Key::from([Datum::Bytes(b"a".to_vec())])]
        );
        assert_eq!(d.inserts, vec![g("A", 1)]);
        // A key the table holds twice and a new row carries once: the copies are deleted before
        // the upsert (one statement cannot clear them and keep the upsert's row).
        let dup = || vec![g("k", 1), g("k", 2)];
        let d = diff(&l2, dup(), &prepare(&l2, vec![g("k", 3)]));
        assert_eq!(
            d.delete_keys,
            vec![Key::from([Datum::Bytes(b"k".to_vec())])]
        );
        assert!(d.delete_vanished.is_empty());
        assert_eq!(d.inserts, vec![g("k", 3)]);
        assert_eq!(d.deleted_rows, 2);
        // A key deleted and re-inserted in one chunk (its value changes, the key stays): the
        // upsert keeps the row, nothing deletes it — mid-write the unit never stands empty.
        let d = diff(&l2, vec![g("k", 1)], &prepare(&l2, vec![g("k", 2)]));
        assert!(d.delete_keys.is_empty() && d.delete_vanished.is_empty());
        assert_eq!(d.inserts, vec![g("k", 2)]);
        assert_eq!((d.updated_rows, d.deleted_rows), (1, 0));
        // Rows sharing a key with a NULL are legal (NULLs never conflict) and inserted as they are.
        let d = diff(
            &l,
            vec![],
            &prepare(&l, vec![r(5, "a", None), r(5, "b", None)]),
        );
        assert_eq!(d.inserts.len(), 2);
        // Without a row key the changed unit is rewritten as a multiset (#399): the old copy
        // equal to the new one is left alone, so one row goes and one comes, not three and three.
        let mut l3 = l.clone();
        l3.identity = vec![];
        let mut new = old.clone();
        new[1] = r(1, "B", Some(11));
        let d = diff(&l3, old.clone(), &prepare(&l3, new));
        assert!(d.by_unit && d.delete_keys.is_empty() && d.delete_rows.len() == 1);
        assert_eq!((d.inserts.len(), d.deleted_rows), (1, 1));
        assert_eq!(
            d.delete_rows[0].copies, 1,
            "one copy of the old row value goes"
        );
    }

    /// The writes of a planned diff (a declared UNIQUE, #650) across all its groups: the upserts,
    /// the plain INSERTs, the moves, and every key it deletes (moved-away keys included), each
    /// sorted.
    type Flat = (Vec<Vec<Value>>, Vec<Vec<Value>>, Vec<Move>, Vec<Key>);
    fn flat(d: &Diff) -> Flat {
        let mut f: Flat = Default::default();
        for g in d.groups() {
            f.0.extend(g.inserts.iter().cloned());
            f.1.extend(g.inserts_new.iter().cloned());
            f.2.extend(g.moves.iter().cloned());
            f.3.extend(g.delete_keys.iter().cloned());
            f.3.extend(g.delete_vanished.iter().cloned());
            f.3.extend(g.moves.iter().map(|m| m.from.clone()));
        }
        let by = |r: &Vec<Value>| format!("{r:?}");
        f.0.sort_by_key(by);
        f.1.sort_by_key(by);
        f.3.sort();
        f
    }

    /// A diff's two delete categories, each sorted across all its groups: the keys it deletes by
    /// row key (`delete_keys`, one statement per key chunk) and the keys it deletes as vanished
    /// (`delete_vanished`, one statement per exact value). They render different SQL, so a table
    /// that gets main's diff must get each of these lists, not only their union.
    fn by_category(d: &Diff) -> (Vec<Key>, Vec<Key>) {
        let mut g: (Vec<Key>, Vec<Key>) = Default::default();
        for s in d.groups() {
            g.0.extend(s.delete_keys.iter().cloned());
            g.1.extend(s.delete_vanished.iter().cloned());
        }
        g.0.sort();
        g.1.sort();
        g
    }

    fn unique(name: &str, pos: &[usize]) -> Vec<UniqueCols> {
        vec![UniqueCols {
            name: name.into(),
            pos: pos.to_vec(),
        }]
    }

    /// A layout that declares more than one UNIQUE (`(name, columns)` per entry): the plan runs
    /// over the list and merges the edges of its indexes (see [`order`]).
    fn uniques(list: &[(&str, &[usize])]) -> Vec<UniqueCols> {
        list.iter()
            .map(|(n, p)| UniqueCols {
                name: (*n).into(),
                pos: p.to_vec(),
            })
            .collect()
    }

    /// #278, #463 (owner 2026-12-02: "for data, upsert + delete"): a declared UNIQUE changes
    /// where a diff's new rows go and in which order, never what is written — those whose key the
    /// table holds once, without a NULL, stay upserts; every other row (a new key, a key with a
    /// NULL, a key held twice: the table does not hold it when the row is written) is a plain
    /// INSERT of the MySQL family, or, re-keyed within its unit while it keeps a unique value, a
    /// move of its old row (#650). The rows written, each delete category and the counts are
    /// main's. And a table without one gets main's diff exactly: no plain INSERT, no move, one
    /// group, so the writers send main's statements.
    #[test]
    fn a_declared_unique_takes_only_new_keys_off_the_upsert() {
        let mut l = layout(
            vec![
                col("id", "int", "int", None),
                col("v", "varchar", "varchar(10)", Some("utf8mb4")),
                col("_lv_a1_pk0", "int", "int", None),
            ],
            2,
            vec![0],
            false,
        );
        l.hidden = vec![];
        l.lineage = vec![vec![2]];
        l.identity = vec![0, 2];
        let r = |id: i64, v: &str, a: Option<i64>| {
            vec![
                Value::Int(id),
                Value::Bytes(v.as_bytes().to_vec()),
                a.map(Value::Int).unwrap_or(Value::NULL),
            ]
        };
        let k = |id: i64, a: Option<i64>| -> Key {
            Box::new([Datum::Int(id), a.map(Datum::Int).unwrap_or(Datum::Null)])
        };
        let old = vec![
            r(1, "a", Some(10)),
            r(1, "b", Some(11)),
            r(2, "x", None),
            r(3, "y", Some(30)),
        ];
        let with = |i: usize, row: Vec<Value>| {
            let mut v = old.clone();
            v[i] = row;
            v
        };
        let mut u = l.clone();
        u.declared_unique = unique("u_v", &[1]);
        let mv = |from: Key, row: Vec<Value>| Move { from, row };
        // (new rows, the upserts, the plain INSERTs, the moves) with a declared UNIQUE over `v`.
        let cases = [
            // A row replaced in place: its key is in the table, the upsert updates its own row.
            (
                with(1, r(1, "B", Some(11))),
                vec![r(1, "B", Some(11))],
                vec![],
                vec![],
            ),
            // The unit's row key changes (11 -> 13) while the value stays: the old row moves.
            (
                with(1, r(1, "b", Some(13))),
                vec![],
                vec![],
                vec![mv(k(1, Some(11)), r(1, "b", Some(13)))],
            ),
            // A key with a NULL: its old row goes first, the new one finds no row to update.
            (
                with(2, r(2, "X", None)),
                vec![],
                vec![r(2, "X", None)],
                vec![],
            ),
            // A row moving to another unit is a new key there, written once the old one is gone.
            (
                with(3, r(1, "y", Some(30))),
                vec![],
                vec![r(1, "y", Some(30))],
                vec![],
            ),
            // Both at once, each where it belongs.
            (
                vec![
                    r(1, "A", Some(10)),
                    r(1, "b", Some(12)),
                    r(2, "x", None),
                    r(3, "y", Some(30)),
                ],
                vec![r(1, "A", Some(10))],
                vec![],
                vec![mv(k(1, Some(11)), r(1, "b", Some(12)))],
            ),
        ];
        for (new, upserts, plain, moves) in cases {
            let main = diff(&l, old.clone(), &prepare(&l, new.clone()));
            let d = diff(&u, old.clone(), &prepare(&u, new.clone()));
            assert!(
                main.inserts_new.is_empty() && main.moves.is_empty() && main.later.is_empty(),
                "no declared UNIQUE: main's diff"
            );
            let (ups, ins, mvs, gone) = flat(&d);
            assert_eq!((&ups, &ins, &mvs), (&upserts, &plain, &moves));
            let moved = !mvs.is_empty();
            let mut all = [ups, ins, mvs.into_iter().map(|m| m.row).collect()].concat();
            all.sort_by_key(|r| format!("{r:?}"));
            let mut want = main.inserts.clone();
            want.sort_by_key(|r| format!("{r:?}"));
            assert_eq!(all, want, "the same rows are written");
            // The two delete categories render different SQL (`delete_keys` deletes a key,
            // `delete_vanished` an exact value), so the table with no declaration is compared
            // category by category, as before #650: its diff must be main's, not only its union.
            // The declared UNIQUE is compared by its union, because a move is the one case where
            // the planner legitimately differs: it renames the old row instead of deleting it, so
            // the moved-away key stands in `moves` (pinned above) and in neither delete category,
            // where standing in both would delete the row twice.
            if moved {
                let mut main_gone =
                    [main.delete_keys.clone(), main.delete_vanished.clone()].concat();
                main_gone.sort();
                assert_eq!(gone, main_gone, "the same keys are deleted");
            } else {
                let (keys, vanished) = by_category(&d);
                let (main_keys, main_vanished) = by_category(&main);
                assert_eq!(keys, main_keys, "the same keys deleted by key");
                assert_eq!(vanished, main_vanished, "the same keys deleted as vanished");
            }
            assert_eq!(d.changed, main.changed);
            assert_eq!(
                (d.deleted_rows, d.updated_rows, d.unchanged_rows),
                (main.deleted_rows, main.updated_rows, main.unchanged_rows)
            );
            assert!(d.cycle.is_none());
        }
        // A key the table holds twice: its copies go first, so its new row is a plain INSERT.
        let mut l2 = layout(
            vec![
                col("g", "varchar", "varchar(10)", Some("utf8mb4")),
                col("n", "int", "int", None),
            ],
            2,
            vec![0],
            true,
        );
        l2.identity = vec![0];
        l2.declared_unique = unique("u_n", &[1]);
        let g = |s: &str, n: i64| vec![Value::Bytes(s.as_bytes().to_vec()), Value::Int(n)];
        let d = diff(
            &l2,
            vec![g("k", 1), g("k", 2)],
            &prepare(&l2, vec![g("k", 3)]),
        );
        assert_eq!(d.delete_keys.len(), 1);
        assert!(d.inserts.is_empty() && d.later.is_empty());
        assert_eq!(d.inserts_new, vec![g("k", 3)]);
    }

    /// #650: the write order of a table with a declared UNIQUE keeps every unique value free
    /// before a row takes it, without a transaction. A single-table view keyed by `id` (PRIMARY
    /// KEY) with `UNIQUE (status, grp)`, and the join view of `row_level_diffs` (`_lv_row` over the
    /// unit and the LEFT JOIN's lineage) with `UNIQUE (v)`:
    /// (a) the evidence's shape — the LEFT JOIN of a row finds its match (NULL lineage -> 30) or
    ///     loses it, the row keeps its value: the old row is moved in place, one statement, the
    ///     value never has two holders and the unit never loses its row (#399);
    /// (b) the unit itself re-keyed (`id` 4 -> 40), and a value handed from a deleted row to an
    ///     inserted one: the delete goes first, the insert in the next group;
    /// (c) in-place upserts passing a value along a chain against the key order: one group per
    ///     link, the freeing row first;
    /// (d) a unit that loses a row whose value another unit takes, while it gains a row: its new
    ///     row, then its vanished row (#399), then the other unit's insert;
    /// (e) a value that only changes case between two rows is the same value to a `_ci` column;
    /// (f) a swap is a cycle: named, with both rows and both values, and written in the one
    ///     order (the server refuses it and the index is retired with that ERROR);
    /// (g) a row that takes a value from a vanishing row of its own unit, which must stay until
    ///     that row is written (#399), is a cycle too, named as such.
    #[test]
    fn a_declared_unique_orders_frees_before_takes() {
        let mut s = layout(
            vec![
                col("id", "int", "int", None),
                col("grp", "int", "int", None),
                col("status", "varchar", "varchar(10)", Some("utf8mb4")),
            ],
            3,
            vec![0],
            true,
        );
        s.identity = vec![0];
        s.declared_unique = unique("u_status_grp", &[2, 1]);
        let e = |id: i64, grp: i64, st: &str| {
            vec![
                Value::Int(id),
                Value::Int(grp),
                Value::Bytes(st.as_bytes().to_vec()),
            ]
        };
        let one = |id: i64| -> Key { Box::new([Datum::Int(id)]) };
        let corpus = || {
            vec![
                e(10, 1, "new"),
                e(11, 1, "paid"),
                e(12, 2, "new"),
                e(13, 3, "paid"),
            ]
        };
        let run =
            |l: &Layout, old: Vec<Vec<Value>>, new: Vec<Vec<Value>>| diff(l, old, &prepare(l, new));
        // (a) the join shape: (3, NULL) -> (3, 30) and (1, 10) -> (1, NULL), values kept.
        let mut j = layout(
            vec![
                col("id", "int", "int", None),
                col("v", "varchar", "varchar(10)", Some("utf8mb4")),
                col("_lv_a1_pk0", "int", "int", None),
            ],
            2,
            vec![0],
            false,
        );
        j.hidden = vec![];
        j.lineage = vec![vec![2]];
        j.identity = vec![0, 2];
        j.declared_unique = unique("u_v", &[1]);
        let r = |id: i64, v: &str, a: Option<i64>| {
            vec![
                Value::Int(id),
                Value::Bytes(v.as_bytes().to_vec()),
                a.map(Value::Int).unwrap_or(Value::NULL),
            ]
        };
        let k = |id: i64, a: Option<i64>| -> Key {
            Box::new([Datum::Int(id), a.map(Datum::Int).unwrap_or(Datum::Null)])
        };
        let d = run(
            &j,
            vec![r(1, "c1", Some(10)), r(3, "c3", None)],
            vec![r(1, "c1", None), r(3, "c3", Some(30))],
        );
        assert_eq!(
            d.moves,
            vec![
                Move {
                    from: k(1, Some(10)),
                    row: r(1, "c1", None)
                },
                Move {
                    from: k(3, None),
                    row: r(3, "c3", Some(30))
                },
            ]
        );
        assert!(d.inserts.is_empty() && d.inserts_new.is_empty());
        assert!(d.delete_keys.is_empty() && d.delete_vanished.is_empty());
        assert!(d.later.is_empty() && d.cycle.is_none());
        assert_eq!((d.deleted_rows, d.rows_written()), (2, 2));
        // (b) `id` 11 -> 40 and 12 deleted while 50 takes its ('new', 2), one chunk.
        let mut new = corpus();
        new[1] = e(40, 1, "paid");
        new[2] = e(50, 2, "new");
        let d = run(&s, corpus(), new);
        assert_eq!(d.delete_vanished, vec![one(11), one(12)]);
        assert!(d.inserts_new.is_empty() && d.moves.is_empty());
        assert_eq!(d.later.len(), 1);
        assert_eq!(
            d.later[0].inserts_new,
            vec![e(40, 1, "paid"), e(50, 2, "new")]
        );
        assert!(d.cycle.is_none());
        // (c) 10 takes ('paid', 1) from 11, 11 takes ('paid', 3) from 13, 13 takes ('gone', 3):
        // against the key order, so 13, then 11, then 10.
        let new = vec![
            e(10, 1, "paid"),
            e(11, 3, "paid"),
            e(12, 2, "new"),
            e(13, 3, "gone"),
        ];
        let d = run(&s, corpus(), new);
        assert_eq!(d.inserts, vec![e(13, 3, "gone")]);
        assert_eq!(d.later.len(), 2);
        assert_eq!(d.later[0].inserts, vec![e(11, 3, "paid")]);
        assert_eq!(d.later[1].inserts, vec![e(10, 1, "paid")]);
        assert!(d.cycle.is_none());
        // The same chain in the key order needs no second group.
        let new = vec![
            e(10, 9, "new"),
            e(11, 1, "new"),
            e(12, 2, "new"),
            e(13, 3, "paid"),
        ];
        let d = run(&s, corpus(), new);
        assert!(d.later.is_empty(), "{:?}", d.later);
        // (d) unit 1 loses (1, 11) holding 'b' and gains (1, 12) 'z'; unit 2 takes 'b'.
        let d = run(
            &j,
            vec![r(1, "a", Some(10)), r(1, "b", Some(11))],
            vec![
                r(1, "a", Some(10)),
                r(1, "z", Some(12)),
                r(2, "b", Some(20)),
            ],
        );
        assert_eq!(d.inserts_new, vec![r(1, "z", Some(12))]);
        assert_eq!(d.delete_vanished, vec![k(1, Some(11))]);
        assert_eq!(d.later.len(), 1);
        assert_eq!(d.later[0].inserts_new, vec![r(2, "b", Some(20))]);
        // (e) 'NEW' freed by 12, 'new' taken by 14 on a `_ci` column: one value.
        let mut new = corpus();
        new[2] = e(14, 2, "new");
        let mut old = corpus();
        old[2] = e(12, 2, "NEW");
        let d = run(&s, old, new);
        assert_eq!(d.delete_vanished, vec![one(12)]);
        assert_eq!(d.later.len(), 1);
        assert_eq!(d.later[0].inserts_new, vec![e(14, 2, "new")]);
        // (f) 10 and 11 swap ('new', 1) and ('paid', 1).
        let mut new = corpus();
        new[0] = e(10, 1, "paid");
        new[1] = e(11, 1, "new");
        let d = run(&s, corpus(), new);
        let c = d.cycle.as_ref().expect("a swap is a cycle").0.clone();
        for w in [
            "rows (10) and (11) swap",
            "`u_status_grp`",
            "row (10) takes ('paid', 1), which row (11) still holds",
            "row (11) takes ('new', 1), which row (10) still holds",
            "without a transaction",
        ] {
            assert!(c.contains(w), "{w:?} not in {c}");
        }
        assert_eq!(d.inserts, vec![e(10, 1, "paid"), e(11, 1, "new")]);
        assert!(d.later.is_empty());
        // (g) unit 1: (1, 10) changes 'a' -> 'b' in place while (1, 11), which holds 'b', vanishes.
        let d = run(
            &j,
            vec![r(1, "a", Some(10)), r(1, "b", Some(11))],
            vec![r(1, "b", Some(10))],
        );
        let c = d.cycle.as_ref().expect("a #399 hold in a cycle").0.clone();
        assert!(c.contains("round in a cycle"), "{c}");
        assert!(
            c.contains("row (1, 10) takes ('b'), which row (1, 11) still holds"),
            "{c}"
        );
        assert!(c.contains("row (1, 11) of the same unit stays"), "{c}");
        assert_eq!(d.inserts, vec![r(1, "b", Some(10))]);
        assert_eq!(d.delete_vanished, vec![k(1, Some(11))]);
        // No declared UNIQUE: none of this, ever.
        let mut plain = s.clone();
        plain.declared_unique.clear();
        let mut new = corpus();
        new[0] = e(10, 1, "paid");
        new[1] = e(11, 1, "new");
        let d = run(&plain, corpus(), new);
        assert!(d.cycle.is_none() && d.later.is_empty() && d.moves.is_empty());
    }

    /// #650 — the evidence's own shape: a keyless view (a LEFT JOIN traced by the unit, so its rows
    /// have no row key, #399 writes a unit's new row values before it deletes its old ones) with
    /// `UNIQUE (code, part)`, the main table's own unique key:
    /// (a) a row whose joined columns change (the LEFT JOIN finds its match, loses it, or the
    ///     joined row is replaced) keeps its unique value: before #650 the new row value was
    ///     inserted while the old one still held it; now the old row is moved in place, one
    ///     statement, never both copies at once — the same counts as main's diff;
    /// (b) a value handed from a deleted unit to a new one: the delete first, the insert in the
    ///     next group;
    /// (c) two units that exchange their unique values: the swap, named with both rows;
    /// (d) a value that only changes case is the same value to a `_ci` column;
    /// and without the declaration the keyless diff is main's, to the statement.
    #[test]
    fn a_declared_unique_orders_a_keyless_chunk() {
        let mut l = layout(
            vec![
                col("id", "int", "int", None),
                col("code", "varchar", "varchar(16)", Some("utf8mb4")),
                col("part", "int", "int", None),
                col("note", "varchar", "varchar(16)", Some("utf8mb4")),
            ],
            4,
            vec![0],
            false,
        );
        l.identity = vec![];
        let mut u = l.clone();
        u.declared_unique = unique("u_code_part", &[1, 2]);
        let r = |id: i64, code: &str, part: i64, note: Option<&str>| {
            vec![
                Value::Int(id),
                Value::Bytes(code.as_bytes().to_vec()),
                Value::Int(part),
                note.map_or(Value::NULL, |n| Value::Bytes(n.as_bytes().to_vec())),
            ]
        };
        let datums = |v: &[Value]| -> Key { to_datums(&u, v).into_boxed_slice() };
        let run =
            |l: &Layout, old: Vec<Vec<Value>>, new: Vec<Vec<Value>>| diff(l, old, &prepare(l, new));
        let old = vec![
            r(1, "c1", 1, Some("n10")),
            r(2, "c2", 1, Some("n20")),
            r(3, "c3", 1, None),
        ];
        // (a) 3 finds its match, 1 loses it, 2's joined row is replaced: three moves.
        let new = vec![
            r(1, "c1", 1, None),
            r(2, "c2", 1, Some("n21")),
            r(3, "c3", 1, Some("n30")),
        ];
        let d = run(&u, old.clone(), new.clone());
        let main = run(&l, old.clone(), new.clone());
        assert!(d.by_unit && d.inserts.is_empty() && d.delete_rows.is_empty());
        assert_eq!(
            d.moves,
            (0..3)
                .map(|i| Move {
                    from: datums(&old[i]),
                    row: new[i].clone(),
                })
                .collect::<Vec<_>>()
        );
        assert!(d.later.is_empty() && d.cycle.is_none());
        assert_eq!(main.inserts.len(), 3, "main inserted the new copies first");
        assert_eq!(
            (
                d.deleted_rows,
                d.rows_written(),
                d.unchanged_rows,
                &d.changed
            ),
            (
                main.deleted_rows,
                main.inserts.len() as u64,
                main.unchanged_rows,
                &main.changed
            )
        );
        // (b) unit 2 is deleted while unit 50 takes its ('c2', 1).
        let d = run(
            &u,
            old.clone(),
            vec![old[0].clone(), r(50, "c2", 1, None), old[2].clone()],
        );
        assert!(d.inserts.is_empty() && d.moves.is_empty());
        assert_eq!(d.delete_rows.len(), 1);
        assert_eq!(d.delete_rows[0].row, datums(&old[1]).to_vec());
        assert_eq!(d.later.len(), 1);
        assert_eq!(d.later[0].inserts, vec![r(50, "c2", 1, None)]);
        assert!(d.cycle.is_none());
        // (c) units 1 and 2 exchange ('c1', 1) and ('c2', 1).
        let d = run(
            &u,
            old.clone(),
            vec![
                r(1, "c2", 1, Some("n10")),
                r(2, "c1", 1, Some("n20")),
                old[2].clone(),
            ],
        );
        let c = d.cycle.as_ref().expect("a swap is a cycle").0.clone();
        for w in [
            "rows (1, 'c1', 1, 'n10') and (2, 'c2', 1, 'n20') swap",
            "`u_code_part`",
            "takes ('c2', 1), which row (2, 'c2', 1, 'n20') still holds",
            "without a transaction",
        ] {
            assert!(c.contains(w), "{w:?} not in {c}");
        }
        // (d) 'C3' freed by unit 3, 'c3' taken by unit 4 on a `_ci` column: one value.
        let mut was = old.clone();
        was[2] = r(3, "C3", 1, None);
        let d = run(
            &u,
            was,
            vec![old[0].clone(), old[1].clone(), r(4, "c3", 1, None)],
        );
        assert_eq!(d.delete_rows.len(), 1);
        assert_eq!(d.later.len(), 1);
        assert_eq!(d.later[0].inserts, vec![r(4, "c3", 1, None)]);
        // No declaration: main's keyless diff.
        let d = run(&l, old.clone(), new);
        assert!(d.moves.is_empty() && d.later.is_empty() && d.cycle.is_none());
        assert_eq!((d.inserts.len(), d.delete_rows.len()), (3, 3));
    }

    /// #652 r4 (guard R4) — more than one declared UNIQUE. The plan runs per index and merges the
    /// edges ([`order::frees_before_takes`] runs once per declaration, over a per-index
    /// frees/takes map), which nothing above reaches: every case there declares one index. A view
    /// keyed by `id` with `UNIQUE (a)` and `UNIQUE (b)`:
    /// (a) one hand-off chain that runs through both indexes — 12 frees on `u_a` for 11, 11 frees
    ///     on `u_b` for 10 — which needs a group per link, where each index alone needs one;
    /// (b) two edges that close a cycle no single index holds, named with both index names, and
    ///     written in the one order like every cycle;
    /// (c) a re-keyed row that keeps its value on one index and changes it on the other: the
    ///     pairing that makes it one UPDATE of its old row comes from the first index, the order
    ///     that frees the value it gives up comes from the second.
    /// The same rows over a layout that declares only one of the two show what each index does on
    /// its own: the chain stops at two groups, the cycle is no cycle at all, and the row that
    /// pairs on one index is no move at all for the other.
    #[test]
    fn a_declared_unique_merges_the_edges_of_two_declared_indexes() {
        let mut l = layout(
            vec![
                col("id", "int", "int", None),
                col("a", "varchar", "varchar(10)", Some("utf8mb4")),
                col("b", "varchar", "varchar(10)", Some("utf8mb4")),
            ],
            3,
            vec![0],
            true,
        );
        l.identity = vec![0];
        let row = |id: i64, a: &str, b: &str| {
            vec![
                Value::Int(id),
                Value::Bytes(a.as_bytes().to_vec()),
                Value::Bytes(b.as_bytes().to_vec()),
            ]
        };
        let run = |decl: Vec<UniqueCols>, old: Vec<Vec<Value>>, new: Vec<Vec<Value>>| {
            let mut l = l.clone();
            l.declared_unique = decl;
            diff(&l, old, &prepare(&l, new))
        };
        let u_a = uniques(&[("u_a", &[1][..])]);
        let u_b = uniques(&[("u_b", &[2][..])]);
        let both = uniques(&[("u_a", &[1][..]), ("u_b", &[2][..])]);

        // (a) 12 gives up 'v12' on `u_a`, 11 takes it and gives up 'v11' on `u_b`, 10 takes that:
        // against the key order at both links, so the plan writes 12, then 11, then 10.
        let old = vec![
            row(10, "z10", "q10"),
            row(11, "p11", "v11"),
            row(12, "v12", "q12"),
        ];
        let new = vec![
            row(10, "z10", "v11"),
            row(11, "v12", "x11"),
            row(12, "w12", "q12"),
        ];
        let d = run(both.clone(), old.clone(), new.clone());
        assert_eq!(d.inserts, vec![row(12, "w12", "q12")]);
        assert_eq!(
            d.later.len(),
            2,
            "one group per link: the chain crosses the two indexes ({:?})",
            d.later
        );
        assert_eq!(d.later[0].inserts, vec![row(11, "v12", "x11")]);
        assert_eq!(d.later[1].inserts, vec![row(10, "z10", "v11")]);
        assert!(d.cycle.is_none());
        let mut plain = l.clone();
        plain.declared_unique.clear();
        let main = diff(&plain, old.clone(), &prepare(&plain, new.clone()));
        assert!(main.later.is_empty() && main.moves.is_empty() && main.cycle.is_none());
        assert_eq!(d.rows_written(), main.inserts.len() as u64);
        assert_eq!(
            d.updated_rows, main.updated_rows,
            "three upserts either way"
        );
        // Each index alone holds only its own link: two groups, the other row upserted with 12.
        let d = run(u_a.clone(), old.clone(), new.clone());
        assert!(d.cycle.is_none());
        assert_eq!(d.later.len(), 1, "`u_a` alone orders one link");
        assert_eq!(
            d.inserts,
            vec![row(10, "z10", "v11"), row(12, "w12", "q12")]
        );
        assert_eq!(d.later[0].inserts, vec![row(11, "v12", "x11")]);
        let d = run(u_b.clone(), old.clone(), new.clone());
        assert!(d.cycle.is_none());
        assert_eq!(d.later.len(), 1, "`u_b` alone orders one link");
        assert_eq!(
            d.inserts,
            vec![row(11, "v12", "x11"), row(12, "w12", "q12")]
        );
        assert_eq!(d.later[0].inserts, vec![row(10, "z10", "v11")]);

        // (b) 10 frees 'v' on `u_a` for 11, 11 frees 'w' on `u_b` for 10: each index alone has one
        // edge, together the two edges are a cycle — the plan names it with both indexes.
        let old = vec![row(10, "v", "q"), row(11, "p", "w")];
        let new = vec![row(10, "u", "w"), row(11, "v", "x")];
        let d = run(both, old.clone(), new.clone());
        let c = d
            .cycle
            .as_ref()
            .expect("the two indexes close a cycle neither holds alone")
            .0
            .clone();
        for w in [
            "rows (10) and (11) swap",
            "`u_a`",
            "`u_b`",
            "row (11) takes ('v'), which row (10) still holds",
            "row (10) takes ('w'), which row (11) still holds",
            "without a transaction",
        ] {
            assert!(c.contains(w), "{w:?} not in {c}");
        }
        // The cycle keeps the one order: both rows in the first group, no later one.
        assert_eq!(d.inserts, vec![row(10, "u", "w"), row(11, "v", "x")]);
        assert!(d.later.is_empty(), "{:?}", d.later);
        let d = run(u_a, old.clone(), new.clone());
        assert!(
            d.cycle.is_none() && d.later.is_empty(),
            "`u_a` alone: one edge, the freeing row first anyway ({:?})",
            d.cycle
        );
        let d = run(u_b, old, new);
        assert!(d.cycle.is_none(), "`u_b` alone: one edge");
        assert_eq!(d.inserts, vec![row(11, "v", "x")]);
        assert_eq!(d.later.len(), 1);
        assert_eq!(d.later[0].inserts, vec![row(10, "u", "w")]);

        // (c) a re-keyed row that keeps its value on one index and changes it on the other (the
        // LEFT JOIN of `a_declared_unique_orders_frees_before_takes`, over `UNIQUE (v)` and
        // `UNIQUE (w)`): the pairing that makes it one UPDATE of its old row comes from `u_v`, and
        // the order that frees the `u_w` value it gives up before row 5 takes it comes from `u_w`.
        let mut j = layout(
            vec![
                col("id", "int", "int", None),
                col("v", "varchar", "varchar(10)", Some("utf8mb4")),
                col("w", "varchar", "varchar(10)", Some("utf8mb4")),
                col("_lv_a1_pk0", "int", "int", None),
            ],
            3,
            vec![0],
            false,
        );
        j.hidden = vec![];
        j.lineage = vec![vec![3]];
        j.identity = vec![0, 3];
        let rr = |id: i64, v: &str, w: &str, a: Option<i64>| {
            vec![
                Value::Int(id),
                Value::Bytes(v.as_bytes().to_vec()),
                Value::Bytes(w.as_bytes().to_vec()),
                a.map(Value::Int).unwrap_or(Value::NULL),
            ]
        };
        let key = |id: i64, a: Option<i64>| -> Key {
            Box::new([Datum::Int(id), a.map(Datum::Int).unwrap_or(Datum::Null)])
        };
        let run_j = |decl: Vec<UniqueCols>, old: Vec<Vec<Value>>, new: Vec<Vec<Value>>| {
            let mut j = j.clone();
            j.declared_unique = decl;
            diff(&j, old, &prepare(&j, new))
        };
        let u_v = uniques(&[("u_v", &[1][..])]);
        let u_w = uniques(&[("u_w", &[2][..])]);
        let both_vw = uniques(&[("u_v", &[1][..]), ("u_w", &[2][..])]);
        let old = vec![rr(1, "c", "x", Some(10)), rr(5, "d", "z", Some(50))];
        let new = vec![rr(1, "c", "y", None), rr(5, "d", "x", Some(50))];
        let moved = Move {
            from: key(1, Some(10)),
            row: rr(1, "c", "y", None),
        };
        let d = run_j(both_vw, old.clone(), new.clone());
        assert_eq!(
            d.moves,
            vec![moved.clone()],
            "paired on `u_v`, ordered by the edge `u_w` adds"
        );
        assert!(
            d.inserts.is_empty() && d.inserts_new.is_empty() && d.delete_vanished.is_empty(),
            "the unit keeps its row: one UPDATE, no INSERT and no delete"
        );
        assert_eq!(d.later.len(), 1);
        assert_eq!(d.later[0].inserts, vec![rr(5, "d", "x", Some(50))]);
        assert!(d.cycle.is_none());
        // `u_v` alone: the same move, and nothing waits — on that index no value changes holder.
        let d = run_j(u_v, old.clone(), new.clone());
        assert_eq!(d.moves, vec![moved]);
        assert_eq!(d.inserts, vec![rr(5, "d", "x", Some(50))]);
        assert!(d.later.is_empty() && d.cycle.is_none(), "{:?}", d.later);
        // `u_w` alone: no index holds a value the row keeps, so it is not a move at all — its unit
        // is an INSERT and a vanished DELETE — and the 'x' that delete frees still runs before
        // row 5 takes it.
        let d = run_j(u_w, old, new);
        assert!(d.moves.is_empty());
        assert_eq!(d.inserts_new, vec![rr(1, "c", "y", None)]);
        assert_eq!(d.delete_vanished, vec![key(1, Some(10))]);
        assert_eq!(d.later.len(), 1);
        assert_eq!(d.later[0].inserts, vec![rr(5, "d", "x", Some(50))]);
        assert!(d.cycle.is_none());
    }

    /// #652 r4 (guard R4) — a UNIQUE column that is nullable. [`order::value`] answers `None` for
    /// a value with a NULL in it: a NULL never conflicts in a unique index, so it orders nothing,
    /// in either direction. A view keyed by `id` with `UNIQUE (code)` over a nullable column:
    /// (a) the same two rows that exchange a value exchange it with NULL: one write is ordered and
    ///     no cycle is named, where a value that counted would make the exchange a swap;
    /// (b) the same column with a real value moving between two rows IS ordered, so what stands
    ///     between (a) and (b) is the NULL and nothing else;
    /// (c) a NULL in one component of a composite `UNIQUE (code, n)` is as good as no value at all:
    ///     the two rows that exchange ('k', 1) with ('k', NULL) name no cycle, and only the value
    ///     that really changes holder is ordered;
    /// (d) a keyless row whose unique value goes to NULL is still moved in place (#399's one
    ///     statement per changed row) and still orders nothing.
    #[test]
    fn a_declared_unique_orders_nothing_a_null_holds() {
        let mut l = layout(
            vec![
                col("id", "int", "int", None),
                col("code", "varchar", "varchar(10)", Some("utf8mb4")),
                col("n", "int", "int", None),
            ],
            3,
            vec![0],
            true,
        );
        l.identity = vec![0];
        let mut u = l.clone();
        u.declared_unique = unique("u_code", &[1]);
        let row = |id: i64, code: Option<&str>, n: Option<i64>| {
            vec![
                Value::Int(id),
                code.map_or(Value::NULL, |c| Value::Bytes(c.as_bytes().to_vec())),
                n.map(Value::Int).unwrap_or(Value::NULL),
            ]
        };
        let run =
            |l: &Layout, old: Vec<Vec<Value>>, new: Vec<Vec<Value>>| diff(l, old, &prepare(l, new));
        // (b) 11 gives up 'k' and 10 takes it, against the key order: 10 waits for a group of its
        // own. The only difference from (a) is that both values are non-NULL.
        let d = run(
            &u,
            vec![row(10, Some("j"), Some(1)), row(11, Some("k"), Some(2))],
            vec![row(10, Some("k"), Some(1)), row(11, Some("k2"), Some(2))],
        );
        assert_eq!(d.inserts, vec![row(11, Some("k2"), Some(2))]);
        assert_eq!(d.later.len(), 1, "a real value changes holder");
        assert_eq!(d.later[0].inserts, vec![row(10, Some("k"), Some(1))]);
        assert!(d.cycle.is_none());
        // (a) 11 gives up 'k' to NULL and 10 takes it from NULL: the freed value is still a value,
        // so the one edge stands; the NULL half of the exchange is nothing, so this is no cycle.
        let d = run(
            &u,
            vec![row(10, None, Some(1)), row(11, Some("k"), Some(2))],
            vec![row(10, Some("k"), Some(1)), row(11, None, Some(2))],
        );
        assert_eq!(d.inserts, vec![row(11, None, Some(2))]);
        assert_eq!(d.later.len(), 1, "the non-NULL half is still ordered");
        assert_eq!(d.later[0].inserts, vec![row(10, Some("k"), Some(1))]);
        assert!(
            d.cycle.is_none(),
            "a NULL is no value to take or to free: {:?}",
            d.cycle
        );
        // (c) the same exchange over `UNIQUE (code, n)`: ('k', 1) with ('k', NULL). A NULL in one
        // component makes the whole value nothing to compare, so the row that goes to
        // ('k', NULL) frees no second value and the rows are no swap — while the value that does
        // change holder, ('k', 1), is still ordered.
        let mut c = l.clone();
        c.declared_unique = unique("u_code_n", &[1, 2]);
        let d = run(
            &c,
            vec![row(10, Some("k"), None), row(11, Some("k"), Some(1))],
            vec![row(10, Some("k"), Some(1)), row(11, Some("k"), None)],
        );
        assert!(
            d.cycle.is_none(),
            "('k', NULL) is no value, so the exchange is no swap: {:?}",
            d.cycle
        );
        assert_eq!(d.inserts, vec![row(11, Some("k"), None)]);
        assert_eq!(
            d.later.len(),
            1,
            "('k', 1) still changes holder: {:?}",
            d.later
        );
        assert_eq!(d.later[0].inserts, vec![row(10, Some("k"), Some(1))]);
        // (d) a keyless chunk (#399): unit 1's row loses its unique value to NULL. No value is
        // handed to anyone, and the changed row is still the one in-place UPDATE of #650.
        let mut k = layout(
            vec![
                col("id", "int", "int", None),
                col("code", "varchar", "varchar(10)", Some("utf8mb4")),
                col("part", "int", "int", None),
                col("note", "varchar", "varchar(10)", Some("utf8mb4")),
            ],
            4,
            vec![0],
            false,
        );
        k.identity = vec![];
        k.declared_unique = unique("u_code_part", &[1, 2]);
        let r = |id: i64, code: Option<&str>, part: i64, note: &str| {
            vec![
                Value::Int(id),
                code.map_or(Value::NULL, |c| Value::Bytes(c.as_bytes().to_vec())),
                Value::Int(part),
                Value::Bytes(note.as_bytes().to_vec()),
            ]
        };
        let old = r(1, Some("c1"), 1, "n10");
        let new = r(1, None, 1, "n11");
        let d = run(&k, vec![old.clone()], vec![new.clone()]);
        assert!(d.by_unit);
        assert_eq!(
            d.moves,
            vec![Move {
                from: to_datums(&k, &old).into_boxed_slice(),
                row: new,
            }],
            "the row whose value goes to NULL moves in place, one statement"
        );
        assert!(d.inserts.is_empty() && d.delete_rows.is_empty());
        assert!(
            d.later.is_empty() && d.cycle.is_none(),
            "the NULL holds nothing"
        );
    }

    /// #652 r4 (guard R4) — a UNIQUE the plan does not fold. [`order::fold`] lowercases and trims
    /// the bytes of a text column with a case-insensitive collation and leaves anything else as it
    /// is, so:
    /// (a) `UNIQUE (n, ts)` over an INT and a TIMESTAMP compares its values as they are: a value
    ///     that changes rows is ordered, and two TIMESTAMPs that differ by one microsecond are
    ///     two values, not one rounded spelling;
    /// (b) `UNIQUE (a)` on a `_ci` column sees one value where the same exchange on a `_bin`
    ///     column sees two — and there the exchange IS the swap the `_ci` column never is;
    /// (c) trailing spaces are trimmed, so 'k ' and 'k' are the same value a row must not take
    ///     before the other row has given it up.
    #[test]
    fn a_declared_unique_compares_a_non_text_unique_as_is() {
        let keyed = |cols: Vec<MvCol>, decl: Vec<UniqueCols>| {
            let n = cols.len();
            let mut l = layout(cols, n, vec![0], true);
            l.identity = vec![0];
            l.declared_unique = decl;
            l
        };
        let run =
            |l: &Layout, old: Vec<Vec<Value>>, new: Vec<Vec<Value>>| diff(l, old, &prepare(l, new));
        // (a) 11 keeps its `n` and moves its TIMESTAMP by one microsecond; 10 takes the value 11
        // left. A fold that lost the fraction would see one value and order nothing.
        let ts = |us: u32| Value::Date(2026, 1, 2, 3, 4, 5, us);
        let row = |id: i64, n: i64, us: u32| vec![Value::Int(id), Value::Int(n), ts(us)];
        let l = keyed(
            vec![
                col("id", "int", "int", None),
                col("n", "int", "int", None),
                col("ts", "timestamp", "timestamp(6)", None),
            ],
            unique("u_n_ts", &[1, 2]),
        );
        let d = run(
            &l,
            vec![row(10, 1, 0), row(11, 2, 100)],
            vec![row(10, 2, 100), row(11, 2, 101)],
        );
        assert_eq!(d.inserts, vec![row(11, 2, 101)]);
        assert_eq!(
            d.later.len(),
            1,
            "one microsecond apart is a value given up and a value taken"
        );
        assert_eq!(d.later[0].inserts, vec![row(10, 2, 100)]);
        assert!(d.cycle.is_none());
        // (b) two rows exchanging 'new' and 'NEW'...
        let swap = |collation: Option<&str>| {
            let mut tag = col("a", "varchar", "varchar(10)", Some("latin1"));
            tag.collation = collation.map(Into::into);
            let l = keyed(
                vec![col("id", "int", "int", None), tag],
                unique("u_tag", &[1]),
            );
            run(
                &l,
                vec![
                    vec![Value::Int(10), Value::Bytes(b"new".to_vec())],
                    vec![Value::Int(11), Value::Bytes(b"NEW".to_vec())],
                ],
                vec![
                    vec![Value::Int(10), Value::Bytes(b"NEW".to_vec())],
                    vec![Value::Int(11), Value::Bytes(b"new".to_vec())],
                ],
            )
        };
        // ... on a case-insensitive column: one value, so no write waits and no cycle is named.
        let d = swap(None);
        assert!(
            d.cycle.is_none() && d.later.is_empty(),
            "one value to a `_ci` collation: {:?} {:?}",
            d.cycle,
            d.later
        );
        assert_eq!(d.inserts.len(), 2);
        // ... on a case-sensitive one: two values, so the exchange is a swap the plan names.
        let d = swap(Some("latin1_bin"));
        let c = d
            .cycle
            .as_ref()
            .expect("a `_bin` collation compares bytes: 'new' and 'NEW' are two values")
            .0
            .clone();
        for w in [
            "rows (10) and (11) swap",
            "`u_tag`",
            "row (10) takes ('NEW'), which row (11) still holds",
            "row (11) takes ('new'), which row (10) still holds",
        ] {
            assert!(c.contains(w), "{w:?} not in {c}");
        }
        // (c) 'k ' freed by 11 is the value 10 takes: the same value to a collation that trims.
        let l = keyed(
            vec![
                col("id", "int", "int", None),
                col("a", "varchar", "varchar(10)", Some("utf8mb4")),
            ],
            unique("u_a", &[1]),
        );
        let a = |id: i64, v: &str| vec![Value::Int(id), Value::Bytes(v.as_bytes().to_vec())];
        let d = run(
            &l,
            vec![a(10, "j"), a(11, "k ")],
            vec![a(10, "k"), a(11, "k2")],
        );
        assert_eq!(d.inserts, vec![a(11, "k2")]);
        assert_eq!(d.later.len(), 1, "trailing spaces are trimmed");
        assert_eq!(d.later[0].inserts, vec![a(10, "k")]);
        assert!(d.cycle.is_none());
    }

    /// #652 r4 (guard R4) — the WHERE of a keyless move for the value shapes a declared UNIQUE can
    /// sit on. A keyless row has no row key, so [`move_rows_exact`] finds the row to rewrite with
    /// the unit filter ANDed with [`exact_conj`]'s byte-exact match of the whole old row: a NULL
    /// component is the `(col) IS NULL` of the null-key form (a NULL bound through `<=> ?` matches
    /// nothing, and the row would stay while its new copy is inserted next to it), a JSON column
    /// compares as a JSON value (`<=> CAST(? AS JSON)`, the parameter is the canonical text), a
    /// TIMESTAMP of a local-time session keeps the hour widening, and every other column the
    /// null-safe `<=> ?`. Driven from a real diff's move, so the clause is the one the writer
    /// renders for a row of a view that declares `UNIQUE (code, part)`.
    #[test]
    fn a_keyless_move_matches_a_null_and_a_json_row() {
        let mut l = layout(
            vec![
                col("id", "int", "int", None),
                col("code", "varchar", "varchar(16)", Some("utf8mb4")),
                col("part", "int", "int", None),
                col("note", "varchar", "varchar(16)", Some("utf8mb4")),
                col("meta", "json", "json", None),
                col("ts", "timestamp", "timestamp(6)", None),
            ],
            6,
            vec![0],
            false,
        );
        l.identity = vec![];
        l.declared_unique = unique("u_code_part", &[1, 2]);
        let row = |note: Option<&str>| {
            vec![
                Value::Int(1),
                Value::Bytes(b"c1".to_vec()),
                Value::Int(1),
                note.map_or(Value::NULL, |n| Value::Bytes(n.as_bytes().to_vec())),
                Value::Bytes(br#"{"a":1,"b":[2,3]}"#.to_vec()),
                Value::Date(2026, 1, 2, 3, 4, 5, 6),
            ]
        };
        let (old, new) = (row(None), row(Some("n10")));
        let d = diff(&l, vec![old.clone()], &prepare(&l, vec![new.clone()]));
        assert_eq!(
            d.moves,
            vec![Move {
                from: to_datums(&l, &old).into_boxed_slice(),
                row: new,
            }],
            "the joined columns changed, the unique value did not: one move"
        );
        // The statement's two halves, as `move_rows_exact` composes them.
        let unit: Key = l
            .unit_pos
            .iter()
            .map(|&p| d.moves[0].from[p].clone())
            .collect();
        let (assist, up) =
            UnitChunk::Keys(vec![unit]).filter_typed(&l.unit_cols(), &l.unit_kinds());
        assert_eq!(assist, "(`id`) IN (?)", "the unit index of #331");
        assert_eq!(up, vec![Value::Int(1)]);
        let all: Vec<usize> = (0..l.cols.len()).collect();
        let (e, p) = exact_conj(&l, &all, &d.moves[0].from);
        assert!(
            e.contains("(`note`) IS NULL"),
            "a NULL is no parameter: {e}"
        );
        assert!(
            !e.contains("(`note`) <=> ?"),
            "never a NULL bound into the match: {e}"
        );
        assert!(
            e.contains(r#"(`meta` <=> CAST(? AS JSON))"#),
            "a JSON column compares as JSON: {e}"
        );
        assert!(
            e.contains("(`id` <=> ?)") && e.contains("(`part` <=> ?)"),
            "the rest null-safe: {e}"
        );
        assert!(
            e.contains("(`ts` BETWEEN ? - INTERVAL 1 HOUR AND ? + INTERVAL 1 HOUR AND CAST(`ts` AS DATETIME(6)) = ?)"),
            "the session's hour widening: {e}"
        );
        // One parameter per value — three for the widened TIMESTAMP — and no parameter for the NULL.
        assert_eq!(p.len(), 7, "{p:?}");
        assert_eq!(p[3], Value::Bytes(br#"{"a":1,"b":[2,3]}"#.to_vec()));
        assert_eq!(p[4], Value::Date(2026, 1, 2, 3, 4, 5, 6));
    }

    /// A keyless diff (#399) is a multiset per unit: rows both sides hold in equal copies are
    /// left alone, only the surplus ones are written — the new copies as inserts, the old
    /// copies as `delete_rows` entries with their copy count.
    #[test]
    fn keyless_diff_is_a_multiset_per_unit() {
        let l = {
            let mut l = layout(
                vec![
                    col("g", "int", "int", None),
                    col("s", "varchar", "varchar(10)", Some("utf8mb4")),
                ],
                2,
                vec![0],
                false,
            );
            l.identity = vec![];
            l
        };
        let row = |g: i64, s: &str| vec![Value::Int(g), Value::Bytes(s.as_bytes().to_vec())];
        // Old {a, b, b, c}, new {a, b, c, d}: b loses one copy (one delete, count 1), d is the
        // only insert; a and c are left alone.
        let d = diff(
            &l,
            vec![row(1, "a"), row(1, "b"), row(1, "b"), row(1, "c")],
            &prepare(&l, vec![row(1, "a"), row(1, "b"), row(1, "c"), row(1, "d")]),
        );
        assert!(d.by_unit && d.delete_keys.is_empty() && d.delete_vanished.is_empty());
        assert_eq!(d.inserts, vec![row(1, "d")]);
        assert_eq!(d.deleted_rows, 1);
        assert_eq!(
            d.delete_rows,
            vec![Surplus {
                row: vec![Datum::Int(1), Datum::Bytes(b"b".to_vec())],
                copies: 1,
                // The new state holds one copy of `b`, so the delete is capped at one row.
                keeps: 1,
            }]
        );
        assert_eq!(d.unchanged_rows, 3);
        // An identical rewrite writes nothing at all.
        let same = vec![row(1, "a"), row(1, "b")];
        let d = diff(&l, same.clone(), &prepare(&l, same));
        assert!(d.changed.is_empty() && d.inserts.is_empty() && d.delete_rows.is_empty());
        // A unit that only vanishes: all its copies are deleted (there is nothing to insert
        // first, so no order can lose the unit).
        let d = diff(&l, vec![row(2, "x")], &prepare(&l, vec![]));
        assert_eq!(d.deleted_rows, 1);
        assert_eq!(d.delete_rows.len(), 1);
        assert_eq!(
            d.delete_rows[0],
            Surplus {
                row: vec![Datum::Int(2), Datum::Bytes(b"x".to_vec())],
                copies: 1,
                // Nothing keeps this value: the delete needs no cap and shares a statement.
                keeps: 0,
            }
        );
        assert!(d.inserts.is_empty());
    }

    /// The keyless writes of two chunks keep the unit order (#331).
    #[test]
    fn keyless_diff_is_ordered_by_unit() {
        let l = {
            let mut l = layout(
                vec![col("g", "int", "int", None), col("v", "int", "int", None)],
                2,
                vec![0],
                false,
            );
            l.identity = vec![];
            l
        };
        let row = |g: i64, v: i64| vec![Value::Int(g), Value::Int(v)];
        let d = diff(
            &l,
            vec![row(2, 1), row(1, 1)],
            &prepare(&l, vec![row(2, 2), row(1, 2)]),
        );
        assert_eq!(
            d.changed,
            vec![Key::from([Datum::Int(1)]), Key::from([Datum::Int(2)])]
        );
        assert_eq!(
            d.delete_rows
                .iter()
                .map(|s| s.row[0].clone())
                .collect::<Vec<_>>(),
            vec![Datum::Int(1), Datum::Int(2)]
        );
        assert_eq!(
            d.inserts.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
            vec![Value::Int(1), Value::Int(2)]
        );
    }

    /// #331: a chunk's rows and keys go out in the order of the target's index, not in `Datum`'s
    /// byte order — under `utf8mb4_0900_ai_ci` 'a' comes before 'B', and an upsert that wrote them
    /// the other way round crossed a delete of the same keys, whose index scan meets 'a' first.
    /// Keyed (upserts, vanished keys) and keyless (inserts, surplus deletes by unit) alike.
    #[test]
    fn writes_go_out_in_the_index_order() {
        let mut k = col("k", "varchar", "varchar(10)", Some("utf8mb4"));
        k.collation = Some("utf8mb4_0900_ai_ci".into());
        let row = |k: &str, v: i64| vec![Value::Bytes(k.as_bytes().to_vec()), Value::Int(v)];
        let key = |k: &str| -> Key { Box::new([Datum::Bytes(k.as_bytes().to_vec())]) };
        let keyed = {
            let mut l = layout(
                vec![k.clone(), col("v", "int", "int", None)],
                2,
                vec![0],
                true,
            );
            l.identity = vec![0];
            l
        };
        assert!(keyed.row_key().is_some());
        let old = vec![row("z", 1), row("B", 1), row("a", 1)];
        let d = diff(
            &keyed,
            old.clone(),
            &prepare(&keyed, vec![row("B", 2), row("a", 2), row("z", 1)]),
        );
        assert_eq!(
            d.inserts.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
            vec![row("a", 0)[0].clone(), row("B", 0)[0].clone()],
            "upserts in the index order"
        );
        let d = diff(&keyed, old.clone(), &prepare(&keyed, Vec::new()));
        assert_eq!(d.delete_vanished, vec![key("a"), key("B"), key("z")]);

        let keyless = {
            let mut l = layout(vec![k, col("v", "int", "int", None)], 2, vec![0], false);
            l.identity = vec![];
            l
        };
        let d = diff(
            &keyless,
            old,
            &prepare(&keyless, vec![row("B", 2), row("a", 2), row("z", 2)]),
        );
        assert_eq!(
            d.inserts.iter().map(|r| r[0].clone()).collect::<Vec<_>>(),
            vec![
                row("a", 0)[0].clone(),
                row("B", 0)[0].clone(),
                row("z", 0)[0].clone()
            ]
        );
        assert_eq!(
            d.delete_rows
                .iter()
                .map(|s| s.row[0].clone())
                .collect::<Vec<_>>(),
            vec![
                key("a")[0].clone(),
                key("B")[0].clone(),
                key("z")[0].clone()
            ]
        );
    }

    /// #331: a write that ends in a lock conflict names its statement (cut, for the WARN of the
    /// retry), and stays the overload error the retry repeats; any other failure is left as it is.
    #[test]
    fn a_lock_conflict_names_its_statement() {
        let server = |code: u16| {
            anyhow::Error::from(mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: "Deadlock found when trying to get lock".into(),
                state: "40001".into(),
            }))
        };
        let sql = format!(
            "DELETE FROM `s`.`t` WHERE `k` IN ({})",
            vec!["?"; 400].join(",")
        );
        let e = LockConflict::attach(&sql, server(1213))
            .context("target t1")
            .context("writing");
        let note = e
            .downcast_ref::<LockConflict>()
            .expect("the statement is attached");
        assert!(
            note.0.starts_with("DELETE FROM `s`.`t` WHERE `k` IN (?,?"),
            "{}",
            note.0
        );
        assert!(
            note.0.ends_with(&format!("… ({} bytes)", sql.len())) && note.0.chars().count() < 330,
            "cut: {}",
            note.0
        );
        assert!(crate::supervisor::is_overload(&e), "still retried: {e:#}");
        assert!(format!("{e:#}").contains("ERROR 1213"), "{e:#}");
        let short = LockConflict::attach("UPDATE `t` SET `v` = ?", server(1205));
        assert_eq!(
            short.downcast_ref::<LockConflict>().map(|n| n.0.as_str()),
            Some("UPDATE `t` SET `v` = ?")
        );
        let other = LockConflict::attach(&sql, server(1062));
        assert!(other.downcast_ref::<LockConflict>().is_none());
    }

    /// The diff compares a value as the server's `<=>` does (see [`compared`]): the `0` MySQL sends
    /// for `IF(c IS NULL, 0, c)` and the `0.000000` its `DECIMAL(20,6)` column holds are one value
    /// (measured on mysql 8.4.13, 2026-12-31: `SELECT IF(c IS NULL, 0, c), IFNULL(c, 0)` gives `0 |
    /// 0.000000`), as are `-0` and `0` of a DOUBLE (`-0 <=> 0` holds); values that differ stay apart,
    /// and only a DECIMAL column's text is read as a number.
    #[test]
    fn the_diff_compares_values_as_the_server_does() {
        let text = |t: &str| Value::Bytes(t.as_bytes().to_vec());
        let dec = |t: &str| compared("decimal", text(t));
        for (a, b) in [
            ("0", "0.000000"),
            ("0.0", "0.00"),
            ("-0", "0.00"),
            ("-0.000", "0"),
            ("2.5", "2.500000"),
            ("-0.50", "-0.5"),
            ("12", "12.00"),
            ("0012.10", "12.1"),
        ] {
            assert_eq!(dec(a), dec(b), "{a} and {b} are one DECIMAL value");
        }
        for (a, b) in [
            ("0", "0.01"),
            ("2.5", "25"),
            ("-1", "1"),
            ("10", "1"),
            ("1.05", "1.5"),
        ] {
            assert_ne!(dec(a), dec(b), "{a} and {b} differ");
        }
        assert_eq!(dec("0.000000"), Datum::Bytes(b"0".to_vec()));
        assert_eq!(dec("-0.50"), Datum::Bytes(b"-0.5".to_vec()));
        assert_eq!(
            decimal_value(b"2.5"),
            None,
            "already the value's text: nothing allocated"
        );
        for kept in ["1e5", "", "-", ".5", "abc"] {
            assert_eq!(
                dec(kept),
                Datum::Bytes(kept.as_bytes().to_vec()),
                "{kept:?} kept as it is"
            );
        }
        assert_ne!(
            compared("varchar", text("0")),
            compared("varchar", text("0.00")),
            "text is compared as its bytes"
        );
        assert_eq!(
            compared("double", Value::Double(-0.0)),
            compared("double", Value::Double(0.0))
        );
        assert_eq!(
            compared("float", Value::Float(-0.0)),
            compared("float", Value::Float(0.0))
        );
        assert_ne!(
            compared("double", Value::Double(-1.5)),
            compared("double", Value::Double(1.5))
        );
    }

    /// The plan of the keyless surplus deletes (#399): the values no new row carries share one
    /// statement per unit, capped at their copies together (every copy of them is surplus, and no
    /// statement may remove more), while a value the new state keeps copies of needs its own
    /// statement, capped at its copies. One unit's rows
    /// are one statement's locks, so the statements of two units keep the unit order of #331, and
    /// the batch budget splits a unit's values without ever crossing to the next unit.
    #[test]
    fn keyless_surplus_deletes_are_one_statement_per_unit() {
        let l = {
            let mut l = layout(
                vec![col("g", "int", "int", None), col("v", "int", "int", None)],
                2,
                vec![0],
                false,
            );
            l.identity = vec![];
            l
        };
        let w = WriteOpts::for_server(
            Kind::Mysql,
            "8.4.11",
            64 << 20,
            500,
            DEFAULT_WRITE_BATCH_BYTES,
        );
        let s = |g: i64, v: i64, copies: u64, keeps: u64| Surplus {
            row: vec![Datum::Int(g), Datum::Int(v)],
            copies,
            keeps,
        };
        // Unit 1: three values no new row carries, then one the new state keeps a copy of; unit 2:
        // one value of its own.
        let rows = vec![
            s(1, 10, 1, 0),
            s(1, 11, 1, 0),
            s(1, 12, 1, 0),
            s(1, 13, 2, 1),
            s(2, 20, 1, 0),
        ];
        let plan = row_deletes(&l, &w, &rows);
        assert_eq!(
            plan.len(),
            3,
            "one uncapped statement per unit, plus the capped value's own"
        );
        assert_eq!(plan[0].unit, Key::from([Datum::Int(1)]));
        assert_eq!(plan[0].rows.len(), 3);
        assert_eq!(
            plan[0].limit,
            Some(3),
            "no new row carries these values: capped at their copies together"
        );
        assert_eq!(plan[1].rows.len(), 1);
        assert_eq!(
            plan[1].limit,
            Some(2),
            "the new state keeps a copy: capped at its copies"
        );
        assert_eq!(plan[2].unit, Key::from([Datum::Int(2)]));
        assert_eq!(plan[2].rows.len(), 1);
        assert_eq!(plan[2].limit, Some(1));
        // The budget splits a big unit into several statements, never across units.
        let many: Vec<Surplus> = (0..200).map(|i| s(1 + i / 100, i, 1, 0)).collect();
        let tight = WriteOpts {
            batch_bytes: 64,
            ..w
        };
        let plan = row_deletes(&l, &tight, &many);
        assert!(plan.len() > 2, "a 64-byte statement budget splits it");
        assert_eq!(plan.iter().map(|st| st.rows.len()).sum::<usize>(), 200);
        assert!(
            plan.iter().all(|st| st.limit == Some(st.rows.len() as u64)),
            "each piece is capped at its own copies"
        );
        assert!(
            plan.windows(2).all(|p| p[0].unit <= p[1].unit),
            "the statements go in the unit order"
        );
        for st in &plan {
            assert!(
                st.rows.iter().all(|s| s.row[0] == st.unit[0]),
                "one unit per statement"
            );
        }
    }

    /// #331: the write order does not depend on the order the rows were read in, also for a view
    /// whose most restrictive target (PostgreSQL) cannot hold the row key. The key budget is the
    /// view's, so no MySQL target upserts by a row key the diff does not know (`row_key_for` is
    /// `Some` for a family only when the view-wide `row_key` is): the diff is per unit for all
    /// of them, and its rows still come out in one total order.
    #[test]
    fn writes_are_ordered_in_a_mixed_family_view() {
        let mut l = layout(
            vec![
                col("u", "int", "int", None),
                col("s", "varchar", "varchar(700)", Some("utf8mb4")),
            ],
            2,
            vec![0],
            false,
        );
        l.hidden = vec![];
        l.identity = vec![0, 1];
        l.key_budget = crate::target::PG_KEY_BYTES;
        assert!(l.row_key().is_none(), "too wide for the PostgreSQL index");
        assert!(
            l.row_key_for(Kind::Mysql).is_none(),
            "the same budget and widths: no family upserts where the view has no row key"
        );
        let r = |u: i64, s: &str| vec![Value::Int(u), Value::Bytes(s.as_bytes().to_vec())];
        let rows: Vec<Vec<Value>> = (0..30)
            .map(|i| r(i % 3, &format!("v{:02}", (i * 7) % 30)))
            .collect();
        let mut rev = rows.clone();
        rev.reverse();
        let a = diff(&l, Vec::new(), &prepare(&l, rows));
        let b = diff(&l, Vec::new(), &prepare(&l, rev));
        assert!(a.by_unit);
        assert_eq!(a.inserts, b.inserts, "one order for every writer");
        assert!(a.inserts.windows(2).all(|w| {
            let k = |x: &Vec<Value>| match &x[0] {
                Value::Int(i) => *i,
                _ => unreachable!(),
            };
            k(&w[0]) <= k(&w[1])
        }));
    }

    /// The DDL entry of a MySQL-family target: `Layout` renders nothing of its own, the family
    /// is the caller's (the lead's closure of S4's staged seam).
    #[test]
    fn ddl_entry_renders_the_mysql_family() {
        let l = layout(vec![col("k", "int", "int", None)], 1, vec![], false);
        let sql = l.create_sql_marked(Kind::Mysql, "s", "t", Some("lazyview:v1 view=t def=1"));
        assert!(sql.starts_with("CREATE TABLE `s`.`t` ("), "{sql}");
        assert!(
            sql.contains("ENGINE=InnoDB") && sql.contains("COMMENT='lazyview:v1 view=t def=1'"),
            "{sql}"
        );
    }

    /// The same layout on a PostgreSQL target: the target's types, one statement per index, the
    /// marker as a separate `COMMENT ON TABLE`, and no MySQL clause anywhere.
    #[test]
    fn ddl_entry_renders_the_postgres_family() {
        let mut l = layout(
            vec![col("k", "bigint", "bigint unsigned", None)],
            1,
            vec![],
            false,
        );
        l.identity = vec![0];
        l.key_budget = crate::target::PG_KEY_BYTES;
        let sql = l.create_sql_marked(Kind::Postgres, "s", "t", Some("lazyview:v1 view=t def=1"));
        assert!(sql.starts_with("CREATE TABLE \"s\".\"t\" ("), "{sql}");
        assert!(sql.contains("\"k\" numeric(20,0) NULL"), "{sql}");
        assert!(
            sql.contains("CREATE UNIQUE INDEX \"t_lv_row\" ON \"s\".\"t\" (\"k\");"),
            "{sql}"
        );
        assert!(
            sql.ends_with("COMMENT ON TABLE \"s\".\"t\" IS 'lazyview:v1 view=t def=1';"),
            "{sql}"
        );
        for absent in ["ENGINE", "CHARSET", "INVISIBLE", "CHARACTER SET"] {
            assert!(!sql.contains(absent), "{absent}: {sql}");
        }
    }

    /// A plan over a table of the caller's columns (a JSON unit needs a `json` column).
    fn plan_over(name: &str, cols: Vec<Column>, sql: &str) -> ViewPlan {
        let t = TableInfo {
            schema: "db".into(),
            name: name.into(),
            columns: cols,
            pk: vec![0],
            unique_keys: vec![],
            cascades: vec![],
            is_view: false,
            view_bases: vec![],
        };
        let tables: HashMap<_, _> = [(("db".to_string(), name.to_string()), Arc::new(t))]
            .into_iter()
            .collect();
        plan(&parse_definition(sql).unwrap(), "db", &tables).unwrap()
    }

    /// The cursor is the plan's own units over the plan's own FROM clause, in the unit's order:
    /// nothing else may enter the statement, or a chunk of the sweep reads another view's rows.
    #[test]
    fn the_units_cursor_streams_the_plan_s_own_units() {
        let p = ev_plan("CREATE VIEW v AS SELECT id, g FROM ev WHERE g > 0");
        assert!(p.is_incremental(), "{:?}", p.mode);
        let l = layout(
            vec![col("id", "int", "int", None), col("g", "int", "int", None)],
            2,
            vec![0],
            true,
        );
        let (sql, read) = units_sql(&p, &finished(&l, &p)).unwrap();
        assert_eq!(read, vec![UnitRead::Raw]);
        assert!(
            sql.starts_with(&format!(
                "SELECT DISTINCT {} FROM {}",
                p.unit_exprs[0],
                p.clauses().from_sql
            )),
            "{sql}"
        );
        assert!(
            sql.contains(&format!("WHERE {}", p.clauses().where_sql.clone().unwrap())),
            "the plan's own filter: {sql}"
        );
        // (The order is the select list: `SELECT DISTINCT` rejects an ORDER BY item it lacks.)
        assert!(
            sql.ends_with(&format!(" ORDER BY {}", p.unit_exprs[0])),
            "{sql}"
        );
        for absent in ["GROUP BY", "HAVING", "LIMIT"] {
            assert!(!sql.contains(absent), "{absent}: {sql}");
        }
    }

    /// A grouped view's units are the units of its grouped rows: the cursor keeps the plan's
    /// `GROUP BY` and `HAVING`, so a unit the view holds no rows for is not in the list.
    #[test]
    fn the_units_cursor_keeps_the_group_and_the_having() {
        let p = ev_plan(
            "CREATE VIEW v AS SELECT g, COUNT(*) AS n FROM ev GROUP BY g HAVING COUNT(*) > 2",
        );
        assert!(p.is_incremental(), "{:?}", p.mode);
        let l = layout(
            vec![
                col("g", "int", "int", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        let (sql, read) = units_sql(&p, &finished(&l, &p)).unwrap();
        assert_eq!(read, vec![UnitRead::Raw]);
        // The unit columns lead — the cursor reads them by position — and the plan's own items ride
        // along, so a `GROUP BY` or `HAVING` that names one of their aliases still resolves. The
        // `GROUP BY` is what folds the rows into units, so no `DISTINCT` is needed to order by.
        assert!(
            sql.starts_with(&format!(
                "SELECT {}, {}, {} FROM",
                p.unit_exprs[0],
                p.clauses().projection[0],
                p.clauses().projection[1]
            )),
            "{sql}"
        );
        assert!(sql.contains("GROUP BY"), "{sql}");
        assert!(sql.contains("HAVING COUNT(*) > 2"), "{sql}");
        assert!(
            sql.ends_with(&format!(" ORDER BY {}", p.unit_exprs[0])),
            "{sql}"
        );
    }

    /// A definition that groups by one of its own select aliases (`… AS k … GROUP BY k`) is a shape
    /// the units statement must still answer: the alias is only defined by the projection that
    /// declared it, so a units statement of the unit expressions alone leaves the server answering
    /// `ERROR 1054 (42S22): Unknown column 'k' in 'GROUP BY'` — and a whole refresh that fails that
    /// way retries a statement that can never work, so the view never catches up (the red of #555).
    #[test]
    fn the_units_statement_defines_the_aliases_its_group_by_names() {
        let p = ev_plan("CREATE VIEW v AS SELECT g AS k, COUNT(*) AS n FROM ev GROUP BY k");
        assert!(p.is_incremental(), "{:?}", p.mode);
        assert!(
            p.clauses().having_sql.is_none(),
            "{:?}",
            p.clauses().having_sql
        );
        let l = layout(
            vec![
                col("k", "int", "int", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        let (sql, read) = units_sql(&p, &finished(&l, &p)).unwrap();
        assert_eq!(read, vec![UnitRead::Raw]);
        // (The definition's own `GROUP BY` is what the server sees: the alias, as written.)
        assert!(sql.contains("GROUP BY k"), "{sql}");
        for item in &p.clauses().projection {
            assert!(
                sql.contains(item),
                "the alias `{item}` is undefined in {sql}"
            );
        }
        // The units are still the only thing ordered by, and still the only thing read back.
        assert!(
            sql.ends_with(&format!(" ORDER BY {}", p.unit_exprs[0])),
            "{sql}"
        );
        assert!(
            !sql.contains("DISTINCT"),
            "the GROUP BY folds the rows: {sql}"
        );
    }

    /// A TIMESTAMP unit is the epoch `Layout::source_sql` reads its epoch columns as, and the key
    /// is the one a chunk read of the same unit gives (a chunk filter binds those keys).
    #[test]
    fn the_units_cursor_reads_a_timestamp_unit_as_an_epoch() {
        let p = ev_plan("CREATE VIEW v AS SELECT ts, COUNT(*) AS n FROM ev GROUP BY ts");
        assert!(p.is_incremental(), "{:?}", p.mode);
        let mut l = layout(
            vec![
                col("ts", "timestamp", "timestamp(6)", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        l.epoch = vec![0];
        let (sql, read) = units_sql(&p, &finished(&l, &p)).unwrap();
        assert_eq!(read, vec![UnitRead::Epoch]);
        assert!(
            sql.contains(&format!("UNIX_TIMESTAMP({})", p.unit_exprs[0])),
            "{sql}"
        );
        let epoch = Value::Int(1_700_000_000);
        let row = vec![
            crate::dialect::mysql::epoch_to_utc(epoch.clone()),
            Value::Int(3),
        ];
        assert_eq!(
            unit_datums(&read, &unit_types(&l), vec![epoch]).to_vec(),
            to_datums(&l, &row)[..1].to_vec(),
            "the cursor's key is the key of a chunk read"
        );
    }

    /// A JSON unit of the MySQL family comes back as the text [`to_datums`] canonicalizes:
    /// `SELECT DISTINCT` cannot group a JSON column.
    #[test]
    fn the_units_cursor_casts_a_json_unit() {
        let p = plan_over(
            "items",
            vec![Column::simple("id", "int"), Column::simple("doc", "json")],
            "CREATE VIEW v AS SELECT doc, COUNT(*) AS n FROM items GROUP BY doc",
        );
        assert!(p.is_incremental(), "{:?}", p.mode);
        let l = layout(
            vec![
                col("doc", "json", "json", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        let (sql, read) = units_sql(&p, &finished(&l, &p)).unwrap();
        assert_eq!(read, vec![UnitRead::Json]);
        assert!(
            sql.contains(&format!("CAST({} AS CHAR)", p.unit_exprs[0])),
            "{sql}"
        );
        let doc = Value::Bytes(b"{\"b\": 1, \"a\": 2}".to_vec());
        assert_eq!(
            unit_datums(&read, &unit_types(&l), vec![doc.clone()]).to_vec(),
            to_datums(&l, &[doc])[..1].to_vec(),
            "the cursor's key is the key of a chunk read"
        );
    }

    #[test]
    fn owned_mysql_pages_name_the_unproven_unit_types() {
        let json = plan_over(
            "items",
            vec![Column::simple("id", "int"), Column::simple("doc", "json")],
            "CREATE VIEW v AS SELECT doc, COUNT(*) AS n FROM items GROUP BY doc",
        );
        let json_layout = layout(
            vec![
                col("doc", "json", "json", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        assert!(UnitPages::source(&json, &json_layout, 2).is_err());
        assert!(UnitPages::target(&json, &json_layout, "db", "items_target", 2).is_err());

        let timestamp = ev_plan("CREATE VIEW v AS SELECT ts, COUNT(*) AS n FROM ev GROUP BY ts");
        let mut timestamp_layout = layout(
            vec![
                col("ts", "timestamp", "timestamp(6)", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        assert!(UnitPages::source(&timestamp, &timestamp_layout, 2).is_err());
        assert!(UnitPages::target(&timestamp, &timestamp_layout, "db", "ev_target", 2).is_err());
        timestamp_layout.epoch = vec![0];
        assert!(UnitPages::source(&timestamp, &timestamp_layout, 2).is_ok());
        assert!(UnitPages::target(&timestamp, &timestamp_layout, "db", "ev_target", 2).is_ok());
    }

    /// The plans the cursor cannot stream: no unit to list, or a row set that is not a set of
    /// units. Their whole refresh stays the single read it is today.
    #[test]
    fn the_units_cursor_refuses_the_plans_it_cannot_stream() {
        // The GLOBAL view: one row, no unit.
        let p = ev_plan("CREATE VIEW v AS SELECT COUNT(*) AS n FROM ev");
        let l = layout(vec![col("n", "bigint", "bigint", None)], 1, vec![], true);
        assert!(
            units_sql(&p, &finished(&l, &p)).is_err(),
            "no unit: {:?}",
            p.mode
        );
        // A top-N: its rows are the first N, not every unit; a chunk of a wider unit list would
        // delete the rows the view keeps.
        let p = ev_plan("CREATE VIEW v AS SELECT id, g FROM ev ORDER BY g LIMIT 5");
        let l = layout(
            vec![col("id", "int", "int", None), col("g", "int", "int", None)],
            2,
            vec![0],
            true,
        );
        assert!(
            units_sql(&p, &finished(&l, &p)).is_err(),
            "top-N: {:?}",
            p.mode
        );
        // A layout that is not the plan's.
        let p = ev_plan("CREATE VIEW v AS SELECT id, g FROM ev");
        let l = layout(
            vec![col("id", "int", "int", None), col("g", "int", "int", None)],
            2,
            vec![0, 1],
            true,
        );
        assert!(
            units_sql(&p, &finished(&l, &p)).is_err(),
            "two units for one expression"
        );
    }

    /// A chunk is a chunk filter: at least one key, at most what its parameters allow.
    #[test]
    fn chunk_limit_clamps_to_the_parameter_budget() {
        assert_eq!(chunk_limit(1, 0), 1);
        assert_eq!(chunk_limit(1, 500), 500);
        assert_eq!(chunk_limit(1, usize::MAX), MAX_PARAMS);
        assert_eq!(chunk_limit(4, usize::MAX), MAX_PARAMS / 4);
    }

    /// The target's cursor lists the view's own unit columns and nothing else: no plan `WHERE`
    /// (the target holds what the view holds), the unit's own order, the table quoted.
    #[test]
    fn the_target_cursor_lists_the_view_s_own_unit_columns() {
        let p = ev_plan("CREATE VIEW v AS SELECT id, g FROM ev WHERE g > 0");
        let l = layout(
            vec![col("id", "int", "int", None), col("g", "int", "int", None)],
            2,
            vec![0],
            true,
        );
        assert!(streamable(&p, &l).is_ok());
        let (sql, read) = target_units_sql(&l, "db", "v_mv");
        assert_eq!(read, vec![UnitRead::Raw]);
        let u = l.unit_cols().join(", ");
        assert_eq!(
            sql,
            format!(
                "SELECT DISTINCT {u} FROM {}.{} ORDER BY {u}",
                q("db"),
                q("v_mv")
            )
        );
        // (The plan's filter is not in it: this is the units the view holds, vanished ones included
        // — they are the reason the pass exists.)
        for absent in ["WHERE", "GROUP BY", "HAVING", "LIMIT"] {
            assert!(!sql.contains(absent), "{absent}: {sql}");
        }
        // A view whose rows are not a set of units has no target list either: a chunk of a wider
        // unit list would delete the rows the view keeps.
        let top = ev_plan("CREATE VIEW v AS SELECT id, g FROM ev ORDER BY g LIMIT 5");
        assert!(streamable(&top, &l).is_err(), "top-N");
        let g = ev_plan("CREATE VIEW v AS SELECT COUNT(*) AS n FROM ev");
        let lg = layout(vec![col("n", "bigint", "bigint", None)], 1, vec![], true);
        assert!(streamable(&g, &lg).is_err(), "no unit");
    }

    /// A TIMESTAMP unit of the target is read as an epoch and a JSON unit as text: the very
    /// expressions [`read_old`] reads its rows with, so a target cursor's key is the key of the
    /// rows `read_old` answers for it and the key a chunk read of the source gives as well.
    #[test]
    fn the_target_cursor_reads_a_unit_column_as_read_old_reads_it() {
        let mut l = layout(
            vec![
                col("g", "timestamp", "timestamp", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        l.epoch = vec![0];
        let (sql, read) = target_units_sql(&l, "db", "v_mv");
        assert_eq!(read, vec![UnitRead::Epoch]);
        assert!(
            sql.contains(&format!("UNIX_TIMESTAMP({})", l.unit_cols()[0])),
            "{sql}"
        );
        let l = layout(
            vec![
                col("doc", "json", "json", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        let (sql, read) = target_units_sql(&l, "db", "v_mv");
        assert_eq!(read, vec![UnitRead::Json]);
        assert!(
            sql.contains(&format!("CAST({} AS CHAR)", l.unit_cols()[0])),
            "`SELECT DISTINCT` cannot group a JSON column: {sql}"
        );
    }

    /// The `HAVING` bail in [`streamable`] is the only thing keeping a HAVING-ed window plan off the
    /// unit cursors, so it is tested rather than promised — and tested on BOTH sides, because a refusal
    /// that also refuses everything else would "protect" the sweep by quietly disabling it.
    ///
    /// What the bail prevents is not a wrong number, it is the target losing rows: pass T deletes the
    /// units a chunk did not contain, and the units statement projects the plan's unit expressions only.
    /// A `HAVING` that can drop rows INSIDE a partition therefore makes the units list narrower than the
    /// view, and the rows of the partitions it dropped are deleted from the target while the view keeps
    /// them. One `Option` check stands between that and a green test suite.
    #[test]
    fn having_takes_a_grouped_window_plan_off_the_unit_cursors() {
        // The two plans differ in the HAVING and nothing else, so the pair says the bail is specific:
        // `rn` is the window's own alias, the shape where a HAVING selects rows of a partition rather
        // than whole partitions (and, in a units statement that projects only the unit expressions,
        // names a column the server never heard of).
        //
        // The window is the NAMED form (`WINDOW w AS (…)`) because that is the shape the sweep's window
        // class is: the plan's `window_sql` (its `Clauses`, printed from `select.named_window` alone)
        // is what the sweep's window rules read (`engine::sweep.rs`, through `named_windows`). An
        // inline `OVER (…)` plan is `Mode::Grouped` as well but carries `window_sql = None`, so twins
        // written that way would exercise a plan the sweep never classifies as windowed — the first
        // draft of this test did exactly that. And `HAVING` is spelled BEFORE the `WINDOW` clause,
        // which is SQL's clause order and sqlparser's: spelling it
        // `… WINDOW w AS (…) HAVING …` dies in the parser ("unexpected `HAVING` after the end of the
        // SELECT statement"), which would have tested the tokenizer instead of the bail.
        let without = ev_plan(
            "CREATE VIEW v AS SELECT g, id, ROW_NUMBER() OVER w AS rn FROM ev \
             WINDOW w AS (PARTITION BY g ORDER BY id)",
        );
        let with = ev_plan(
            "CREATE VIEW v AS SELECT g, id, ROW_NUMBER() OVER w AS rn FROM ev HAVING rn > 2 \
             WINDOW w AS (PARTITION BY g ORDER BY id)",
        );
        let cols = || {
            vec![
                col("g", "int", "int", None),
                col("id", "int", "int", None),
                col("rn", "bigint", "bigint", None),
            ]
        };
        let lay = |p: &ViewPlan| {
            let pos: Vec<usize> = (0..p.unit_exprs.len()).collect();
            layout(cols(), 3, pos, true)
        };
        // Both must be the plan class this PR made sweepable — a window whose partitions ARE the unit —
        // or the test below would be asserting something about a different shape than the bail guards.
        for (name, p) in [("the accepted twin", &without), ("the refused twin", &with)] {
            assert!(
                matches!(p.mode, Mode::Grouped),
                "{name}: not the grouped-window class the bail guards: mode={:?} having={:?} window={:?}, unit_exprs={}",
                p.mode,
                p.clauses().having_sql,
                p.clauses().window_sql,
                p.unit_exprs.len()
            );
            assert!(
                p.named_windows() && !p.unit_exprs.is_empty(),
                "{name}: a window plan with a unit was expected: window={:?} unit_exprs={}",
                p.clauses().window_sql,
                p.unit_exprs.len()
            );
        }
        assert!(
            without.clauses().having_sql.is_none(),
            "the accepted twin must carry no HAVING: {:?}",
            without.clauses().having_sql
        );
        let ok = streamable(&without, &lay(&without));
        assert!(
            ok.is_ok(),
            "a grouped-window plan WITHOUT a HAVING must stay streamable, or the sweeping this PR \
             added is off rather than bounded: {:?}",
            ok.err().map(|e| e.to_string())
        );
        let refused = streamable(&with, &lay(&with));
        let why = refused
            .as_ref()
            .err()
            .map(|e| e.to_string())
            .unwrap_or_else(|| "<the plan was ACCEPTED>".to_string());
        assert!(
            refused.is_err(),
            "a HAVING that can drop rows inside a partition must be refused: pass T deletes the units \
             a chunk does not contain, so a units statement its own HAVING narrows makes the target \
             LOSE the rows of the partitions it dropped. mode={:?} having={:?} window={:?}",
            with.mode,
            with.clauses().having_sql,
            with.clauses().window_sql
        );
        assert!(
            why.contains("HAVING"),
            "it must be the HAVING that refused the plan, not some other conjunct of the guard: {why}"
        );
    }

    /// The vanished-unit read is the units cursor with the chunk's filter AND-ed onto the plan's
    /// own `WHERE`: the plan's FROM clause and nothing else, its `GROUP BY` and `HAVING` kept (a
    /// unit the grouped result drops has no rows in the view), the keys only.
    #[test]
    fn the_vanished_read_is_the_units_cursor_plus_the_chunk_filter() {
        let p = ev_plan(
            "CREATE VIEW v AS SELECT g, COUNT(*) AS n FROM ev WHERE g > 0 GROUP BY g \
             HAVING COUNT(*) > 2",
        );
        assert!(p.is_incremental(), "{:?}", p.mode);
        let l = layout(
            vec![
                col("g", "int", "int", None),
                col("n", "bigint", "bigint", None),
            ],
            2,
            vec![0],
            true,
        );
        let l = finished(&l, &p);
        assert_eq!(l.reads.unit, vec![UnitRead::Raw]);
        let cols = &p.unit_exprs;
        let build = |c: &UnitChunk| {
            let (f, _) = c.filter_typed(&p.unit_exprs, &l.unit_kinds());
            let (sql, ps) = chunk_units_sql(&p, &l, c).unwrap();
            (sql, f, ps)
        };
        // The integer fast path: literals, no parameters, and one bounded index lookup per unit.
        let ints = UnitChunk::Ints(vec![1, 2, 9]);
        let (sql, f, params) = build(&ints);
        assert!(
            sql.starts_with(&format!(
                "SELECT {}, {}, {} FROM {}",
                cols[0],
                p.clauses().projection[0],
                p.clauses().projection[1],
                p.clauses().from_sql
            )),
            "{sql}"
        );
        assert!(
            sql.contains(&format!(
                "WHERE ({}) AND ({})",
                p.clauses().where_sql.clone().unwrap(),
                f
            )),
            "the plan's filter and the chunk's, neither alone: {sql}"
        );
        assert!(sql.contains("GROUP BY"), "{sql}");
        assert!(sql.contains("HAVING COUNT(*) > 2"), "{sql}");
        assert!(
            sql.ends_with(&format!(" ORDER BY {}", cols[0])),
            "the order is the select list: {sql}"
        );
        assert!(params.is_empty(), "an Ints chunk binds nothing: {params:?}");
        // A keys chunk binds a parameter per column of every key; a NULL key is a literal, and a
        // key whose text the collation matches is the server's to judge, never ours.
        let keys = UnitChunk::Keys(vec![
            Key::from([Datum::Bytes(b"a".to_vec())]),
            Key::from([Datum::Null]),
        ]);
        let (sql, f, params) = build(&keys);
        assert!(
            sql.contains(&format!(
                "WHERE ({}) AND ({})",
                p.clauses().where_sql.clone().unwrap(),
                f
            )),
            "{sql}"
        );
        assert!(f.contains("IS NULL"), "the NULL key: {f}");
        assert_eq!(params.len(), 1, "the NULL is a literal: {params:?}");
    }
}
