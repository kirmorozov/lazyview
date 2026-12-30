//! #278 — the index set of a managed view table (owner rulings D1, D6, D7, D9; the three kinds of
//! index and what each one owes lazyview, owner rulings of 2026-12-04).
//!
//! A view's table carries three kinds of index, and only the first two are lazyview's:
//!
//! 1. **engine indexes** — the keys that keep the view up to date: `PRIMARY` / `{table}_pkey`,
//!    `_lv_row`, `_lv_unit`, `_lv_a<k>`, `_lv_p<k>` ([`is_engine_key`]). Created with the table,
//!    kept on every path, never dropped, never reported.
//! 2. **declared indexes** — the follow-up statements of the definition
//!    (`CREATE [UNIQUE|FULLTEXT] INDEX name ON <view> (cols)` or `ALTER TABLE … ADD …`, parsed in
//!    [`crate::analyze::decls`]). They are a *desired state*, never a command: lazyview creates
//!    them, changes them and drops them to match the definition. Which ones it built is its own
//!    record ([`crate::stats::BuiltIndex`]), kept per view and target beside the failed and the
//!    pending record.
//! 3. **hand-made indexes** — anything else on the table: added by a user or a tool, not declared.
//!    NORMAL. lazyview leaves them alone: never dropped, never logged, never an error. Its only
//!    service to them is to carry one over a rebuild ([`HandMade`]), because a rebuild swaps in a
//!    NEW table and an index the operator put on the old one would otherwise vanish with it.
//!
//! So the online pass converges a table to `E ∪ declared` and does not touch anything else: a
//! declaration added later, an index of kind 2 the operator dropped by hand, and a
//! same-name-different-columns declaration all end in the same place; a hand-made extra ends in
//! no place at all — it stays. To tell kind 2 from kind 3 the pass asks the record, never the
//! shape: an index lazyview built and that the definition no longer declares is kind 2 (drop),
//! anything else that is not an engine key is kind 3 (leave).
//!
//! Two seams apply the same plan:
//!
//! * the **shadow** table of a build, before it is filled ([`apply_shadow`]): a freshly created,
//!   empty table takes plain `CREATE [UNIQUE|FULLTEXT] INDEX` statements with no online clause at
//!   all, which is also how a FULLTEXT index arrives — MySQL-family FULLTEXT can never be built
//!   online (online-ddl-research.md item 1), and the shadow path is the only place it may be.
//!   PostgreSQL sends its plain form there too (#819), not the `CONCURRENTLY` one: that statement
//!   waits for every snapshot older than itself, so a transaction on some other table of the
//!   database would hold a first build to its `lock_timeout`, although the table has no readers
//!   yet.
//! * the **live** table ([`converge`], `online = true`): every statement carries the product's
//!   online clause explicitly — `CREATE [UNIQUE|FULLTEXT] INDEX … ON t (…)` and
//!   `DROP INDEX … ON t` with `ALGORITHM=INPLACE, LOCK=NONE` on MySQL/Percona, and on MariaDB
//!   `ALGORITHM=NOCOPY, LOCK=NONE` (then `ALGORITHM=NOCOPY` alone where the table already carries a
//!   `FULLTEXT`, which forbids `LOCK=NONE` outright) with the drop spelled `ALTER TABLE … DROP INDEX`
//!   because MariaDB's `DROP INDEX` grammar has no algorithm or lock option — `CREATE INDEX
//!   CONCURRENTLY` on PostgreSQL. The clause is an assertion that the server refused to copy the
//!   table, not an optimization, and it is the product's answer that decides its shape (#332). A
//!   `FULLTEXT` that is missing from a live table is not attempted at all: the caller serves it by
//!   the shadow path.
//!
//! The session runs the DDL with a small `lock_wait_timeout`, so an idle transaction holding a
//! metadata lock costs one short failed statement and a retry on the engine's backoff rather
//! than a stalled flush loop (online-ddl-research.md item 5).

use anyhow::{anyhow, bail, ensure, Result};
use mysql_async::prelude::*;

use super::postgres::IndexForm;
use super::{
    q, unit_index, Conn, KeyPlan, Kind, Product, ServerInfo, MAX_KEY_PARTS, MY_KEY_BYTES,
    PG_KEY_BYTES,
};
use crate::analyze::decls::{IndexDecl, PkDecl};
use crate::metrics::Metrics;
use crate::mv::{DeclPk, Layout};

/// How long one online statement may wait for a metadata lock before the pass gives up and
/// retries later (MDL, online-ddl-research.md item 5).
const MDL_WAIT_S: u64 = 2;

/// Puts a connection into the shape the declared-index pass runs on: the DDL's short
/// `lock_wait_timeout`, set **once at connect** so that every statement of the pass pays it — the
/// index-set reads of `information_schema` included, not only the `ALTER`. The pass runs on a
/// connection of its own (`Engine::decl_conn`) precisely because a metadata-lock wait must cost
/// this session alone: on the flush thread's write connection the same wait stopped every view's
/// writes on the target, and the lowered session value would have become the write session's.
///
/// [`mysql_apply`] sends the same statement again before it writes: the setting is a property of
/// the statement's session, so a caller that hands this module some other connection gets the
/// guarantee too, and the engine's connect-time call costs one statement per connection.
pub(crate) async fn prepare_session(conn: &mut Conn, metrics: &Metrics) -> Result<()> {
    match conn {
        Conn::Mysql(c) => {
            let sql = format!("SET SESSION lock_wait_timeout = {MDL_WAIT_S}");
            mysql_stmt(c, "setting the reconcile lock wait", sql, metrics).await
        }
        // No short bound on PostgreSQL, on purpose (#782). `CREATE INDEX CONCURRENTLY` blocks no
        // writer, but it WAITS: for the table's writers before the build, and for every older
        // snapshot in the database after it. A timeout in that second wait throws a finished build
        // away. The session's general `lock_timeout` (`lock_wait_s`) already costs that when a
        // snapshot outlives it, and the pause between attempts then doubles per index (#807,
        // `crate::engine::reconcile::IdxWaits`); a bound like `MDL_WAIT_S` would cost it for a query
        // of a few seconds.
        //
        // Waiting with no bound at all would need no second build, and is not done: the statement
        // holds SHARE UPDATE EXCLUSIVE on the view's table until it ends, so for as long as a
        // snapshot that may have nothing to do with the view stands, no rebuild of the view could
        // swap its table in, a removed view's table could not be dropped, and every other view's
        // index pass on this target would queue behind the one connection.
        //
        // Neither a start nor a write waits behind these statements: a start sends no index DDL
        // (`Engine::record_owed_at_start`), and a live turn runs on its own task.
        Conn::Postgres(_) => Ok(()),
    }
}

/// One declared index, in the shape it must have on the table. `parts` is the key as the target
/// family's DDL renders it: a B-tree key through [`super::fit_key`] and therefore budget-checked,
/// a MySQL-family `FULLTEXT` through [`fulltext_key`] — whole columns, checked against the rules of
/// that index type instead of against the byte budget (#648).
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Wanted {
    /// The physical name on the target (PostgreSQL may prefix it, [`Naming`]).
    pub(crate) name: String,
    /// The name the declaration wrote: what a [`Refusal`] and the record name.
    pub(crate) declared: String,
    /// The statements this index stands for: one, or several identical in shape (E2). A refusal
    /// of the index is a refusal of each, so none of them is tried again.
    pub(crate) stmts: Vec<String>,
    /// The declared columns, in the declared order: what `SEQ_IN_INDEX` must read back (H4).
    pub(crate) cols: Vec<String>,
    pub(crate) parts: String,
    pub(crate) unique: bool,
    pub(crate) fulltext: bool,
}

/// One index the target reports for the table, in the same shape, so the two sides compare.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Actual {
    pub(crate) name: String,
    pub(crate) cols: Vec<String>,
    pub(crate) unique: bool,
    pub(crate) fulltext: bool,
    /// PostgreSQL only: `pg_index.indisvalid = false`, the aftermath of a failed
    /// `CREATE INDEX CONCURRENTLY` that an `IF NOT EXISTS` would silently keep.
    pub(crate) invalid: bool,
    /// The table's PRIMARY KEY, whichever name the family gives it (`PRIMARY` on the MySQL family,
    /// `{table}_pkey` on PostgreSQL): `pg_index.indisprimary` there, the name here. The reconcile
    /// pass asks it of the declared key ([`pk_state`]); nothing else compares a key by name, because
    /// a declared key's physical name is the engine's, never the user's.
    pub(crate) primary: bool,
}

impl Actual {
    /// Whether the table carries this index as the pass wants it: same physical name, same shape,
    /// valid. The engine's own test for "the declaration is served" — the periodic plan owes such a
    /// index nothing, and a failed record of it is a memory, not a verdict (#809).
    pub(crate) fn matches(&self, w: &Wanted) -> bool {
        !self.invalid
            && self.name.eq_ignore_ascii_case(&w.name)
            && self.unique == w.unique
            && self.fulltext == w.fulltext
            && self.cols.len() == w.cols.len()
            && self
                .cols
                .iter()
                .zip(w.cols.iter())
                .all(|(a, b)| a.eq_ignore_ascii_case(b))
    }
}

/// Whether `name` is one of lazyview's own indexes of the table `table`: the reconcile never drops
/// or renames one (H6 (c): "dropping or renaming any `_lv_*` index is a test failure"), and on
/// PostgreSQL the primary-key CONSTRAINT's index is the name the SERVER computes for that table,
/// `{table}_pkey`.
///
/// The `_pkey` arm is the EXACT computed name, never a suffix match: an index a user named
/// `orders_pkey_hist` is the user's, not the engine's, and is reconciled like any other declared
/// key (kept while it is declared and matches, dropped when it is not) — it must not be adopted as
/// engine property, which a suffix test would silently do (lv-super order msg_0b786f086d67, on the
/// generic guard's PASS at `c71109a`, 0 findings, msg_08dce71359a1).
pub(crate) fn is_engine_key(table: &str, name: &str) -> bool {
    name == "PRIMARY"
        || name.contains("_lv_")
        || name.eq_ignore_ascii_case(&format!("{table}_pkey"))
}

/// One **hand-made** index of a view's table (kind 3 of the module header): the table carries it,
/// lazyview never built it from a declaration and it is not one of the engine's own keys.
///
/// Hand-made indexes are NORMAL (owner, 2026-12-04: "no user indexes is ok and normal", "handmade
/// index is normal"): no reconcile drops one, no pass logs one, none is ever an error. The ONE thing
/// lazyview does for them is to carry one over a REBUILD — the swap puts a NEW table in place, and
/// an index the operator made on the old one would otherwise vanish with it ("automagically
/// reconsile"). Carrying means reading them off the old table ([`hand_made`]) and creating the same
/// index on the new one; an index that cannot be re-created (its column is gone, a kind lazyview
/// does not render) is the ONE ERROR line the owner's ruling of 2026-12-04 allows, and the swap goes
/// on without it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct HandMade {
    /// The name on the table — the name the carried index keeps on the new table.
    pub(crate) name: String,
    /// The indexed columns, in key order.
    pub(crate) cols: Vec<String>,
    /// The prefix length of each column as the index stores it (MySQL's `SUB_PART`), `None` = the
    /// whole column. Only the MySQL family has these: PostgreSQL builds no prefixed index.
    pub(crate) parts: Vec<Option<u64>>,
    pub(crate) unique: bool,
    pub(crate) fulltext: bool,
    /// `Some(reason)`: this index cannot be re-created from what the catalog says about it — an index
    /// kind lazyview does not render (SPATIAL, a GIN), an expression column, a partial index. It is
    /// the `why` of the ONE ERROR line; `None` means [`HandMade::wanted`] can render it.
    pub(crate) why: Option<String>,
}

impl HandMade {
    /// The `Wanted` shape the apply of a shadow or a live table sends for this index, `None` when it
    /// cannot be re-created ([`HandMade::why`]). The key is rendered exactly as the catalog reported
    /// it — quoted for the family, prefix included where the index stores one — because a carried
    /// index has to be the SAME index, not a shape lazyview chose. `stmts` stays empty: this is not a
    /// declaration, so it has no statement to fingerprint and nothing of it is ever recorded failed.
    pub(crate) fn wanted(&self, kind: Kind) -> Option<Wanted> {
        if self.why.is_some() {
            return None;
        }
        let parts = self
            .cols
            .iter()
            .enumerate()
            // One entry per column, and a missing entry means the whole column: PostgreSQL's read
            // renders no prefixed index at all and leaves the list empty. Zip would stop at the
            // shorter side and render `CREATE INDEX … ()`, which the server answers as a syntax
            // error — recorded as a declaration's refusal, so the index was simply not there.
            .map(|(i, c)| match self.parts.get(i).copied().flatten() {
                Some(n) => format!("{}({n})", super::quote_ident(kind, c)),
                None => super::quote_ident(kind, c),
            })
            .collect::<Vec<_>>()
            .join(", ");
        Some(Wanted {
            name: self.name.clone(),
            declared: self.name.clone(),
            stmts: Vec::new(),
            cols: self.cols.clone(),
            parts,
            unique: self.unique,
            fulltext: self.fulltext,
        })
    }

    /// The persisted form of this index, for `_lazyview_state.carry_indexes`
    /// ([`crate::meta::set_carry_indexes`]) — the only copy of an operator's key once the table the
    /// rebuild replaced is dropped. `None` for an index that cannot be re-created: an engine that
    /// comes back must not be handed a shape it would refuse again at every start, and the ERROR for
    /// that index was written by the build that read it.
    pub(crate) fn carried(&self, target: &str) -> Option<crate::stats::CarryIndex> {
        if self.why.is_some() || self.cols.is_empty() {
            return None;
        }
        Some(crate::stats::CarryIndex {
            target: target.to_string(),
            index: self.name.clone(),
            columns: self.cols.clone(),
            // One entry per column, always: `wanted` reads a missing entry as the whole column, and
            // the record is the same rule, so a shorter list would mean something else to the reader
            // that finds it after a restart.
            parts: (0..self.cols.len())
                .map(|i| self.parts.get(i).copied().flatten())
                .collect(),
            unique: self.unique,
            fulltext: self.fulltext,
        })
    }

    /// The index a persisted [`crate::stats::CarryIndex`] describes. `why` is `None`: only a
    /// renderable index was ever written ([`HandMade::carried`]), and `parts` is one entry per column
    /// by that same rule.
    pub(crate) fn from_carried(c: &crate::stats::CarryIndex) -> Self {
        Self {
            name: c.index.clone(),
            cols: c.columns.clone(),
            parts: c.parts.clone(),
            unique: c.unique,
            fulltext: c.fulltext,
            why: None,
        }
    }
}

/// The columns of `layout` a user statement may index: the projection, not the hidden
/// `_lv_u*`/`_lv_a*` columns the engine appended.
fn visible<'a>(layout: &'a Layout, col: &str) -> Option<&'a crate::mv::MvCol> {
    layout
        .cols
        .iter()
        .take(layout.n_visible)
        .find(|c| c.name.eq_ignore_ascii_case(col))
}

/// The view's declared UNIQUE indexes resolved against `layout` (#650, see
/// [`Layout::declared_unique`]): every UNIQUE declaration whose columns the view projects, once per
/// name (E2: the same statement written twice is one index). A declaration over a column the view
/// does not project is refused where it would be built ([`desired`]) and never reaches a table, so
/// there is nothing for the write order to keep free for it.
pub(crate) fn unique_cols<'a>(
    decls: impl IntoIterator<Item = &'a IndexDecl>,
    layout: &Layout,
) -> Vec<crate::mv::UniqueCols> {
    let mut out: Vec<crate::mv::UniqueCols> = Vec::new();
    for d in decls {
        if !d.unique || d.fulltext || out.iter().any(|u| u.name.eq_ignore_ascii_case(&d.name)) {
            continue;
        }
        let pos: Option<Vec<usize>> = d
            .cols
            .iter()
            .map(|c| {
                layout
                    .cols
                    .iter()
                    .take(layout.n_visible)
                    .position(|m| m.name.eq_ignore_ascii_case(c))
            })
            .collect();
        if let Some(pos) = pos.filter(|p| !p.is_empty()) {
            out.push(crate::mv::UniqueCols {
                name: d.name.clone(),
                pos,
            });
        }
    }
    out
}

/// Whether a MySQL-family column can carry a FULLTEXT index: InnoDB indexes only the character
/// and text types (E9: a FULLTEXT over `DECIMAL` is a named refusal, not a server error).
///
/// The BLOB family is deliberately NOT one of them (#660, guard note of 2026-12-09): a `BLOB` is a
/// *binary* string, and both products document FULLTEXT over `CHAR`/`VARCHAR`/`TEXT` alone (MySQL 8.4
/// §15.1.15, MariaDB's Full-text Indexes page). Listing `blob` here handed such a declaration to the
/// server and reported whatever raw error it answered with; the index-failure rule says the engine
/// says it itself, as the ONE named ERROR of [`fulltext_key`] — the same line the `INT` column earns,
/// naming the index, the view, the product and the column's type.
fn fulltext_capable(col: &crate::mv::MvCol) -> bool {
    matches!(
        col.data_type.to_ascii_lowercase().as_str(),
        "char" | "varchar" | "tinytext" | "text" | "mediumtext" | "longtext"
    )
}

/// What one MySQL-family product will and will not do with a declared index (#332): the gate is
/// driven per **product**, because the two products of the MySQL family answer `FULLTEXT` and
/// `LOCK=NONE` differently and the SQL family alone cannot tell them apart. Every entry is a
/// documented server behaviour, cited where it is set — never a preference — and the last one is
/// precisely the reason the red case of #332 demanded a product answer. The rule that MariaDB adds
/// only one `FULLTEXT` at a time (online-ddl-research.md item 1) needs no entry: it is what the
/// pass's one-index-per-statement form satisfies (see [`mysql_apply`]).
struct KindRules {
    /// A `FULLTEXT` index may only be built over character and text columns. Both products: InnoDB
    /// indexes `CHAR`/`VARCHAR`/`TEXT` (MySQL 8.4 §15.1.15 "Full-Text Indexes": "can include only
    /// `CHAR`, `VARCHAR`, and `TEXT` columns"; MariaDB's Full-text Indexes page agrees), so E9's
    /// named refusal is a truth of both products that the table still carries per product.
    fulltext_needs_text: bool,
    /// A `FULLTEXT` index of a **live** table can never be built online, so it belongs to the shadow
    /// path (online-ddl-research.md item 1: MySQL permits no concurrent DML and answers `LOCK=NONE`
    /// with error 1846, and its first `FULLTEXT` rebuilds the table for the hidden `FTS_DOC_ID`;
    /// MariaDB needs the same one-time INPLACE rebuild).
    fulltext_never_online: bool,
    /// `LOCK=NONE` is refused while the table carries a `FULLTEXT` index: MariaDB, "once a table HAS
    /// a FULLTEXT index, no ALTER can run with `LOCK=NONE` at all" (online-ddl-research.md item 1).
    /// The clause then asserts the copy-free algorithm alone, which is still an assertion — a server
    /// that would copy the table refuses rather than blocking the writers. Before #332 the clause was
    /// asserted whatever the table held, so a second declared index on a view table that already
    /// carried a `FULLTEXT` could never be built on MariaDB.
    lock_none_needs_no_fulltext: bool,
}

/// MySQL, and Percona Server for MySQL with it ([`Product`]'s note says why they share a row).
const MYSQL_RULES: KindRules = KindRules {
    fulltext_needs_text: true,
    fulltext_never_online: true,
    lock_none_needs_no_fulltext: false,
};

/// MariaDB: the copy-free algorithm is `NOCOPY`, and no `LOCK=NONE` at all on a table that already
/// has a `FULLTEXT` (online-ddl-research.md items 1 and 2).
const MARIADB_RULES: KindRules = KindRules {
    fulltext_needs_text: true,
    fulltext_never_online: true,
    lock_none_needs_no_fulltext: true,
};

/// The kind gate of one product. A PostgreSQL target is gated by its family instead: `FULLTEXT` is
/// no index type PostgreSQL has at all, so there is no product to be per- about.
fn rules(product: Product) -> &'static KindRules {
    match product {
        Product::Mysql => &MYSQL_RULES,
        Product::MariaDb => &MARIADB_RULES,
    }
}

/// The name a refusal gives a product, in the family's own vocabulary (`target mysql`, `target
/// mariadb`), so an operator reading `_lazyview_state.last_error` learns which product refused.
fn product_name(product: Product) -> &'static str {
    match product {
        Product::Mysql => "mysql",
        Product::MariaDb => "mariadb",
    }
}

/// Which online algorithm one statement asserts. The products spell their copy-free form
/// differently ([`MYSQL_RULES`] / [`MARIADB_RULES`]); `Inplace` is the documented fallback for a
/// shape the server has no `NOCOPY` for, still an assertion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Algorithm {
    /// The product's own online form: `INPLACE` on MySQL, `NOCOPY` on MariaDB.
    Native,
    /// Plain `INPLACE`, after the server refused the product's first choice.
    Inplace,
}

/// The online clauses one MySQL-family statement carries, as the product and the index set of the
/// table it targets decide them (`have_fulltext`: whether that table already carries a `FULLTEXT`
/// index). They are an ASSERTION, never an optimization (D6): `ALGORITHM`/`LOCK` are written so a
/// server that would copy the table or block the writers refuses with an error instead.
///
/// `sep` separates the two clauses, and it is the caller's grammar that decides it: `CREATE INDEX`
/// and `DROP INDEX … ON t` take `[algorithm_option | lock_option] …`, options written after the
/// statement with no commas (MySQL 8.4 §15.1.15, §15.1.27), while the `ALTER TABLE` list MariaDB's
/// `DROP INDEX` is mapped to is a comma-separated `alter_option` list (MariaDB's `ALTER TABLE`). The
/// text has no leading separator: each renderer puts the one its statement needs in front
/// ([`add_sql`], [`drop_sql`]).
fn online_clause(product: Product, algorithm: Algorithm, have_fulltext: bool, sep: &str) -> String {
    let alg = match (product, algorithm) {
        (Product::Mysql, _) => "INPLACE",
        (Product::MariaDb, Algorithm::Native) => "NOCOPY",
        (Product::MariaDb, Algorithm::Inplace) => "INPLACE",
    };
    let mut out = format!("ALGORITHM={alg}");
    if !(rules(product).lock_none_needs_no_fulltext && have_fulltext) {
        out.push_str(sep);
        out.push_str("LOCK=NONE");
    }
    out
}

/// Whether a failed statement failed because the server refuses the algorithm it was asserted with
/// (the one case with a documented second form, see [`Algorithm::Inplace`]).
fn refused_algorithm(e: &anyhow::Error) -> bool {
    format!("{e:?}").to_ascii_lowercase().contains("algorithm")
}

/// The second form to retry with after the server refused the algorithm it was asserted with:
/// MariaDB's `NOCOPY` has the documented `INPLACE` fallback (online-ddl-research.md item 2), and
/// MySQL, whose first choice already is `INPLACE`, has none — sending the same clause again would
/// only queue a second pending exclusive metadata lock for an answer the server already gave.
fn algorithm_fallback(product: Product) -> Option<Algorithm> {
    match product {
        Product::Mysql => None,
        Product::MariaDb => Some(Algorithm::Inplace),
    }
}

/// The budget error of a declared key that does not fit (E11 (c)): it quotes the seam's own
/// numbers, names the index and the view, and says whose budget was too tight.
fn budget_error(view: &str, d: &IndexDecl, plan: &KeyPlan) -> anyhow::Error {
    let family = match plan.dialect {
        Kind::Mysql => "mysql",
        Kind::Postgres => "postgres",
    };
    anyhow!(
        "index `{}` of view `{view}` is over the key budget of target {family}: MY_KEY_BYTES \
         {MY_KEY_BYTES} / PG_KEY_BYTES {PG_KEY_BYTES} / MAX_KEY_PARTS {MAX_KEY_PARTS} ({} parts, \
         key ({})). Shorten a column or index fewer columns; lazyview never adds a prefix a \
         declaration did not write",
        d.name,
        d.cols.len(),
        d.cols.join(", "),
    )
}

/// How the declared indexes of ONE view are named on ONE target (#278, E7 (c) PG). A MySQL-family
/// server names indexes per table, so a declaration is created exactly as the user wrote it.
/// PostgreSQL names them per SCHEMA, and every view routed at a target shares that target's
/// schema, so a name two views both declare cannot exist twice as written — the raw 42P07 death
/// E7 (c) forbids. Only the engine can see both views, so it is the one that says which names must
/// carry the table prefix, and which physical names another view already owns.
#[derive(Debug, Clone, Default)]
pub(crate) struct Naming {
    /// Declared names (folded to lower case) this view shares with another view of the same
    /// schema: rendered `{view}_{name}`, the reading E7 (c) recommends (Q3) and the one
    /// `src/target/postgres.rs` already uses for the engine's own keys (`{table}_pkey`).
    pub(crate) shared: Vec<String>,
    /// Physical names another view of the same schema will use: a declaration may not take one.
    pub(crate) taken: Vec<String>,
}

impl Naming {
    fn shared_for(&self, name: &str) -> bool {
        let n = name.to_ascii_lowercase();
        self.shared.iter().any(|s| s == &n)
    }

    fn taken_for(&self, name: &str) -> bool {
        self.taken.iter().any(|t| t.eq_ignore_ascii_case(name))
    }
}

/// A declaration one target cannot take (#278, owner 2026-12-01: "if we cant get index in first
/// time, log error, forget about it"): refused by the checks of [`desired`], or by the server's
/// own answer to its statement ([`is_refusal`]). It never fails the view: the engine logs it once,
/// records it, and the view is maintained without it.
#[derive(Debug, Clone, PartialEq)]
pub(crate) struct Refusal {
    /// The declared name.
    pub(crate) name: String,
    /// The statements refused (see [`Wanted::stmts`]): what the engine's record is keyed by.
    pub(crate) stmts: Vec<String>,
    pub(crate) reason: String,
}

impl Refusal {
    fn of(d: &IndexDecl, e: &anyhow::Error) -> Refusal {
        Refusal {
            name: d.name.clone(),
            stmts: vec![d.stmt.clone()],
            reason: format!("{e:#}"),
        }
    }

    /// The server's refusal of `w`'s own statement.
    pub(crate) fn of_wanted(w: &Wanted, e: &anyhow::Error) -> Refusal {
        Refusal {
            name: w.declared.clone(),
            stmts: w.stmts.clone(),
            reason: format!("{e:#}"),
        }
    }

    /// Whether this is the refusal of a CARRIED index (a hand-made one a rebuild left for the pass,
    /// [`HandMade::wanted`]) rather than of a declaration: a carried index has no statement of its
    /// own, a declaration always has one. A declaration and a carry can share a name only until
    /// [`with_carry`] gives it to the declaration, and the declaration's verdict is not the carry's.
    pub(crate) fn of_carried(&self) -> bool {
        self.stmts.is_empty()
    }
}

/// What the failed/satisfied record and `/stats` call a declared key that gave itself no name: the
/// name every MySQL-family table already gives its key, and the one the plan's records use.
pub(crate) const PRIMARY_NAME: &str = "PRIMARY";

/// The key a view's definition declares, checked against the layout its tables are built from
/// (owner ruling of 2026-12-03; the sibling of [`desired`], which does the same job for indexes).
///
/// **The rule: accepted iff the declared column SET equals [`Layout::unit_pos`] and the key this
/// layout gives the table is a PRIMARY KEY. The ORDER is the user's.** The order is exactly what a
/// key over the same columns can still express — it is InnoDB's clustering choice and PostgreSQL's
/// index order — so the declaration is honoured for it. What is NOT accepted:
///
/// * a different SET (extra columns, or fewer): the engine's key is the view's unit key, which
///   every writer, [`super::row_index`] and the unit filters depend on, so a second key over other
///   columns would mean a second UNIQUE over the unit beside the user's — two unique indexes
///   maintained on every write to buy a clustering preference, and a row-key classification that
///   would rest on a proof instead of on the text of the code. Refused, with the unit key it asked
///   for.
/// * a layout whose key is not a PRIMARY KEY at all (a nullable or TEXT/BLOB/JSON unit column, a
///   hidden unit column, a view whose rows are not unique per unit, a key over the index budget):
///   there is no key to name, and inventing one the engine then has to route around is exactly the
///   degradation the owner ruled against. Refused with the condition it lacks.
///
/// A refusal is inert by construction: it is recorded through #469's seam (one ERROR,
/// `_lazyview_state.failed_indexes`, `/stats`, no retry until the statement's fingerprint changes)
/// and the layout keeps `decl_pk: None`, so the view runs on the key the engine derived, unbuilt and
/// unrebuild, with its rows untouched.
pub(crate) fn plan_pk(
    view: &str,
    pk: Option<&PkDecl>,
    layout: &Layout,
) -> (Option<DeclPk>, Option<Refusal>) {
    let Some(pk) = pk else {
        return (None, None);
    };
    let refused = |reason: String| {
        (
            None,
            Some(Refusal {
                name: pk.name.clone().unwrap_or_else(|| PRIMARY_NAME.to_string()),
                stmts: vec![pk.stmt.clone()],
                reason,
            }),
        )
    };
    // The declared columns as positions, which is what the key's DDL and every comparison need.
    // The grammar already checked they are columns the view defines; a layout whose projection
    // changed under the statement (a definition edited while a build ran) says so here.
    let mut pos: Vec<usize> = Vec::with_capacity(pk.cols.len());
    for c in &pk.cols {
        let Some(i) = (0..layout.n_visible).find(|&i| layout.cols[i].name.eq_ignore_ascii_case(c))
        else {
            return refused(format!(
                "the column `{c}` is not one the view projects; its columns are ({})",
                layout
                    .cols
                    .iter()
                    .take(layout.n_visible)
                    .map(|c| c.name.as_str())
                    .collect::<Vec<_>>()
                    .join(", "),
            ));
        };
        pos.push(i);
    }
    // SET equality with the unit key. Order-free here: the order is the part of the declaration the
    // engine honours, so it must not decide whether the declaration means anything at all.
    if pos.len() != layout.unit_pos.len() || !layout.unit_pos.iter().all(|u| pos.contains(u)) {
        return refused(format!(
            "a view's PRIMARY KEY is its unit key written in another order, not a different set of \
             columns: it names ({}) while the view's unit key is ({})",
            pk.cols.join(", "),
            unit_names(layout),
        ));
    }
    // And the layout must actually give the table a primary key: `unit_index` is the one seam that
    // decides it, asked with the view's own budget (the tightest of its targets, as every key of the
    // view is sized), so a declaration accepted here is one the build can render inline on EVERY
    // target of the view.
    let plan = KeyPlan::for_layout(layout, Kind::from_key_budget(layout.key_budget));
    if !matches!(unit_index(layout, &plan), Some((true, _))) {
        return refused(pk_not_primary(view, layout, &plan));
    }
    (
        Some(DeclPk {
            pos,
            name: pk.name.clone(),
        }),
        None,
    )
}

/// The names of `layout`'s unit columns, comma-separated: what a refusal quotes as the key the view
/// really has, so the operator reads the difference instead of guessing it.
fn unit_names(layout: &Layout) -> String {
    layout
        .unit_pos
        .iter()
        .map(|&p| layout.cols[p].name.as_str())
        .collect::<Vec<_>>()
        .join(", ")
}

/// The condition `layout` lacks that a declared key needs (see [`plan_pk`]), named in its refusal.
/// Every arm is a fact the layout holds: the same conditions [`crate::mv::layout_from`] weights
/// when it sets [`Layout::primary`], plus the budget `unit_index` asks.
fn pk_not_primary(view: &str, layout: &Layout, plan: &KeyPlan) -> String {
    let unit: Vec<&crate::mv::MvCol> = layout.unit_pos.iter().map(|&p| &layout.cols[p]).collect();
    // `identity` is the unit columns exactly when the plan proved the view's rows unique per unit
    // (`crate::mv::layout_from`), which is the one condition no declaration can supply afterwards.
    let unique_per_unit = !layout.unit_pos.is_empty() && layout.identity == layout.unit_pos;
    if !unique_per_unit {
        return format!(
            "the rows of view `{view}` are not unique per its unit key ({}), so its table carries \
             a plain index where the key would be, not a primary key: declare a PRIMARY KEY only \
             over a GROUP BY the view is unique by",
            unit_names(layout)
        );
    }
    if let Some(c) = unit.iter().find(|c| c.nullable) {
        return format!(
            "its column `{}` is nullable and a PRIMARY KEY cannot hold NULL: declare the key over \
             columns the view can prove NOT NULL",
            c.name
        );
    }
    if let Some(c) = unit.iter().find(|c| {
        c.data_type.contains("text") || c.data_type.contains("blob") || c.data_type == "json"
    }) {
        return format!(
            "its column `{}` is of type {}, which this server will not put in a primary key: \
             declare the key over the other columns",
            c.name, c.data_type
        );
    }
    if layout.unit_pos.iter().any(|&p| p >= layout.n_visible) {
        return "one of its columns is a hidden unit column of the engine's (`_lv_*`), which is not \
             part of the view an operator declared a key on".to_string();
    }
    let parts: Vec<(&crate::mv::MvCol, super::KeyPart)> =
        unit.iter().map(|c| (*c, plan.part(c))).collect();
    let bytes: Option<u64> = parts.iter().map(|(_, k)| k.full_bytes()).sum();
    format!(
        "the key does not fit the index budget of the view's targets: {} parts of {bytes:?} bytes \
         against {} ({}). Declare it over fewer or shorter columns; lazyview never adds a prefix a \
         declaration did not write",
        parts.len(),
        plan.budget,
        MAX_KEY_PARTS,
    )
}

/// What the reconcile pass must do about a view's declared key, read from the index set its table
/// really has (see [`pk_state`]).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PkState {
    /// Nothing declared, or a declaration [`plan_pk`] refused: the table keeps the key the engine
    /// derived, and nothing is owed or recorded for it.
    None,
    /// The table's key IS the declared one, so the declaration is satisfied by it: `name` is the
    /// name the declaration gave the key (`ADD CONSTRAINT n`, else `PRIMARY`) and `cols` the columns
    /// in the declared order. Both go to `/stats` (`covered_keys`) and the name to one INFO line —
    /// satisfied, and never pending.
    Satisfied { name: String, cols: Vec<String> },
    /// The table's key is not the declared one — absent, or the same columns in another order: the
    /// ONE rebuild the shadow path applies (a whole new table with the inline key, then the atomic
    /// swap), never an online `ALTER … ADD/DROP PRIMARY KEY` (the owner's ruling: a key change is
    /// always a rebuild). Until the swap, the key is what the view runs without, so the pending
    /// record carries it under `name`.
    Rebuild { name: String },
}

/// The declared key of `layout` as the table `have` reports it ([`Actual::primary`]) already is,
/// must be rebuilt to become, or says nothing about (see [`PkState`]). Compared position by
/// position: the ORDER is the whole point of a declared key, so a key with the same columns in
/// another order is not a match.
pub(crate) fn pk_state(layout: &Layout, have: &[Actual]) -> PkState {
    let Some(d) = &layout.decl_pk else {
        return PkState::None;
    };
    let cols: Vec<String> = d.pos.iter().map(|&p| layout.cols[p].name.clone()).collect();
    let name = d.name.clone().unwrap_or_else(|| PRIMARY_NAME.to_string());
    let Some(actual) = have.iter().find(|h| h.primary) else {
        return PkState::Rebuild { name };
    };
    let is_key = actual.cols.len() == cols.len()
        && actual
            .cols
            .iter()
            .zip(&cols)
            .all(|(a, b)| a.eq_ignore_ascii_case(b));
    if is_key {
        PkState::Satisfied { name, cols }
    } else {
        PkState::Rebuild { name }
    }
}

/// The columns of the table's own key, lower-case and in the order its DDL writes them, or `None`
/// when the layout gives the table no primary key at all ([`unit_index`]'s answer).
///
/// The plan is the view's own (its budget's widths, see [`Kind::from_key_budget`]), which is the
/// plan every family of the view renders its key with: `KeyPlan::part` reads the widths the budget
/// chose, so the answer cannot differ between a view's MySQL and its PostgreSQL target.
fn pk_key(layout: &Layout) -> Option<Vec<String>> {
    let plan = KeyPlan::for_layout(layout, Kind::from_key_budget(layout.key_budget));
    if !matches!(unit_index(layout, &plan), Some((true, _))) {
        return None;
    }
    Some(
        layout
            .key_cols()
            .iter()
            .map(|&p| layout.cols[p].name.to_ascii_lowercase())
            .collect(),
    )
}

/// Whether the key `key` (as [`pk_key`] renders it) IS the declaration `d`: same columns, same
/// order, and a kind the key can stand in for.
fn pk_covers(d: &IndexDecl, key: &[String]) -> bool {
    !d.fulltext
        && d.cols.len() == key.len()
        && d.cols
            .iter()
            .zip(key)
            .all(|(c, k)| c.eq_ignore_ascii_case(k))
}

/// The declared indexes the table's own PRIMARY KEY covers (rule (d) of the owner's ruling of
/// 2026-12-03): every plain or UNIQUE declaration whose column list is EXACTLY the key's, in the
/// same order. The key enforces the same uniqueness over the same columns, so the second structure
/// would be maintained on every write and consulted by nothing — never created, and reported
/// satisfied rather than pending or failed (see [`desired`], which drops them from what is wanted,
/// and [`crate::stats::CoveredKey`], which is what `/stats` says).
///
/// A prefix or subset of the key is NOT covered: `UNIQUE (a)` beside `PRIMARY KEY (a, b)` still
/// forbids two rows agreeing on `a` alone, which the key does not, so it is built like any other
/// declaration. A `FULLTEXT` over the key's columns is not covered either: full-text search needs
/// its own index, whatever columns another one holds.
pub(crate) fn covered_by_pk(decls: &[IndexDecl], layout: &Layout) -> Vec<(String, Vec<String>)> {
    let Some(key) = pk_key(layout) else {
        return Vec::new();
    };
    decls
        .iter()
        .filter(|d| pk_covers(d, &key))
        .map(|d| (d.name.clone(), d.cols.clone()))
        .collect()
}

/// The proof gate of a declared B-tree UNIQUE (owner 2026-12-29, the query-based UNIQUE proof):
/// the declaration is accepted only when its columns contain every column of one set the view's
/// own SELECT proves unique — an alternative of [`Layout::unique_proof`] (R1 the written or
/// reduced GROUP BY, R2 a SELECT DISTINCT's whole output, R3 the projected whole key of the one
/// table a plain SELECT reads) or the table's real PRIMARY KEY ([`pk_key`], which the target
/// itself enforces). Column order does not matter, and a declaration may add columns to a proven
/// set. Anything else is refused before any statement reaches a target, by [`desired`]'s one
/// refusal path: a UNIQUE the rows only happen to satisfy today breaks on a later source change,
/// which the index-failure rule would then have to drop. Plain and FULLTEXT declarations, and the
/// exact-key rule of [`covered_by_pk`], never come here.
///
/// Cost, for one UNIQUE declaration `d` (guard R3): D = `d`'s declared columns, n = the view's
/// visible columns, S = the proof positions over all its sets (the query's alternatives and the
/// table key), k = one set's length, U = the distinct sets (at most the alternatives plus one). The
/// check is O(D*n + S*D + sum_k (k log k + k log 2U)) comparisons and does no target I/O: the name
/// lookups are O(D*n), the coverage scan O(S*D). Only a refusal also clones, sorts, dedups and
/// inserts each set into a BTreeSet; `log 2U` counts the one comparison of the first insert. A name
/// comparison is one step, since the servers cap identifiers at 64 bytes. `pk_key` is O(n) with at
/// most 16 key-prefix tries (`MAX_KEY_PARTS`). Where it runs, and the sum over the view's
/// declarations: see [`desired`].
fn unique_proven(view: &str, d: &IndexDecl, layout: &Layout) -> Result<()> {
    let shown: Vec<&crate::mv::MvCol> = layout.cols.iter().take(layout.n_visible).collect();
    let declared: Vec<usize> = d
        .cols
        .iter()
        .filter_map(|c| shown.iter().position(|m| m.name.eq_ignore_ascii_case(c)))
        .collect();
    let pk = pk_key(layout).map(|_| layout.key_cols().to_vec());
    let sets = || layout.unique_proof.alternatives.iter().chain(pk.as_ref());
    if sets().any(|set| set.iter().all(|p| declared.contains(p))) {
        return Ok(());
    }
    // Deduplicate the position sets before rendering any names. The query alternatives and the
    // table key can describe the same set in different orders; identifier text must not decide
    // whether two alternatives are the same proof.
    let mut unique = std::collections::BTreeSet::new();
    for set in sets().filter(|set| set.iter().all(|&p| p < shown.len())) {
        let mut numeric = set.clone();
        numeric.sort_unstable();
        numeric.dedup();
        unique.insert(numeric);
    }
    let named: Vec<String> = unique
        .into_iter()
        .map(|set| {
            format!(
                "({})",
                set.iter()
                    .map(|&p| format!("`{}`", shown[p].name))
                    .collect::<Vec<_>>()
                    .join(", ")
            )
        })
        .collect();
    let why = if named.is_empty() {
        "the SELECT makes no set of its columns unique (one row per GROUP BY group, a SELECT \
         DISTINCT's whole output, or the key of the one table a plain SELECT reads, projected as \
         that table's own columns)"
            .to_string()
    } else {
        format!(
            "a UNIQUE must hold every column of one set the SELECT makes unique: {}",
            named.join(" or ")
        )
    };
    bail!(
        "index `{}` of view `{view}` is UNIQUE over ({}), which the view's SELECT does not prove \
         unique: {why}. lazyview builds a UNIQUE only where the query guarantees it; declare it \
         over such a set, or as a plain INDEX",
        d.name,
        d.cols
            .iter()
            .map(|c| format!("`{c}`"))
            .collect::<Vec<_>>()
            .join(", ")
    )
}

/// The declared set of one target: every statement validated (its columns are columns of the
/// view, its kind exists on this target's product, and its key satisfies what its index type owes
/// this family — the byte budget for a B-tree, the FULLTEXT rules of [`fulltext_key`] for a
/// `FULLTEXT` of the MySQL family, #648) and deduplicated by name — E2: the same statement written
/// twice is one index — while the same name with a different shape is refused rather than applied
/// in some arbitrary order. A statement that fails a check is refused alone
/// ([`Refusal`]); the others are still wanted.
///
/// `srv` is the target's product answer (#332): the kind gate of the MySQL family reads the
/// **product** ([`rules`]) and only the key budget and the naming rules the SQL [`Kind`], because the
/// two products of one family answer `FULLTEXT` differently.
///
/// Cost (guard R3): one call validates the view's M declarations, and each UNIQUE one costs the
/// [`unique_proven`] bound (D, n, S, k, U as defined there). No target I/O. The other checks are
/// unchanged by the set dedup. Where it runs, by call site (each carries the same cost line):
/// - start/resume, once per view or target: `src/engine/startup.rs:2222` and `:2337`,
///   `src/engine/indexes.rs:398` and `:414`.
/// - a completed index pass (the converged fold, `idx_fold_view`): `src/engine/indexes.rs:450`,
///   `:481`, `:516`, `:578`, and `src/engine/reconcile.rs:903-905`. A pass starts when due, on the
///   `RECHECK` grid (`src/engine/indexes.rs:27`) or sooner when it has work left.
/// - an index pass run by its target's turn, off the binlog loop: `src/engine/reconcile.rs:418`,
///   `:433`, `:469`.
/// - a build: `src/engine/build.rs:3154` and `:3207`.
/// - PER FLUSH, bounded: `src/engine/flush.rs:1009` (`idx_service`, once per flush, reaching this
///   only through a completed pass's fold), and `src/engine/refresh.rs:888` (`note_refresh`, one
///   call per collision failure among the flush's writes, at most one per target write of that
///   flush), which calls `src/engine/indexes.rs:1080` (`declared_collision`).
/// - `src/engine/lag.rs:2921` (`lag_end`): once per failed lag retry of a target, after its flush.
///
/// Never per binlog event or per row.
pub(crate) fn desired(
    view: &str,
    decls: &[IndexDecl],
    layout: &Layout,
    srv: &ServerInfo,
    naming: &Naming,
) -> (Vec<Wanted>, Vec<Refusal>) {
    let plan = KeyPlan::for_layout(layout, srv.family());
    // Rule (d) of the owner's ruling of 2026-12-03: a declaration whose columns are EXACTLY the
    // table's primary key IS that key, so it is never created (see [`covered_by_pk`]).
    let key = pk_key(layout);
    let mut want: Vec<Wanted> = Vec::with_capacity(decls.len());
    let mut refused = Vec::new();
    for d in decls {
        if key.as_deref().is_some_and(|k| pk_covers(d, k)) {
            continue;
        }
        match wanted(view, d, layout, srv, naming, &plan, &want) {
            Ok(Some(w)) => want.push(w),
            // E2: the same index written twice is one index, and refused or kept as one.
            Ok(None) => {
                if let Some(w) = want
                    .iter_mut()
                    .find(|w| w.declared.eq_ignore_ascii_case(&d.name))
                {
                    w.stmts.push(d.stmt.clone());
                }
            }
            Err(e) => refused.push(Refusal::of(d, &e)),
        }
    }
    (want, refused)
}

/// One declaration of [`desired`] in the shape the target must carry, `None` when `want` already
/// holds it (E2), or the check it fails.
fn wanted(
    view: &str,
    d: &IndexDecl,
    layout: &Layout,
    srv: &ServerInfo,
    naming: &Naming,
    plan: &KeyPlan,
    want: &[Wanted],
) -> Result<Option<Wanted>> {
    let kind = srv.family();
    let plan = *plan;
    ensure!(!d.cols.is_empty(), "index `{}` declares no column", d.name);
    ensure!(
        !is_engine_key(view, &d.name),
        "index name `{}` is in lazyview's own index namespace (`PRIMARY`, `_lv_*`, \
         `{view}_pkey` — the name PostgreSQL gives this view's own primary-key index), which a \
         declaration may not use",
        d.name
    );
    let mut parts = Vec::with_capacity(d.cols.len());
    for c in &d.cols {
        let col = visible(layout, c).ok_or_else(|| {
            anyhow!(
                "index `{}` of view `{view}` is over `{c}`, which the view does not project; \
                 its columns are {}{}",
                d.name,
                layout
                    .cols
                    .iter()
                    .take(layout.n_visible)
                    .map(|c| format!("`{}`", c.name))
                    .collect::<Vec<_>>()
                    .join(", "),
                if d.fulltext {
                    ""
                } else {
                    "; a generated column must be declared too"
                }
            )
        })?;
        parts.push((col, whole_part(col, plan.part(col))));
    }
    if d.unique && !d.fulltext {
        unique_proven(view, d, layout)?;
    }
    if d.fulltext && matches!(kind, Kind::Postgres) {
        bail!(
            "index kind FULLTEXT is not supported on target postgres: PostgreSQL has no \
             FULLTEXT index type; use a B-tree index for prefix matches or GIN/trigram \
             (`CREATE INDEX … USING GIN`) for text search — the declaration of `{}` is refused",
            d.name
        );
    }
    // #648: a `FULLTEXT` index of the MySQL family is not a B-tree, so the key budget that gates
    // every other declared key has no say over it — [`fulltext_key`] checks and renders it by the
    // rules of its own index type. Every other declaration (both families' B-trees, the UNIQUE
    // included) keeps the budget seam exactly as it was, and so does PostgreSQL's refusal above.
    let parts = if d.fulltext && matches!(kind, Kind::Mysql) {
        fulltext_key(view, d, &parts, srv.product(), &plan)?
    } else {
        fit_or_err(view, d, &parts, &plan)?
    };
    // The key parts are the family's rendering; the compared shape stays the declared columns.
    let cols = d.cols.clone();
    // PG: index names are schema-wide, so two views of one schema that both declare `i_total`
    // collide at the server — the raw 42P07 death E7 (c) forbids. The engine, the only party
    // that can see both views, says which names must carry the table prefix ([`Naming`]); those
    // are created as `{view}_{name}`, exactly as `postgres.rs` names the engine's own keys
    // (`{table}_pkey`), and a name this view alone declares keeps the spelling the user wrote,
    // so a view alone in its schema is indistinguishable from a MySQL-family one (H1, H2 (c) PG
    // read them back under the declared name). The comparison below is made on the physical
    // name, so one declaration is still one index (E2) under either spelling.
    let name = match kind {
        Kind::Postgres => {
            let name = if naming.shared_for(&d.name) {
                format!("{view}_{}", d.name)
            } else {
                d.name.clone()
            };
            ensure!(
                name.len() <= 63,
                "index `{}` of view `{view}` cannot be named on PostgreSQL: its physical name \
                 `{name}` is longer than PostgreSQL's 63-byte identifier limit, and a name the \
                 server truncates could never be recognised on the next pass. Shorten the index \
                 name; the view's columns are not affected.",
                d.name
            );
            ensure!(
                !naming.taken_for(&name),
                "index `{}` of view `{view}` cannot be named `{name}` on PostgreSQL: another \
                 view of the same schema already owns that name (PostgreSQL names indexes per \
                 schema, not per table). Rename the index in one of the two declarations.",
                d.name
            );
            name
        }
        _ => d.name.clone(),
    };
    if let Some(prev) = want.iter().find(|w| w.name.eq_ignore_ascii_case(&name)) {
        ensure!(
            prev.cols == cols && prev.unique == d.unique && prev.fulltext == d.fulltext,
            "index `{}` of view `{view}` is declared twice with different shapes: ({}) and \
             ({}); one name must mean one index",
            d.name,
            prev.cols.join(", "),
            cols.join(", ")
        );
        return Ok(None); // E2: the same declaration written twice is one index, no warning needed.
    }
    Ok(Some(Wanted {
        name,
        declared: d.name.clone(),
        stmts: vec![d.stmt.clone()],
        cols,
        parts,
        unique: d.unique,
        fulltext: d.fulltext,
    }))
}

/// The key of one declared index, or the budget error that names the seam's numbers.
fn fit_or_err(
    view: &str,
    d: &IndexDecl,
    parts: &[(&crate::mv::MvCol, super::KeyPart)],
    plan: &KeyPlan,
) -> Result<String> {
    super::fit_key(parts, plan).ok_or_else(|| budget_error(view, d, plan))
}

/// The key of one declared `FULLTEXT` index of the MySQL family, checked and rendered by the rules
/// of THAT index type (#648) instead of by [`super::fit_key`].
///
/// `fit_key` answers two questions, and both are questions about a B-tree: does the whole key fit
/// `MY_KEY_BYTES`, and is every column indexable whole. An InnoDB/MariaDB `FULLTEXT` index is neither
/// — it is an inverted index kept in its own auxiliary tables, so no byte budget of a key says
/// anything about it (that is the bug: a seven-column declaration over `VARCHAR(255)`/`TEXT`, which
/// both products build, was refused "over the key budget"), and a prefix is not even expressible on
/// one, so the columns here are always rendered whole. What its OWN rules state, from both products'
/// documentation (MySQL 8.4 §15.1.15 "Full-Text Indexes": a `FULLTEXT` index "can include only
/// `CHAR`, `VARCHAR`, and `TEXT` columns"; MariaDB's Full-text Indexes page agrees, and both cap an
/// index at 16 columns):
///
/// * at most [`MAX_KEY_PARTS`] columns;
/// * every column of the character or text family, read from the type the plan's layout carries for
///   the view's own table — never from the column's name.
///
/// A violation is the ONE ERROR line the index-failure rule allows (owner 2026-12-01: "log error,
/// forget about it"): the named refusal of that one declaration, naming the index, the view and the
/// rule it breaks, with the view maintained without it. `product` is the target's answer (#332), the
/// same one the online clauses are read from, so the refusal says who refused it. The
/// [`super::KeyPart`] half of `parts` is the B-tree's width and is not read here; `plan` is used for
/// the family's quoting alone.
fn fulltext_key(
    view: &str,
    d: &IndexDecl,
    parts: &[(&crate::mv::MvCol, super::KeyPart)],
    product: Option<Product>,
    plan: &KeyPlan,
) -> Result<String> {
    // Whom the refusal names as the one that refused: the product, exactly as E9's gate did, or the
    // family where no server has been asked yet.
    let who = match product {
        Some(p) => format!("target {}", product_name(p)),
        None => "the MySQL family".to_string(),
    };
    ensure!(
        parts.len() <= MAX_KEY_PARTS,
        "index `{}` of view `{view}` declares a FULLTEXT index over {} columns: {who} builds a \
         FULLTEXT index over at most MAX_KEY_PARTS {MAX_KEY_PARTS} of them. Index fewer columns; a \
         FULLTEXT index is not a B-tree, so its key has no byte budget and its columns are always \
         indexed whole.",
        d.name,
        parts.len(),
    );
    for (col, _) in parts {
        let needs_text = match product {
            // The rule is documented behaviour of the product, read from the same table the online
            // clauses are read from (#332) — a product that ever drops it drops it here too.
            Some(p) => rules(p).fulltext_needs_text,
            None => true,
        };
        ensure!(
            !needs_text || fulltext_capable(col),
            "index kind FULLTEXT is not supported on {who} for index `{}` of view `{view}`: it is \
             over `{}`, which is `{}`, and InnoDB builds FULLTEXT indexes only over character and \
             text columns (CHAR, VARCHAR, TEXT); index a text column instead",
            d.name,
            col.name,
            col.column_type
        );
    }
    Ok(parts
        .iter()
        .map(|(c, _)| plan.quote(&c.name))
        .collect::<Vec<_>>()
        .join(", "))
}

/// The whole-key form of a declared key part.
///
/// `KeyPart::must_prefix` means "a prefix is the only key this family can build for that column".
/// That is true of an unsized `TEXT`/`BLOB`, which declares no length and can never be indexed
/// whole, and it is what PostgreSQL's own widths say about EVERY text column — because PostgreSQL's
/// `text` type is itself unsized (`postgres.rs`'s `key_part`, whose comment explains that a view
/// with a PostgreSQL target is planned with THESE widths for both tables). A column that declares
/// its own length is a different thing: `varchar(64)` is indexed whole by both families, so the
/// flag is an artefact of the widths' provenance, not a limit on the user's key. Without this, the
/// strict seam refused every declared key containing a string column on any view with a PostgreSQL
/// target — H2 (c) PG (`u_status_grp` over `status VARCHAR(10)`) and H7 (c) (`u_id_name` over
/// `id, name`) died in the build with "over the key budget of target" on numbers nowhere near it.
///
/// A part whose column declares NO length keeps the flag, and the strict seam refuses it: that key
/// cannot be built without inventing a prefix, and E8 refuses the `name(4)` spelling that would ask
/// for one, so the honest answer is the named refusal.
fn whole_part(col: &crate::mv::MvCol, part: super::KeyPart) -> super::KeyPart {
    match part {
        super::KeyPart::Str {
            len,
            per_char,
            must_prefix: true,
        } if declared_length(&col.column_type).is_some() => super::KeyPart::Str {
            len,
            per_char,
            must_prefix: false,
        },
        p => p,
    }
}

/// The length a column type declares for itself: `varchar(64)` → `Some(64)`, an unsized `text` →
/// `None`. This is the line between a column that can be indexed whole and one that can only ever
/// be indexed by a prefix.
fn declared_length(column_type: &str) -> Option<u64> {
    let s = column_type.to_ascii_lowercase();
    let open = s.find('(')?;
    let close = open + s[open..].find(')')?;
    s[open + 1..close]
        .trim()
        .split(',')
        .next()?
        .trim()
        .parse()
        .ok()
}

/// What one pass must do: `(drops, adds)`, and whether a change cannot be made online on this
/// product (a missing FULLTEXT index on a MySQL-family table that is already live: the caller must
/// serve it by the shadow path, never by a write-blocking `ALTER`).
///
/// `table` is the table whose index set `have` reports, and it is what decides an engine key
/// ([`is_engine_key`]). Everything else in `have` is either kind 2 or kind 3, and the line between
/// them is `built` — the names lazyview created on this target from a declaration (its record, see
/// [`crate::stats::BuiltIndex`]), never a shape:
///
/// * a name the definition still declares owns its name: right shape ⇒ nothing, wrong shape ⇒
///   dropped and re-created (D7 — one name means one index);
/// * a name lazyview built that the definition no longer declares is kind 2: the declaration is
///   gone, so the index it built goes with it;
/// * anything else is a **hand-made** index (kind 3): left exactly as it is. Not dropped, not
///   logged, not an error (owner, 2026-12-04: "handmade index is normal").
pub(crate) fn plan_changes(
    table: &str,
    want: &[Wanted],
    have: &[Actual],
    built: &[String],
    online: bool,
    srv: &ServerInfo,
) -> (Vec<String>, Vec<Wanted>, bool) {
    let mut drops: Vec<String> = Vec::new();
    let mut adds: Vec<Wanted> = Vec::new();
    let mut shadow = false;
    for h in have {
        if is_engine_key(table, &h.name) {
            continue;
        }
        let w = want.iter().find(|w| w.name.eq_ignore_ascii_case(&h.name));
        match w {
            // Same name, right shape, valid: nothing to do (E2: a repeated pass re-applies
            // nothing). Anything else under this name is dropped and re-created (D7).
            Some(w) if h.matches(w) => {}
            // The declaration owns the name it declares, whoever put the shape there.
            Some(_) => drops.push(h.name.clone()),
            // Not declared: lazyview's own only when its record says so (kind 2, and the
            // declaration that built it is gone); otherwise the operator's (kind 3, leave).
            None if built.iter().any(|b| b.eq_ignore_ascii_case(&h.name)) => {
                drops.push(h.name.clone())
            }
            None => {}
        }
    }
    for w in want {
        if have.iter().any(|h| h.matches(w)) {
            continue;
        }
        // The same rule is consulted per product (#332): both products of the MySQL family refuse a
        // live `FULLTEXT`, and a PostgreSQL target has no product to ask — its `FULLTEXT` declaration
        // was refused by `desired` already, so nothing reaches here to be gated.
        //
        // MySQL: "Permits Concurrent DML: No", error 1846 on `LOCK=NONE`, and the first
        // FULLTEXT rebuilds the hidden FTS_DOC_ID; MariaDB allows one FULLTEXT at a time and
        // no `LOCK=NONE` at all afterwards. So this is the shadow path's, never a live ALTER.
        if online
            && w.fulltext
            && srv
                .product()
                .is_some_and(|p| rules(p).fulltext_never_online)
        {
            shadow = true;
            continue;
        }
        adds.push(w.clone());
    }
    (drops, adds, shadow)
}

/// The statement that adds `w` to `t`: standard `CREATE [UNIQUE|FULLTEXT] INDEX … ON t (…)` with the
/// product's online clause (owner ruling msg_0603b675b361: the MySQL-family declared-index DDL uses
/// the standard CREATE/DROP INDEX statements, not `ALTER TABLE … ADD INDEX`, which is MySQL's own
/// alias for the former). `ADD INDEX` (not `ADD KEY`) and the online clauses were written as one
/// token before and are still written as one token here: they are asserted to have reached the
/// server (H5 (c) reads them out of the target's own statements), and a form the digest rewrites
/// would make the assertion unobservable. One index per statement, the form that satisfies MariaDB's
/// "only one FULLTEXT at a time" ([`mysql_apply`]).
fn add_sql(schema: &str, table: &str, w: &Wanted, clauses: &str) -> String {
    let kind = if w.fulltext {
        "FULLTEXT "
    } else if w.unique {
        "UNIQUE "
    } else {
        ""
    };
    // The clauses are options of THIS statement, so they follow a space, not the `ALTER`-list comma.
    let tail = if clauses.is_empty() {
        String::new()
    } else {
        format!(" {clauses}")
    };
    format!(
        "CREATE {kind}INDEX {name} ON {}.{t} ({parts}){tail}",
        q(schema),
        t = q(table),
        name = q(&w.name),
        parts = w.parts,
    )
}

/// The statement that drops an index of `t`, per product. MySQL's `DROP INDEX … ON t` takes
/// `ALGORITHM`/`LOCK` (MySQL 8.4 §15.1.27); MariaDB's grammar for the statement has neither option
/// (MariaDB's DROP INDEX page: `DROP INDEX [IF EXISTS] index_name ON tbl_name [WAIT n|NOWAIT]`), so
/// MariaDB spells the same assertion as the `ALTER TABLE` list it is mapped to, with the clause as
/// another element of that list. Both forms are the drop of exactly one named index.
fn drop_sql(schema: &str, table: &str, name: &str, product: Product, clauses: &str) -> String {
    if clauses.is_empty() {
        return format!(
            "DROP INDEX {n} ON {}.{t}",
            q(schema),
            t = q(table),
            n = q(name),
        );
    }
    match product {
        // MySQL/Percona: the statement takes the clauses as its own options, so they follow a space.
        Product::Mysql => format!(
            "DROP INDEX {n} ON {}.{t} {clauses}",
            q(schema),
            t = q(table),
            n = q(name),
        ),
        // MariaDB: another element of the `ALTER TABLE` list, so a comma.
        Product::MariaDb => format!(
            "ALTER TABLE {}.{t} DROP INDEX {n}, {clauses}",
            q(schema),
            t = q(table),
            n = q(name),
        ),
    }
}

/// The indexes of `schema`.`table` as the MySQL family reports them (`information_schema`
/// `STATISTICS`, the read `has_row_index` already uses — this one reads the whole set).
pub(crate) async fn mysql_index_set(
    conn: &mut mysql_async::Conn,
    schema: &str,
    table: &str,
) -> Result<Vec<Actual>> {
    Ok(mysql_index_sets(conn, schema, &[table.to_string()])
        .await?
        .remove(table)
        .unwrap_or_default())
}

/// The index sets of SEVERAL tables of one schema in ONE read — the shape the periodic reconcile
/// of a target needs (owner, 2026-12-04: "once per index set per table per cycle" is one catalog
/// round trip for the whole target, not one per view). Keyed by `table`, exactly as asked: a table
/// the server does not report is simply absent, which the caller reads as "its table is not there".
pub(crate) async fn mysql_index_sets(
    conn: &mut mysql_async::Conn,
    schema: &str,
    tables: &[String],
) -> Result<std::collections::HashMap<String, Vec<Actual>>> {
    if tables.is_empty() {
        return Ok(Default::default());
    }
    let mut sql = String::from(
        "SELECT CAST(TABLE_NAME AS CHAR), CAST(INDEX_NAME AS CHAR), CAST(COLUMN_NAME AS CHAR), \
                CAST(NON_UNIQUE AS SIGNED), CAST(INDEX_TYPE AS CHAR), CAST(SEQ_IN_INDEX AS SIGNED) \
         FROM information_schema.STATISTICS \
         WHERE TABLE_SCHEMA = ? AND TABLE_NAME IN (",
    );
    let mut params: Vec<mysql_async::Value> = vec![schema.into()];
    for (i, t) in tables.iter().enumerate() {
        if i > 0 {
            sql.push_str(", ");
        }
        sql.push('?');
        params.push(t.as_str().into());
    }
    sql.push_str(") ORDER BY TABLE_NAME, INDEX_NAME, SEQ_IN_INDEX");
    let rows: Vec<(String, String, Option<String>, i64, String, i64)> = conn
        .exec(sql, mysql_async::Params::Positional(params))
        .await?;
    let mut out: std::collections::HashMap<String, Vec<Actual>> = Default::default();
    for t in tables {
        // Bucketed by the name as the CALLER spells it: the server's case may differ from ours
        // (`lower_case_table_names`), and the caller looks its own name up.
        let keep = t.clone();
        out.insert(keep.clone(), Vec::new());
        let mine: Vec<(String, Option<String>, i64, String, i64)> = rows
            .iter()
            .filter(|(tb, _, _, _, _, _)| tb.eq_ignore_ascii_case(&keep))
            .map(|(_, n, c, u, k, s)| (n.clone(), c.clone(), *u, k.clone(), *s))
            .collect();
        if !mine.is_empty() {
            out.insert(keep, group(mine));
        }
    }
    Ok(out)
}

/// The **hand-made** indexes (kind 3) of `schema`.`table`: every index the table carries that is
/// neither one of the engine's own keys nor one lazyview owns by name (`owned`, [`owned_names`]:
/// what the definition declares and what lazyview built from a declaration).
///
/// This is the read that makes a rebuild carry them over, so it reads what re-CREATING an index
/// needs: the prefix lengths MySQL stores (`SUB_PART`) and the index's kind. Anything lazyview
/// cannot render back as the same index comes with `why` already set — a kind it does not issue
/// (SPATIAL, HASH), an expression index (a NULL `COLUMN_NAME`) — and anything whose column the new
/// table will not have gets its `why` from the caller, which knows the new layout.
#[allow(clippy::type_complexity)] // mysql_hand_made: STATISTICS has five fixed columns, including nullable expression and prefix fields.
pub(crate) async fn mysql_hand_made(
    conn: &mut mysql_async::Conn,
    schema: &str,
    table: &str,
    owned: &[String],
    cols: &[String],
) -> Result<Vec<HandMade>> {
    let stats: Vec<(String, Option<String>, i64, String, Option<i64>)> = conn
        .exec(
            "SELECT CAST(INDEX_NAME AS CHAR), CAST(COLUMN_NAME AS CHAR), \
                    CAST(NON_UNIQUE AS SIGNED), CAST(INDEX_TYPE AS CHAR), CAST(SUB_PART AS SIGNED) \
             FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY INDEX_NAME, SEQ_IN_INDEX",
            (schema, table),
        )
        .await?;
    Ok(fold_hand_made(
        fold_statistics_rows(table, stats, owned),
        cols,
    ))
}

/// Folds the `information_schema.STATISTICS` rows of one table (one row per key part) into the
/// indexes a rebuild has to re-create, dropping the engine's own keys and what lazyview owns.
///
/// **`parts` holds exactly one entry per column**, `None` = the whole column: `SUB_PART` is NULL for
/// a whole column, so collecting it with `into_iter()` yields *no* entry and the key of the first
/// index of a table rendered empty — `CREATE INDEX \`hm_total\` ON … ()`, which the server answers as
/// a syntax error and `mysql_apply` records as a declaration's refusal, so the carried index was
/// missing from the new table with a record of it and no line about it (measured on
/// `idx_a_rebuild_names_the_hand_made_index_it_cannot_carry_once`). A NULL `COLUMN_NAME` is an
/// expression part: it sets [`CarryRow::expr`], which refuses the index WHOLE — including the mixed
/// shape `((a+b), c)` that MySQL 8.0.13+ really does store, where the columns left over would render
/// a narrower index under the operator's name.
#[allow(clippy::type_complexity)] // fold_statistics_rows: each STATISTICS row keeps its nullable expression and prefix fields explicit.
fn fold_statistics_rows(
    table: &str,
    stats: Vec<(String, Option<String>, i64, String, Option<i64>)>,
    owned: &[String],
) -> Vec<CarryRow> {
    let mut rows: Vec<CarryRow> = Vec::new();
    for (name, col, non_unique, kind, part) in stats {
        if is_engine_key(table, &name) || owned.iter().any(|b| b.eq_ignore_ascii_case(&name)) {
            continue;
        }
        let fulltext = kind.eq_ignore_ascii_case("FULLTEXT");
        let part = part.map(|p| p as u64);
        match rows.iter_mut().find(|r| r.name == name) {
            Some(r) => {
                // A NULL `COLUMN_NAME` on a LATER row is the shape MySQL 8.0.13+ allows as
                // `((a+b), c)`: the index mixes an expression with columns. It must be refused as a
                // whole, because the only key `HandMade` can render is its column list — carrying
                // such an index over would put a NARROWER index on the new table under the same name,
                // which is the loss this fold exists to prevent.
                r.expr |= col.is_none();
                if let Some(c) = col {
                    r.cols.push(c);
                    r.parts.push(part);
                }
                r.unique &= non_unique == 0;
                r.fulltext |= fulltext;
            }
            None => {
                let expr = col.is_none();
                let cols: Vec<String> = col.into_iter().collect();
                rows.push(CarryRow {
                    parts: cols.iter().map(|_| part).collect(),
                    expr,
                    cols,
                    name: name.clone(),
                    unique: non_unique == 0,
                    btree: kind.eq_ignore_ascii_case("BTREE") || fulltext,
                    fulltext,
                    kind,
                    why: None,
                });
            }
        }
    }
    rows
}

/// One index of a table's catalog, folded to what re-CREATING it needs. The MySQL family folds one
/// `STATISTICS` row per key part into it; PostgreSQL, whose catalog reports an index whole, fills
/// `why` itself for the shapes only it has (a partial or an INVALID index).
#[derive(Debug)]
pub(crate) struct CarryRow {
    pub(crate) name: String,
    pub(crate) cols: Vec<String>,
    /// The prefix length of each column as the index stores it (MySQL's `SUB_PART`), `None` = whole.
    pub(crate) parts: Vec<Option<u64>>,
    /// One of the index's key parts was an EXPRESSION (`COLUMN_NAME IS NULL`), so the index is not a
    /// key over columns at all — not even for the parts that are: `((a+b), c)` carries as `(c)`,
    /// which is a different index under the same name. Refused whole, like the pure expression case.
    pub(crate) expr: bool,
    pub(crate) unique: bool,
    /// Whether the access method is one lazyview renders back as itself: MySQL's `BTREE`/`FULLTEXT`,
    /// PostgreSQL's `btree`.
    pub(crate) btree: bool,
    pub(crate) fulltext: bool,
    /// The catalog's own name for the access method, for the one ERROR line.
    pub(crate) kind: String,
    /// What the catalog already knows makes this index impossible to re-create (a partial index, an
    /// INVALID one): the text of that line, carried to [`fold_hand_made`] untouched.
    pub(crate) why: Option<String>,
}

/// Decides what the catalog's rows mean for the rebuild: an index whose kind lazyview does not
/// render, one over an expression rather than a column, and one whose column the new table (`cols`)
/// does not carry each come back with `why` — the text of the single ERROR line the owner's ruling
/// of 2026-12-04 allows — and everything else comes back ready to re-create. Shared by both
/// families, so what "the same index again" means is one rule, not two.
pub(crate) fn fold_hand_made(rows: Vec<CarryRow>, cols: &[String]) -> Vec<HandMade> {
    let mut out: Vec<HandMade> = Vec::with_capacity(rows.len());
    for r in rows {
        let mut h = HandMade {
            name: r.name,
            cols: r.cols,
            parts: r.parts,
            unique: r.unique,
            fulltext: r.fulltext,
            why: r.why,
        };
        if h.why.is_none() && !r.btree {
            h.why = Some(format!("{} index", r.kind));
        }
        if h.why.is_none() && (r.expr || h.cols.is_empty()) {
            // The pure expression index (`(a+b)`) has no columns at all; the mixed one (`((a+b), c)`)
            // has some, and rendering those would hand the new table a NARROWER index under the
            // operator's name. Both are refused, the same words, the same ONE ERROR line — which is
            // also what makes the two families agree: PostgreSQL's catalog reports an expression part
            // as a `0` in `indkey` and refuses the index whole.
            h.why = Some("an index over an expression, not a column".to_string());
        }
        // A column the new table does not have: the one ERROR line names it.
        if h.why.is_none() {
            if let Some(c) = h
                .cols
                .iter()
                .find(|c| !cols.iter().any(|x| x.eq_ignore_ascii_case(c)))
            {
                h.why = Some(format!("column `{c}` does not exist"));
            }
        }
        out.push(h);
    }
    out
}

/// The index sets of SEVERAL tables of one target in ONE catalog read — the dispatch of
/// [`mysql_index_sets`] and `Postgres::index_sets`, so a caller that holds a [`Conn`] does not have
/// to know the family it holds. This is the read of the periodic reconcile (owner, 2026-12-04: one
/// per target per recheck period, whatever number of views that target holds).
pub(crate) async fn index_sets(
    conn: &mut Conn,
    schema: &str,
    tables: &[String],
) -> Result<std::collections::HashMap<String, Vec<Actual>>> {
    match conn {
        Conn::Mysql(c) => mysql_index_sets(c, schema, tables).await,
        Conn::Postgres(c) => c.index_sets(schema, tables).await,
    }
}

/// The **hand-made** indexes (kind 3) of one table, whatever family holds it — the dispatch of
/// [`mysql_hand_made`] and `Postgres::hand_made`, and the read a rebuild makes of the table it is
/// about to replace so that it can carry them onto the new one.
///
/// `cols` are the columns the NEW table will have (its layout): an index over a column the new table
/// does not carry comes back with `why` naming that column, which is the ONE ERROR line the owner's
/// ruling of 2026-12-04 allows — the view, the swap and every other index go on without it.
/// `owned` is what lazyview owns by name ([`owned_names`]), which is never carried.
pub(crate) async fn hand_made(
    conn: &mut Conn,
    schema: &str,
    table: &str,
    owned: &[String],
    cols: &[String],
) -> Result<Vec<HandMade>> {
    match conn {
        Conn::Mysql(c) => mysql_hand_made(c, schema, table, owned, cols).await,
        Conn::Postgres(c) => c.hand_made(schema, table, owned, cols).await,
    }
}

/// Rows of `STATISTICS` grouped into the compared shape (also what `pg_index` is folded into).
fn group(rows: Vec<(String, Option<String>, i64, String, i64)>) -> Vec<Actual> {
    let mut out: Vec<Actual> = Vec::new();
    for (name, col, non_unique, kind, _seq) in rows {
        let fulltext = kind.eq_ignore_ascii_case("FULLTEXT");
        let unique = non_unique == 0;
        // The MySQL family names its clustered key `PRIMARY`, in every version and product.
        let primary = name.eq_ignore_ascii_case("PRIMARY");
        match out.iter_mut().find(|a| a.name == name) {
            Some(a) => {
                if let Some(c) = col {
                    a.cols.push(c);
                }
                a.unique &= unique;
                a.fulltext |= fulltext;
            }
            None => out.push(Actual {
                name,
                cols: col.into_iter().collect(),
                unique,
                fulltext,
                invalid: false,
                primary,
            }),
        }
    }
    out
}

/// The policy of one declared-index statement: **one** attempt. The supervisor's `STATEMENTS`
/// policy (3 tries) is wrong for online DDL: each try waits the session's whole
/// `lock_wait_timeout` for a metadata lock, so a parked reader turned one pass into three
/// consecutive queues of pending exclusive MDL — measured as `slow flush … elapsed=9.37s` on a
/// 2 s wait, with the writer queued behind it. The retry belongs to the reconcile pass instead
/// (the engine's `MDL_PARK`), on the engine's clock, where the flush loop is not held behind it
/// and the table is not held exclusively while it sleeps.
const DDL_RETRY: crate::supervisor::Policy = crate::supervisor::Policy {
    name: "declared ddl",
    // `Policy::attempts` counts the RETRIES after the first try, so this is one statement, sent
    // once. It was `1` while the comment said "sent once", and that one extra retry was measured
    // doubling the stall the policy exists to avoid (`lvt_idx_mdl_exwgmb`: two 2 s `ALTER … ADD
    // INDEX` waits back to back per pass — 4 s of every 6 s with the flush loop inside the pass and
    // the target's writes queued behind the pending exclusive MDL).
    attempts: 0,
    base: std::time::Duration::from_millis(50),
    cap: std::time::Duration::from_millis(50),
    jitter: false,
};

/// One MySQL-family statement, sent once: see [`DDL_RETRY`] for why the usual retry policy of an
/// idempotent target step is deliberately not used here.
async fn mysql_stmt(
    conn: &mut mysql_async::Conn,
    what: &str,
    sql: String,
    metrics: &Metrics,
) -> Result<()> {
    crate::supervisor::retrying_mut(metrics, what, DDL_RETRY, conn, |conn| {
        let sql = sql.clone();
        Box::pin(async move { conn.query_drop(sql).await.map_err(Into::into) })
    })
    .await
}

/// The whole MySQL-family pass: `SET lock_wait_timeout`, the drops, then the adds, each statement
/// its own online DDL. The product's own copy-free algorithm is tried first and `INPLACE` is the
/// fallback (a clause the server refuses is an error, never a silent copy). An add the server
/// refuses ([`is_refusal`]) is that declaration's [`Refusal`] and the next add still runs; a lock
/// wait or a lost link ends the pass with the error, for the engine to retry.
///
/// `srv` is the connection's one product answer (#332) and `have_fulltext` says whether the table
/// `schema`.`table` already carries a `FULLTEXT` index: both decide the clause of every statement
/// (see [`online_clause`]), which is why the pass is handed the answer instead of asking the server
/// itself as it used to.
#[allow(clippy::too_many_arguments)] // mysql_apply: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
async fn mysql_apply(
    conn: &mut mysql_async::Conn,
    schema: &str,
    table: &str,
    drops: &[String],
    adds: &[Wanted],
    online: bool,
    metrics: &Metrics,
    srv: &ServerInfo,
    have_fulltext: bool,
) -> Result<Vec<Refusal>> {
    let mut refused = Vec::new();
    if drops.is_empty() && adds.is_empty() {
        return Ok(refused);
    }
    // The pass is the MySQL arm of `converge`/`apply_shadow`, so the family is MySQL's by
    // construction. `None` would mean a caller handed this arm a PostgreSQL answer, which no caller
    // does; MySQL is then the default that fails LOUDLY rather than silently — its clause is the
    // assertion MariaDB's server refuses on a table with a `FULLTEXT`, so a wrong default surfaces as
    // a refused statement, never as an unasserted copy.
    let product = srv.product().unwrap_or(Product::Mysql);
    let session = format!("SET SESSION lock_wait_timeout = {MDL_WAIT_S}");
    mysql_stmt(conn, "setting the reconcile lock wait", session, metrics).await?;
    // The two statements' grammars separate their options differently, so each pass gets its own
    // spelling of the same assertion: `CREATE INDEX … (…)` and `DROP INDEX … ON t` take
    // `[algorithm_option | lock_option] …` with no commas (MySQL 8.4 §15.1.15, §15.1.27), while the
    // `ALTER TABLE` list MariaDB's `DROP INDEX` is mapped to separates its `alter_option`s with
    // commas. A comma where the grammar takes a space is a syntax error, and so the other way round.
    let clause = |algorithm: Algorithm, sep: &str| {
        if online {
            online_clause(product, algorithm, have_fulltext, sep)
        } else {
            String::new()
        }
    };
    let add_sep = " ";
    let drop_sep = if product == Product::MariaDb {
        ", "
    } else {
        " "
    };
    // The one statement per index below is not an accident of style: MariaDB adds "only one FULLTEXT
    // at a time" (online-ddl-research.md item 1), so a pass that folded two adds — or a drop and an
    // add — into one `ALTER TABLE` list would be refused on that product. Every statement here is one
    // index, which is the form that satisfies the rule on both products.
    let fallback = algorithm_fallback(product);
    for name in drops {
        let sql = drop_sql(
            schema,
            table,
            name,
            product,
            &clause(Algorithm::Native, drop_sep),
        );
        match mysql_stmt(conn, "dropping a stale index", sql.clone(), metrics).await {
            Ok(()) => {}
            Err(e) if online && refused_algorithm(&e) => match fallback {
                // The product's first choice was not INPLACE: the same statement with INPLACE is
                // the documented answer, and it is still an online assertion.
                Some(f) => {
                    mysql_stmt(
                        conn,
                        "dropping a stale index (INPLACE)",
                        drop_sql(schema, table, name, product, &clause(f, drop_sep)),
                        metrics,
                    )
                    .await?;
                }
                // The statement already asserted this product's own online form: a server that
                // refused it has no second form to take, and sending it again would be a second
                // queue for the same exclusive metadata lock.
                None => return Err(e),
            },
            Err(e) => return Err(e),
        }
    }
    for w in adds {
        // The product's own copy-free clause first; where the server refuses that clause and the
        // product has a documented second form, the same statement with INPLACE (#332).
        let r = match mysql_stmt(
            conn,
            "creating a declared index",
            add_sql(schema, table, w, &clause(Algorithm::Native, add_sep)),
            metrics,
        )
        .await
        {
            Err(e) if online && refused_algorithm(&e) => match fallback {
                Some(f) => {
                    mysql_stmt(
                        conn,
                        "creating a declared index (INPLACE)",
                        add_sql(schema, table, w, &clause(f, add_sep)),
                        metrics,
                    )
                    .await
                }
                // The statement already asserted this product's own online form: a server that
                // refused it has no second form to take, and sending it again would be a second
                // queue for the same exclusive metadata lock. The answer is still the server's
                // verdict on this declaration, so the match below records it.
                None => Err(e),
            },
            r => r,
        };
        match r {
            Ok(()) => {}
            // #809 — the online build was thrown away because the table was written to faster than
            // the build could read it: a MOMENT with an operator-side remedy, never a verdict, and
            // never said again once this pass has said it (the engine's wait record says it once).
            Err(e) if is_online_log_full(&e) => {
                return Err(e.context(IndexWait {
                    want: w.clone(),
                    holder: "the writes to its table: the online ALTER log filled before the \
                             build caught up (innodb_online_alter_log_max_size)"
                        .into(),
                    online_log_full: true,
                }))
            }
            // #809 — the server says this name is already taken: not a verdict, a MEMORY. The build
            // that took the name may be one this engine family sent and no longer remembers — the
            // statement of an engine killed mid-build finishes on the server after its process is
            // gone — so the pass FORGETS the read it planned from, reads the table again, and
            // decides once from what is there: the index present (the answer the periodic pass
            // already gives, "present → owed nothing"), arrived at late; or still absent, which is
            // the server genuinely refusing this name, the declaration's verdict as today. PRESENT
            // is the plan's own test, `Actual::matches` (name, columns, uniqueness, kind, valid):
            // a name held by another SHAPE is not the declared index, and the pass that let it pass
            // would owe the build forever — the plan filters on `matches` too, so it would still ask
            // for what this arm said was there.
            Err(e) if is_duplicate_name(&e) => {
                let now = mysql_index_set(conn, schema, table).await?;
                if now.iter().any(|a| a.matches(w)) {
                    tracing::info!(
                        view = %table, index = %w.name,
                        "the server already carries this index: {} is the memory of a build this \
                         engine no longer remembers (its process died before it could say so), not \
                         a verdict on the declaration",
                        format!("{e:#}")
                    );
                    continue;
                }
                tracing::debug!(
                    view = %table, index = %w.name,
                    "the name is taken and the re-read does not carry this index: {} is the \
                     server's verdict on this declaration",
                    format!("{e:#}")
                );
                refused.push(Refusal::of_wanted(w, &e));
            }
            Err(e) if is_refusal(&e) => refused.push(Refusal::of_wanted(w, &e)),
            Err(e) => return Err(e),
        }
    }
    Ok(refused)
}

/// The statement of one wanted index gave up at the session's lock bound (#807): the context
/// `PgConn::converge_declarations` puts on that error, so that the engine pauses THIS index before
/// it is built again ([`crate::engine::reconcile::IdxWaits`]) and can say what it waits for.
/// PostgreSQL only: a `CONCURRENTLY` statement waits for other sessions' transactions, and one that
/// gives up after the build has thrown the build away. A MySQL-family `ALTER` waits before it works.
#[derive(Debug, Clone)]
pub(crate) struct IndexWait {
    /// The index as this pass wanted it: a changed declaration is another index, with no pause.
    pub(crate) want: Wanted,
    /// Whose transaction it waits for, as far as the server shows it to this session.
    pub(crate) holder: String,
    /// #809 — this is not a lock wait but MySQL-family `ERROR 1799`
    /// (`ER_INNODB_ONLINE_LOG_TOO_BIG`): the online build was thrown away because the table was
    /// written to faster than the build read it. It is a moment, not a verdict, and it asks for
    /// something the operator can change, so the engine says it once, naming the setting
    /// (`innodb_online_alter_log_max_size`) instead of the lock holder it has no way to name.
    pub(crate) online_log_full: bool,
}

impl std::fmt::Display for IndexWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "index `{}` waits for {}", self.want.name, self.holder)
    }
}

/// Whether a failed statement is a metadata-lock wait the caller should retry quietly rather
/// than report (MDL, online-ddl-research.md item 5).
pub(crate) fn is_mdl_wait(e: &anyhow::Error) -> bool {
    super::is_lock_wait_timeout(e)
}

/// The server's answer to an ADD was "a thing under this name is already here": MySQL-family
/// `ERROR 1061` (`Duplicate key name`) or PostgreSQL `42P07` (`relation already exists`).
///
/// This is NOT one of [`is_refusal`]'s verdicts on the declaration (#809): a name the server
/// already holds is usually the memory of a build THIS engine family started and no longer
/// remembers — the statement of an engine that was killed mid-build, which finishes on the server
/// after its process is gone — or a build this session has no read of. What it means about the
/// declaration is only answerable by reading the table again, which is what the callers do; a name
/// that is really held by another table's object is a verdict, and the re-read finds that out.
pub(crate) fn is_duplicate_name(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<mysql_async::Error>()
            .and_then(|e| match e {
                mysql_async::Error::Server(s) => Some(s.code),
                _ => None,
            })
            .is_some_and(|code| code == 1061)
            || c.downcast_ref::<tokio_postgres::Error>()
                .and_then(|p| p.code())
                .is_some_and(|code| code == &tokio_postgres::error::SqlState::DUPLICATE_TABLE)
    })
}

/// MySQL-family `ERROR 1799` (`ER_INNODB_ONLINE_LOG_TOO_BIG`): an online `ALTER`/`CREATE INDEX`
/// gave up because the row changes that arrived while it read the table overflowed
/// `innodb_online_alter_log_max_size`.
///
/// Neither a verdict on the declaration nor a lock wait ([`is_refusal`]'s classes, #809): the table
/// is simply busier than the build can keep up with at the setting the server runs. It is a
/// MOMENT, and the remedy is the operator's — raise the setting or build off the peak — so the
/// engine retries it on the wait pause and says so once, naming the setting.
pub(crate) fn is_online_log_full(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<mysql_async::Error>()
            .and_then(|e| match e {
                mysql_async::Error::Server(s) => Some(s.code),
                _ => None,
            })
            .is_some_and(|code| code == 1799)
    })
}

/// Whether the target's answer to a declaration's own statement is a verdict about the
/// declaration — the owner's failure rule applies ([`Refusal`]) — rather than about the moment:
/// the server answered with an error code, and the code is not one of the transient classes (a
/// lock wait, a deadlock, a server or connection going away, too many connections), which the
/// pass retries. No answer at all (a timeout, a dropped link) is never a verdict.
pub(crate) fn is_refusal(e: &anyhow::Error) -> bool {
    if is_mdl_wait(e) || is_online_log_full(e) || crate::source::is_transient(e) {
        return false;
    }
    e.chain().any(|c| {
        matches!(
            c.downcast_ref::<mysql_async::Error>(),
            Some(mysql_async::Error::Server(_))
        ) || c
            .downcast_ref::<tokio_postgres::Error>()
            .and_then(|p| p.code())
            .is_some_and(|code| {
                let s = code.code();
                !["08", "40", "53", "57"].iter().any(|k| s.starts_with(k)) && s != "55P03"
            })
    })
}

/// The index a duplicate-key error names: MySQL-family 1062 (`Duplicate entry '…' for key
/// 'table.name'`; MySQL 8.0.19+ qualifies the key, MariaDB does not), PostgreSQL 23505 (the
/// constraint the server reports). `None` for any other error. The engine compares it with the
/// view's declared UNIQUE indexes: a collision on one of them is the data refusing the
/// declaration, a collision on the engine's own keys is not.
pub(crate) fn collision_index(e: &anyhow::Error) -> Option<String> {
    e.chain().find_map(|c| {
        if let Some(mysql_async::Error::Server(se)) = c.downcast_ref::<mysql_async::Error>() {
            if se.code != 1062 {
                return None;
            }
            let at = se.message.rfind("for key '")? + "for key '".len();
            let key = se.message[at..].strip_suffix('\'')?;
            return Some(key.rsplit('.').next().unwrap_or(key).to_string());
        }
        let db = c.downcast_ref::<tokio_postgres::Error>()?.as_db_error()?;
        if db.code() != &tokio_postgres::error::SqlState::UNIQUE_VIOLATION {
            return None;
        }
        db.constraint().map(str::to_string)
    })
}

/// What one pass over a live table ended in.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum Outcome {
    /// The table already carried exactly `E ∪ declared`: nothing was sent to the target.
    Current,
    /// Indexes were created or dropped.
    Changed,
    /// A declared index cannot be built online on this family (a MySQL-family FULLTEXT on a live
    /// table): the caller must serve it by a rebuild, whose shadow path builds it.
    Shadow,
}

/// The declared half of the resume check (#278, E6 / H5) under the three-kind model: `true` when the
/// table's own key is the one the view declares and every declaration the view makes is servable
/// online. A hand-made index (kind 3) is not an answer here at all: it is NORMAL, it does not make
/// the table "not the same table", and a rebuild would throw the operator's index away — the
/// reconcile pass is what serves the declared set beside it (owner, 2026-12-04).
///
/// What still sends a view to the build path is the two things the online pass cannot do: a key that
/// is not the declared one (an online `ALTER … ADD PRIMARY KEY` is refused by the owner's ruling),
/// and a declared index this family will not create online (a MySQL-family `FULLTEXT` on a live
/// table), which only the shadow path builds. A declaration the target cannot take is not a mismatch
/// either: it is refused alone and recorded by the pass that converges the table (see [`Refusal`]),
/// so an `Err` is only the reads of the table's own index set failing.
#[allow(clippy::too_many_arguments)] // shape_matches: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(crate) async fn shape_matches(
    conn: &mut Conn,
    srv: &ServerInfo,
    schema: &str,
    table: &str,
    view: &str,
    layout: &Layout,
    decls: &[IndexDecl],
    naming: &Naming,
    built: &[String],
) -> Result<bool> {
    let (want, _) = desired(view, decls, layout, srv, naming);
    let (shadow, pk) = match conn {
        Conn::Mysql(c) => {
            let have = mysql_index_set(c, schema, table).await?;
            let (_, _, shadow) = plan_changes(table, &want, &have, built, false, srv);
            (shadow, pk_state(layout, &have))
        }
        Conn::Postgres(c) => {
            let have = c.index_set(schema, table).await?;
            let (_, _, shadow) = plan_changes(table, &want, &have, built, false, srv);
            (shadow, pk_state(layout, &have))
        }
    };
    Ok(!shadow && !matches!(pk, PkState::Rebuild { .. }))
}

/// The names lazyview has **built** on this view's table after this pass — the engine's record of
/// kind 2 (`crate::stats::BuiltIndex`), and the only thing that later tells its own indexes from the
/// operator's. It is exactly what the definition declares, as the target will name it, minus what
/// this pass refused (an index the target will not take is not on the table, and the failed record
/// is what the view says it runs without).
///
/// What a rebuild deferred to this pass (`carry`, the hand-made indexes PostgreSQL could not name on
/// its own shadow table) is deliberately NOT in it, though `converge` creates them beside the
/// declarations: they are the operator's kind 3, and a built record is what a later pass DROPS when
/// the definition stops declaring it. Naming an operator's index here would turn the pass that
/// carries it into the pass that deletes it.
pub(crate) fn built_record(
    view: &str,
    decls: &[IndexDecl],
    layout: &Layout,
    srv: &ServerInfo,
    naming: &Naming,
    refused: &[Refusal],
) -> Vec<String> {
    let (want, _) = desired(view, decls, layout, srv, naming);
    want.into_iter()
        .filter(|w| {
            !refused
                .iter()
                .any(|r| r.name.eq_ignore_ascii_case(&w.declared))
        })
        .map(|w| w.name)
        .collect()
}

/// The declared set `want` with what a rebuild carried (`carry`, the hand-made indexes of the table
/// it replaced) appended — **one name, one index** (#624). A carried entry whose name lazyview owns
/// is not the operator's, whatever the read that carried it believed, and is left out:
///
/// * a name the definition declares belongs to the declaration ([`plan_changes`]: "the declaration
///   owns the name it declares, whoever put the shape there"). Kept, it asked the server for the
///   same name twice; PostgreSQL answered the second `CREATE INDEX CONCURRENTLY` with 42P07, and
///   the cleanup of that refusal dropped the index the first statement had just built — every
///   period, while the refused carry stayed armed (#624);
/// * a name the view's record says lazyview built ([`built_record`]) is kind 2: the declaration
///   that built it decides whether it stays, never a carry.
///
/// The carry is read off the old table by a rebuild ([`hand_made`]) against the record AS IT WAS
/// when the rebuild started, and a pass that built a declared index in the meantime has not been
/// folded into it yet; it is applied here, by the pass, against the record as it is now. That is
/// what keeps a carry that outlived the record it was read against from ever costing the view an
/// index it owns.
fn with_carry(mut want: Vec<Wanted>, carry: &[Wanted], built: &[String]) -> Vec<Wanted> {
    let declared = want.len();
    for c in carry {
        let owned = want[..declared]
            .iter()
            .any(|w| w.name.eq_ignore_ascii_case(&c.name))
            || built.iter().any(|b| b.eq_ignore_ascii_case(&c.name));
        if !owned {
            want.push(c.clone());
        }
    }
    want
}

/// The names lazyview owns on a view's table, the line a rebuild's read of the OLD table draws
/// between its own indexes and the operator's ([`hand_made`]): what the definition declares, as the
/// target names it, and what the record says lazyview built. The declaration is the half that
/// cannot lag — the record of a declared index is written only when the pass that built it is
/// folded, so a rebuild that starts in between would otherwise carry the view's own declared index
/// as a hand-made one (#624).
pub(crate) fn owned_names(
    view: &str,
    decls: &[IndexDecl],
    layout: &Layout,
    srv: &ServerInfo,
    naming: &Naming,
    built: &[String],
) -> Vec<String> {
    let (want, _) = desired(view, decls, layout, srv, naming);
    let mut out: Vec<String> = built.to_vec();
    for w in want {
        if !out.iter().any(|o| o.eq_ignore_ascii_case(&w.name)) {
            out.push(w.name);
        }
    }
    out
}

/// What the online pass owes `schema`.`table`, before any statement is sent.
///
/// This is the read [`shape_matches`] is — a question about the table, asked on a read connection —
/// with the answer the engine needs for its own bookkeeping: the name of every declaration the
/// table does not carry, so the view can say what it operates without (`/stats`,
/// `crate::meta::set_pending_indexes`) while the `ALTER` that would add it waits for the table's
/// metadata lock (#278, PR-4). A start asks it and sends nothing; the live pass asks it BEFORE it
/// sends anything, which is the only moment "pending" means anything: once the statement is on the
/// server, the engine cannot read the table to find out (its read queues behind the `ALTER`'s
/// pending exclusive lock).
///
/// `have` is the table's own index set as the caller read it: the periodic pass reads ONE target's
/// whole set per round and asks every view of that target against it (owner, 2026-12-04: one catalog
/// read per target per cycle, never one per view), so the read lives with the caller.
pub(crate) struct Owed {
    /// The declared indexes the table does not carry, by the name the target knows them under
    /// (the declared one, or PostgreSQL's physical `{view}_{name}`): the additions the `ALTER`
    /// would make plus the FULLTEXT the family sends to a rebuild instead. An index of the record
    /// the view no longer declares is not here — the table carrying one lazyview built too much is
    /// not something the view operates without, so [`converge`] drops it in silence, and a
    /// hand-made one is not the view's business at all.
    pub names: Vec<String>,
    /// What the table's own primary key says about the key the view declares (see [`PkState`]):
    /// satisfied, or owed as a rebuild, which the `names` record carries under its name. The pass
    /// needs the difference between the two — a satisfied declaration is `/stats`'
    /// `covered_keys`, an owed one is the one rebuild this pass plans — and only this read can tell
    /// them.
    pub pk: PkState,
}

/// Asks what the online pass owes `schema`.`table` (see [`Owed`]) — no DDL, and no read of its own:
/// the caller supplies the table's index set from the target's batched catalog read.
///
/// A view with NOTHING declared still asks (owner, 2026-12-04: "zero declarations is not a case"):
/// an empty declared set is a state like any other, and the answer is what the record and the table
/// say, not a skip. What the empty set means is that the pass has nothing to ADD, so it stays silent.
#[allow(clippy::too_many_arguments)] // owed_online: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(crate) fn owed_online(
    view: &str,
    layout: &Layout,
    decls: &[IndexDecl],
    naming: &Naming,
    built: &[String],
    have: &[Actual],
    srv: &ServerInfo,
    extra: &[Wanted],
) -> Owed {
    // A declaration the target refuses (#278, #469) is not owed: it is recorded failed and never
    // tried again, so the view is without it by the failed record, not by this one. The refused
    // half of the answer is dropped here for exactly that reason — `converge` reports it.
    let (want, _) = desired(view, decls, layout, srv, naming);
    let want = with_carry(want, extra, built);
    // What the table lacks, the FULLTEXT included (the online `ALTER` would not add that one: the
    // rebuild the live pass plans does, and until it runs the view is without it all the same).
    let mut names: Vec<String> = want
        .iter()
        .filter(|w| !have.iter().any(|h| h.matches(w)))
        .map(|w| w.name.clone())
        .collect();
    // The declared key rides the same record, under the name the statement gave it: while the one
    // rebuild this pass plans has not swapped in a table keyed the declared way, the view is without
    // it (plan §3, "Record/stats while it runs"). A key the table already carries adds nothing here
    // — that is the `PkState::Satisfied` the pass reports as `/stats`' `covered_keys` instead.
    let pk = pk_state(layout, have);
    if let PkState::Rebuild { name } = &pk {
        names.push(name.clone());
    }
    Owed { names, pk }
}

/// What [`converge`] will do to the live table `table`, decided without a round trip: the drops, the
/// adds, whether only a rebuild can serve what is declared (a FULLTEXT the family will not add
/// online), the declarations refused by the checks, and the names of the indexes the table owes that
/// this pass leaves alone. A pure function of the same inputs, so a caller that must do something
/// BEFORE a statement goes out (the live pass records what the table lacks first) can ask whether one
/// will.
///
/// `held` are the indexes whose last attempt met the lock bound and whose pause has not ended
/// ([`IndexWait`]): neither built nor dropped by this pass, so that the others of the view are not
/// kept waiting. Only an index the view still wants in exactly that shape is held: a changed
/// declaration is attempted at once, and one that is gone is dropped at once.
#[allow(clippy::too_many_arguments)] // online_plan: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(crate) fn online_plan(
    table: &str,
    view: &str,
    layout: &Layout,
    decls: &[IndexDecl],
    srv: &ServerInfo,
    naming: &Naming,
    built: &[String],
    have: &[Actual],
    extra: &[Wanted],
    held: &[Wanted],
) -> (Vec<String>, Vec<Wanted>, bool, Vec<Refusal>, Vec<String>) {
    let (want, refused) = desired(view, decls, layout, srv, naming);
    // What a rebuild deferred to this pass (the hand-made indexes PostgreSQL could not name while
    // the live table held them) rides the same plan as a declaration: one decision, one pass.
    let want = with_carry(want, extra, built);
    // `plan_changes` is the ONE decision of what a table must lose and gain; this is the pass that
    // sends it, so the family differs only in the statements, never in the rule.
    let (mut drops, mut adds, shadow) = plan_changes(table, &want, have, built, true, srv);
    let mut waiting = Vec::new();
    adds.retain(|w| {
        let held = held.contains(w);
        if held {
            waiting.push(w.name.clone());
        }
        !held
    });
    // What a held index left on the table stays with it: its drop is the first half of its attempt.
    drops.retain(|d| !waiting.iter().any(|w| w.eq_ignore_ascii_case(d)));
    (drops, adds, shadow, refused, waiting)
}

/// The engine's own mark on a refusal the WRITER recorded, at `Engine::declared_collision` (in
/// `src/engine/indexes.rs`): the view's ROWS break this declared UNIQUE, so the server is about to be
/// asked to drop the index. It is a verdict on the data, and the catalog cannot contradict it — the
/// index IS on the table at that moment, which is why the rows collided with it.
///
/// One definition, used by the writer when it prefixes the reason and by
/// `Engine::clear_idx_failed_present` when it decides what #809's rule may forget: a `failed_indexes`
/// row carrying this mark is never the memory of a build, so a pass that reads the index onto the
/// table leaves it alone. The E12 family (`idx_unique_violated_at_apply_*`, `idx_unique_swap_*`,
/// `idx_unique_case_only_rekey_*`, `idx_unique_two_declared_cycle_*`) is the guard: without the mark,
/// #809's clearing reopens the loop those tests exist to close — the record goes, the pass builds the
/// index the data breaks again, and the same failure is said a second time.
pub(crate) const ROW_BREAKS_IT: &str = "a row the view must hold breaks it: ";

/// Whether a persisted failure reason is that verdict rather than an answer to a build. Text, but
/// text both sides take from [`ROW_BREAKS_IT`], so the writer cannot reword its way out of the rule.
pub(crate) fn rows_break_it(reason: &str) -> bool {
    reason.starts_with(ROW_BREAKS_IT)
}

/// What one pass can PROVE its target carries, as the physical names of its declarations: the
/// indexes its own read found in the shape the declaration asks ([`Actual::matches`] — a same-named
/// index of ANOTHER shape is not this rule's, the plan owes that one its drop-and-replace), plus the
/// statements this pass sent itself and the server neither refused nor left paused: a DDL statement
/// that came back with neither a verdict nor a pause is answered by the table having the index,
/// whoever built it and whoever sent it before this engine did.
///
/// Both records of a view are judged against this list and never against their own memory (#809): a
/// `failed_indexes` row or a `pending_indexes` name that contradicts it says the opposite of what the
/// table says — and while a pause holds a name nothing sends it again, so a record written by a plan
/// that predates the index would stand until the user edited the definition.
///
/// What the READ half cannot say is the boundary [`ROW_BREAKS_IT`] marks: presence in the catalog is
/// no answer to "a row of this view breaks this key", because a unique index the data collided with is
/// on the table precisely because it works. The `sent` half can, in the same round trip: a statement
/// the server answered with a duplicate name cannot also have been answered by the rows.
pub(crate) fn carried(
    want: &[Wanted],
    have: &[Actual],
    sent: &[String],
    refused: &[Refusal],
    waiting: &[String],
) -> Vec<String> {
    let mut out: Vec<String> = want
        .iter()
        .filter(|w| have.iter().any(|h| h.matches(w)))
        .map(|w| w.name.clone())
        .collect();
    for n in sent {
        let w = want.iter().find(|w| w.name.eq_ignore_ascii_case(n));
        // Each half names the index its own way: a refusal by the name the DECLARATION wrote (see
        // [`Refusal::name`]), a pause by the PHYSICAL one (see [`online_plan`]'s `waiting`). A name
        // the server refused or paused is not carried: the first is a verdict, the second a build
        // still on the server, and this list is only ever evidence of an index that IS there.
        let refused = refused
            .iter()
            .any(|r| r.name.eq_ignore_ascii_case(n) || w.is_some_and(|w| r.name == w.declared));
        let paused = waiting.iter().any(|h| h.eq_ignore_ascii_case(n));
        if refused || paused || out.iter().any(|c| c.eq_ignore_ascii_case(n)) {
            continue;
        }
        out.push(n.clone());
    }
    out
}

/// `names` — a record's, keyed by either name of its declaration — without the ones `carried` proves
/// the table has. A name no declaration wants any more is matched directly, so only a name this
/// pass's witness carries can clear it.
pub(crate) fn still_owed(names: &[String], want: &[Wanted], carried: &[String]) -> Vec<String> {
    names
        .iter()
        .filter(|n| {
            !carried.iter().any(|c| {
                c.eq_ignore_ascii_case(n)
                    || want.iter().any(|w| {
                        (w.name.eq_ignore_ascii_case(n) || w.declared.eq_ignore_ascii_case(n))
                            && w.name.eq_ignore_ascii_case(c)
                    })
            })
        })
        .cloned()
        .collect()
}

/// Converges the index set of the live table `schema`.`table` to `E ∪ declared ∪ the record's
/// built set` with the family's online DDL. Idempotent: a table that already matches answers
/// [`Outcome::Current`] without sending any statement (E2 (c): "the statement is not re-applied once
/// the shape matches"). The declarations this target refused — by a check or by the server's answer —
/// come back beside the outcome; they are not part of the table's set (see [`Refusal`]).
///
/// `have` is the table's index set as the caller read it and `built` is the view's record of the
/// indexes lazyview created here from a declaration: together they are what tells kind 2 from kind 3,
/// so the caller reads the catalog (one read per target per round, [`mysql_index_sets`]) and this
/// decides and sends. A **hand-made** index is in neither and is left alone.
///
/// A key the view declares that its table does not have answers [`Outcome::Shadow`]: the family has
/// no online statement for a primary key (and the owner's ruling forbids the one it has — a key
/// change is always a rebuild), so the caller serves it by the shadow rebuild that renders the key
/// inline in the new table. This function never sends `ALTER … ADD/DROP PRIMARY KEY`.
#[allow(clippy::too_many_arguments)] // converge: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(crate) async fn converge(
    conn: &mut Conn,
    srv: &ServerInfo,
    schema: &str,
    table: &str,
    view: &str,
    layout: &Layout,
    decls: &[IndexDecl],
    metrics: &Metrics,
    naming: &Naming,
    built: &[String],
    have: &[Actual],
    extra: &[Wanted],
    held: &[Wanted],
) -> Result<(Outcome, Vec<Refusal>)> {
    let (drops, adds, shadow, mut refused, _) = online_plan(
        table, view, layout, decls, srv, naming, built, have, extra, held,
    );
    // The declared key rides the same verdict as a live FULLTEXT: a rebuild, not a statement.
    let shadow = shadow || matches!(pk_state(layout, have), PkState::Rebuild { .. });
    let outcome = if shadow {
        Outcome::Shadow
    } else {
        Outcome::Changed
    };
    if drops.is_empty() && adds.is_empty() {
        return Ok((
            if shadow {
                Outcome::Shadow
            } else {
                Outcome::Current
            },
            refused,
        ));
    }
    let more = match conn {
        Conn::Mysql(c) => {
            // What the table already holds decides the clause of every statement it is about to
            // receive: on MariaDB a table carrying a FULLTEXT takes no LOCK=NONE at all (#332).
            let have_fulltext = have.iter().any(|a| a.fulltext);
            mysql_apply(
                c,
                schema,
                table,
                &drops,
                &adds,
                true,
                metrics,
                srv,
                have_fulltext,
            )
            .await?
        }
        Conn::Postgres(c) => {
            // The live table is serving reads: its statements are the online ones (#819).
            c.converge_declarations(schema, table, &drops, &adds, IndexForm::Concurrently)
                .await?
        }
    };
    refused.extend(more);
    Ok((outcome, refused))
}

/// Converges the index set of the **shadow** table of a build, once it is filled and before it is
/// swapped in: nobody reads it, so no online clause is needed and this is where a FULLTEXT index
/// belongs. After the fill, not before (owner 2026-12-01): a UNIQUE declaration the rows do not
/// satisfy is then the server's refusal of that one index (1062/23505, with the example duplicate
/// key the server names), never a fill that dies on its first duplicate row and takes the build
/// down with it. A declaration the target cannot take is returned as a [`Refusal`]: the build goes
/// on without it.
///
/// `carry` is the second half of what the new table must carry: the **hand-made** indexes (kind 3)
/// of the table this shadow replaces, which the caller read off the OLD table with
/// [`mysql_hand_made`] / `Postgres::hand_made`. The swap puts a NEW table in place, so an index the
/// operator made on the old one would vanish with it unless it is re-created here — the engine's one
/// service to a normal, otherwise unbothered hand-made index (owner, 2026-12-04: the view and its
/// indexes are "automagically reconsiled" across a rebuild). An entry that cannot be re-created (its
/// column is gone from the new layout, a kind lazyview does not render) is not sent at all: it is
/// the ONE ERROR line the owner's ruling of 2026-12-04 allows, and the swap goes on without it.
///
/// PostgreSQL is the one family that cannot always do this: index names are schema-wide there, and
/// the live table of the same view is still in that schema while its shadow is built (the swap
/// comes later), so creating the shadow's declared index under the name the live table's copy
/// already holds would die with 42P07 in the middle of a rebuild. A rebuild therefore leaves the
/// declarations to the online pass, which the swap arms at once and which the state row waits for
/// (`building` until the table carries them); a first build, with no live table to collide with,
/// creates them here like every other family — with the plain statements of
/// [`IndexForm::Plain`], since the table nobody has read yet needs no online clause and pays no
/// wait for a stranger's snapshot (#819).
#[allow(clippy::too_many_arguments)] // apply_shadow: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(crate) async fn apply_shadow(
    conn: &mut Conn,
    srv: &ServerInfo,
    schema: &str,
    table: &str,
    view: &str,
    layout: &Layout,
    decls: &[IndexDecl],
    metrics: &Metrics,
    naming: &Naming,
    carry: &[HandMade],
) -> Result<Vec<Refusal>> {
    if matches!(srv.family(), Kind::Postgres) && conn.table_kind(schema, view).await?.is_some() {
        return Ok(Vec::new());
    }
    let (want, mut refused) = desired(view, decls, layout, srv, naming);
    // The carried ones are appended under their own names, by the one rule of the live pass: a
    // declaration owns its own name, so a carried entry under it is not sent (#624). The caller read
    // the carry against [`owned_names`], so it holds no index lazyview built either.
    let carried: Vec<Wanted> = carry
        .iter()
        .filter_map(|h| h.wanted(srv.family()))
        .collect();
    let want = with_carry(want, &carried, &[]);
    if want.is_empty() {
        return Ok(refused);
    }
    let more = match conn {
        Conn::Mysql(c) => {
            let have = mysql_index_set(c, schema, table).await?;
            let (drops, adds, _) = plan_changes(table, &want, &have, &[], false, srv);
            // An empty shadow table: no online clause, and no FULLTEXT of its own yet.
            mysql_apply(c, schema, table, &drops, &adds, false, metrics, srv, false).await?
        }
        Conn::Postgres(c) => {
            let have = c.index_set(schema, table).await?;
            let (drops, adds, _) = plan_changes(table, &want, &have, &[], false, srv);
            // Nobody reads this table (#819): the plain statements, not the online ones.
            c.converge_declarations(schema, table, &drops, &adds, IndexForm::Plain)
                .await?
        }
    };
    refused.extend(more);
    Ok(refused)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::mv::MvCol;

    fn col(name: &str, column_type: &str) -> MvCol {
        MvCol {
            name: name.to_string(),
            src_name: name.to_string(),
            column_type: column_type.to_string(),
            data_type: column_type
                .split('(')
                .next()
                .unwrap_or(column_type)
                .to_string(),
            charset: None,
            collation: None,
            nullable: false,
        }
    }

    fn layout(cols: &[MvCol]) -> Layout {
        Layout {
            cols: cols.to_vec(),
            n_visible: cols.len(),
            hidden: Vec::new(),
            unit_pos: Vec::new(),
            primary: false,
            lineage: Vec::new(),
            epoch: Vec::new(),
            reads: Default::default(),
            identity: Vec::new(),
            partial: Vec::new(),
            key_budget: MY_KEY_BYTES,
            declared_unique: Vec::new(),
            unique_proof: Default::default(),
            decl_pk: None,
            union: None,
        }
    }

    fn decl(name: &str, cols: &[&str]) -> IndexDecl {
        IndexDecl {
            name: name.to_string(),
            table: "orders".to_string(),
            cols: cols.iter().map(|c| c.to_string()).collect(),
            unique: false,
            fulltext: false,
            stmt: format!("CREATE INDEX {name} ON orders ({})", cols.join(", ")),
        }
    }

    fn naming() -> Naming {
        Naming {
            shared: Vec::new(),
            taken: Vec::new(),
        }
    }

    /// The product answer of one target DSN, before its server has been asked: every gate below is
    /// reached through the same seam `Engine::new` uses (#332), so a test that says "MariaDB" says it
    /// the way an operator does — with `mariadb://`.
    fn srv(dsn: &str) -> ServerInfo {
        crate::target::server_of_dsn(dsn).expect("a target DSN the target layer takes")
    }

    const MYSQL: &str = "mysql://u@h/db";
    const MARIADB: &str = "mariadb://u@h/db";
    const POSTGRES: &str = "postgres://u@h/db";

    /// The engine's own index set of one table, as the target reports it: MySQL's `PRIMARY`, the
    /// primary-key constraint's index PostgreSQL names for that table, and the engine's `_lv_*`
    /// keys.
    fn engine_keys(table: &str) -> Vec<Actual> {
        let names: Vec<String> = vec![
            "PRIMARY".to_string(),
            format!("{table}_pkey"),
            "_lv_unit".to_string(),
            "_lv_a0".to_string(),
        ];
        names
            .into_iter()
            .map(|name| Actual {
                cols: vec!["id".to_string()],
                unique: name == "PRIMARY" || name.ends_with("_pkey"),
                fulltext: false,
                invalid: false,
                // The table's key is the one of these two names the family gives it — which is
                // exactly what each family's read reports (`PRIMARY` there, `indisprimary` here).
                primary: name == "PRIMARY" || name.ends_with("_pkey"),
                name,
            })
            .collect()
    }

    /// #278 (lv-super order msg_0b786f086d67, on the generic guard's PASS at `c71109a`):
    /// engine ownership of a `_pkey` name is the EXACT name the server computes for this table
    /// (`{table}_pkey`), never a suffix. `orders_pkey_hist` is a user's index and the reconcile
    /// treats it as one.
    #[test]
    fn engine_key_is_the_exact_computed_pkey_not_a_suffix() {
        // What the engine owns on `orders`.
        assert!(is_engine_key("orders", "PRIMARY"), "MySQL's primary key");
        assert!(
            is_engine_key("orders", "orders_pkey"),
            "the name PostgreSQL gives the primary-key index of `{}`",
            "orders"
        );
        assert!(
            is_engine_key("orders", "ORDERS_PKEY"),
            "identifiers are compared case-insensitively: another spelling of the same index"
        );
        assert!(
            is_engine_key("orders", "orders__lv_new_pkey"),
            "the shadow table's own pkey carries `_lv_` and stays the engine's"
        );
        assert!(is_engine_key("orders", "_lv_unit"), "the engine's unit key");
        assert!(is_engine_key("orders", "_lv_row"), "the engine's row key");

        // What only LOOKS like one — every one of these is the user's.
        assert!(
            !is_engine_key("orders", "orders_pkey_hist"),
            "`orders_pkey_hist` is not the name PostgreSQL computes for `orders`; a suffix match \
             here would adopt a user's index as engine property and the reconcile would never \
             touch it again"
        );
        assert!(
            !is_engine_key("orders", "orders_pkeyx"),
            "one character more is a different name"
        );
        assert!(
            !is_engine_key("orders", "pkey"),
            "the bare word is not a `{}`-prefixed engine name",
            "orders"
        );
        assert!(
            !is_engine_key("orders", "items_pkey"),
            "another table's primary-key index is not an engine key OF `orders` — the engine never \
             claims another table's constraint"
        );
        assert!(
            !is_engine_key("orders", "i_total"),
            "an ordinary declared name"
        );
    }

    /// The same rule seen from the declaration: a name ending in `_pkey` that is not this view's
    /// `{view}_pkey` is accepted as the user's own, and the reconcile keeps, creates and drops it
    /// by the declared set. The name that IS the engine's stays refused.
    #[test]
    fn a_pkey_suffixed_declaration_is_user_owned_and_reconciled() {
        let l = layout(&[col("id", "int"), col("total", "decimal(10,2)")]);
        // (a) declared: the user's spelling survives on both families (MySQL names per table; on
        // PostgreSQL this name is not shared, so `Naming` leaves it alone).
        for dsn in [MYSQL, POSTGRES] {
            let (w, refused) = desired(
                "orders",
                &[decl("orders_pkey_hist", &["total"])],
                &l,
                &srv(dsn),
                &naming(),
            );
            assert!(
                refused.is_empty(),
                "{dsn}: a declaration named `orders_pkey_hist` is not in the engine's \
                 namespace and must be accepted as the user's own: {refused:?}"
            );
            assert_eq!(w.len(), 1, "one declaration is one index");
            assert_eq!(
                w[0].name, "orders_pkey_hist",
                "{dsn}: the name must stay exactly as the user wrote it"
            );
        }
        // (b) the name the engine DOES own on this view's table stays refused, so the tightening
        // did not open that door.
        let (w, refused) = desired(
            "orders",
            &[decl("orders_pkey", &["total"])],
            &l,
            &srv(POSTGRES),
            &naming(),
        );
        assert!(
            w.is_empty() && refused.len() == 1,
            "the view's own `{{view}}_pkey` belongs to lazyview, not to a declaration"
        );
        let msg = &refused[0].reason;
        assert!(
            msg.contains("orders_pkey") && msg.contains("namespace"),
            "the refusal must name the refused name and the namespace: {msg}"
        );

        // (c) reconciled per the declared set: kept while declared and matching, created when
        // missing, dropped when no longer declared — and an engine key is never in any of the three
        // lists. A suffix match would have made all three silently do nothing.
        let (want, _) = desired(
            "orders",
            &[decl("orders_pkey_hist", &["total"])],
            &l,
            &srv(MYSQL),
            &naming(),
        );
        let mine = || {
            vec![Actual {
                name: "orders_pkey_hist".to_string(),
                cols: vec!["total".to_string()],
                unique: false,
                fulltext: false,
                invalid: false,
                // A user's index, not the table's key: what the reconcile compares by name.
                primary: false,
            }]
        };
        let mut present = engine_keys("orders");
        present.extend(mine());

        let (drops, adds, _) = plan_changes("orders", &want, &present, &[], true, &srv(MYSQL));
        assert!(
            drops.is_empty() && adds.is_empty(),
            "E2 (c): the table already carries E ∪ declared, so a repeated pass sends nothing; \
             drops={drops:?} adds={adds:?}"
        );

        let (drops, adds, _) = plan_changes(
            "orders",
            &want,
            &engine_keys("orders"),
            &[],
            true,
            &srv(MYSQL),
        );
        assert!(
            drops.is_empty(),
            "H6 (c): not one engine key may be dropped, whatever the user declared; drops={drops:?}"
        );
        assert_eq!(
            adds.iter().map(|w| w.name.as_str()).collect::<Vec<_>>(),
            vec!["orders_pkey_hist"],
            "the declared key whose name merely ends in `_pkey` must be CREATED like any other \
             declared key, not passed over as engine property"
        );

        let (drops, adds, _) = plan_changes(
            "orders",
            &[],
            &present,
            &["orders_pkey_hist".to_string()],
            true,
            &srv(MYSQL),
        );
        assert_eq!(
            drops,
            vec!["orders_pkey_hist".to_string()],
            "an index lazyview BUILT from a declaration the definition no longer carries is kind 2: \
             the declaration is gone, so the index it made goes with it — the same fate the engine's \
             own `orders_pkey` and `_lv_*` keys must never share"
        );
        assert!(adds.is_empty());
        let (drops, _, _) = plan_changes("orders", &[], &present, &[], true, &srv(MYSQL));
        assert!(
            drops.is_empty(),
            "the same index lazyview never built is the operator's (kind 3): NORMAL, never dropped, \
             whatever else the table carries; drops={drops:?}"
        );
        let (drops, _, _) = plan_changes(
            "orders",
            &[],
            &engine_keys("orders"),
            &[],
            true,
            &srv(MYSQL),
        );
        assert!(
            drops.is_empty(),
            "and with nothing declared, nothing of the engine's own set is dropped; drops={drops:?}"
        );
    }

    /// A `FULLTEXT` declaration of one E9 script, as the parser hands it to this module.
    fn ft_decl(name: &str, cols: &[&str]) -> IndexDecl {
        IndexDecl {
            name: name.to_string(),
            table: "orders".to_string(),
            cols: cols.iter().map(|c| c.to_string()).collect(),
            unique: false,
            fulltext: true,
            stmt: format!(
                "CREATE FULLTEXT INDEX {name} ON orders ({})",
                cols.join(", ")
            ),
        }
    }

    /// #652 r4 (guard R4): the write order of #650 keeps free the values of EVERY declared UNIQUE,
    /// so [`unique_cols`] must hand it every one. Two `UNIQUE` statements of one view resolve to two
    /// column sets, in the order the statements come and case-insensitively like the server matches
    /// them; a plain and a `FULLTEXT` index stay out, a name written twice resolves once, and a
    /// declaration over a column the view does not project resolves to nothing (that one is refused
    /// where it would be built, so the write order never has to keep it free).
    #[test]
    fn unique_cols_resolves_every_declared_unique() {
        let l = layout(&[
            col("id", "bigint"),
            col("code", "varchar(16)"),
            col("part", "int"),
            col("note", "varchar(32)"),
        ]);
        let u = |name: &str, cols: &[&str]| IndexDecl {
            unique: true,
            ..decl(name, cols)
        };
        let got = unique_cols(
            &[
                u("u_code", &["code"]),
                u("u_code_part", &["PART", "note"]),
                decl("i_note", &["note"]),
                ft_decl("ft_note", &["note"]),
                u("U_CODE", &["code", "note"]),
                u("u_hidden", &["id", "_lv_u0"]),
            ],
            &l,
        );
        assert_eq!(
            got,
            vec![
                crate::mv::UniqueCols {
                    name: "u_code".into(),
                    pos: vec![1],
                },
                crate::mv::UniqueCols {
                    name: "u_code_part".into(),
                    pos: vec![2, 3],
                },
            ],
            "both UNIQUEs, each resolved once, in the order the statements came"
        );
    }

    /// One declared index in the shape the renderers take (`parts` as `fit_key` renders it).
    fn wanted(name: &str, unique: bool, fulltext: bool) -> Wanted {
        Wanted {
            name: name.to_string(),
            declared: name.to_string(),
            stmts: vec![format!(
                "CREATE {}INDEX {name} ON orders (`total`)",
                if unique {
                    "UNIQUE "
                } else if fulltext {
                    "FULLTEXT "
                } else {
                    ""
                }
            )],
            cols: vec!["total".to_string()],
            parts: "`total`".to_string(),
            unique,
            fulltext,
        }
    }

    /// E9's named refusal, seen per **product** (#332): InnoDB builds a `FULLTEXT` index over
    /// character and text columns on both, and the refusal an operator reads in the record of
    /// `_lazyview_state.failed_indexes` names the product that gave it — `target mariadb` on a
    /// `mariadb://` target, never the family's name alone.
    #[test]
    fn fulltext_is_gated_by_the_product_that_answers_it() {
        let l = layout(&[
            col("id", "int"),
            col("total", "decimal(10,2)"),
            col("name", "varchar(64)"),
        ]);
        for (dsn, named) in [(MYSQL, "mysql"), (MARIADB, "mariadb")] {
            let (w, refused) = desired(
                "orders",
                &[ft_decl("ft_total", &["total"])],
                &l,
                &srv(dsn),
                &naming(),
            );
            assert!(
                w.is_empty() && refused.len() == 1,
                "{dsn}: InnoDB builds no FULLTEXT index over a DECIMAL (E9), so the declaration \
                 is refused alone: want={w:?} refused={refused:?}"
            );
            let msg = &refused[0].reason;
            assert!(
                refused[0].name == "ft_total"
                    && msg.contains("FULLTEXT")
                    && msg.contains(&format!("target {named}"))
                    && msg.contains("decimal"),
                "{dsn}: the refusal must name the kind, the product that refused, and the column \
                 type it refused: {msg}"
            );
            // The same declaration over a text column is accepted on both products: what the two
            // differ about is what a FULLTEXT may do ONLINE, not whether it exists.
            let (w, refused) = desired(
                "orders",
                &[ft_decl("ft_name", &["name"])],
                &l,
                &srv(dsn),
                &naming(),
            );
            assert!(
                refused.is_empty() && w.len() == 1,
                "{dsn}: a FULLTEXT over VARCHAR(64) is a declaration this product takes: \
                 want={w:?} refused={refused:?}"
            );
            assert!(w[0].fulltext, "and it stays the kind the user wrote");
        }
    }

    /// #648 — a `FULLTEXT` of the MySQL family is measured by the rules of ITS index type, not by
    /// the B-tree's byte budget. A seven-column declaration over `VARCHAR(255)`/`TEXT` (5 × 255 × 4
    /// = 5100 bytes of key before the two `TEXT` columns, which no B-tree indexes whole) is the
    /// declaration MySQL and MariaDB both build, so it must be WANTED and rendered without one
    /// prefix — a prefixed `FULLTEXT` part is something neither server accepts. What stays: the
    /// B-tree over the same columns is refused by the budget exactly as before, and each FULLTEXT
    /// rule (`MAX_KEY_PARTS`, and character-or-text columns) is one named refusal naming the index,
    /// the view and the rule it breaks. PostgreSQL's refusal is the family's own and is untouched.
    #[test]
    fn fulltext_is_measured_by_its_own_rules_not_by_the_b_tree_budget() {
        // The shape the issue reports: five `VARCHAR(255)` columns beside two unsized `TEXT`.
        let ts: Vec<String> = (1..=5).map(|i| format!("t{i}")).collect();
        let mut cols = vec![col("id", "int")];
        for n in &ts {
            cols.push(col(n, "varchar(255)"));
        }
        cols.push(col("body", "text"));
        cols.push(col("notes", "text"));
        let l = layout(&cols);
        let mut wide: Vec<&str> = ts.iter().map(String::as_str).collect();
        wide.extend(["body", "notes"]);

        for (dsn, named) in [(MYSQL, "mysql"), (MARIADB, "mariadb")] {
            // (a) THE regression: seven wide text columns are a FULLTEXT this family builds.
            let (w, refused) = desired(
                "orders",
                &[ft_decl("ft_wide", &wide)],
                &l,
                &srv(dsn),
                &naming(),
            );
            assert!(
                refused.is_empty() && w.len() == 1,
                "{dsn}: a FULLTEXT over 7 columns of VARCHAR(255)/TEXT is buildable on the MySQL \
                 family, so the B-tree key budget has no say over it (#648): want={w:?} \
                 refused={refused:?}"
            );
            assert_eq!(
                w[0].parts, "`t1`, `t2`, `t3`, `t4`, `t5`, `body`, `notes`",
                "{dsn}: every column of a FULLTEXT key is rendered WHOLE — no prefix length may \
                 reach this seam, because neither product expresses one on a FULLTEXT"
            );

            // (b) the B-tree over the SAME columns keeps the budget it always had: the fix is the
            // FULLTEXT arm's, nothing else.
            let (w, refused) =
                desired("orders", &[decl("i_wide", &wide)], &l, &srv(dsn), &naming());
            assert!(
                w.is_empty()
                    && refused.len() == 1
                    && refused[0].reason.contains("over the key budget"),
                "{dsn}: the same 7 columns as a B-tree key are over MY_KEY_BYTES and must still be \
                 refused by the budget seam: want={w:?} refused={refused:?}"
            );

            // (c) the rule that DOES govern a FULLTEXT: at most MAX_KEY_PARTS columns. Both sides of
            // the cap are pinned with columns wide enough (16 × varchar(64) = 4096 bytes) that a
            // budget left in this seam would refuse the fitting one too.
            let cs: Vec<String> = (1..=17).map(|i| format!("c{i}")).collect();
            let mut c17 = cols.clone();
            for n in &cs {
                c17.push(col(n, "varchar(64)"));
            }
            let l17 = layout(&c17);
            let many: Vec<&str> = cs.iter().map(String::as_str).collect();
            let (w, refused) = desired(
                "orders",
                &[ft_decl("ft_16", &many[..16])],
                &l17,
                &srv(dsn),
                &naming(),
            );
            assert!(
                refused.is_empty() && w.len() == 1,
                "{dsn}: MAX_KEY_PARTS is 16, so a FULLTEXT over exactly 16 columns is built: \
                 want={w:?} refused={refused:?}"
            );
            let (w, refused) = desired(
                "orders",
                &[ft_decl("ft_17", &many)],
                &l17,
                &srv(dsn),
                &naming(),
            );
            assert!(
                w.is_empty() && refused.len() == 1,
                "{dsn}: a FULLTEXT over 17 columns is refused ALONE — one refusal, the other \
                 declarations of the view are still wanted: want={w:?} refused={refused:?}"
            );
            let msg = &refused[0].reason;
            assert!(
                refused[0].name == "ft_17"
                    && msg.contains("ft_17")
                    && msg.contains("orders")
                    && msg.contains("FULLTEXT")
                    && msg.contains("MAX_KEY_PARTS 16"),
                "{dsn}: the refusal of the 17-column FULLTEXT must name the index, the view and \
                 the rule it breaks: {msg}"
            );

            // (d) the other FULLTEXT rule: every column of the character or text family, read from
            // the type the layout carries for the view's table — never from the column's name.
            let (w, refused) = desired(
                "orders",
                &[ft_decl("ft_id", &["id"])],
                &l,
                &srv(dsn),
                &naming(),
            );
            assert!(
                w.is_empty() && refused.len() == 1,
                "{dsn}: a FULLTEXT over an INT column is refused by the FULLTEXT rules as one named \
                 error: want={w:?} refused={refused:?}"
            );
            let msg = &refused[0].reason;
            assert!(
                refused[0].name == "ft_id"
                    && msg.contains("ft_id")
                    && msg.contains("orders")
                    && msg.contains("FULLTEXT")
                    && msg.contains(&format!("target {named}"))
                    && msg.contains("int"),
                "{dsn}: the refusal of the FULLTEXT over `id` must name the index, the view, the \
                 product that refused and the column type it refused: {msg}"
            );

            // (d2) #660's guard: a BLOB is a BINARY string, and neither product builds a FULLTEXT
            // over one, so it is refused HERE — the same named ERROR the `INT` column earns — and
            // never handed to the server to answer with a raw error of its own. Every width of the
            // family is pinned, because `fulltext_capable` once listed all four as capable.
            for ty in [
                "tinyblob",
                "blob",
                "mediumblob",
                "longblob",
                "varbinary(64)",
            ] {
                let lb = layout(&[col("id", "int"), col("blb", ty)]);
                let (w, refused) = desired(
                    "orders",
                    &[ft_decl("ft_blb", &["blb"])],
                    &lb,
                    &srv(dsn),
                    &naming(),
                );
                assert!(
                    w.is_empty() && refused.len() == 1,
                    "{dsn}: a FULLTEXT over `{ty}` is not a declaration this product takes, so it \
                     is refused by lazyview's own rule before any statement: want={w:?} \
                     refused={refused:?}"
                );
                let msg = &refused[0].reason;
                assert!(
                    refused[0].name == "ft_blb"
                        && msg.contains("ft_blb")
                        && msg.contains("orders")
                        && msg.contains("FULLTEXT")
                        && msg.contains(&format!("target {named}"))
                        && msg.contains("character and text")
                        && msg.contains(ty.split('(').next().unwrap()),
                    "{dsn}: the refusal of the FULLTEXT over a `{ty}` column must be lazyview's own \
                     rule — the index, the view, the product, the rule (character and text) and the \
                     column's type: {msg}"
                );
                // And the statement never went out at all: a refusal of the checks carries the
                // declaration's own text as its fingerprint, which is what records it failed.
                assert_eq!(
                    refused[0].stmts.len(),
                    1,
                    "{dsn}: a refused FULLTEXT is recorded failed like any declaration: {:?}",
                    refused[0]
                );
            }
            // The text family of the same name stays buildable: the guard reads the TYPE, never the
            // name, and `TINYTEXT`/`MEDIUMTEXT`/`LONGTEXT` are what the documentation names.
            for ty in ["tinytext", "text", "mediumtext", "longtext"] {
                let lt = layout(&[col("id", "int"), col("txt", ty)]);
                let (w, refused) = desired(
                    "orders",
                    &[ft_decl("ft_t", &["txt"])],
                    &lt,
                    &srv(dsn),
                    &naming(),
                );
                assert!(
                    refused.is_empty() && w.len() == 1,
                    "{dsn}: a FULLTEXT over `{ty}` is one both products build (MySQL 8.4 §15.1.15): \
                     want={w:?} refused={refused:?}"
                );
            }
        }

        // (e) PostgreSQL: the refusal the family has always given, word for word.
        let (w, refused) = desired(
            "orders",
            &[ft_decl("ft_wide", &wide)],
            &l,
            &srv(POSTGRES),
            &naming(),
        );
        assert!(
            w.is_empty()
                && refused.len() == 1
                && refused[0]
                    .reason
                    .contains("PostgreSQL has no FULLTEXT index type"),
            "postgres: E9's refusal of a FULLTEXT declaration is untouched by #648: want={w:?} \
             refused={refused:?}"
        );
    }

    /// The per-product half of #332, in the two places the family used to answer alone: the live
    /// `FULLTEXT` add belongs to the shadow path on **both** products, and the clause of every other
    /// statement is the product's — including the case the red case's flavor stood for, a secondary
    /// index on a view table that already carries a `FULLTEXT`, which on MariaDB may not assert
    /// `LOCK=NONE` at all (online-ddl-research.md items 1 and 2).
    ///
    /// The separators are part of the assertion: `CREATE INDEX … (…)` and `DROP INDEX … ON t` take
    /// their options space-separated (`[algorithm_option | lock_option] …`, MySQL 8.4 §15.1.15 and
    /// §15.1.27), and only the `ALTER TABLE` list MariaDB's drop is mapped to separates its options
    /// with commas. Measured, not remembered: the comma form of the add answers
    /// `ERROR 1064 … near ' LOCK=NONE'` on the pinned servers.
    #[test]
    fn the_online_clause_is_the_products_answer_not_the_families() {
        let (s, t) = ("db", "item_totals");
        // (a) the add, in the standard form (owner ruling msg_0603b675b361), each product spelling
        // its own copy-free algorithm.
        assert_eq!(
            add_sql(
                s,
                t,
                &wanted("i_total", false, false),
                &online_clause(Product::Mysql, Algorithm::Native, false, " ")
            ),
            "CREATE INDEX `i_total` ON `db`.`item_totals` (`total`) ALGORITHM=INPLACE LOCK=NONE",
            "MySQL/Percona: the statement and the clause the H5 (c) assertion reads back"
        );
        assert_eq!(
            add_sql(
                s,
                t,
                &wanted("i_total", false, false),
                &online_clause(Product::MariaDb, Algorithm::Native, false, " ")
            ),
            "CREATE INDEX `i_total` ON `db`.`item_totals` (`total`) ALGORITHM=NOCOPY LOCK=NONE",
            "MariaDB: NOCOPY is its online form (online-ddl-research.md item 2)"
        );
        // (b) THE case #332's flavor stood for: the table already carries a FULLTEXT, so MariaDB
        // refuses `LOCK=NONE` outright. The clause still asserts the copy-free algorithm, so it is
        // still an assertion and never a silent copy.
        assert_eq!(
            add_sql(
                s,
                t,
                &wanted("i_total", false, false),
                &online_clause(Product::MariaDb, Algorithm::Native, true, " ")
            ),
            "CREATE INDEX `i_total` ON `db`.`item_totals` (`total`) ALGORITHM=NOCOPY",
            "a second declared index of a table with a FULLTEXT is buildable on MariaDB, and this is \
             the statement that builds it — before #332 the family's clause carried LOCK=NONE and the \
             server refused it"
        );
        assert!(
            online_clause(Product::Mysql, Algorithm::Native, true, " ").contains("LOCK=NONE"),
            "MySQL keeps its concurrent-DML assertion: its FULLTEXT rule is about the FULLTEXT \
             statement, which never reaches the live pass at all"
        );
        // (c) the kinds of the standard statement.
        assert!(
            add_sql(s, t, &wanted("u_id", true, false), "")
                .starts_with("CREATE UNIQUE INDEX `u_id` ON `db`.`item_totals` "),
            "UNIQUE is the standard prefix of one statement, not an ALTER option"
        );
        assert!(
            add_sql(s, t, &wanted("ft_name", false, true), "")
                .starts_with("CREATE FULLTEXT INDEX `ft_name` ON "),
            "and FULLTEXT likewise"
        );
        // (d) the drop, per product. MySQL's `DROP INDEX … ON t` takes ALGORITHM/LOCK as its own
        // options; MariaDB's grammar for the statement has neither, so MariaDB spells the same
        // assertion as the `ALTER TABLE` list its statement is mapped to — with that list's commas.
        assert_eq!(
            drop_sql(
                s,
                t,
                "i_total",
                Product::Mysql,
                &online_clause(Product::Mysql, Algorithm::Native, false, " ")
            ),
            "DROP INDEX `i_total` ON `db`.`item_totals` ALGORITHM=INPLACE LOCK=NONE"
        );
        assert_eq!(
            drop_sql(
                s,
                t,
                "i_total",
                Product::MariaDb,
                &online_clause(Product::MariaDb, Algorithm::Native, false, ", ")
            ),
            "ALTER TABLE `db`.`item_totals` DROP INDEX `i_total`, ALGORITHM=NOCOPY, LOCK=NONE"
        );
        assert_eq!(
            drop_sql(
                s,
                t,
                "i_total",
                Product::MariaDb,
                &online_clause(Product::MariaDb, Algorithm::Native, true, ", ")
            ),
            "ALTER TABLE `db`.`item_totals` DROP INDEX `i_total`, ALGORITHM=NOCOPY"
        );
        // (e) no statement of the pass is the ALTER form any more, none adds two indexes at once
        // (MariaDB adds one FULLTEXT at a time: online-ddl-research.md item 1), and no add separates
        // its options with the ALTER-list comma, which this statement's grammar refuses.
        for p in [Product::Mysql, Product::MariaDb] {
            for hf in [false, true] {
                let a = add_sql(
                    s,
                    t,
                    &wanted("i", false, false),
                    &online_clause(p, Algorithm::Native, hf, " "),
                );
                assert!(
                    !a.to_ascii_lowercase().contains("alter table"),
                    "{p:?} have_fulltext={hf}: the add is the standard statement: {a}"
                );
                let after_key = a.rsplit(')').next().unwrap_or_default();
                assert!(
                    !after_key.contains(','),
                    "{p:?} have_fulltext={hf}: `CREATE INDEX` takes \
                     `[algorithm_option | lock_option] …`, so no option of this statement is \
                     comma-separated: {a}"
                );
                let d = drop_sql(
                    s,
                    t,
                    "i",
                    p,
                    &online_clause(
                        p,
                        Algorithm::Native,
                        hf,
                        if p == Product::MariaDb { ", " } else { " " },
                    ),
                );
                assert!(
                    !d.to_ascii_lowercase().contains("add index"),
                    "{p:?} have_fulltext={hf}: the drop drops one index: {d}"
                );
            }
        }
        // (f) the shadow table takes no clause: an empty table nobody reads, and this is where a
        // FULLTEXT arrives (item 1: it can never be built online).
        assert_eq!(
            add_sql(s, t, &wanted("i_total", false, false), ""),
            "CREATE INDEX `i_total` ON `db`.`item_totals` (`total`)"
        );
        assert_eq!(
            drop_sql(s, t, "i_total", Product::MariaDb, ""),
            "DROP INDEX `i_total` ON `db`.`item_totals`",
            "with no clause to assert, the standard statement is short enough for both products"
        );
        // (g) the second form of a refused clause exists where a second form exists.
        assert_eq!(
            online_clause(Product::MariaDb, Algorithm::Inplace, false, ", "),
            "ALGORITHM=INPLACE, LOCK=NONE"
        );
        assert_eq!(
            algorithm_fallback(Product::MariaDb),
            Some(Algorithm::Inplace)
        );
        assert!(
            algorithm_fallback(Product::Mysql).is_none(),
            "MySQL's first choice already is INPLACE: a refusal has no second form, and sending the \
             same clause again would only queue a second pending exclusive metadata lock"
        );
        // (h) and the plan still sends a live FULLTEXT to the rebuild, on both products, while the
        // ordinary index of a table that carries a FULLTEXT stays an ordinary online add.
        let ft = Wanted {
            name: "ft_name".to_string(),
            declared: "ft_name".to_string(),
            stmts: vec!["CREATE FULLTEXT INDEX ft_name ON orders (`name`)".to_string()],
            cols: vec!["name".to_string()],
            parts: "`name`".to_string(),
            unique: false,
            fulltext: true,
        };
        let have_ft = vec![Actual {
            name: "ft_name".to_string(),
            cols: vec!["name".to_string()],
            unique: false,
            fulltext: true,
            invalid: false,
            // A FULLTEXT is never the table's key, on either family.
            primary: false,
        }];
        for dsn in [MYSQL, MARIADB] {
            let (drops, adds, shadow) = plan_changes(
                "orders",
                std::slice::from_ref(&ft),
                &[],
                &[],
                true,
                &srv(dsn),
            );
            assert!(
                shadow && adds.is_empty() && drops.is_empty(),
                "{dsn}: a FULLTEXT missing from a live table is never a write-blocking ALTER"
            );
            let (drops, adds, shadow) = plan_changes(
                "orders",
                &[ft.clone(), wanted("i_total", false, false)],
                &have_ft,
                &[],
                true,
                &srv(dsn),
            );
            assert!(
                !shadow
                    && adds.iter().map(|w| w.name.as_str()).collect::<Vec<_>>() == vec!["i_total"]
                    && drops.is_empty(),
                "{dsn}: the table's existing FULLTEXT forbids LOCK=NONE, not the index: the second \
                 index is built online beside it; drops={drops:?} adds={adds:?} shadow={shadow}"
            );
        }
    }

    /// The owner's failure rule at the check seam (2026-12-01): a declaration the target cannot
    /// take is refused ALONE, under its declared name and with the check's reason, and every other
    /// declaration of the view is still wanted — one bad statement never takes the set down.
    #[test]
    fn a_refused_declaration_leaves_the_others_wanted() {
        let l = layout(&[col("id", "int"), col("total", "decimal(10,2)")]);
        let (want, refused) = desired(
            "orders",
            &[
                decl("i_total", &["total"]),
                decl("i_nope", &["nope"]),
                decl("i_id", &["id"]),
            ],
            &l,
            &srv(MYSQL),
            &naming(),
        );
        assert_eq!(
            want.iter().map(|w| w.name.as_str()).collect::<Vec<_>>(),
            ["i_total", "i_id"]
        );
        assert_eq!(refused.len(), 1, "{refused:?}");
        assert_eq!(refused[0].name, "i_nope");
        assert!(refused[0].reason.contains("nope"), "{:?}", refused[0]);
    }

    /// A server's answer is a verdict on the declaration only when it is not about the moment: a
    /// duplicate key is one (and names its index, MySQL 8's `table.key` and MariaDB's bare `key`
    /// alike), a lock wait or a deadlock is not, and an error with no server code never is.
    #[test]
    fn refusals_and_collisions_are_told_from_retries() {
        let server = |code: u16, message: &str| {
            anyhow::Error::from(mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: message.to_string(),
                state: "23000".to_string(),
            }))
        };
        let dup = server(
            1062,
            "Duplicate entry 'new-1' for key 'entity_status.u_status_grp'",
        );
        assert!(is_refusal(&dup));
        assert_eq!(collision_index(&dup).as_deref(), Some("u_status_grp"));
        let maria = server(1062, "Duplicate entry 'it''s-1' for key 'u_a'");
        assert_eq!(collision_index(&maria).as_deref(), Some("u_a"));
        for transient in [1205u16, 1213, 2013] {
            assert!(!is_refusal(&server(transient, "later")), "{transient}");
        }
        assert!(collision_index(&server(1205, "for key 'u_a'")).is_none());
        assert!(!is_refusal(&anyhow!("timed out after 5s")));
    }

    // --------------------------------------------------------------------------- the declared key
    //
    // The owner's rule of 2026-12-03, as the engine reads it: a declared key is the view's unit key
    // written in the operator's order, so (a) the list that equals the derived key is already
    // satisfied, (b) the same set in another order is one rebuild, (c) another SET is refused, and
    // (d) any declared index over exactly the table's key is that key and is never created.

    /// A layout whose table really does carry a primary key over `unit`: the same three fields
    /// `crate::mv::layout_from` sets together (`primary` only when the rows are unique per unit and
    /// the key fits), asked here directly so a test says which condition it means.
    fn key_layout(cols: &[MvCol], unit: &[usize], primary: bool) -> Layout {
        Layout {
            unit_pos: unit.to_vec(),
            identity: unit.to_vec(),
            primary,
            ..layout(cols)
        }
    }

    fn pk(name: Option<&str>, cols: &[&str]) -> PkDecl {
        PkDecl {
            table: "orders".to_string(),
            name: name.map(|n| n.to_string()),
            cols: cols.iter().map(|c| c.to_string()).collect(),
            stmt: format!(
                "ALTER TABLE orders ADD {}PRIMARY KEY ({})",
                name.map(|n| format!("CONSTRAINT {n} ")).unwrap_or_default(),
                cols.join(", ")
            ),
        }
    }

    /// The three columns every key test uses: `id` and `shop` are the unit, `total` is not.
    fn trio() -> Vec<MvCol> {
        vec![
            col("id", "bigint(20)"),
            col("shop", "int(11)"),
            col("total", "int(11)"),
        ]
    }

    #[test]
    fn a_declared_key_is_the_unit_key_in_the_operators_order() {
        let l = key_layout(&trio(), &[0, 1], true);
        // (a) the same columns, the same order: accepted, and recorded as the key the table has.
        let (decl, refused) = plan_pk("orders", Some(&pk(Some("pk_orders"), &["id", "shop"])), &l);
        assert!(
            refused.is_none(),
            "the derived key in its own order: {refused:?}"
        );
        assert_eq!(decl.as_ref().expect("declared").pos, vec![0, 1]);
        assert_eq!(
            decl.as_ref().expect("declared").name.as_deref(),
            Some("pk_orders"),
            "the name the statement gave the key is kept as the record's name"
        );
        // (b) the same SET in another order: accepted too, and it is the ORDER that reaches the DDL.
        let (decl, refused) = plan_pk("orders", Some(&pk(None, &["shop", "id"])), &l);
        assert!(refused.is_none(), "the order is the user's: {refused:?}");
        assert_eq!(decl.as_ref().expect("declared").pos, vec![1, 0]);
        assert_eq!(decl.as_ref().expect("declared").name, None);
        // One spelling the rule does not accept: no declaration at all, and no refusal either.
        let (decl, refused) = plan_pk("orders", None, &l);
        assert!(decl.is_none() && refused.is_none(), "nothing declared");
    }

    #[test]
    fn a_key_over_another_set_of_columns_is_refused() {
        // (c) One column more than the unit key…
        let l = key_layout(&trio(), &[0, 1], true);
        for cols in [vec!["id"], vec!["id", "shop", "total"], vec!["total"]] {
            let (decl, refused) = plan_pk("orders", Some(&pk(Some("pk_x"), &cols)), &l);
            let r = refused.expect("a different SET is not the view's key");
            assert!(decl.is_none(), "a refused key is never declared: {decl:?}");
            assert_eq!(r.name, "pk_x", "the record names the constraint as written");
            assert_eq!(
                r.stmts,
                vec![format!(
                    "ALTER TABLE orders ADD CONSTRAINT pk_x PRIMARY KEY ({})",
                    cols.join(", ")
                )]
            );
            assert!(
                r.reason.contains("unit key") && r.reason.contains("id, shop"),
                "the refusal quotes the key the view really has, so the operator reads the \
                 difference: {}",
                r.reason
            );
        }
        // …and an unnamed one is recorded under the name every MySQL-family table gives its key.
        let r = plan_pk("orders", Some(&pk(None, &["total"])), &l).1;
        assert_eq!(r.expect("refused").name, PRIMARY_NAME);
    }

    #[test]
    fn a_key_is_refused_with_the_condition_the_view_lacks() {
        let cols = trio();
        // The rows are not unique per unit: the table carries a plain index where the key would be.
        // (`primary: false` because that is what the engine's own derivation does with such a view:
        // `identity` narrower than `unit_pos` is exactly the case where `layout_from` gives the table
        // a plain `_lv_unit` instead of a key.)
        let mut l = key_layout(&cols, &[0, 1], false);
        l.identity = vec![0];
        let r = plan_pk("orders", Some(&pk(None, &["id", "shop"])), &l).1;
        let why = r.expect("not unique per unit").reason;
        assert!(
            why.contains("not unique") && why.contains("id, shop"),
            "the refusal says the view is not unique by its unit key and quotes it: {why}"
        );
        // A nullable unit column: a PRIMARY KEY cannot hold one.
        let mut cols = trio();
        cols[1].nullable = true;
        let r = plan_pk(
            "orders",
            Some(&pk(None, &["id", "shop"])),
            &key_layout(&cols, &[0, 1], false),
        )
        .1;
        let why = r.expect("a nullable column cannot be a key").reason;
        assert!(
            why.contains("shop") && why.contains("nullable"),
            "the refusal names the column and the condition: {why}"
        );
        // A TEXT unit column, which this server will not put in a key at all.
        let mut cols = trio();
        cols[0] = col("id", "text");
        let r = plan_pk(
            "orders",
            Some(&pk(None, &["id", "shop"])),
            &key_layout(&cols, &[0, 1], false),
        )
        .1;
        let why = r.expect("TEXT is not a key column").reason;
        assert!(
            why.contains("id") && why.contains("text"),
            "the refusal names the column and its type: {why}"
        );
        // A hidden unit column of the engine's: not part of the view the operator declared a key on.
        // (`primary: false`: with a hidden column in its unit key the engine's own derivation gives
        // the table no primary key, which is the situation this arm has to explain.)
        let mut cols = trio();
        cols.push(col("_lv_epoch", "bigint(20) unsigned"));
        let mut l = key_layout(&cols, &[0, 1, 3], false);
        l.n_visible = 3;
        let r = plan_pk("orders", Some(&pk(None, &["id", "shop", "_lv_epoch"])), &l).1;
        let why = r.expect("a hidden column is not the user's to key").reason;
        assert!(
            why.contains("_lv_"),
            "the refusal says it is the engine's column: {why}"
        );
        // A key over more parts than a key may hold: refused, and no prefix is ever invented.
        let wide: Vec<MvCol> = (0..17).map(|i| col(&format!("c{i}"), "int(11)")).collect();
        let unit: Vec<usize> = (0..17).collect();
        let wide_names: Vec<String> = (0..17).map(|i| format!("c{i}")).collect();
        let wide_refs: Vec<&str> = wide_names.iter().map(|s| s.as_str()).collect();
        let r = plan_pk(
            "orders",
            Some(&pk(None, &wide_refs)),
            &key_layout(&wide, &unit, true),
        )
        .1;
        let why = r.expect("the budget refuses it").reason;
        assert!(
            why.contains("budget") && why.contains("prefix"),
            "the refusal says the budget refused it and that lazyview adds no prefix: {why}"
        );
    }

    #[test]
    fn the_table_says_whether_it_already_is_the_declared_key() {
        let l = key_layout(&trio(), &[0, 1], true);
        let have = |cols: &[&str], primary: bool| {
            vec![Actual {
                name: "PRIMARY".to_string(),
                cols: cols.iter().map(|c| c.to_string()).collect(),
                unique: primary,
                fulltext: false,
                invalid: false,
                primary,
            }]
        };
        let declared = |cols: &[&str]| {
            let (d, _) = plan_pk("orders", Some(&pk(Some("pk_orders"), cols)), &l);
            Layout {
                decl_pk: d,
                union: None,
                ..l.clone()
            }
        };
        // (a) the key the table carries IS the declared one: satisfied, under the declared name.
        let s = pk_state(&declared(&["id", "shop"]), &have(&["id", "shop"], true));
        assert_eq!(
            s,
            PkState::Satisfied {
                name: "pk_orders".to_string(),
                cols: vec!["id".to_string(), "shop".to_string()],
            },
            "the same columns in the same order: nothing to build"
        );
        // Case is nothing to a column name.
        assert!(matches!(
            pk_state(&declared(&["id", "shop"]), &have(&["ID", "SHOP"], true)),
            PkState::Satisfied { .. }
        ));
        // (b) the same columns in another order: the ONE rebuild, and nothing shorter.
        assert_eq!(
            pk_state(&declared(&["shop", "id"]), &have(&["id", "shop"], true)),
            PkState::Rebuild {
                name: "pk_orders".to_string()
            },
            "the order is the whole point of a declared key, so another order is another key"
        );
        // A table with no key at all (a plain `_lv_unit` is not one) owes the rebuild too.
        let plain = vec![Actual {
            name: "_lv_unit".to_string(),
            cols: vec!["id".to_string(), "shop".to_string()],
            unique: false,
            fulltext: false,
            invalid: false,
            primary: false,
        }];
        assert!(matches!(
            pk_state(&declared(&["id", "shop"]), &plain),
            PkState::Rebuild { .. }
        ));
        // And a view that declares no key says nothing about its table's key.
        assert_eq!(pk_state(&l, &have(&["id", "shop"], true)), PkState::None);
    }

    /// The three key columns plus a bounded `VARCHAR`: the only kind of column this family lets a
    /// FULLTEXT index that also fits the key budget, so a FULLTEXT can be asked of `desired` without
    /// its kind rule (a different rule, with its own tests) answering before the key's.
    fn quartet() -> Vec<MvCol> {
        let mut cols = trio();
        cols.push(col("note", "varchar(200)"));
        cols
    }

    #[test]
    fn the_key_of_the_table_covers_a_declaration_over_exactly_it() {
        // (d) The table's own PRIMARY KEY is every declared index over exactly its columns, in the
        // same order: never created, reported satisfied. A prefix of it, and a FULLTEXT, are still
        // built: they forbid or search something the key does not. The query proves `id` unique on
        // its own (R3 does so for a source key), so the prefix UNIQUE passes the proof gate and is
        // judged here as the structure it is; without that proof the gate refuses it
        // (`the_real_primary_key_proves_what_holds_it_whole`).
        let l = Layout {
            unique_proof: crate::analyze::QueryProof::new(vec![vec![0]]),
            ..key_layout(&quartet(), &[0, 1], true)
        };
        let (d, _) = plan_pk("orders", Some(&pk(None, &["id", "shop"])), &l);
        let l = Layout {
            decl_pk: d,
            union: None,
            ..l.clone()
        };
        let mut u = decl("u_key", &["id", "shop"]);
        u.unique = true;
        let mut u_pre = decl("u_pre", &["id"]);
        u_pre.unique = true;
        let mut ft = decl("ft_key", &["id", "shop"]);
        ft.fulltext = true;
        let plain = decl("i_key", &["id", "shop"]);
        let covered = covered_by_pk(&[u.clone(), u_pre.clone(), ft.clone(), plain.clone()], &l);
        assert_eq!(
            covered,
            vec![
                (
                    "u_key".to_string(),
                    vec!["id".to_string(), "shop".to_string()]
                ),
                (
                    "i_key".to_string(),
                    vec!["id".to_string(), "shop".to_string()]
                ),
            ],
            "a UNIQUE and a plain index over exactly the key are the key; a prefix and a FULLTEXT \
             are their own structures"
        );
        // `desired` agrees with `covered_by_pk` (the two read one layout, so they cannot disagree):
        // the covered declarations are not wanted at all, so no statement is ever sent for them and
        // the pending record never holds them. A bounded `VARCHAR` is in the set for one FULLTEXT to
        // be indexable and fit the key budget at all: which types and widths a kind accepts is
        // `desired`'s own rule (and its own tests), not the key's, and the coverage rule above is the
        // one asked about here.
        let mut ft_text = decl("ft_note", &["note"]);
        ft_text.fulltext = true;
        let (want, refused) = desired(
            "orders",
            &[u.clone(), u_pre.clone(), ft_text.clone(), plain.clone()],
            &l,
            &srv(MYSQL),
            &naming(),
        );
        assert!(refused.is_empty(), "nothing here is a refusal: {refused:?}");
        let names: Vec<&str> = want.iter().map(|w| w.declared.as_str()).collect();
        assert_eq!(
            names,
            vec!["u_pre", "ft_note"],
            "the key covers the rest; a prefix UNIQUE is still built"
        );
        // Without a declared key the same declarations are all wanted: the coverage is the KEY's,
        // not a rule about column lists (a `_lv_unit` over two columns is not a primary key).
        let l = Layout {
            unique_proof: crate::analyze::QueryProof::new(vec![vec![0]]),
            ..key_layout(&quartet(), &[0, 1], false)
        };
        let (want, _) = desired(
            "orders",
            &[u, u_pre, ft_text, plain],
            &l,
            &srv(MYSQL),
            &naming(),
        );
        assert_eq!(want.len(), 4, "no key, so nothing is covered by it");
    }

    fn unique_decl(name: &str, cols: &[&str]) -> IndexDecl {
        IndexDecl {
            unique: true,
            stmt: format!("CREATE UNIQUE INDEX {name} ON orders ({})", cols.join(", ")),
            ..decl(name, cols)
        }
    }

    /// `(grp, note, n)` as a nullable GROUP BY view lays them out: no real PRIMARY KEY (the
    /// rows are identified by `_lv_row`), so nothing here passes through the exact-key path, and the
    /// query proves the written cover `(grp, note)`.
    fn grouped_layout() -> Layout {
        let mut cols = vec![
            col("grp", "int(11)"),
            col("note", "varchar(20)"),
            col("n", "bigint(21)"),
        ];
        cols[0].nullable = true;
        cols[1].nullable = true;
        Layout {
            unique_proof: crate::analyze::QueryProof::new(vec![vec![0, 1]]),
            ..key_layout(&cols, &[0, 1], false)
        }
    }

    /// The names `desired` wants and the names it refuses, for one target.
    fn verdicts(decls: &[IndexDecl], layout: &Layout, dsn: &str) -> (Vec<String>, Vec<Refusal>) {
        let (want, refused) = desired("v", decls, layout, &srv(dsn), &naming());
        (want.into_iter().map(|w| w.declared).collect(), refused)
    }

    /// The gate (owner 2026-12-29): a declared UNIQUE is wanted when its columns hold one whole set
    /// the SELECT proves — exactly, as a superset, in any order — and refused when they hold only part
    /// of one, on every target family alike. Plain and FULLTEXT declarations over the same unproven
    /// columns are not gated. RED before the gate: every UNIQUE below was wanted.
    #[test]
    fn a_unique_is_wanted_only_over_a_set_the_query_proves() {
        let grouped = grouped_layout();
        for dsn in [MYSQL, MARIADB, POSTGRES] {
            let (want, refused) = verdicts(
                &[
                    unique_decl("u_exact", &["grp", "note"]),
                    unique_decl("u_reordered", &["note", "grp"]),
                    unique_decl("u_superset", &["n", "grp", "note"]),
                    unique_decl("u_part", &["grp"]),
                    unique_decl("u_other", &["note", "n"]),
                    decl("i_part", &["grp"]),
                ],
                &grouped,
                dsn,
            );
            assert_eq!(
                want,
                ["u_exact", "u_reordered", "u_superset", "i_part"],
                "{dsn}: {refused:?}"
            );
            let names: Vec<&str> = refused.iter().map(|r| r.name.as_str()).collect();
            assert_eq!(names, ["u_part", "u_other"], "{dsn}");
            for r in &refused {
                assert!(
                    r.reason.contains("does not prove")
                        && r.reason.contains("(`grp`, `note`)")
                        && r.reason
                            .contains(&format!("index `{}` of view `v`", r.name)),
                    "{dsn}: the refusal names the index, the view and the set it lacks: {}",
                    r.reason
                );
                assert_eq!(r.stmts.len(), 1, "{dsn}: keyed by its own statement");
            }
        }
        // The MySQL family's FULLTEXT is no B-tree UNIQUE: not gated.
        let mut text = vec![col("id", "int(11)"), col("note", "varchar(20)")];
        text[1].nullable = true;
        let (want, refused) = verdicts(
            &[IndexDecl {
                fulltext: true,
                stmt: "CREATE FULLTEXT INDEX ft_note ON orders (note)".into(),
                ..decl("ft_note", &["note"])
            }],
            &layout(&text),
            MYSQL,
        );
        assert_eq!(want, ["ft_note"], "{refused:?}");
    }

    /// The query proof and the declared key can contain the same numeric set in different orders.
    /// Deduplicate those positions before rendering names: comparing the rendered strings would
    /// incorrectly keep both orderings as different alternatives.
    #[test]
    fn unique_refusal_deduplicates_position_sets_before_rendering_names() {
        let mut layout = key_layout(&trio(), &[0, 1], true);
        layout.unique_proof = crate::analyze::QueryProof::new(vec![vec![0, 1]]);
        layout.decl_pk = Some(DeclPk {
            pos: vec![1, 0],
            name: None,
        });
        let (want, refused) = verdicts(&[unique_decl("u_prefix", &["id"])], &layout, MYSQL);
        assert!(want.is_empty(), "{want:?}");
        assert_eq!(refused.len(), 1);
        let reason = &refused[0].reason;
        assert_eq!(reason.matches("(`id`, `shop`)").count(), 1, "{reason}");
        assert!(!reason.contains("(`shop`, `id`)"), "{reason}");
    }

    /// No proof at all: every UNIQUE is refused, the reason says the SELECT makes no set unique, and
    /// a plain index over the same column is still wanted.
    #[test]
    fn a_unique_over_a_query_without_proof_is_refused() {
        let cols = vec![col("status", "varchar(10)"), col("grp", "int(11)")];
        let (want, refused) = verdicts(
            &[
                unique_decl("u_status_grp", &["status", "grp"]),
                decl("i_status_grp", &["status", "grp"]),
            ],
            &layout(&cols),
            MYSQL,
        );
        assert_eq!(want, ["i_status_grp"]);
        assert_eq!(refused.len(), 1);
        assert!(
            refused[0]
                .reason
                .contains("makes no set of its columns unique"),
            "{}",
            refused[0].reason
        );
    }

    /// The table's real PRIMARY KEY is a proof of its own: a UNIQUE that holds all of it (in any
    /// order, with more columns) is wanted without any query proof, while a part of it is not; and a
    /// key column the view does not show (`_lv_u0`) can never be held by a declaration. The exact
    /// key itself still never reaches the gate: it is covered ([`covered_by_pk`]).
    #[test]
    fn the_real_primary_key_proves_what_holds_it_whole() {
        let keyed = key_layout(&trio(), &[0, 1], true);
        let (want, refused) = verdicts(
            &[
                unique_decl("u_key", &["id", "shop"]),
                unique_decl("u_turned", &["shop", "id"]),
                unique_decl("u_more", &["total", "id", "shop"]),
                unique_decl("u_prefix", &["id"]),
            ],
            &keyed,
            MYSQL,
        );
        assert_eq!(want, ["u_turned", "u_more"], "{refused:?}");
        assert_eq!(
            refused.iter().map(|r| r.name.as_str()).collect::<Vec<_>>(),
            ["u_prefix"]
        );
        assert!(
            refused[0].reason.contains("(`id`, `shop`)"),
            "{}",
            refused[0].reason
        );

        let mut cols = trio();
        cols.push(col("_lv_u0", "bigint(20)"));
        let hidden = Layout {
            n_visible: 3,
            ..key_layout(&cols, &[3], true)
        };
        let (want, refused) = verdicts(
            &[unique_decl("u_all", &["id", "shop", "total"])],
            &hidden,
            MYSQL,
        );
        assert!(want.is_empty(), "{want:?}");
        assert!(
            refused[0]
                .reason
                .contains("makes no set of its columns unique"),
            "{}",
            refused[0].reason
        );
    }

    /// The rungs end to end (owner 2026-12-29): a definition planned by the engine's planner, its
    /// layout made by [`crate::mv::layout_from`] (every output nullable, so no table key stands in
    /// for the query's proof), and the UNIQUE declarations judged by [`desired`]: the names wanted
    /// and the names refused. The catalog: `alpha` keyed by `id` with the NOT NULL UNIQUE `code`, and
    /// `beta`, whose `alpha_id` is no key.
    fn rung_verdicts(
        select: &str,
        outputs: &[&str],
        decls: &[(&str, &[&str])],
    ) -> (Vec<String>, Vec<String>) {
        use crate::catalog::test_catalog::table;
        let mut alpha = table(
            "alpha",
            &[
                ("id", "int"),
                ("code", "varchar"),
                ("grp", "int"),
                ("note", "varchar"),
            ],
            &[0],
        );
        std::sync::Arc::make_mut(&mut alpha.1).unique_keys = vec![vec![1]];
        let beta = table(
            "beta",
            &[("id", "int"), ("alpha_id", "int"), ("note", "varchar")],
            &[0],
        );
        let cat: std::collections::HashMap<_, _> = [alpha, beta].into_iter().collect();
        let def = crate::analyze::parse_definition(&format!("CREATE VIEW v AS {select}"))
            .unwrap_or_else(|e| panic!("{select}: {e:#}"));
        let plan =
            crate::analyze::plan(&def, "db", &cat).unwrap_or_else(|e| panic!("{select}: {e:#}"));
        let hidden = plan
            .unit_in_projection
            .iter()
            .filter(|p| p.is_none())
            .count();
        let cols: Vec<MvCol> = outputs
            .iter()
            .map(|n| n.to_string())
            .chain((0..hidden).map(|u| format!("_lv_u{u}")))
            .map(|n| MvCol {
                nullable: true,
                ..col(&n, "int(11)")
            })
            .collect();
        let layout =
            crate::mv::layout_from(&plan, cols).unwrap_or_else(|e| panic!("{select}: {e:#}"));
        assert_eq!(layout.n_visible, outputs.len(), "{select}");
        let decls: Vec<IndexDecl> = decls.iter().map(|(n, c)| unique_decl(n, c)).collect();
        let (want, refused) = desired("v", &decls, &layout, &srv(MYSQL), &naming());
        (
            want.into_iter().map(|w| w.declared).collect(),
            refused.into_iter().map(|r| r.name).collect(),
        )
    }

    /// R1, the written GROUP BY cover, planned for real: the cover and more are wanted; a part of
    /// it, an aggregate, and anything over a hidden group expression are not. RED before the gate:
    /// `u_part` and `u_count` were wanted.
    #[test]
    fn r1_a_group_by_proves_its_cover_and_refuses_a_part() {
        assert_eq!(
            rung_verdicts(
                "SELECT grp, note, COUNT(*) AS n FROM alpha GROUP BY grp, note",
                &["grp", "note", "n"],
                &[
                    ("u_cover", &["note", "grp"]),
                    ("u_more", &["n", "grp", "note"]),
                    ("u_part", &["grp"]),
                    ("u_count", &["n"]),
                ],
            ),
            (
                vec!["u_cover".into(), "u_more".into()],
                vec!["u_part".into(), "u_count".into()]
            )
        );
        assert_eq!(
            rung_verdicts(
                "SELECT COUNT(*) AS n FROM alpha GROUP BY grp",
                &["n"],
                &[("u_count", &["n"])],
            ),
            (vec![], vec!["u_count".into()])
        );
    }

    /// R2, the whole DISTINCT tuple: never a part of it, not even the source key `code`, and a
    /// DISTINCT join is not narrowed by its maintenance unit. RED before the gate: `u_code` and
    /// `u_id` were wanted.
    #[test]
    fn r2_a_distinct_proves_its_whole_row_only() {
        assert_eq!(
            rung_verdicts(
                "SELECT DISTINCT code, note FROM alpha",
                &["code", "note"],
                &[("u_all", &["note", "code"]), ("u_code", &["code"])],
            ),
            (vec!["u_all".into()], vec!["u_code".into()])
        );
        assert_eq!(
            rung_verdicts(
                "SELECT DISTINCT a.id, b.note FROM alpha a JOIN beta b ON b.alpha_id = a.id",
                &["id", "note"],
                &[("u_all", &["id", "note"]), ("u_id", &["id"])],
            ),
            (vec!["u_all".into()], vec!["u_id".into()])
        );
    }

    /// R3, a whole key of the one table a plain SELECT reads: the primary key and the NOT NULL
    /// UNIQUE `code` alike, with more columns too; a column that is no key is refused, and so is a
    /// key carried through a join (R4 is not enabled). RED before the gate: `u_note` and the join's
    /// `u_id` were wanted.
    #[test]
    fn r3_a_single_table_key_proves_itself_and_nothing_else() {
        assert_eq!(
            rung_verdicts(
                "SELECT id, code, note FROM alpha",
                &["id", "code", "note"],
                &[
                    ("u_code", &["code"]),
                    ("u_pair", &["note", "id"]),
                    ("u_note", &["note"]),
                ],
            ),
            (
                vec!["u_code".into(), "u_pair".into()],
                vec!["u_note".into()]
            )
        );
        assert_eq!(
            rung_verdicts(
                "SELECT a.id, b.note FROM alpha a JOIN beta b ON b.alpha_id = a.id",
                &["id", "note"],
                &[("u_id", &["id"])],
            ),
            (vec![], vec!["u_id".into()])
        );
    }

    /// A carried index as the catalog's read returns it, before `why` is decided.
    fn hand(name: &str, cols: &[&str], parts: &[Option<u64>]) -> HandMade {
        HandMade {
            name: name.to_string(),
            cols: cols.iter().map(|c| c.to_string()).collect(),
            parts: parts.to_vec(),
            unique: false,
            fulltext: false,
            why: None,
        }
    }

    /// The whole point of carrying is that the new table gets **the same index**, so the key is
    /// rendered from what the catalog reported — prefix included where the index stores one. A
    /// rendered `CREATE INDEX … ()` is the bug this pins: the MySQL read reported `SUB_PART` NULL for
    /// a whole column, collecting it dropped the entry, and `cols.zip(parts)` then rendered no key at
    /// all — the server answered `ERROR 1064`, `mysql_apply` recorded it as a declaration's refusal,
    /// and the carried index was gone from the swapped-in table with no line about it.
    #[test]
    fn a_carried_index_renders_the_key_the_catalog_read() {
        // A plain single-column index: `SUB_PART` NULL, so the list is `[None]`.
        assert_eq!(
            hand("hm_total", &["total"], &[None])
                .wanted(Kind::Mysql)
                .unwrap()
                .parts,
            "`total`"
        );
        // An index over no column at all renders no key — and it is never sent, because
        // `fold_hand_made` gives such a row its `why` and `wanted` refuses one (`#[test]` below).
        assert_eq!(
            hand("hm_expr", &[], &[]).wanted(Kind::Mysql).unwrap().parts,
            ""
        );
        // The same plain index as the PostgreSQL read returns it: that family stores no prefixes and
        // leaves the list empty. Still the column, never nothing.
        assert_eq!(
            hand("hm_total", &["total"], &[])
                .wanted(Kind::Mysql)
                .unwrap()
                .parts,
            "`total`"
        );
        // A prefix is carried as the catalog stored it; the other key parts keep their columns.
        assert_eq!(
            hand("hm_p", &["name"], &[Some(3)])
                .wanted(Kind::Mysql)
                .unwrap()
                .parts,
            "`name`(3)"
        );
        assert_eq!(
            hand("hm_two", &["a", "b"], &[None, Some(2)])
                .wanted(Kind::Mysql)
                .unwrap()
                .parts,
            "`a`, `b`(2)"
        );
        // The other family's own quoting.
        assert_eq!(
            hand("hm_two", &["a", "b"], &[])
                .wanted(Kind::Postgres)
                .unwrap()
                .parts,
            "\"a\", \"b\""
        );
        // Nothing renderable comes out of an index the catalog already says is impossible.
        let mut h = hand("hm_e", &["total"], &[None]);
        h.why = Some("column `total` does not exist".to_string());
        assert!(h.wanted(Kind::Mysql).is_none(), "a `why` is never rendered");
    }

    /// #624: a carry is the operator's indexes, and a name lazyview owns is never one of them,
    /// whatever the read that carried it believed. A rebuild that started while a pass had built a
    /// declared index and not been folded yet read the old table against a record that did not name
    /// it, and carried the declaration as a hand-made index; the pass after the swap then asked for
    /// the same name twice, PostgreSQL refused the second with 42P07, and the cleanup of that refusal
    /// dropped the first. One name is one index: the declaration's, or, for a name the record says
    /// lazyview built, the record's kind 2.
    #[test]
    fn a_carry_never_asks_for_a_name_lazyview_owns() {
        let l = layout(&[
            col("id", "int"),
            col("total", "decimal(10,2)"),
            col("n", "bigint"),
        ]);
        let decls = [decl("i_total", &["total"])];
        let actual = |name: &str, cols: &[&str]| Actual {
            name: name.to_string(),
            cols: cols.iter().map(|c| c.to_string()).collect(),
            unique: false,
            fulltext: false,
            invalid: false,
            primary: false,
        };
        for dsn in [MYSQL, MARIADB, POSTGRES] {
            let s = srv(dsn);
            let carry: Vec<Wanted> = [hand("i_total", &["total"], &[]), hand("hm_n", &["n"], &[])]
                .iter()
                .filter_map(|h| h.wanted(s.family()))
                .collect();
            // (a) the pass after the swap, on a table that carries none of them yet: each name once,
            // and the one sent under the declared name is the declaration (its statement is what a
            // refusal would be recorded by).
            let (drops, adds, _, refused, _) = online_plan(
                "orders",
                "orders",
                &l,
                &decls,
                &s,
                &naming(),
                &[],
                &[],
                &carry,
                &[],
            );
            let names: Vec<&str> = adds.iter().map(|w| w.name.as_str()).collect();
            assert_eq!(names, ["i_total", "hm_n"], "{dsn}: one name, one statement");
            assert_eq!(
                adds[0].stmts,
                [decls[0].stmt.clone()],
                "{dsn}: the declaration's"
            );
            assert!(drops.is_empty() && refused.is_empty(), "{dsn}");
            let owed = owed_online("orders", &l, &decls, &naming(), &[], &[], &s, &carry);
            assert_eq!(owed.names, ["i_total", "hm_n"], "{dsn}: owed once each");
            // (b) a name the record says lazyview built and the definition no longer declares is
            // kind 2: the carry does not keep it, the plan drops it, the operator's own stays wanted.
            let have = [actual("i_total", &["total"])];
            let built = ["i_total".to_string()];
            let (drops, adds, _, _, _) = online_plan(
                "orders",
                "orders",
                &l,
                &[],
                &s,
                &naming(),
                &built,
                &have,
                &carry,
                &[],
            );
            assert_eq!(
                drops,
                ["i_total"],
                "{dsn}: kind 2 whose declaration is gone"
            );
            let names: Vec<&str> = adds.iter().map(|w| w.name.as_str()).collect();
            assert_eq!(
                names,
                ["hm_n"],
                "{dsn}: only the operator's index is carried"
            );
            // (c) the verdict that keeps a carry armed is the carried index's own, never the
            // declaration's under the same name.
            let e = anyhow!("refused");
            assert!(Refusal::of_wanted(&carry[0], &e).of_carried(), "{dsn}");
            let (want, _) = desired("orders", &decls, &l, &s, &naming());
            assert!(
                !Refusal::of_wanted(&want[0], &e).of_carried(),
                "{dsn}: a declaration's"
            );
        }
        // (d) what a rebuild's read of the old table keeps out of the carry: the record, and the
        // declarations as the target names them (here PostgreSQL's prefixed physical name).
        let shared = Naming {
            shared: vec!["i_total".to_string()],
            taken: Vec::new(),
        };
        let own = owned_names(
            "orders",
            &decls,
            &l,
            &srv(POSTGRES),
            &shared,
            &["i_old".to_string()],
        );
        assert_eq!(own, ["i_old", "orders_i_total"]);
    }

    /// What the reconcile's cache invalidation after a no-answer
    /// ([`crate::engine::reconcile::unanswered_tables`]) buys: a FRESH read tells the two shapes of
    /// an interrupted `CREATE INDEX CONCURRENTLY` apart, and each goes to the rule that fits it.
    /// Under the name the declaration owns, the table holds either the INVALID leftover of the
    /// build this very pass sent before its link died — then the plan owes a DROP and a CREATE
    /// (D7, the sweep `PgConn::converge_declarations` documents) — or the index that build in fact
    /// COMPLETED — then it owes nothing at all. Answered from the period's cache instead, both
    /// shapes reach the server as a bare CREATE and answer 42P07, and the declaration is recorded
    /// refused for a build that was never tried: which is how a black-holed PostgreSQL target lost
    /// a declared index forever (`chaos_tgt_pg_blackhole_mid_index_pass`, lv-super's ruling of
    /// 2026-12-14). The MySQL family reads the same two shapes and lands in the same two places;
    /// it simply never has an orphan to be blind to, because its DDL is transactional.
    #[test]
    fn a_fresh_read_tells_an_invalid_orphan_from_a_completed_build() {
        let l = layout(&[col("id", "int"), col("total", "decimal(10,2)")]);
        let decls = [decl("i_total", &["total"])];
        let under = |invalid: bool| Actual {
            name: "i_total".to_string(),
            cols: vec!["total".to_string()],
            unique: false,
            fulltext: false,
            invalid,
            primary: false,
        };
        let s = srv(POSTGRES);
        let plan = |have: [Actual; 1]| {
            online_plan(
                "orders",
                "orders",
                &l,
                &decls,
                &s,
                &naming(),
                &["i_total".to_string()],
                &have,
                &[],
                &[],
            )
        };
        // (a) the aftermath of the interrupted build: sweep the orphan, then build the declaration.
        let (drops, adds, _, refused, _) = plan([under(true)]);
        assert_eq!(drops, ["i_total"], "the INVALID leftover goes first");
        assert_eq!(
            adds.iter().map(|w| w.name.as_str()).collect::<Vec<_>>(),
            ["i_total"],
            "and the declaration is owed its build"
        );
        assert!(
            refused.is_empty(),
            "nothing here is a verdict on the declaration"
        );
        // (b) the build completed: the name is there, valid, right shape — converged, no statement,
        // and above all no refusal for a relation that exists.
        let (drops, adds, _, refused, _) = plan([under(false)]);
        assert!(
            drops.is_empty() && adds.is_empty() && refused.is_empty(),
            "a completed build is converged, not refused: drops {drops:?}, adds {adds:?}, refused \
             {refused:?}"
        );
    }

    /// The MySQL read folds one `STATISTICS` row per key part: the parts list has to stay **one entry
    /// per column**, or the key of the first index of a table renders empty (see
    /// [`a_carried_index_renders_the_key_the_catalog_read`]).
    #[test]
    fn statistics_rows_fold_with_one_part_entry_per_column() {
        let rows = fold_statistics_rows(
            "item_totals",
            vec![
                (
                    "hm_total".into(),
                    Some("total".into()),
                    1,
                    "BTREE".into(),
                    None,
                ),
                (
                    "hm_p".into(),
                    Some("name".into()),
                    1,
                    "BTREE".into(),
                    Some(3),
                ),
                ("hm_two".into(), Some("a".into()), 0, "BTREE".into(), None),
                (
                    "hm_two".into(),
                    Some("b".into()),
                    0,
                    "BTREE".into(),
                    Some(2),
                ),
                // The engine's own key and what lazyview built are not hand-made: gone.
                (
                    "item_totals_pkey".into(),
                    Some("_lv_u1".into()),
                    0,
                    "BTREE".into(),
                    None,
                ),
                (
                    "i_total".into(),
                    Some("total".into()),
                    1,
                    "BTREE".into(),
                    None,
                ),
                // An expression index: NULL column, no key part.
                ("hm_expr".into(), None, 1, "BTREE".into(), None),
            ],
            &["i_total".to_string()],
        );
        let names: Vec<&str> = rows.iter().map(|r| r.name.as_str()).collect();
        // The fold keeps the rows in the order they arrived — the read asks for them `ORDER BY
        // INDEX_NAME, SEQ_IN_INDEX`, so the server's order is what a real rebuild carries in.
        assert_eq!(names, vec!["hm_total", "hm_p", "hm_two", "hm_expr"]);
        assert!(
            rows.iter().all(|r| r.cols.len() == r.parts.len()),
            "every column carries its own part entry: {rows:?}"
        );
        let total = rows.iter().find(|r| r.name == "hm_total").unwrap();
        assert_eq!(
            (total.cols.as_slice(), total.parts.as_slice()),
            (&["total".to_string()][..], &[None][..])
        );
        let two = rows.iter().find(|r| r.name == "hm_two").unwrap();
        assert_eq!(two.parts, vec![None, Some(2)]);
        assert!(
            two.unique,
            "NON_UNIQUE is the same for every part of one index"
        );
        let expr = rows.iter().find(|r| r.name == "hm_expr").unwrap();
        assert!(expr.cols.is_empty() && expr.parts.is_empty());
        // …and the fold gives that one its `why`, so nothing renders an empty key from it either.
        let carried = fold_hand_made(
            rows,
            &["total".into(), "name".into(), "a".into(), "b".into()],
        );
        let expr = carried.iter().find(|h| h.name == "hm_expr").unwrap();
        assert_eq!(
            expr.why.as_deref(),
            Some("an index over an expression, not a column")
        );
        assert_eq!(
            carried
                .iter()
                .find(|h| h.name == "hm_p")
                .unwrap()
                .wanted(Kind::Mysql)
                .unwrap()
                .parts,
            "`name`(3)"
        );
    }

    /// MySQL 8.0.13+ stores `CREATE INDEX hm_mix ON t ((a+b), c)` as two `STATISTICS` rows, the
    /// expression part's with `COLUMN_NAME IS NULL`. Folding only the rows that have a column left
    /// `hm_mix` with the key `(c)` — the operator's index, same name, NARROWER, and no ERROR line
    /// saying so, which is the loss this fold exists to prevent. A mixed index is refused the way the
    /// pure expression index is (and the way PostgreSQL's read of `indkey` already refused it), so the
    /// two families agree on what "the same index again" means.
    #[test]
    fn an_index_mixing_an_expression_with_a_column_is_not_carried() {
        let rows = fold_statistics_rows(
            "item_totals",
            vec![
                // `((a+b), c)`: the expression part first.
                ("hm_mix".into(), None, 1, "BTREE".into(), None),
                ("hm_mix".into(), Some("c".into()), 1, "BTREE".into(), None),
                // `(c, (a+b))`: the same shape with the expression part last, and a prefix on the
                // column, so nothing about the surviving rows could tell it from an honest key.
                (
                    "hm_last".into(),
                    Some("c".into()),
                    1,
                    "BTREE".into(),
                    Some(2),
                ),
                ("hm_last".into(), None, 1, "BTREE".into(), None),
                // The honest key beside them, to prove the refusal is not a blanket.
                ("hm_c".into(), Some("c".into()), 1, "BTREE".into(), None),
            ],
            &[],
        );
        let carried = fold_hand_made(rows, &["c".to_string()]);
        for name in ["hm_mix", "hm_last"] {
            let h = carried.iter().find(|h| h.name == name).unwrap();
            assert_eq!(
                h.why.as_deref(),
                Some("an index over an expression, not a column"),
                "{name} mixes an expression part with a column: the rebuild must name it and leave \
                 it, not create a narrower index under the operator's name"
            );
            assert!(
                h.wanted(Kind::Mysql).is_none(),
                "{name} must render nothing at all: {h:?}"
            );
        }
        // …and the honest key of the same table still rides the rebuild.
        let honest = carried.iter().find(|h| h.name == "hm_c").unwrap();
        assert!(honest.why.is_none());
        assert_eq!(honest.cols, vec!["c".to_string()]);
    }

    /// #809: the two answers that are NOT a verdict on the declaration are told from the codes
    /// that are. The server's 1061 (the name is already taken — usually the memory of a build whose
    /// engine died) and MySQL-family 1799 (the online ALTER log filled while the table was written
    /// to) are moments the pass answers by reading the table again or by waiting; every other
    /// server code stays the declaration's own verdict.
    #[test]
    fn a_late_duplicate_and_a_full_online_log_are_not_verdicts() {
        let server = |code: u16, msg: &str| -> anyhow::Error {
            anyhow::Error::new(mysql_async::Error::Server(mysql_async::ServerError {
                code,
                message: msg.into(),
                state: "HY000".into(),
            }))
            .context("MySQL-family CREATE INDEX `i_total` of `item_totals`")
        };
        let dup = server(1061, "Duplicate key name 'i_total'");
        // The wording is the server's own, measured on `mysql:8.4.13` while an in-place rebuild
        // ALTER ran over a 600k-row table with concurrent writers and
        // `innodb_online_alter_log_max_size = 65536` (the same answer an `ADD INDEX` of this
        // engine's shape gets, were a build on this grid to meet the log at all):
        //   ERROR 1799 (HY000) at line 1: Creating index 'PRIMARY' required more than
        //   'innodb_online_alter_log_max_size' bytes of modification log. Please try again.
        let full = server(
            1799,
            "Creating index 'i_total' required more than 'innodb_online_alter_log_max_size' \
             bytes of modification log. Please try again.",
        );
        let verdict = server(1072, "Key column 'total' does not exist in table");
        assert!(is_duplicate_name(&dup) && !is_online_log_full(&dup));
        assert!(is_online_log_full(&full) && !is_duplicate_name(&full));
        assert!(!is_duplicate_name(&verdict) && !is_online_log_full(&verdict));
        // The seam the two arms of `mysql_apply` rely on: both ride among the codes `is_refusal`
        // calls a verdict, so an ADD that does not ask the table again before that question is
        // asked would bury a declaration the table contradicts. 1799 is not a verdict at all.
        assert!(is_refusal(&dup), "1061 reaches the verdict class by code");
        assert!(
            !is_refusal(&full),
            "1799 is transient by nature, not a verdict"
        );
        assert!(is_refusal(&verdict), "and a real refusal stays one");
        // An error that is not the server's answer at all (a lost link) is never either.
        let lost = anyhow::Error::new(mysql_async::Error::Io(mysql_async::IoError::Io(
            std::io::Error::other("gone"),
        )));
        assert!(!is_duplicate_name(&lost) && !is_online_log_full(&lost));
    }

    /// The other half of #809's rule: what a pass may treat its table as carrying. `pending_indexes`
    /// is the operator's statement of what a view runs WITHOUT and `failed_indexes` the statement of
    /// what the server refused, so a name either of them holds that the pass's own witness covers is
    /// a lie that outlives the moment that wrote it — nothing re-sends a name a pause holds.
    #[test]
    fn a_pass_carries_what_it_read_and_what_the_server_answered_it() {
        let want = Wanted {
            name: "i_total".into(),
            declared: "i_total".into(),
            stmts: vec!["CREATE INDEX `i_total` ON `item_totals` (`total`)".into()],
            cols: vec!["total".into()],
            parts: String::new(),
            unique: false,
            fulltext: false,
        };
        let on_table = |cols: &[&str], invalid: bool| Actual {
            name: "i_total".into(),
            cols: cols.iter().map(|c| (*c).to_string()).collect(),
            unique: false,
            fulltext: false,
            invalid,
            primary: false,
        };
        let wants = [want.clone()];
        let none: [String; 0] = [];
        let no_refs: [Refusal; 0] = [];
        // Read from the catalog in the declared shape: carried. In ANOTHER shape, or an INVALID
        // build of a `CONCURRENTLY` that never finished: not carried, the plan's own rule.
        assert_eq!(
            carried(
                &wants,
                &[on_table(&["total"], false)],
                &none,
                &no_refs,
                &none
            ),
            ["i_total"]
        );
        assert!(carried(
            &wants,
            &[on_table(&["total", "id"], false)],
            &none,
            &no_refs,
            &none
        )
        .is_empty());
        assert!(carried(
            &wants,
            &[on_table(&["total"], true)],
            &none,
            &no_refs,
            &none
        )
        .is_empty());
        assert!(carried(&wants, &[], &none, &no_refs, &none).is_empty());
        // The pass sent the statement itself and the server answered neither a verdict nor a pause:
        // the table has it, whatever the pass's (older) read said — the build of an engine whose
        // process died is what made the name a duplicate in the first place.
        let sent = ["i_total".to_string()];
        assert_eq!(carried(&wants, &[], &sent, &no_refs, &none), ["i_total"]);
        // A refusal is a verdict and a pause a build still on the server: neither is a carry.
        let refused = [Refusal {
            name: "i_total".into(),
            stmts: want.stmts.clone(),
            reason: "server refused".into(),
        }];
        assert!(carried(&wants, &[], &sent, &refused, &none).is_empty());
        assert!(carried(&wants, &[], &sent, &no_refs, &sent).is_empty());
        // And a record's names are judged by either name of the declaration, keeping the ones this
        // witness does not cover: a paused build and a deferred FULLTEXT are still owed.
        let carried = carried(&wants, &[], &sent, &no_refs, &none);
        let rec = ["i_total".to_string(), "i_note".to_string()];
        assert_eq!(still_owed(&rec, &wants, &carried), ["i_note"]);
        assert!(still_owed(&["i_total".to_string()], &wants, &carried).is_empty());
        assert_eq!(still_owed(&rec, &wants, &none), rec);
        // ── The mixed-case pin (the asymmetry the guard wrote down, and why it strands nothing).
        // A refusal whose name differs in LETTER CASE still excludes the carry, because the half that
        // can meet a name the engine did not just write — the PHYSICAL one — is case-insensitive; and a
        // record whose persisted name differs in case from the declaration is still cleared, because
        // `still_owed` matches by either name. The one case-sensitive comparison in this function is
        // therefore the tightest, not the loosest: it compares a refusal with `Wanted::declared`, and
        // both are clones of one `IndexDecl::name` produced by the same `desired()` call.
        let mixed = [Refusal {
            name: "I_TOTAL".into(),
            stmts: want.stmts.clone(),
            reason: "server refused".into(),
        }];
        assert!(self::carried(&wants, &[], &sent, &mixed, &none).is_empty());
        let echo = Actual {
            name: "I_TOTAL".into(),
            ..on_table(&["total"], false)
        };
        assert!(echo.matches(&want), "the catalog's own case still matches");
        assert_eq!(
            self::carried(&wants, &[echo], &none, &no_refs, &none),
            ["i_total"]
        );
        assert!(still_owed(&["I_TOTAL".to_string()], &wants, &carried).is_empty());
        // ── The UNIQUE the rows broke is on the table, and `carried` is right to say so: that is why
        // the rows collided with it, and `/stats` must not claim the view runs without an index it has.
        // What that list may NOT do is judge the FAILED record — the catalog cannot answer "a row of
        // this view breaks this key" — which is why `Engine::clear_idx_failed_present` gates on
        // `rows_break_it` instead of this function gating the list. E12 measures that wiring: without
        // the filter, at `98cb4fb5`, all four went red — rebuild, break again, the failure said twice.
        let uw = [Wanted {
            name: "u_status_grp".into(),
            declared: "u_status_grp".into(),
            stmts: vec![
                "CREATE UNIQUE INDEX `u_status_grp` ON `entity_status` (`status`, `grp`)".into(),
            ],
            cols: vec!["status".into(), "grp".into()],
            parts: String::new(),
            unique: true,
            fulltext: false,
        }];
        let u_on_table = Actual {
            name: "u_status_grp".into(),
            cols: vec!["status".into(), "grp".into()],
            unique: true,
            fulltext: false,
            invalid: false,
            primary: false,
        };
        assert_eq!(
            self::carried(
                &uw,
                std::slice::from_ref(&u_on_table),
                &none,
                &no_refs,
                &none
            ),
            ["u_status_grp"],
            "a UNIQUE the data broke is still on the table: pending_indexes must not name it"
        );
        let marked = format!(
            "{ROW_BREAKS_IT}Server error: `ERROR 1062 (23000): Duplicate entry '1-new' for key \
             'u_status_grp'`"
        );
        assert!(rows_break_it(&marked), "{marked}");
        // And the honest half of that pin: judged by the list ALONE, the row would be forgotten. That
        // is the `98cb4fb5` state, and the reason the mark belongs at the clear.
        assert!(still_owed(
            &["u_status_grp".to_string()],
            &uw,
            &self::carried(&uw, &[u_on_table], &none, &no_refs, &none)
        )
        .is_empty());
    }

    /// #809's boundary, and the one thing its rule may not forget: a `failed_indexes` row the WRITER
    /// marked is a verdict on the view's ROWS, not the memory of a build. The catalog cannot answer it
    /// — the unique index the rows collided with sits on the table precisely because it works — so the
    /// pass that reads it there leaves the record alone. Both halves of the mark's contract are pinned
    /// here: the writer's own [`ROW_BREAKS_IT`] is what the predicate accepts (one definition, so the
    /// writer cannot reword its way out of the rule), and a duplicate name answered to a BUILD is not
    /// the mark, so #809's own clearing still works. The E12 family
    /// (`idx_unique_violated_at_apply_*`, `idx_unique_swap_*`, `idx_unique_case_only_rekey_*`,
    /// `idx_unique_two_declared_cycle_*`) is the integration guard that the writer applies the mark.
    #[test]
    fn a_verdict_of_the_rows_is_not_the_memory_of_a_build() {
        // The two shapes `Engine::declared_collision` records, each as the writer prefixes it.
        let duplicate = format!(
            "{ROW_BREAKS_IT}Server error: `ERROR 1062 (23000): Duplicate entry '1-new' for key \
             'u_status_grp'`"
        );
        let cycle = format!(
            "{ROW_BREAKS_IT}the writes of one flush pass values of the declared UNIQUE \
             `u_code_part`, `u_sku` round in a cycle (1): without a transaction no order of \
             autocommit writes applies"
        );
        assert!(rows_break_it(&duplicate), "{duplicate}");
        assert!(rows_break_it(&cycle), "{cycle}");
        // The mark goes BEFORE the reason, never over it: the cycle's naming of BOTH declarations and
        // the duplicate's own error are what the operator reads, and what E12 asserts.
        assert!(cycle.contains("without a transaction") && cycle.contains("`u_sku`"));
        assert!(duplicate.contains("1062"));
        // And the answers to a BUILD are not the mark: these are what #809 forgets.
        for reason in [
            "Server error: `ERROR 1061 (42000): Duplicate key name 'i_total'`",
            "creating declared index `i_total` of \"lvt_idx.item_totals\": db error: ERROR: \
             relation \"i_total\" already exists",
            "Server error: `ERROR 1799 (HY000): Creating index 'PRIMARY' required more than \
             'innodb_online_alter_log_max_size' bytes of modification log. Please try again.`",
        ] {
            assert!(!rows_break_it(reason), "{reason}");
        }
    }
}
