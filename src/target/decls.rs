//! #278 — the declared index set of a managed view table (owner rulings D1, D6, D7, D9).
//!
//! A view may declare secondary indexes as free-standing follow-up statements
//! (`CREATE [UNIQUE|FULLTEXT] INDEX name ON <view> (cols)`, parsed in
//! [`crate::analyze::decls`]). The statements are a *desired state*, never a command: the engine
//! converges the table's index set to `E ∪ declared` — `E` being its own keys
//! (`PRIMARY`/`_lv_unit`/`_lv_row`/`_lv_a<k>`/`_lv_p<k>`, which no reconcile may touch, H6) — on
//! every pass, so a declaration added later, an index the operator dropped by hand, a hand-made
//! extra and a same-name-different-columns declaration all end in the same place (D9: there is no
//! report-only category).
//!
//! Two seams apply the same plan:
//!
//! * the **shadow** table of a build, before it is filled ([`apply_shadow`]): a freshly created,
//!   empty table takes plain `CREATE [UNIQUE|FULLTEXT] INDEX` statements with no online clause at
//!   all, which is also how a FULLTEXT index arrives — MySQL-family FULLTEXT can never be built
//!   online (online-ddl-research.md item 1), and the shadow path is the only place it may be.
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

use super::{
    q, Conn, KeyPlan, Kind, Product, ServerInfo, MAX_KEY_PARTS, MY_KEY_BYTES, PG_KEY_BYTES,
};
use crate::analyze::decls::IndexDecl;
use crate::metrics::Metrics;
use crate::mv::Layout;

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
        // PostgreSQL has no `lock_wait_timeout` to lower: `CREATE INDEX CONCURRENTLY` never asks
        // for the table-exclusive lock the MySQL-family statement does (its own
        // `lock_timeout`-bounded steps are in `target::postgres::converge_declarations`), and the
        // pass's reads are plain SELECTs, which a parked reader's lock does not queue behind.
        Conn::Postgres(_) => Ok(()),
    }
}

/// One declared index, in the shape it must have on the table. `parts` is the key as the target
/// family's DDL renders it, produced by [`super::fit_key`] and therefore already budget-checked.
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
}

impl Actual {
    fn matches(&self, w: &Wanted) -> bool {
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

/// The columns of `layout` a user statement may index: the projection, not the hidden
/// `_lv_u*`/`_lv_a*` columns the engine appended.
fn visible<'a>(layout: &'a Layout, col: &str) -> Option<&'a crate::mv::MvCol> {
    layout
        .cols
        .iter()
        .take(layout.n_visible)
        .find(|c| c.name.eq_ignore_ascii_case(col))
}

/// Whether a MySQL-family column can carry a FULLTEXT index: InnoDB indexes only the character
/// and text types (E9: a FULLTEXT over `DECIMAL` is a named refusal, not a server error).
fn fulltext_capable(col: &crate::mv::MvCol) -> bool {
    matches!(
        col.data_type.to_ascii_lowercase().as_str(),
        "char"
            | "varchar"
            | "tinytext"
            | "text"
            | "mediumtext"
            | "longtext"
            | "tinyblob"
            | "blob"
            | "mediumblob"
            | "longblob"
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
}

/// The declared set of one target: every statement validated (its columns are columns of the
/// view, its kind exists on this target's product, its key fits this family's budget) and
/// deduplicated by name — E2: the same statement written twice is one index — while the same name
/// with a different shape is refused rather than applied in some arbitrary order. A statement that
/// fails a check is refused alone ([`Refusal`]); the others are still wanted.
///
/// `srv` is the target's product answer (#332): the kind gate of the MySQL family reads the
/// **product** ([`rules`]) and only the key budget and the naming rules the SQL [`Kind`], because the
/// two products of one family answer `FULLTEXT` differently.
pub(crate) fn desired(
    view: &str,
    decls: &[IndexDecl],
    layout: &Layout,
    srv: &ServerInfo,
    naming: &Naming,
) -> (Vec<Wanted>, Vec<Refusal>) {
    let plan = KeyPlan::for_layout(layout, srv.family());
    let mut want: Vec<Wanted> = Vec::with_capacity(decls.len());
    let mut refused = Vec::new();
    for d in decls {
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
        if d.fulltext {
            if let Some(p) = srv.product() {
                let r = rules(p);
                ensure!(
                    !r.fulltext_needs_text || fulltext_capable(col),
                    "index kind FULLTEXT is not supported on target {} for `{view}.{}`: the \
                     column is `{}`, and InnoDB builds FULLTEXT indexes only over character and \
                     text columns; index a text column instead",
                    product_name(p),
                    col.name,
                    col.column_type
                );
            }
        }
        parts.push((col, whole_part(col, plan.part(col))));
    }
    if d.fulltext && matches!(kind, Kind::Postgres) {
        bail!(
            "index kind FULLTEXT is not supported on target postgres: PostgreSQL has no \
             FULLTEXT index type; use a B-tree index for prefix matches or GIN/trigram \
             (`CREATE INDEX … USING GIN`) for text search — the declaration of `{}` is refused",
            d.name
        );
    }
    let parts = fit_or_err(view, d, &parts, &plan)?;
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
/// ([`is_engine_key`]): everything else in `have` belongs to the user and is reconciled against
/// `want` — kept while it matches, dropped when it does not.
pub(crate) fn plan_changes(
    table: &str,
    want: &[Wanted],
    have: &[Actual],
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
            Some(_) | None => drops.push(h.name.clone()),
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
    let rows: Vec<(String, Option<String>, i64, String, i64)> = conn
        .exec(
            "SELECT CAST(INDEX_NAME AS CHAR), CAST(COLUMN_NAME AS CHAR), \
                    CAST(NON_UNIQUE AS SIGNED), CAST(INDEX_TYPE AS CHAR), CAST(SEQ_IN_INDEX AS SIGNED) \
             FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? ORDER BY INDEX_NAME, SEQ_IN_INDEX",
            (schema, table),
        )
        .await?;
    Ok(group(rows))
}

/// Rows of `STATISTICS` grouped into the compared shape (also what `pg_index` is folded into).
fn group(rows: Vec<(String, Option<String>, i64, String, i64)>) -> Vec<Actual> {
    let mut out: Vec<Actual> = Vec::new();
    for (name, col, non_unique, kind, _seq) in rows {
        let fulltext = kind.eq_ignore_ascii_case("FULLTEXT");
        let unique = non_unique == 0;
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
    super::with_retry_mut(metrics, what, DDL_RETRY, conn, |conn| {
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
            Err(e) if is_refusal(&e) => refused.push(Refusal::of_wanted(w, &e)),
            Err(e) => return Err(e),
        }
    }
    Ok(refused)
}

/// Whether a failed statement is a metadata-lock wait the caller should retry quietly rather
/// than report (MDL, online-ddl-research.md item 5).
pub(crate) fn is_mdl_wait(e: &anyhow::Error) -> bool {
    super::is_lock_wait_timeout(e)
}

/// Whether the target's answer to a declaration's own statement is a verdict about the
/// declaration — the owner's failure rule applies ([`Refusal`]) — rather than about the moment:
/// the server answered with an error code, and the code is not one of the transient classes (a
/// lock wait, a deadlock, a server or connection going away, too many connections), which the
/// pass retries. No answer at all (a timeout, a dropped link) is never a verdict.
pub(crate) fn is_refusal(e: &anyhow::Error) -> bool {
    if is_mdl_wait(e) || crate::source::is_transient(e) {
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

/// The declared half of the resume check (#278, E6 / H5): `true` when the table's index set is
/// exactly the engine's own keys plus `decls` — nothing hand-made, nothing mismatched. A `false`
/// answer sends the view to the build path, because a table carrying an index lazyview did not
/// create is not "the same table" and a rebuild is the only honest way to serve it. A declaration
/// the target cannot take is not a mismatch here either: it is refused alone and recorded by the
/// pass that converges the table (see [`Refusal`]), so an `Err` is only the reads of the table's
/// own index set failing.
pub(crate) async fn shape_matches(
    conn: &mut Conn,
    srv: &ServerInfo,
    schema: &str,
    table: &str,
    view: &str,
    layout: &Layout,
    decls: &[IndexDecl],
    naming: &Naming,
) -> Result<bool> {
    let (want, _) = desired(view, decls, layout, srv, naming);
    let drops = match conn {
        Conn::Mysql(c) => {
            let have = mysql_index_set(c, schema, table).await?;
            plan_changes(table, &want, &have, false, srv).0
        }
        Conn::Postgres(c) => {
            let have = c.index_set(schema, table).await?;
            plan_changes(table, &want, &have, false, srv).0
        }
    };
    Ok(drops.is_empty())
}

/// What the online pass owes `schema`.`table`, before any statement is sent.
///
/// This is the read [`shape_matches`] is — a question about the table, asked on a read connection —
/// with the answer the engine needs for its own bookkeeping: the name of every declaration the
/// table does not carry, so the view can say what it operates without (`/stats`,
/// `crate::meta::set_pending_indexes`) while the `ALTER` that would add it waits for the table's
/// metadata lock (#278, PR-4). Both index passes ask it BEFORE they send anything, which is the
/// only moment "pending" means anything: once the statement is on the server, the engine cannot
/// read the table to find out (its read queues behind the `ALTER`'s pending exclusive lock).
pub(crate) struct Owed {
    /// The declared indexes the table does not carry, by the name the target knows them under
    /// (the declared one, or PostgreSQL's physical `{view}_{name}`): the additions the `ALTER`
    /// would make plus the FULLTEXT the family sends to a rebuild instead. An index the view no
    /// longer declares is not here — the table carrying one extra key is not something the view
    /// operates without, so [`converge`] drops it in silence.
    pub names: Vec<String>,
}

impl Owed {
    /// Nothing owed: the table carries every declaration this view makes.
    pub(crate) fn none() -> Self {
        Self { names: Vec::new() }
    }
}

/// Asks what the online pass owes `schema`.`table` (see [`Owed`]) — one read of the table's index
/// set, no DDL. [`converge`] is the pass itself: this asks, that does.
pub(crate) async fn owed_online(
    conn: &mut Conn,
    srv: &ServerInfo,
    schema: &str,
    table: &str,
    view: &str,
    layout: &Layout,
    decls: &[IndexDecl],
    naming: &Naming,
) -> Result<Owed> {
    // A declaration the target refuses (#278, #469) is not owed: it is recorded failed and never
    // tried again, so the view is without it by the failed record, not by this one. The refused
    // half of the answer is dropped here for exactly that reason — `converge` reports it.
    let (want, _) = desired(view, decls, layout, srv, naming);
    if want.is_empty() {
        return Ok(Owed::none());
    }
    let have = match conn {
        Conn::Mysql(c) => mysql_index_set(c, schema, table).await?,
        Conn::Postgres(c) => c.index_set(schema, table).await?,
    };
    // What the table lacks, the FULLTEXT included (the online `ALTER` would not add that one: the
    // rebuild the live pass plans does, and until it runs the view is without it all the same).
    let names = want
        .iter()
        .filter(|w| !have.iter().any(|h| h.matches(w)))
        .map(|w| w.name.clone())
        .collect();
    Ok(Owed { names })
}

/// Converges the index set of the live table `schema`.`table` to `E ∪ declared` with the family's
/// online DDL. Idempotent: a table that already matches answers [`Outcome::Current`] without
/// sending any statement (E2 (c): "the statement is not re-applied once the shape matches").
/// The declarations this target refused — by a check or by the server's answer — come back
/// beside the outcome; they are not part of the table's set (see [`Refusal`]).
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
) -> Result<(Outcome, Vec<Refusal>)> {
    let (want, mut refused) = desired(view, decls, layout, srv, naming);
    let (outcome, more) = match conn {
        Conn::Mysql(c) => {
            let have = mysql_index_set(c, schema, table).await?;
            let (drops, adds, shadow) = plan_changes(table, &want, &have, true, srv);
            if drops.is_empty() && adds.is_empty() {
                let o = if shadow {
                    Outcome::Shadow
                } else {
                    Outcome::Current
                };
                return Ok((o, refused));
            }
            // What the table already holds decides the clause of every statement it is about to
            // receive: on MariaDB a table carrying a FULLTEXT takes no LOCK=NONE at all (#332).
            let have_fulltext = have.iter().any(|a| a.fulltext);
            let more = mysql_apply(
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
            .await?;
            let o = if shadow {
                Outcome::Shadow
            } else {
                Outcome::Changed
            };
            (o, more)
        }
        Conn::Postgres(c) => {
            let have = c.index_set(schema, table).await?;
            let (drops, adds, _) = plan_changes(table, &want, &have, true, srv);
            if drops.is_empty() && adds.is_empty() {
                return Ok((Outcome::Current, refused));
            }
            let more = c
                .converge_declarations(schema, table, &drops, &adds)
                .await?;
            (Outcome::Changed, more)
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
/// PostgreSQL is the one family that cannot always do this: index names are schema-wide there, and
/// the live table of the same view is still in that schema while its shadow is built (the swap
/// comes later), so creating the shadow's declared index under the name the live table's copy
/// already holds would die with 42P07 in the middle of a rebuild. A rebuild therefore leaves the
/// declarations to the online pass, which the swap arms at once and which the state row waits for
/// (`building` until the table carries them); a first build, with no live table to collide with,
/// creates them here like every other family.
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
) -> Result<Vec<Refusal>> {
    if matches!(srv.family(), Kind::Postgres) && conn.table_kind(schema, view).await?.is_some() {
        return Ok(Vec::new());
    }
    let (want, mut refused) = desired(view, decls, layout, srv, naming);
    if want.is_empty() {
        return Ok(refused);
    }
    let more = match conn {
        Conn::Mysql(c) => {
            let have = mysql_index_set(c, schema, table).await?;
            let (drops, adds, _) = plan_changes(table, &want, &have, false, srv);
            // An empty shadow table: no online clause, and no FULLTEXT of its own yet.
            mysql_apply(c, schema, table, &drops, &adds, false, metrics, srv, false).await?
        }
        Conn::Postgres(c) => {
            let have = c.index_set(schema, table).await?;
            let (drops, adds, _) = plan_changes(table, &want, &have, false, srv);
            c.converge_declarations(schema, table, &drops, &adds)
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
            identity: Vec::new(),
            partial: Vec::new(),
            key_budget: MY_KEY_BYTES,
            declared_unique: false,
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
            }]
        };
        let mut present = engine_keys("orders");
        present.extend(mine());

        let (drops, adds, _) = plan_changes("orders", &want, &present, true, &srv(MYSQL));
        assert!(
            drops.is_empty() && adds.is_empty(),
            "E2 (c): the table already carries E ∪ declared, so a repeated pass sends nothing; \
             drops={drops:?} adds={adds:?}"
        );

        let (drops, adds, _) =
            plan_changes("orders", &want, &engine_keys("orders"), true, &srv(MYSQL));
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

        let (drops, adds, _) = plan_changes("orders", &[], &present, true, &srv(MYSQL));
        assert_eq!(
            drops,
            vec!["orders_pkey_hist".to_string()],
            "D9: a user index that is no longer declared is reconciled away — the same fate as any \
             other user index, which is exactly what `orders_pkey` and the `_lv_*` keys must never \
             share"
        );
        assert!(adds.is_empty());
        let (drops, _, _) = plan_changes("orders", &[], &engine_keys("orders"), true, &srv(MYSQL));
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
        }];
        for dsn in [MYSQL, MARIADB] {
            let (drops, adds, shadow) =
                plan_changes("orders", std::slice::from_ref(&ft), &[], true, &srv(dsn));
            assert!(
                shadow && adds.is_empty() && drops.is_empty(),
                "{dsn}: a FULLTEXT missing from a live table is never a write-blocking ALTER"
            );
            let (drops, adds, shadow) = plan_changes(
                "orders",
                &[ft.clone(), wanted("i_total", false, false)],
                &have_ft,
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
}
