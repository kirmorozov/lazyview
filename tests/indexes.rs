//! #278 — user-declared secondary indexes (and generated columns) on materialized views: the
//! expected-behavior tests of `tmp/out/lvs-indexes/plan/expectations.md`, one `scenario` per case,
//! asserting part **(c)** (the resulting view-table DDL) against `information_schema.STATISTICS`
//! (MySQL family) and `pg_indexes`/`pg_index` (PostgreSQL target).
//!
//! ## These tests are INTENTIONALLY RED (owner ruling D8)
//!
//! The ladder is expectations → plan → **failing tests** → implementation
//! (`tmp/out/lvs-indexes/plan/breakdown.md` P1-P3b; the red list of test names is
//! `tests/indexes-known-red.txt`, the shape of `tests/chaos-known-red.txt:1-8`). They fail because
//! the feature is absent, never because of a test bug:
//!
//! * no follow-up-statement grammar: `parse_definition` demands one statement
//!   (`SINGLE_SELECT`, src/analyze/parse.rs:208), so a (a)-script with a `CREATE INDEX` never
//!   reaches the planner and no index is ever rendered (`create_sql_marked`
//!   src/target/mysql.rs:113-128, `create_table_sql`/`create_index`
//!   src/target/postgres.rs:686-762 render only the engine's own keys);
//! * nothing persists a declaration (src/meta.rs:20-30, 319-328);
//! * the engine has no target-side online-DDL mechanism at all (no `ALGORITHM=`/`LOCK=NONE`/
//!   `CONCURRENTLY` in `src/`, facts.md "Online DDL today"), and `try_resume` checks only the
//!   column list and `has_row_index` (src/engine/startup.rs:1467-1469).
//!
//! A cifix session must **not** weaken, skip or delete any test here: the implementation PRs turn
//! them green. Every assertion message carries the expectations.md case id and its (a)/(b)/(c)
//! part, so a red run says which expectation is unmet.
//!
//! Binding inputs (read them before changing anything here): `plan/decisions.md` (D1-D9),
//! `plan/expectations.md`, `plan/breakdown.md`, `plan/facts.md`, and `plan/online-ddl-research.md`
//! (FULLTEXT is never online on MySQL-family — so the FULLTEXT-on-a-live-table cases assert
//! "no write-blocking observed" plus convergence by whichever path ran, never a live
//! `ALTER … ADD FULLTEXT`; secondary/unique online cases assert the per-flavor clause; the PG cases
//! cover the `INVALID` aftermath of a failed `CREATE INDEX CONCURRENTLY`). ClickHouse is not in
//! this ladder (D2, and no `src/target/clickhouse` exists).
//!
//! Corpora are the pinned ones of expectations.md (`A` = tests/regressions/availability.rs:4-6,
//! `B` = tests/targets.rs:447-450) with neutral names; nothing is invented.

mod common;

use std::collections::{BTreeMap, BTreeSet};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{bail, ensure, Context, Result};
use mysql_async::Conn;
use tokio_postgres::Client;

use common::endpoint;
use common::engineproc;
use common::pg;
use common::*;

// ---------------------------------------------------------------------------------------------
// (b) the original db: the pinned corpora of expectations.md, verbatim
// ---------------------------------------------------------------------------------------------

/// Corpus `A` — `tests/regressions/availability.rs:4-6`.
const A: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL)",
    "INSERT INTO entities VALUES (10,1,'new'),(11,1,'paid'),(12,2,'new'),(13,3,'paid')",
];

/// Corpus `A` whose source table carries the NOT NULL UNIQUE key `(grp, status)`: the same rows, so
/// a `UNIQUE (status, grp)` declared on H2's single-table view is one its SELECT proves (R3, owner
/// 2026-12-29: the whole key of the one table a plain SELECT reads, projected as itself) and is
/// built. Over corpus `A` itself the same declaration is refused by the proof gate, whatever rows
/// the table happens to hold.
const AU: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL, \
     UNIQUE KEY u_grp_status (grp, status))",
    "INSERT INTO entities VALUES (10,1,'new'),(11,1,'paid'),(12,2,'new'),(13,3,'paid')",
];

/// Corpus `B` — `tests/targets.rs:447-450`.
const B: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
    "CREATE TABLE items (id INT PRIMARY KEY, owner_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
    "INSERT INTO entities VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
    "INSERT INTO items VALUES (1,1,10.50),(2,1,20.25),(3,2,5.00),(4,3,7.75),(5,2,0.00)",
];

/// Corpus `B` widened by the `status` column E7's second view projects. (a) of that case is
/// `v_ent` = `CREATE VIEW v_ent AS SELECT id, status FROM entities`, and corpus `B` as
/// `tests/targets.rs:447-450` has no such column (its `entities` is `(id, name)`), so the case could
/// only ever die in planning with `cannot resolve column status` — for every implementation, before
/// any index code ran. The same widening `BW` exists for (E11's `wide`), applied to the column (a)
/// itself names; `expect_idx` and the PG leg keep asserting against `status`, unchanged.
const BS: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL, status VARCHAR(10) NOT \
     NULL)",
    "CREATE TABLE items (id INT PRIMARY KEY, owner_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
    "INSERT INTO entities VALUES (1,'alpha','new'),(2,'beta','paid'),(3,'gamma','new')",
    "INSERT INTO items VALUES (1,1,10.50),(2,1,20.25),(3,2,5.00),(4,3,7.75),(5,2,0.00)",
];

/// Corpus `B` widened by the `VARCHAR(2000)` column E11 needs ("corpus `B` widened by the extra
/// column"), so the declared key over `(name, total, owner_id)` overflows the key budget.
const BW: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
    "CREATE TABLE items (id INT PRIMARY KEY, owner_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL, \
     name VARCHAR(2000) NOT NULL DEFAULT 'x')",
    "INSERT INTO entities VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
    "INSERT INTO items VALUES (1,1,10.50,'a'),(2,1,20.25,'b'),(3,2,5.00,'c'),(4,3,7.75,'d'),(5,2,0.00,'e')",
];

/// Corpus `B` widened by the integer widths E11's byte accounting is made of: the target id
/// (`id INT`) beside `big BIGINT UNSIGNED` and `small TINYINT`, and a `wide VARCHAR(K)` whose
/// width `K` is what the two E11 width sub-cases flip over. The declared key
/// `(id, big, small, wide)` is then 4 + 8 + 1 fixed bytes plus `K` characters at 4 bytes each
/// (unknown charset = utf8mb4), so the point where it flips from accepted to refused says what
/// each part was sized at: a plan that sizes `BIGINT UNSIGNED` like `TINYINT` moves the
/// MySQL-family boundary from 764/765 characters to 766/767 and fails one of the two legs.
fn bu(k: u32) -> &'static [&'static str] {
    own_strs(vec![
        Box::leak(
            format!(
                "CREATE TABLE items (id INT PRIMARY KEY, big BIGINT UNSIGNED NOT NULL, small \
                 TINYINT NOT NULL, wide VARCHAR({k}) NOT NULL DEFAULT 'x')"
            )
            .into_boxed_str(),
        ),
        // The extremes of both integer parts: the u64 maximum (no PostgreSQL type holds it) and
        // both ends of the signed TINYINT range, so a signed/unsigned mix-up shows in the data too.
        Box::leak(
            "INSERT INTO items VALUES (1,18446744073709551615,127,'a'),(2,0,-128,'b'),\
             (3,9223372036854775807,0,'c')"
                .to_string()
                .into_boxed_str(),
        ),
    ])
}

// The (a) scripts, verbatim from expectations.md.
const SEL_TOTALS: &str =
    "SELECT owner_id, SUM(amount) AS total, COUNT(*) AS n FROM items GROUP BY owner_id";
const SEL_STATUS: &str = "SELECT id, grp, status FROM entities";
const SEL_NAMES: &str = "SELECT id, name FROM entities";
const SEL_LINKS: &str = "SELECT e.id AS id, e.name AS name, i.amount AS amount FROM entities e JOIN items i ON i.owner_id = e.id";
/// E11's width case over corpus `bu(K)`: a plain projection, so every view column keeps the source
/// column's own declared type — an aggregate of `wide` would not be the varchar the user declares a
/// key over (the shape of `SEL_STATUS`).
const SEL_WIDE: &str = "SELECT id, big, small, wide FROM items";

// ---------------------------------------------------------------------------------------------
// The (c) notation of expectations.md: IDX(t) = E(t) ∪ declared, read off the target
// ---------------------------------------------------------------------------------------------

/// One declared index: `(name, columns in SEQ_IN_INDEX order, unique, fulltext)` — the AST the
/// grammar must produce (H1-H4) and the shape (c) asserts.
#[derive(Debug, Clone, Copy)]
struct Decl {
    name: &'static str,
    cols: &'static [&'static str],
    unique: bool,
    fulltext: bool,
}

const fn decl(name: &'static str, cols: &'static [&'static str]) -> Decl {
    Decl {
        name,
        cols,
        unique: false,
        fulltext: false,
    }
}
const fn unique(name: &'static str, cols: &'static [&'static str]) -> Decl {
    Decl {
        name,
        cols,
        unique: true,
        fulltext: false,
    }
}
const fn fulltext(name: &'static str, cols: &'static [&'static str]) -> Decl {
    Decl {
        name,
        cols,
        unique: false,
        fulltext: true,
    }
}

/// An index as the target reports it: `(name, columns in key order, unique, kind)`, `kind` being
/// `BTREE` / `FULLTEXT` (`INDEX_TYPE` on MySQL family, read off `indexdef` on PostgreSQL).
type Idx = (String, Vec<String>, bool, String);

/// `E(t)`: the engine's own index set — `PRIMARY KEY`/`KEY _lv_unit`, `UNIQUE KEY _lv_row`,
/// `KEY _lv_a<k>`, `KEY _lv_p<k>` (src/target/mod.rs:754-873; on PostgreSQL the physical names are
/// `<table>_lv_…`, src/target/postgres.rs:1417, and the primary key is `<table>_pkey`). H6 (c):
/// "dropping or renaming any `_lv_*` index is a test failure".
fn engine_key(name: &str) -> bool {
    name == "PRIMARY" || name.contains("_lv_") || name.ends_with("_pkey")
}

/// (c) `IDX(t) = E(t) ∪ declared set` for the indexes the definition OWNS: every declaration is on
/// the table, over the columns, with the uniqueness and the kind it declares. The index model of
/// 2026-12-04 (owner) splits a view table's indexes three ways — the engine's keys, what the
/// definition declares, and what a person made by hand — and an index that is neither an engine key
/// nor declared is the OPERATOR'S own: normal, left exactly where it is, never a failure of
/// convergence. The strict form, `nothing else`, is [`expect_idx_exact`], for a table no operator
/// touched by hand.
fn expect_idx(case: &str, table: &str, got: &[Idx], declared: &[Decl]) -> Result<()> {
    for d in declared {
        let hit = got.iter().find(|(n, _, _, _)| n == d.name);
        let Some((_, cols, uniq, kind)) = hit else {
            bail!(
                "{case} (c): `{table}` has no index `{}` — IDX({table}) must be E({table}) ∪ \
                 {{ {} ({}) {} }}, nothing else; the table carries {got:?}",
                d.name,
                d.name,
                d.cols.join(", "),
                if d.fulltext {
                    "FULLTEXT"
                } else if d.unique {
                    "UNIQUE"
                } else {
                    "non-unique"
                },
            );
        };
        let same =
            cols.len() == d.cols.len() && cols.iter().zip(d.cols).all(|(a, b)| a.as_str() == *b);
        ensure!(
            same,
            "{case} (c): index `{}` is over ({}) as stored, expected ({}) in SEQ_IN_INDEX order \
             (H4: the other order fails the test)",
            d.name,
            cols.join(", "),
            d.cols.join(", "),
        );
        ensure!(
            *uniq == d.unique,
            "{case} (c): index `{}` has UNIQUE={uniq}, the declaration says {}",
            d.name,
            d.unique,
        );
        let want_kind = if d.fulltext { "FULLTEXT" } else { "BTREE" };
        ensure!(
            kind.eq_ignore_ascii_case(want_kind),
            "{case} (c): index `{}` is of kind `{kind}`, the declaration says `{want_kind}`",
            d.name,
        );
    }
    Ok(())
}

/// (c) `IDX(t) = E(t) ∪ declared set`, **nothing else** (convergence, not addition: the count
/// matters). The strict form of [`expect_idx`], for the cases whose table no operator touched by
/// hand: it is what says the engine added nothing of its own. A case that made a hand-made index
/// asserts with [`expect_idx`] plus its own assertions about that index, because under the index
/// model of 2026-12-04 an index the engine never built from a declaration is the operator's and
/// stays on the table.
fn expect_idx_exact(case: &str, table: &str, got: &[Idx], declared: &[Decl]) -> Result<()> {
    expect_idx(case, table, got, declared)?;
    let extra: Vec<&String> = got
        .iter()
        .map(|(n, _, _, _)| n)
        .filter(|n| !engine_key(n) && !declared.iter().any(|d| d.name == **n))
        .collect();
    ensure!(
        extra.is_empty(),
        "{case} (c): `{table}` carries indexes that are neither the engine set E nor the declared \
         set: {extra:?} (part (c) says `nothing else` — convergence, not addition)"
    );
    Ok(())
}

/// The fragment `SHOW CREATE TABLE` must render for one declaration: the shape (c) probes, written
/// once so the wait for the reconcile and the assertion on its result cannot drift apart.
fn key_shape(d: &Decl) -> String {
    if d.fulltext {
        format!("FULLTEXT KEY `{}`", d.name)
    } else if d.unique {
        format!("UNIQUE KEY `{}`", d.name)
    } else {
        format!("KEY `{}`", d.name)
    }
}

/// The rows of `information_schema.STATISTICS` for `t` (name, columns in `SEQ_IN_INDEX` order,
/// unique, kind) — the query shape of tests/upsert.rs:103-123 plus `INDEX_TYPE` for FULLTEXT.
async fn myf_idx(c: &mut Conn, t: &str) -> Result<Vec<Idx>> {
    let rows = rows(
        c,
        &format!(
            "SELECT INDEX_NAME, COLUMN_NAME, NON_UNIQUE, INDEX_TYPE, SEQ_IN_INDEX \
             FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = {} ORDER BY INDEX_NAME, SEQ_IN_INDEX",
            q(t),
        ),
    )
    .await?;
    let mut acc: BTreeMap<String, (Vec<String>, bool, String)> = BTreeMap::new();
    for r in rows {
        let get = |i: usize| r.get(i).and_then(|x| x.clone()).unwrap_or_default();
        // `NON_UNIQUE` is MySQL's own column: 1 means the index is NOT unique. Read it as itself —
        // comparing to "0" here made this helper report the exact negation of the truth for every
        // index, which no implementation can satisfy (it asked `i_total`, declared non-unique, to be
        // stored UNIQUE *and* `u_status_grp`, declared UNIQUE, to be stored non-unique at once).
        let (name, col, non_unique, kind) = (get(0), get(1), get(2) == "1", get(3));
        let e = acc.entry(name).or_insert_with(|| (Vec::new(), true, kind));
        e.0.push(col);
        if non_unique {
            e.1 = false;
        }
    }
    Ok(acc
        .into_iter()
        .map(|(name, (cols, uniq, kind))| (name, cols, uniq, kind))
        .collect())
}

/// The PG twin of [`myf_idx`] (no such helper existed in `tests/`, facts.md: "a PG-side red test
/// must add one"): name, key columns in key order, unique and kind, with `pg_index.indisvalid` folded
/// into the kind as `INVALID` so the aftermath of a failed `CREATE INDEX CONCURRENTLY`
/// (online-ddl-research.md item 3) is visible to an assertion.
///
/// Read from the catalogs under the query's own snapshot (`pg_index`, `pg_class`, `pg_am`,
/// `pg_attribute`), never through `pg_indexes`: its `pg_get_indexdef(oid)` opens each index by OID
/// outside that snapshot, so a probe that runs while the engine drops an index concurrently fails with
/// `could not open relation with OID …` (measured: the PG-invalid case's probe, 0.8 s into the
/// restarted engine's sweep of the INVALID `i_dup`).
async fn pg_idx(client: &Client, schema: &str, table: &str) -> Result<Vec<Idx>> {
    let rows = client
        .query(
            "SELECT c.relname::text, i.indisunique, i.indisvalid, am.amname::text, \
                    ARRAY(SELECT a.attname::text \
                          FROM unnest(i.indkey) WITH ORDINALITY x(attnum, ord) \
                          JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = x.attnum \
                          WHERE x.ord <= i.indnkeyatts ORDER BY x.ord) \
             FROM pg_index i \
             JOIN pg_class c ON c.oid = i.indexrelid \
             JOIN pg_class t ON t.oid = i.indrelid \
             JOIN pg_namespace n ON n.oid = t.relnamespace \
             JOIN pg_am am ON am.oid = c.relam \
             WHERE n.nspname = $1 AND t.relname = $2 ORDER BY c.relname",
            &[&schema, &table],
        )
        .await
        .with_context(|| format!("the indexes of {schema}.{table} (pg_index)"))?;
    Ok(rows
        .iter()
        .map(|r| {
            let valid: bool = r.get(2);
            let kind = if valid {
                r.get::<_, String>(3).to_ascii_uppercase()
            } else {
                "INVALID".to_string()
            };
            (r.get(0), r.get(4), r.get(1), kind)
        })
        .collect())
}

/// Which table the target's live name points at, as `pg_class.oid`: the witness that a PostgreSQL
/// REBUILD is over. A rebuild swaps by renaming the shadow table into the live name
/// (`src/target/postgres.rs:400-404`), so the name comes to point at a different relation, and
/// waiting for the oid to move is waiting for the swap itself — which is what a case must wait for,
/// since `Metrics::full_rebuilds` counts a build when it STARTS (`Engine::start_next`,
/// src/engine/build.rs) and
/// therefore moves while the old table is still the one being served.
async fn pg_table_oid(client: &Client, schema: &str, table: &str) -> Result<i64> {
    let oid: Option<i64> = client
        .query(
            "SELECT c.oid::int8 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema, &table],
        )
        .await
        .with_context(|| format!("the oid of {schema}.{table} (pg_class)"))?
        .into_iter()
        .next()
        .map(|r| r.get(0));
    ensure!(
        oid.is_some(),
        "`{schema}.{table}` does not exist on the target"
    );
    Ok(oid.unwrap())
}

/// Waits for the MySQL-family table `table` to carry every name in `want`, and returns the index
/// set as the poll last read it.
///
/// This is the wait a case has to take for a *declared index*, rather than waiting on the state
/// row: since lv-super's ruling of 2026-12-02 (#278 PR-4) an index pass never moves a view out of
/// `ready`, so [`settle`] answers as soon as the table serves its rows, converged or not — what the
/// view runs without is the `pending_indexes` record, not a state. The table's own index set is the
/// witness, and the pass that converges it runs on the engine's clock: a parked metadata lock is
/// retried after `MDL_PARK` (2 s) and a live view's set is re-read every `RECHECK` (8 s), which is
/// what `budget` has to cover. Shape as in [`settle_state`]: 50 ms polls, and a dead engine fails
/// now instead of timing out. [`pg_wait_idx`] is the PG twin.
async fn myf_wait_idx(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    table: &str,
    want: &[&str],
    budget: Duration,
) -> Result<Vec<Idx>> {
    let deadline = std::time::Instant::now() + budget;
    loop {
        eng.check_alive()?;
        let got = myf_idx(c, table).await?;
        if want.iter().all(|w| got.iter().any(|(n, ..)| n == w)) {
            return Ok(got);
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{case} (c): `{table}` never carried {} within {budget:?} — the online pass owes them \
             and has not put them on the table; it carries {got:?}",
            want.iter()
                .map(|w| format!("`{w}`"))
                .collect::<Vec<_>>()
                .join(", "),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// [`myf_wait_idx`]'s PG twin: the names are the physical ones (`{view}_{name}`,
/// src/target/postgres.rs:721-723), which is what a PG case has to wait for.
async fn pg_wait_idx(
    eng: &mut Engine,
    client: &Client,
    case: &str,
    schema: &str,
    table: &str,
    want: &[&str],
    budget: Duration,
) -> Result<Vec<Idx>> {
    let deadline = std::time::Instant::now() + budget;
    loop {
        eng.check_alive()?;
        let got = pg_idx(client, schema, table).await?;
        if want.iter().all(|w| got.iter().any(|(n, ..)| n == w)) {
            return Ok(got);
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{case} (c): `{schema}`.`{table}` never carried {} within {budget:?} — the online pass \
             owes them and has not put them on the table; it carries {got:?}",
            want.iter()
                .map(|w| format!("`{w}`"))
                .collect::<Vec<_>>()
                .join(", "),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The PG twin of [`myf_wait_idx`] for the cases that cannot name what they wait for: on
/// PostgreSQL the physical name of a declared index depends on the other views of its schema (E7),
/// so a leg that dropped one by hand asks the catalog for it. `have` is the condition on the whole
/// index set — written in terms of columns and of [`engine_key`], the way the model itself is — and
/// the wait is the condition, not a window: 50 ms polls, bounded by `budget`, a dead engine fails
/// now. Returns the catalog as the poll that satisfied `have` read it.
async fn pg_wait_idx_where<F>(
    eng: &mut Engine,
    client: &Client,
    case: &str,
    schema: &str,
    table: &str,
    budget: Duration,
    have: F,
) -> Result<Vec<Idx>>
where
    F: Fn(&[Idx]) -> bool,
{
    let deadline = std::time::Instant::now() + budget;
    loop {
        eng.check_alive()?;
        let got = pg_idx(client, schema, table).await?;
        if have(&got) {
            return Ok(got);
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{case} (c): `{schema}`.`{table}` never carried the index set it is owed within \
             {budget:?}; it carries {got:?}",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The names of the `INVALID` indexes of `t` on PostgreSQL (`pg_index.indisvalid = false`): what a
/// failed `CREATE INDEX CONCURRENTLY` leaves behind, and what `IF NOT EXISTS` silently skips
/// (online-ddl-research.md item 3; the reconciler's sweep duty).
async fn pg_invalid(client: &Client, schema: &str, table: &str) -> Result<Vec<String>> {
    let rows = client
        .query(
            "SELECT ic.relname FROM pg_index i \
             JOIN pg_class ic ON ic.oid = i.indexrelid \
             JOIN pg_class t ON t.oid = i.indrelid \
             JOIN pg_namespace n ON n.oid = t.relnamespace \
             WHERE n.nspname = $1 AND t.relname = $2 AND NOT i.indisvalid ORDER BY ic.relname",
            &[&schema, &table],
        )
        .await
        .context("pg_index indisvalid sweep")?;
    Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
}

/// One statement of a PostgreSQL leg's OWN hands on the target: the operator's `CREATE INDEX hm_n
/// ON …` / `DROP INDEX …`, what a leg drops for the pass to bring back. Names are schema-wide on
/// PostgreSQL (E7), so the caller writes the statement against the leg's own schema, exactly as
/// `src/target/postgres.rs` writes the engine's own DDL.
async fn pg_exec(client: &Client, what: &str, stmt: &str) -> Result<()> {
    // One simple query per statement: tokio-postgres wraps a multi-statement simple query in an
    // implicit transaction block, and `DROP INDEX CONCURRENTLY` — the DDL an operator actually
    // types, so the leg says it that way — refuses to run inside one. Splitting on `;` is safe
    // here because no statement a leg sends carries a semicolon inside a literal.
    for one in stmt.split(';').map(str::trim).filter(|s| !s.is_empty()) {
        client
            .batch_execute(one)
            .await
            .with_context(|| format!("{what}: {one}"))?;
    }
    Ok(())
}

/// How a PostgreSQL leg recognizes the index a declaration owes. The PHYSICAL name of a declared
/// index depends on the other declarations of its schema (`Engine::decl_naming`,
/// src/engine/indexes.rs: the `{view}_` prefix appears whenever more than one DECLARATION in the
/// schema carries the name — another view's, or the same view's own declaration written twice,
/// which
/// is what `idx_declared_twice_is_idempotent`'s leg found), so a leg never guesses a name — it asks
/// for the key. The engine's own keys never answer, `unique` is part of the shape (a
/// UNIQUE converged as a plain key is a different index wearing the name, the rule of
/// `idx_a_rebuild_refuses_to_carry_a_mixed_expression_index_narrower`), and because [`pg_idx`]
/// folds
/// `pg_index.indisvalid` into the kind, matching `BTREE` is also the assertion that the build
/// FINISHED: an INVALID aftermath of a failed `CREATE INDEX CONCURRENTLY` is not a converged index.
fn pg_has<'a>(got: &'a [Idx], cols: &[&str], unique: bool) -> Option<&'a Idx> {
    got.iter().find(|(n, c, u, kind)| {
        !engine_key(n)
            && *u == unique
            && kind.eq_ignore_ascii_case("BTREE")
            && c.len() == cols.len()
            && c.iter().zip(cols).all(|(a, b)| a == b)
    })
}

/// [`myf_wait_no_idx`]'s PG twin: waits (bounded, 50 ms polls, a dead engine fails now) until the
/// target's table carries NONE of `gone` — the witness of the DROP a definition that stopped
/// declaring an index owes its table — and answers with the set as the last poll read it. The
/// condition is the convergence itself, never a window of time.
async fn pg_wait_no_idx(
    eng: &mut Engine,
    client: &Client,
    case: &str,
    schema: &str,
    table: &str,
    gone: &[&str],
    budget: Duration,
) -> Result<Vec<Idx>> {
    let deadline = std::time::Instant::now() + budget;
    loop {
        eng.check_alive()?;
        let got = pg_idx(client, schema, table).await?;
        if gone.iter().all(|g| !got.iter().any(|(n, ..)| n == g)) {
            return Ok(got);
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{case} (c): `{schema}`.`{table}` still carries {} after {budget:?} — the definition \
             stopped declaring them, lazyview built them, and the pass that owes this table its drop \
             has not delivered it; the table carries {got:?}",
            gone.iter()
                .map(|g| format!("`{g}`"))
                .collect::<Vec<_>>()
                .join(", "),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The rows a PostgreSQL target's table holds, in the shape the source's own `SELECT` of the same
/// columns answers: a leg that writes and then stops compares these at convergence, which is the
/// only comparison that proves a declared index (or a refused one) never stalled the flush.
async fn pg_rows(c: &Client, schema: &str, table: &str, cols: &[&str]) -> Result<Vec<Vec<String>>> {
    let list = cols
        .iter()
        .map(|c| format!("\"{c}\"::text"))
        .collect::<Vec<_>>()
        .join(", ");
    let rows = c
        .query(
            &format!("SELECT {list} FROM \"{}\".\"{table}\" ORDER BY 1", schema),
            &[],
        )
        .await
        .with_context(|| format!("the rows of {schema}.{table}"))?;
    Ok(rows
        .iter()
        .map(|r| (0..cols.len()).map(|i| r.get::<_, String>(i)).collect())
        .collect())
}

/// Waits until the target's table holds exactly `want` — the convergence of a table being fed,
/// which
/// is what a leg reads to show an index pass never stalled the flush. Bounded by `budget`, and by
/// `eng.check_alive()`, never by a pause: the claim is always "the row arrived", so a leg that
/// would
/// pass because time passed is not this leg.
async fn pg_wait_rows(
    eng: &mut Engine,
    c: &Client,
    case: &str,
    schema: &str,
    table: &str,
    cols: &[&str],
    want: &[Vec<String>],
) -> Result<()> {
    let started = std::time::Instant::now();
    let mut want = want.to_vec();
    want.sort();
    loop {
        eng.check_alive()?;
        // Compared as a sorted multiset: `ORDER BY` a `::text` cast on the target and an integer
        // column on the source are two different orders for values of different widths (`10` beside
        // `2`), and the claim is the SET of rows, never the order they are read in.
        let mut got = pg_rows(c, schema, table, cols).await?;
        got.sort();
        if got == want {
            return Ok(());
        }
        ensure!(
            started.elapsed() <= t_ready(),
            "{case} (c) PG: {table} never came to hold the rows the source holds while the index \
             pass ran — it holds {got:?}, the source is {want:?}. A declared index that stalls the \
             flush is the failure this gate exists for",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The `SHOW CREATE TABLE` of `t` (H1 (c): "On MYF: `KEY \`i_total\` (\`total\`)` in
/// `SHOW CREATE TABLE`"; H3 (c): `FULLTEXT KEY \`ft_name\` (\`name\`)`).
async fn myf_show_create(c: &mut Conn, t: &str) -> Result<String> {
    let r = rows(c, &format!("SHOW CREATE TABLE {}", ident(t))).await?;
    ensure!(
        !r.is_empty() && r[0].len() > 1,
        "`{t}` does not exist on the target"
    );
    Ok(r[0][1].clone().unwrap_or_default())
}

/// `CREATE_TIME` of `t`: the witness of H5 (c) "the **same** table (never a replacement)" — a
/// shadow rebuild would replace the table and move it.
async fn myf_create_time(c: &mut Conn, t: &str) -> Result<Option<String>> {
    let r = rows(
        c,
        &format!(
            "SELECT CAST(CREATE_TIME AS CHAR) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = {}",
            q(t),
        ),
    )
    .await?;
    Ok(r.first().and_then(|x| x.first().cloned().flatten()))
}

/// Whether the server behind `c` is MariaDB, by its own `VERSION()`: the product answer a per-product
/// gate takes from the server rather than from the flavor label (#480).
async fn myf_is_mariadb(c: &mut Conn) -> Result<bool> {
    let v = rows(c, "SELECT VERSION()").await?;
    Ok(v.first()
        .and_then(|r| r.first().cloned().flatten())
        .unwrap_or_default()
        .to_ascii_lowercase()
        .contains("mariadb"))
}

/// Where the server is writing its binlog right now: `(file, position)`. A case notes this before
/// it provokes a DDL, so [`myf_binlog_statements`] reads its own statements — `--test-threads=2`
/// shares one server, and several cases call their view `item_totals`.
///
/// The family spells the statement twice: MySQL renamed `SHOW MASTER STATUS` to
/// `SHOW BINARY LOG STATUS` in 8.2 and removed the old name in 8.4, MariaDB answers only the old
/// one. `File` and `Position` are the first two columns of both.
async fn myf_binlog_pos(c: &mut Conn) -> Result<(String, u64)> {
    for stmt in ["SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"] {
        if let Some(row) = rows(c, stmt).await.unwrap_or_default().into_iter().next() {
            if let (Some(file), Some(pos)) = (
                row.first().and_then(|v| v.clone()),
                row.get(1)
                    .and_then(|v| v.clone())
                    .and_then(|v| v.parse().ok()),
            ) {
                return Ok((file, pos));
            }
        }
    }
    bail!(
        "neither `SHOW BINARY LOG STATUS` nor `SHOW MASTER STATUS` answered: the server has no \
           binlog to read the DDL from, which is the one thing this suite cannot run without"
    )
}

/// The statements the server binlogged for `<schema>` since `since`, as its QUERY_EVENTs carry them:
/// the text verbatim and schema-qualified, clauses and all.
///
/// This is the observable of the per-flavor online clauses (online-ddl-research.md item 2 — "always
/// emit ALGORITHM/LOCK explicitly: they are ASSERTIONS") and of "the same table, never a replacement"
/// (H5 (c): a `CREATE TABLE …__lv_new` + `RENAME TABLE` swap leaves its own trace here). The obvious
/// observables are both unavailable here:
///   * `performance_schema.events_statements_summary_by_digest` is DEAD on these servers — every
///     MySQL flavor of docker-compose.test.yml runs `--performance-schema=OFF` ("about 250 MiB of
///     their ~900 MiB idle footprint; lazyview does not use it"), so the digest table answers an
///     EMPTY SET, indistinguishable from "the statement never ran". Measured: H5 died with "digests
///     seen: []" in the same second the engine had converged the set online
///     (`lvt_idx_h5_myjowz/engine-0.log`: "converged the declared indexes online").
///   * `information_schema` has no portable table identity: `INNODB_TABLES` is MySQL-only (MariaDB
///     10.11 answers `ERROR 1109: Unknown table 'INNODB_TABLES'`) and `TABLES.CREATE_TIME` moves
///     under an in-place `ADD INDEX` (measured on the pinned `mysql:8.4.13`: `07:53:32` →
///     `07:53:33`), so it accuses the implementation the case demands.
///
/// The binlog needs nothing installed and nothing enabled: a DDL is a QUERY_EVENT with the text as
/// the server accepted it (verified on `mysql:8.4.13`: ``ALTER TABLE `db`.`t` ADD INDEX i_v (v),
/// ALGORITHM=INPLACE, LOCK=NONE`` — the form this engine sent until #332 put the standard
/// `CREATE INDEX … ON t (parts) ALGORITHM=INPLACE LOCK=NONE` in its place, which the same read shows
/// verbatim; there the two replacement shapes — `ALGORITHM=COPY` and the
/// shadow swap — each take a new `INNODB_TABLES.TABLE_ID` (1071 → 1072 → 1073) where the online
/// `ADD INDEX` keeps its own, which is why the events below stand for "the same table"), it is
/// read-only, and unlike the general log it needs no server-global switch that would drag every
/// other case's statements in.
///
/// `since` bounds the scan to this case's own window; a file the marker is not in (the log rotated
/// meanwhile) is read whole, which the schema-qualified needle keeps unambiguous.
async fn myf_binlog_statements(
    c: &mut Conn,
    since: &(String, u64),
    schema: &str,
) -> Result<Vec<String>> {
    let files = match rows(c, "SHOW BINARY LOGS").await {
        Ok(r) => r,
        // MariaDB spells it the old way.
        Err(_) => rows(c, "SHOW MASTER LOGS").await?,
    }
    .into_iter()
    .filter_map(|r| r.into_iter().next().flatten())
    .collect::<Vec<_>>();
    let needle = format!("`{schema}`").to_ascii_lowercase();
    let start = files.iter().position(|f| f == &since.0).unwrap_or_default();
    let mut out = Vec::new();
    for f in &files[start..] {
        // `FROM <pos>` wants a real event boundary: a marker made before a rotation is not one, and
        // reading the file whole is the answer to that and to a fresh case that has no DDL yet.
        let mut events = match (f == &since.0, since.1) {
            (true, p) => rows(c, &format!("SHOW BINLOG EVENTS IN {} FROM {}", q(f), p))
                .await
                .unwrap_or_default(),
            (false, _) => Vec::new(),
        };
        if events.is_empty() {
            events = rows(c, &format!("SHOW BINLOG EVENTS IN {}", q(f))).await?;
        }
        for r in events {
            // Log_name | Pos | Event_type | Server_id | End_log_pos | Info
            let kind = r.get(2).and_then(|v| v.clone()).unwrap_or_default();
            let info = r.get(5).and_then(|v| v.clone()).unwrap_or_default();
            if kind == "Query" && info.to_ascii_lowercase().contains(&needle) {
                out.push(info);
            }
        }
    }
    Ok(out)
}

// ---------------------------------------------------------------------------------------------
// The harness for a case: (a) the definition as the user writes it, (b) the seeded source
// ---------------------------------------------------------------------------------------------

/// (a) form S of expectations.md: the `CREATE VIEW` and its free-standing follow-up statements in
/// one `definition` cell, split at top-level `;` (D1: "follow up statements, as if someone would
/// write them manually"). The storage of the statements (same cell vs a companion table, Q1) is a
/// plan decision, so every case here is storage-independent and passes under either.
fn script(view: &str, select: &str, decls: &[&str]) -> String {
    let mut s = format!("CREATE VIEW {view} AS {select}");
    for d in decls {
        s.push_str("; ");
        s.push_str(d);
    }
    s.push(';');
    s
}

/// One row of the case table: (a) the definition/statement table, (b) the original db, (c) what
/// the resulting view table must look like.
struct Case {
    /// expectations.md case id, in every failure message.
    id: &'static str,
    /// the schema/engine tag.
    tag: &'static str,
    /// (b) the pinned corpus.
    ddl: &'static [&'static str],
    view: &'static str,
    select: &'static str,
    /// (a) the follow-up statements, in order.
    decls: &'static [&'static str],
    /// (c) the declared set the view table must carry.
    declared: &'static [Decl],
    /// (c) when the declaration must be refused (owner 2026-12-01, 2026-12-02): the view is still
    /// `ready`, and the recorded reason (`_lazyview_state.failed_indexes`) mentions every one of
    /// these; empty means the declaration must be built.
    err: &'static [&'static str],
    /// the PostgreSQL leg runs too (D2/D5: postgres is a target; ClickHouse is not in this ladder).
    pg: bool,
}

/// (a)+(b): a fresh schema with the corpus, the (a) script in `_lazyview`, the engine started. It
/// deliberately does **not** wait for `ready`: every case asserts (c) itself, so the failure names
/// the expectation instead of a generic readiness timeout.
async fn open(
    ctx: &Ctx,
    tag: &str,
    ddl: &[&str],
    spec: &ViewSpec,
    ov: &[(&str, &str)],
) -> Result<(Db, Engine, Conn)> {
    let db = ctx.new_db(tag).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, ddl).await?;
    ensure_lazyview_table(&mut c).await?;
    add_views(&mut c, std::slice::from_ref(spec)).await?;
    let eng = ctx.start_engine(&db, ov)?;
    Ok((db, eng, c))
}

/// A `ViewSpec` whose `definition` is the (a) script: the `CREATE VIEW` plus the follow-up
/// statements (the storage question — same cell vs a companion table, Q1 — is the plan's, and every
/// case here is storage-independent).
fn spec_of(c: &Case, targets: Option<&str>) -> ViewSpec {
    let mut s = ViewSpec::new(c.view, Kind::Incremental, c.select);
    s.definition = script(c.view, c.select, c.decls);
    match targets {
        Some(t) => s.with_targets(t),
        None => s,
    }
}

/// `["a","b"] == the strings of v`.
fn eq_strs(v: &[String], want: &[&str]) -> bool {
    v.len() == want.len() && v.iter().zip(want).all(|(a, b)| a.as_str() == *b)
}

/// (a) "the user appends the follow-up statement to the same row's definition" — the H5/E1/E4/E5/E6
/// trigger (whatever the Q1 storage turns out to be, the user's action is this UPDATE).
/// The `_lazyview.id` of `view`'s definition row.
///
/// The suite must address a definition row by its `id`: `name` is the management user's column and
/// the service never writes it (#320), so a row these tests insert (a `definition` only) carries
/// `name = NULL` and `WHERE name = <view>` silently matches nothing — measured at `13cc180`, an
/// append made that way changed zero rows, produced no binlog event, and the engine's reload and
/// reconcile pass never ran (`lvt_idx_h5_*`: the engine log holds no definitions-table event).
///
/// The `id` comes from the view's state row ([`definition_id`], the way `tests/regressions/*` and
/// `tests/migration.rs` resolve it), and while no state row exists yet — E4 appends to a view whose
/// first build is still in flight — from the `CREATE VIEW <view>` text of the row itself.
async fn def_id(c: &mut Conn, view: &str) -> Result<u64> {
    if table_exists(c, "_lazyview_state").await.unwrap_or(false) {
        if let Ok(id) = definition_id(c, view).await {
            return Ok(id);
        }
    }
    let quoted = format!("`{view}`");
    let id: Option<i64> = typed_first(
        c,
        format!(
            "SELECT `id` FROM `_lazyview` WHERE `definition` LIKE {} OR `definition` LIKE {} \
             ORDER BY `id` LIMIT 1",
            q(&format!("%CREATE VIEW {view} AS%")),
            q(&format!("%CREATE VIEW {quoted} AS%")),
        ),
    )
    .await?;
    id.map(|v| v as u64)
        .with_context(|| format!("no definition row for view `{view}`"))
}

/// Appends one follow-up statement to a live view's definition row — the user's own UPDATE, the
/// shape docs/views.md documents. The row is addressed by `_lazyview.id`: see [`def_id`].
async fn append_statement(c: &mut Conn, view: &str, decl: &str) -> Result<()> {
    let id = def_id(c, view).await?;
    exec(
        c,
        &format!(
            "UPDATE _lazyview SET definition = CONCAT(definition, '; ', {}) WHERE id = {id}",
            q(decl),
        ),
    )
    .await
}

/// The state-row wait. The wait is bounded and a timeout is reported as the expectation it is
/// blocking. A view that must be `ready` and sits in `error` answers at once with its
/// `last_error`: no declaration ever puts its view there (owner 2026-12-01), so the row is not
/// going to move by waiting.
async fn settle(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    view: &str,
    target: &str,
    want: &str,
    budget: Duration,
) -> Result<StateRow> {
    let deadline = std::time::Instant::now() + budget;
    loop {
        eng.check_alive()?;
        let rows = view_state(c, view).await?;
        let mine: Vec<StateRow> = rows
            .into_iter()
            .filter(|s| s.target.as_deref().unwrap_or("source") == target)
            .collect();
        if let Some(row) = mine.iter().find(|s| s.state == want) {
            return Ok(row.clone());
        }
        // A view that is meant to be `ready` must not be sitting in `error`.
        if want == "ready" {
            if let Some(e) = mine.iter().find(|s| s.state == "error") {
                bail!(
                    "{case} (c): the view is in `error`, so (c) can never hold: last_error = {:?}; \
                     (a) is the script that declares it, (b) the seeded corpus",
                    e.last_error,
                );
            }
        }
        if std::time::Instant::now() > deadline {
            bail!(
                "{case} (c): `{view}` on `{target}` never reached state `{want}` within {budget:?}; \
                 state rows: {mine:?}"
            );
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// One entry of a view's failure record (#278, owner 2026-12-02: "recording error and let view
/// operate with degradation"): `_lazyview_state.failed_indexes` as the engine writes it.
#[derive(Debug, Clone)]
struct Failed {
    index: String,
    reason: String,
}

/// The failure record of `view` on `target`: empty while nothing is recorded (the column is NULL).
async fn failed_record(c: &mut Conn, view: &str, target: &str) -> Result<Vec<Failed>> {
    let r = rows(
        c,
        &format!(
            "SELECT CAST(failed_indexes AS CHAR) FROM _lazyview_state WHERE name = {} AND target \
             = {}",
            q(view),
            q(target)
        ),
    )
    .await?;
    let Some(text) = r
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next().flatten())
    else {
        return Ok(Vec::new());
    };
    let v: serde_json::Value = serde_json::from_str(&text)
        .with_context(|| format!("`_lazyview_state.failed_indexes` is not JSON: {text}"))?;
    let items = v
        .as_array()
        .with_context(|| format!("not a list: {text}"))?;
    Ok(items
        .iter()
        .map(|i| Failed {
            index: i["index"].as_str().unwrap_or_default().to_string(),
            reason: i["reason"].as_str().unwrap_or_default().to_string(),
        })
        .collect())
}

/// The ERROR lines of an engine log that say declared index `index` failed: the level read off
/// the line's head (an INFO line quoting a server error is not one, #453).
fn failed_error_lines(log: &std::path::Path, index: &str) -> Result<usize> {
    let needle = format!("declared index `{index}`");
    Ok(std::fs::read_to_string(log)?
        .lines()
        .filter(|l| {
            let (head, _) = l.split_once(": ").unwrap_or((l, ""));
            soakcheck::word(head, "ERROR") && l.contains(&needle)
        })
        .count())
}

/// The WARN lines of the engine log that mention `needle` — the count of the `not implemented yet`
/// line an ignored clause or an ignored index option is allowed to leave, counted the way
/// [`failed_error_lines`] counts the ERROR of a refused declaration (owner 2026-12-03: one WARN
/// each, said once).
fn warn_lines(log: &std::path::Path, needle: &str) -> Result<usize> {
    Ok(std::fs::read_to_string(log)?
        .lines()
        .filter(|l| {
            let (head, _) = l.split_once(": ").unwrap_or((l, ""));
            soakcheck::word(head, "WARN") && l.contains(needle)
        })
        .count())
}

/// The view's `/stats` entry as the in-process engine published it last (`<schema>.<view>`).
fn stats_in(eng: &Engine, schema: &str, view: &str) -> Option<ViewStats> {
    eng.metrics.view_stats.view(&format!("{schema}.{view}"))
}

/// (c) of a refused declaration under the owner's failure rule (2026-12-01, 2026-12-02): the view
/// stays `ready` with no `last_error`, and the refusal is RECORDED where operators look —
/// `_lazyview_state.failed_indexes` names every one of `names` (any entry when `names` is empty)
/// with a reason carrying every one of `words`, GET /stats lists it and its gauge counts it — and
/// it is logged exactly once as ERROR. Every wait is bounded and polls at 50 ms. Returns the record.
async fn expect_recorded(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    view: &str,
    target: &str,
    names: &[&str],
    words: &[&str],
) -> Result<Vec<Failed>> {
    settle(eng, c, case, view, target, "ready", t_ready()).await?;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    let rec = loop {
        eng.check_alive()?;
        let rec = failed_record(c, view, target).await?;
        if !rec.is_empty() && names.iter().all(|n| rec.iter().any(|f| f.index == *n)) {
            break rec;
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{case} (c): the refused declaration was never recorded: \
             `_lazyview_state.failed_indexes` of `{view}` on `{target}` must name {names:?}, it \
             holds {rec:?}; state rows: {:?}",
            view_state(c, view).await.unwrap_or_default(),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    let row = settle(eng, c, case, view, target, "ready", t_ready()).await?;
    ensure!(
        row.last_error.is_none(),
        "{case} (c): a refused declaration must not be its view's `last_error` (the view operates \
         without it); it says {:?}",
        row.last_error,
    );
    for w in words {
        ensure!(
            rec.iter().any(|f| f
                .reason
                .to_ascii_lowercase()
                .contains(&w.to_ascii_lowercase())),
            "{case} (c): the recorded reason must name `{w}` (the expectation's own error \
             taxonomy); the record is {rec:?}",
        );
    }
    // One ERROR line per recorded declaration, and not repeated.
    for f in &rec {
        let deadline = std::time::Instant::now() + Duration::from_secs(10);
        let n = loop {
            let n = failed_error_lines(&eng.log_path, &f.index)?;
            if n > 0 || std::time::Instant::now() >= deadline {
                break n;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        };
        ensure!(
            n == 1,
            "{case} (c): the failure of `{}` must be ONE ERROR line in the engine log, it is {n}",
            f.index,
        );
    }
    // GET /stats lists them, and the gauge an alert reads counts them.
    let schema = rows(c, "SELECT DATABASE()")
        .await?
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next().flatten())
        .context("SELECT DATABASE()")?;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        let st = stats_in(eng, &schema, view);
        let listed = st.as_ref().is_some_and(|s| {
            rec.iter().all(|f| {
                s.failed_indexes
                    .iter()
                    .any(|g| g.index == f.index && g.target == target)
            }) && s.failed_index_count as usize >= rec.len()
        });
        if listed {
            break;
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{case} (c): GET /stats must list the failed declarations of `{view}` on `{target}` \
             ({rec:?}) and count them in `failed_index_count`; it shows {:?}",
            st.map(|s| (s.failed_index_count, s.failed_indexes)),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(rec)
}

/// Waits (bounded) for the MySQL-family index set of `view` on `target` to become
/// `E ∪ declared`, as `SHOW CREATE TABLE` renders it, and returns that final read.
///
/// The converged set is an ASYNC promise of the engine: `reload_definitions` only marks the pass
/// due, and it is the reconcile round the flush starts that puts a declaration on the table (E4,
/// E5, H5). A test that reads the set once after `settle` therefore races that pass and usually
/// loses — measured: the read happened 1.6 s after the declaration was appended
/// (`lvt_idx_h5_*`) while the pass still ran on the engine's clock. `settle` cannot cover it: the
/// state row keeps saying `ready` across the whole gap — an index pass writes no view state, the
/// `building` write it once had is gone (#278 PR-4, #469), so only the table shows this pass.
///
/// Waiting is not a weakened assertion: the loop leaves on precisely the condition [`expect_idx`]
/// and [`key_shape`] state, a table that never converges fails at `budget` with the observed set,
/// `check_alive` fails the case at once if the engine died, and a view whose row says `error` (a
/// refusal is a RECORD — `failed_indexes`, e.g. E12's `1062` — never a state: #278 PR-4) is
/// reported with the server's own reason instead of a bare "has no index".
async fn wait_myf_idx(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    view: &str,
    target: &str,
    declared: &[Decl],
    budget: Duration,
) -> Result<(Vec<Idx>, String)> {
    let deadline = std::time::Instant::now() + budget;
    loop {
        eng.check_alive()?;
        let got = myf_idx(c, view).await?;
        let ddl = myf_show_create(c, view).await?;
        let rendered = declared.iter().all(|d| ddl.contains(&key_shape(d)));
        if expect_idx(case, view, &got, declared).is_ok() && rendered {
            return Ok((got, ddl));
        }
        if std::time::Instant::now() >= deadline {
            let why = view_state(c, view)
                .await
                .unwrap_or_default()
                .into_iter()
                .find(|s| s.target.as_deref().unwrap_or("source") == target)
                .filter(|s| s.state == "error")
                .and_then(|s| s.last_error)
                .map(|e| format!(", and its state row says `error`: {e:?}"))
                .unwrap_or_default();
            bail!(
                "{case} (c): `{view}` never converged to E ∪ declared within {budget:?}{why}: the \
                 reconcile pass owed this view a pass and did not deliver it (the table carries \
                 {got:?})"
            );
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// (c) on a MySQL-family target: the state row, then the resulting DDL — either the view is
/// `ready` and `IDX = E ∪ declared`, or the case is a refusal: the view is `ready` all the same,
/// the refusal is recorded ([`expect_recorded`]) and the target's index set stays exactly `E`.
async fn check_myf(eng: &mut Engine, c: &mut Conn, case: &Case, target: &str) -> Result<()> {
    if case.err.is_empty() {
        settle(eng, c, case.id, case.view, target, "ready", t_ready()).await?;
        // The set is waited for, not sampled: see [`wait_myf_idx`].
        let (got, ddl) =
            wait_myf_idx(eng, c, case.id, case.view, target, case.declared, t_ready()).await?;
        expect_idx_exact(case.id, case.view, &got, case.declared)?;
        for d in case.declared {
            let shape = key_shape(d);
            ensure!(
                ddl.contains(&shape),
                "{} (c): SHOW CREATE TABLE must render {shape} ({}) — it renders:\n{ddl}",
                case.id,
                d.cols.join(", "),
            );
        }
        return Ok(());
    }
    // The owner's failure rule (2026-12-01, 2026-12-02): a refused declaration never takes its view
    // down — recorded, logged once, and the view is maintained without it.
    let names: Vec<&str> = case.declared.iter().map(|d| d.name).collect();
    expect_recorded(eng, c, case.id, case.view, target, &names, case.err).await?;
    let got = myf_idx(c, case.view).await?;
    for d in case.declared {
        ensure!(
            !got.iter().any(|(n, ..)| n == d.name),
            "{} (c): the refused declaration must never reach the target — `{}` exists on `{}` \
             while the statement was refused ({got:?})",
            case.id,
            d.name,
            case.view,
        );
    }
    Ok(())
}

/// (c) on a PostgreSQL target, by the side of the MySQL-family leg: the source stays MySQL, the
/// view is materialized with `targets = 'pg'` (the shape of tests/targets.rs:455-462), and the
/// check reads `pg_indexes`. `Ok(None)` (with a printed SKIP note) when no PostgreSQL target is
/// published for this run.
async fn with_pg<F, Fut>(
    ctx: &Arc<Ctx>,
    case: &'static Case,
    targets: Option<&str>,
    ov_extra: &[(&str, &str)],
    f: F,
) -> Result<()>
where
    F: FnOnce(Client, String, Engine, Conn) -> Fut + Send + 'static,
    Fut: std::future::Future<Output = Result<()>> + Send + 'static,
{
    let Some(server) = pg::pg_target_or_note(ctx, case.id, "indexes (postgres target)") else {
        return Ok(());
    };
    let pgdb = pg::new_pg_db(&server, case.tag).await?;
    pg::leg_ran(&ctx.test, case.id, &server);
    let spec = spec_of(case, targets);
    let env = target_env(&[("pg", &pgdb.dsn)]);
    let mut ov: Vec<(&str, &str)> = ov_refs(&env).iter().map(|(a, b)| (*a, *b)).collect();
    ov.extend_from_slice(ov_extra);
    let (_db, eng, sc) = open(ctx, case.tag, case.ddl, &spec, &ov).await?;
    let client = pg::connect(&pgdb.dsn).await?;
    let r = f(client, pgdb.schema.clone(), eng, sc).await;
    // Cleanup whatever the assertions said.
    let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
    r
}

/// The MySQL-family leg plus (when the case says so and a server is published) the PostgreSQL leg.
async fn case_both(ctx: &Arc<Ctx>, case: &'static Case) -> Result<()> {
    let spec = spec_of(case, None);
    let (_db, mut eng, mut sc) = open(ctx, case.tag, case.ddl, &spec, &[]).await?;
    let r = check_myf(&mut eng, &mut sc, case, "source").await;
    eng.stop().await?;
    r?;
    if case.pg {
        with_pg(
            ctx,
            case,
            Some("pg"),
            &[],
            move |client, schema, mut eng, mut sc| async move {
                if case.err.is_empty() {
                    settle(
                        &mut eng,
                        &mut sc,
                        case.id,
                        case.view,
                        "pg",
                        "ready",
                        t_ready(),
                    )
                    .await?;
                    let got = pg_idx(&client, &schema, case.view).await?;
                    expect_idx(case.id, case.view, &got, case.declared)
                } else {
                    let names: Vec<&str> = case.declared.iter().map(|d| d.name).collect();
                    expect_recorded(
                        &mut eng, &mut sc, case.id, case.view, "pg", &names, case.err,
                    )
                    .await?;
                    let got = pg_idx(&client, &schema, case.view).await?;
                    ensure!(
                        got.iter()
                            .all(|(n, ..)| !names.iter().any(|d| n.ends_with(d))),
                        "{} (c) PG: the refused declaration reached the target: {got:?}",
                        case.id,
                    );
                    Ok(())
                }
            },
        )
        .await
    } else {
        Ok(())
    }
}

// ---------------------------------------------------------------------------------------------
// PART 1 — HAPPY PATH (H1-H7, H9): expectations.md rows, verbatim (a)/(b)/(c), plus H9, the
// second spelling of a declaration (owner 2026-12-03)
// ---------------------------------------------------------------------------------------------

/// A locally built `Case` cannot borrow its fixture arrays: the fields are `&'static` (the shape of
/// a `const CASE_*` row), and a case literal inside a test is a few words of data — leaked once,
/// for the life of the test process.
fn own_decls(v: Vec<Decl>) -> &'static [Decl] {
    Box::leak(v.into_boxed_slice())
}
fn own_strs(v: Vec<&'static str>) -> &'static [&'static str] {
    Box::leak(v.into_boxed_slice())
}

const CASE_H1: Case = Case {
    id: "H1",
    tag: "idx_h1",
    ddl: B,
    view: "item_totals",
    select: SEL_TOTALS,
    decls: &["CREATE INDEX i_total ON item_totals (total)"],
    declared: &[decl("i_total", &["total"])],
    err: &[],
    pg: true,
};

/// H1 — one secondary index, declared at create time. `happy · MYF · PG`
/// (a) `CREATE VIEW item_totals AS …; CREATE INDEX i_total ON item_totals (total);`
/// (b) corpus `B`; (c) `IDX(item_totals) = E ∪ { i_total (total) non-unique }`, nothing else, and
/// `KEY \`i_total\` (\`total\`)` in `SHOW CREATE TABLE`; on PG the physical name is
/// `item_totals_i_total`. The table is built once, empty, with the index already present.
#[test]
fn idx_single_at_create() {
    scenario("idx_single_at_create", |ctx| async move {
        case_both(&ctx, &CASE_H1).await
    });
}

const CASE_H2: Case = Case {
    id: "H2",
    tag: "idx_h2",
    ddl: AU,
    view: "entity_status",
    select: SEL_STATUS,
    decls: &["CREATE UNIQUE INDEX u_status_grp ON entity_status (status, grp)"],
    declared: &[unique("u_status_grp", &["status", "grp"])],
    err: &[],
    pg: true,
};

/// H2 — UNIQUE index, declared at create time. `happy · MYF · PG`
/// (a) `CREATE VIEW entity_status AS SELECT id, grp, status FROM entities;` + `CREATE UNIQUE INDEX
/// u_status_grp ON entity_status (status, grp);` (b) corpus `AU`, whose `entities` carries the NOT
/// NULL UNIQUE key `(grp, status)`, so the SELECT proves the declaration (R3); (c) `IDX = E ∪ {
/// u_status_grp (status, grp) UNIQUE }`, nothing else, and the uniqueness must not be violated by
/// rows lazyview itself writes (checked through a binlog UPDATE below).
#[test]
fn idx_unique_at_create() {
    scenario("idx_unique_at_create", |ctx| async move {
        case_both(&ctx, &CASE_H2).await?;
        // (b) the seeded rows plus the churn the view keeps serving: the UNIQUE must still hold,
        // i.e. lazyview's own writes never break it.
        let spec = spec_of(&CASE_H2, None);
        let (_db, mut eng, mut sc) = open(&ctx, "idx_h2_live", CASE_H2.ddl, &spec, &[]).await?;
        check_myf(&mut eng, &mut sc, &CASE_H2, "source").await?;
        exec(&mut sc, "UPDATE entities SET status = 'sent' WHERE id = 13").await?;
        verify(
            &ctx,
            &mut eng,
            &_db,
            std::slice::from_ref(&spec),
            "H2 (b): after a status change",
        )
        .await?;
        let got = myf_idx(&mut sc, "entity_status").await?;
        expect_idx("H2", "entity_status", &got, CASE_H2.declared)?;
        eng.stop().await
    });
}

/// H3 — FULLTEXT index, on the flavors that have it.
/// `happy · MYF (mysql, percona, mariadb ≥ 10.6 — the suite's floor) · PG: see E9, an error there`
/// **No PostgreSQL leg, on purpose (pg-parity row 2, 2026-12-13):** the index this case declares
/// does
/// not exist on that server — PostgreSQL has no FULLTEXT access method, so there is no `IDX = E ∪
/// { ft_name FULLTEXT }` for a leg to converge to. What the case's own (c) asks (`SHOW CREATE
/// TABLE`
/// renders `FULLTEXT KEY`, InnoDB) is MySQL-family's rendering; the (flavors) gate above already
/// refuses a non-MySQL source. What a PostgreSQL target owes this declaration is the *named,
/// decided
/// refusal*, and that is E9's `idx_fulltext_refused_on_pg`: one taxonomy line naming FULLTEXT, in
/// `failed_indexes`, with the view `ready` and the target's index set untouched.
/// (a) `CREATE VIEW entity_names AS SELECT id, name FROM entities;` + `CREATE FULLTEXT INDEX
/// ft_name ON entity_names (name);` (b) corpus `B`; (c) `IDX = E ∪ { ft_name (name) FULLTEXT }`,
/// nothing else, rendered as `FULLTEXT KEY \`ft_name\` (\`name\`)` on InnoDB (today
/// `create_sql_marked` renders no FULLTEXT at all, src/target/mysql.rs:113-128). `MATCH … AGAINST`
/// is out of scope: existence, kind and column set only.
#[test]
fn idx_fulltext_where_supported() {
    scenario("idx_fulltext_where_supported", |ctx| async move {
        let (_v, mut eng, mut sc) = open(&ctx, "idx_h3", B, &spec_of(&CASE_H3, None), &[]).await?;
        // (b)/(c) flavor gate: FULLTEXT exists on the MySQL family (the suite's MariaDB floor is
        // 10.6, the first version with InnoDB FULLTEXT); the PG leg of FULLTEXT is E9's named error.
        let version = rows(
            &mut sc,
            "SELECT CONCAT(@@version, ' / ', @@version_comment)",
        )
        .await?;
        let version = version
            .first()
            .and_then(|r| r.first().cloned().flatten())
            .unwrap_or_default();
        let v = version.to_ascii_lowercase();
        ensure!(
            v.contains("mysql") || v.contains("mariadb") || v.contains("percona"),
            "H3 (flavors): the FULLTEXT case runs on the MySQL family only; this server says {version:?}",
        );
        check_myf(&mut eng, &mut sc, &CASE_H3, "source").await?;
        let ddl = myf_show_create(&mut sc, "entity_names").await?;
        ensure!(
            ddl.contains("FULLTEXT KEY `ft_name` (`name`)"),
            "H3 (c): SHOW CREATE TABLE must render `FULLTEXT KEY `ft_name` (`name`)` on InnoDB; \
             it renders:\n{ddl}"
        );
        ensure!(
            ddl.contains("ENGINE=InnoDB"),
            "H3 (c): the view table is an InnoDB table: {ddl}"
        );
        drop(v);
        eng.stop().await
    });
}

const CASE_H3: Case = Case {
    id: "H3",
    tag: "idx_h3",
    ddl: B,
    view: "entity_names",
    select: SEL_NAMES,
    decls: &["CREATE FULLTEXT INDEX ft_name ON entity_names (name)"],
    declared: &[fulltext("ft_name", &["name"])],
    err: &[],
    pg: false,
};

/// #332 (c) — a declaration that arrives LATER on a table that already carries a `FULLTEXT` index.
/// `happy · MYF (mysql, percona, mariadb ≥ 10.6) · PG: n/a, E9 refuses FULLTEXT there`
/// (a) H3's view — `CREATE VIEW entity_names AS SELECT id, name FROM entities;` +
/// `CREATE FULLTEXT INDEX ft_name ON entity_names (name);`, which the build's shadow path creates (a
/// live table never gets a `FULLTEXT`: online-ddl-research.md item 1); (b) the view is being fed while
/// the reconcile runs; (c) the user appends `CREATE INDEX i_name ON entity_names (name);` and the
/// online pass builds it — with the **product's** clause: MariaDB's `ALGORITHM=NOCOPY` and NO
/// `LOCK=NONE`, because its server refuses `LOCK=NONE` for any ALTER of a table that HAS a `FULLTEXT`
/// index (item 1), while MySQL/Percona assert `ALGORITHM=INPLACE LOCK=NONE`. The SQL family alone
/// cannot tell the two apart, which is the assertion `index_kind_supported_per_flavor` makes at the
/// seam and this case makes at the server. The table ends as the same table carrying
/// `E ∪ { ft_name, i_name }` (no replacement), the view stays `ready` with no `last_error`, and the
/// row written before the reconcile is in the view after it: the clause is what guarantees the wait
/// never blocked the target's writers.
///
/// The appended index is over `name` and not over `id` (which is what #332 wrote) because this view's
/// table IS keyed by `id`: a declaration over exactly the key is that key and lazyview never creates a
/// second copy of it (owner ruling of 2026-12-03, rule (d)), so the case would assert a clause that
/// never reaches the server. `pk_declared_as_the_derived_key_needs_nothing` is where a declaration over
/// the key is asserted, and this one stays what it was written for: the online add of a table that
/// carries a `FULLTEXT`.
///
/// **No PostgreSQL leg, on purpose (pg-parity row 2, 2026-12-13):** the precondition this case
/// exists
/// for — a live table that already CARRIES a `FULLTEXT` index, which is what changes the
/// statement the
/// server accepts (`ALGORITHM=NOCOPY` without `LOCK=NONE`, and the reason the same ALTER cannot be
/// written one way for the whole family) — cannot be built on PostgreSQL, which has no FULLTEXT
/// access
/// method to carry. The two halves that could be split off and run there are proven where they
/// belong:
/// the refused declaration itself by `idx_fulltext_refused_on_pg` (E9), and "a declaration that
/// arrives
/// later on a live, fed view converges on the same table, online" by H5 (c) PG
/// (`idx_declared_later_online`, whose leg waits on the live relation's OID for exactly that).
#[test]
fn idx_later_declaration_on_a_table_with_fulltext() {
    scenario(
        "idx_later_declaration_on_a_table_with_fulltext",
        |ctx| async move {
            let spec = spec_of(&CASE_H3, None);
            let (db, mut eng, mut sc) = open(&ctx, "idx_h3_later", B, &spec, &[]).await?;
            settle(
                &mut eng,
                &mut sc,
                "H3-later",
                "entity_names",
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            // The FULLTEXT is there BEFORE the new declaration arrives: the shadow path built it, and
            // from here on it is what decides the clause of every later statement of this table. Read
            // off the target, the way every (c) assertion of this file reads an index set.
            let got = myf_idx(&mut sc, "entity_names").await?;
            ensure!(
                got.iter()
                    .any(|(n, _, _, k)| n == "ft_name" && k.eq_ignore_ascii_case("FULLTEXT")),
                "H3-later (a): `entity_names` must carry the declared `FULLTEXT` index `ft_name` \
                 before this case appends its second declaration — that is the state #332 is about, \
                 because on MariaDB it forbids `LOCK=NONE` for the table's later statements; the \
                 table reports {got:?}"
            );
            // (b) the view is being fed while the reconcile runs.
            exec(
                &mut sc,
                "UPDATE entities SET name = 'fed during the reconcile' WHERE id = 13",
            )
            .await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                std::slice::from_ref(&spec),
                "H3-later (b): before the declaration",
            )
            .await?;
            let snap = eng.snapshot();
            // (c)'s observable reads the binlog from here on, so it sees this case's DDL and not a
            // concurrent case's.
            let since = myf_binlog_pos(&mut sc).await?;
            let schema = scalar(&mut sc, "SELECT DATABASE()")
                .await?
                .with_context(|| "SELECT DATABASE() on the source")?;

            // (a) the user appends the follow-up statement to the same row's definition.
            append_statement(
                &mut sc,
                "entity_names",
                "CREATE INDEX i_name ON entity_names (name)",
            )
            .await?;
            let case = Case {
                id: "H3-later",
                tag: "idx_h3_later_live",
                ddl: B,
                view: "entity_names",
                select: SEL_NAMES,
                decls: own_strs(vec![
                    "CREATE FULLTEXT INDEX ft_name ON entity_names (name)",
                    "CREATE INDEX i_name ON entity_names (name)",
                ]),
                declared: own_decls(vec![
                    fulltext("ft_name", &["name"]),
                    decl("i_name", &["name"]),
                ]),
                err: own_strs(vec![]),
                pg: false,
            };
            let case: &'static Case = Box::leak(Box::new(case));
            check_myf(&mut eng, &mut sc, case, "source").await?;
            // (c) the rows the source took while the reconcile ran are in the view: the reconcile never
            // blocked the target's writers, and the view never left `ready`.
            verify(
                &ctx,
                &mut eng,
                &db,
                std::slice::from_ref(&spec),
                "H3-later (c): after the reconcile",
            )
            .await?;
            let row = settle(
                &mut eng,
                &mut sc,
                "H3-later",
                "entity_names",
                "source",
                "ready",
                Duration::from_secs(10),
            )
            .await?;
            ensure!(
            row.last_error.is_none(),
            "H3-later (c): the view reports last_error {:?} while staying `ready` — on MariaDB this \
             is the family's clause (`LOCK=NONE` on a table with a FULLTEXT) reaching the server",
            row.last_error,
        );
            let d = eng.snapshot().since(&snap);
            ensure!(
            d.full_rebuilds == 0,
            "H3-later (c): the reconcile rebuilt the view (full_rebuilds {}): the second index of a \
             table with a FULLTEXT is an online add, not a replacement",
            d.full_rebuilds,
        );
            // (c) the clause that reached the server, per product (#332).
            let is_mariadb = {
                let v = rows(&mut sc, "SELECT VERSION()").await?;
                v.first()
                    .and_then(|r| r.first().cloned().flatten())
                    .unwrap_or_default()
                    .to_ascii_lowercase()
                    .contains("mariadb")
            };
            let evs = myf_binlog_statements(&mut sc, &since, &schema).await?;
            let quoted = format!("`{schema}`.`entity_names`").to_ascii_lowercase();
            let adds: Vec<String> = evs
                .iter()
                .filter(|a| {
                    let a = a.to_ascii_lowercase();
                    a.contains("create") && a.contains("index") && a.contains(&quoted)
                })
                .cloned()
                .collect();
            let joined = adds.join("\n").to_ascii_lowercase();
            ensure!(
            !adds.is_empty(),
            "H3-later (c): the add of the second index never reached the server as a `CREATE INDEX` \
             of this table; the server binlogged these statements for `{schema}`: {evs:?}",
        );
            if is_mariadb {
                ensure!(
                joined.contains("algorithm=nocopy") && !joined.contains("lock=none"),
                "#332 (c): MariaDB refuses `LOCK=NONE` for ANY statement altering a table that carries \
                 a FULLTEXT index (online-ddl-research.md item 1), so the add of this table's second \
                 index must assert `ALGORITHM=NOCOPY` alone; it binlogged: {adds:?}"
            );
            } else {
                ensure!(
                joined.contains("algorithm=inplace") && joined.contains("lock=none"),
                "H3-later (c): MySQL and Percona assert their concurrent-DML clause whatever the table \
                 holds (their FULLTEXT restriction is on the FULLTEXT statement, which never reaches \
                 the live pass); the add binlogged: {adds:?}"
            );
            }
            // and the same table, never a replacement.
            let swaps: Vec<String> = evs
                .iter()
                .filter(|a| {
                    let a = a.to_ascii_lowercase();
                    (a.contains("create table") || a.contains("rename table"))
                        && a.contains("entity_names")
                })
                .cloned()
                .collect();
            ensure!(
            swaps.is_empty(),
            "H3-later (c): the reconcile replaced the live table instead of altering it online: \
             `CREATE TABLE`/`RENAME TABLE` in this case's binlog window: {swaps:?}",
        );
            eng.stop().await
        },
    );
}

const CASE_H4: Case = Case {
    id: "H4",
    tag: "idx_h4",
    ddl: B,
    view: "item_totals",
    select: SEL_TOTALS,
    decls: &["CREATE INDEX i_tot_ent ON item_totals (total, owner_id)"],
    declared: &[decl("i_tot_ent", &["total", "owner_id"])],
    err: &[],
    pg: true,
};

/// H4 — multi-column index, order significant. `happy · MYF · PG`
/// (a) H1's view + `CREATE INDEX i_tot_ent ON item_totals (total, owner_id);` (b) corpus `B`;
/// (c) `IDX = E ∪ { i_tot_ent (total, owner_id) non-unique }` asserted in `SEQ_IN_INDEX` order, so
/// `(owner_id, total)` fails the test; PG: `item_totals_i_tot_ent (total, owner_id)`.
#[test]
fn idx_multi_column_order_matters() {
    scenario("idx_multi_column_order_matters", |ctx| async move {
        case_both(&ctx, &CASE_H4).await
    });
}

const CASE_H6: Case = Case {
    id: "H6",
    tag: "idx_h6",
    ddl: B,
    view: "links",
    select: SEL_LINKS,
    decls: &["CREATE INDEX i_amount ON links (amount)"],
    declared: &[decl("i_amount", &["amount"])],
    err: &[],
    pg: true,
};

/// H6 — declared indexes coexist with the engine's own set. `happy · MYF · PG`
/// (a) the join view `links` of corpus `B` + `CREATE INDEX i_amount ON links (amount);` (b) corpus
/// `B`; (c) the engine's own keys **for this JOIN shape** — the join has `unit_unique = false`, so
/// `Layout::identity` is empty (src/mv.rs:421), `row_index` is `None` (src/target/mod.rs:788), and
/// `create_sql_marked` renders `KEY _lv_unit` with no PRIMARY (src/target/mysql.rs:113-118): the
/// engine set `E` here is `{_lv_unit}` plus the engine's other `_lv_*` keys. They are all still
/// there **plus** `i_amount (amount)` — dropping or renaming any `_lv_*` index is a
/// failure (the D9-literal-reading guard, Q2) — and the `_lv_*` invisible columns stay invisible
/// (src/target/mysql.rs:107-109).
#[test]
fn idx_coexist_with_engine_keys() {
    scenario("idx_coexist_with_engine_keys", |ctx| async move {
        let (_db, mut eng, mut sc) = open(&ctx, "idx_h6", B, &spec_of(&CASE_H6, None), &[]).await?;
        check_myf(&mut eng, &mut sc, &CASE_H6, "source").await?;
        let got = myf_idx(&mut sc, "links").await?;
        // (c) the engine set is unchanged. `links` is the JOIN `SEL_LINKS`, whose plan has
        // `unit_unique = false` → `row_index` `None` → `create_sql_marked` emits `KEY _lv_unit`
        // with no PRIMARY (src/target/mysql.rs:113-118): the engine's own key the upsert path
        // relies on for THIS shape is `_lv_unit`, so its surviving is the contract (deputy H6 fix
        // 2026-11-24 — the old `_lv_row`/`PRIMARY` assert asked for what no engine can emit for a
        // non-unit-unique view and could never pass; the declared half in `check_myf` is the real
        // red, this (c) half must not be a second, wrong-reason failure).
        ensure!(
            got.iter().any(|(n, _, _, _)| n == "_lv_unit"),
            "H6 (c): the engine's own unit key `_lv_unit` is gone — for the join view `links` \
             (unit_unique = false) `E` is `{{_lv_unit}}` (src/target/mysql.rs:113-118) and must be \
             unchanged: {got:?}",
        );
        ensure!(
            got.iter().any(|(n, _, _, _)| n.contains("_lv_")),
            "H6 (c): no `_lv_*` engine index is left on the view table: {got:?}",
        );
        let cols = rows(
            &mut sc,
            "SELECT COLUMN_NAME, EXTRA FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'links' AND COLUMN_NAME LIKE '\\_lv\\_%'",
        )
        .await?;
        for r in &cols {
            let extra = r.get(1).and_then(|x| x.clone()).unwrap_or_default();
            ensure!(
                extra.to_ascii_lowercase().contains("invisible"),
                "H6 (c): the engine column `{}` must stay INVISIBLE (src/target/mysql.rs:107-109), \
                 EXTRA is {extra:?}",
                r.first().and_then(|x| x.clone()).unwrap_or_default(),
            );
        }
        // …and a reader of the view still sees only what the view projects.
        let visible = rows(
            &mut sc,
            "SELECT COLUMN_NAME FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = 'links' \
             AND COLUMN_NAME NOT LIKE '\\_lv\\_%' ORDER BY ORDINAL_POSITION",
        )
        .await?;
        let visible: Vec<String> = visible
            .into_iter()
            .filter_map(|r| r.first().cloned().flatten())
            .collect();
        ensure!(
            eq_strs(&visible, &["id", "name", "amount"]),
            "H6 (c): the view's own columns changed: {visible:?}",
        );
        eng.stop().await?;
        // (c) the same coexistence on a PostgreSQL target, where the engine's own keys are the
        // `{table}_pkey` / `{table}_lv_*` relations of `src/target/postgres.rs` (E7's naming) and
        // there is no INVISIBLE column to keep invisible. What the leg keeps from MySQL's (c) is the
        // catalog's own answer: the declared key is on the table over its columns, every key the
        // engine names for this table is still there, nothing else is on the table, no build was
        // left INVALID, and a reader of the view still sees exactly the three columns it projects
        // (`pg::columns` drops the `_lv_*` columns, which are visible on a PG target — D6).
        with_pg(
            &ctx,
            &CASE_H6,
            Some("pg"),
            &[],
            |client, schema, mut eng, mut sc| async move {
                settle(&mut eng, &mut sc, "H6", "links", "pg", "ready", t_ready()).await?;
                let got = pg_wait_idx_where(
                    &mut eng,
                    &client,
                    "H6",
                    &schema,
                    "links",
                    t_ready(),
                    |got| pg_has(got, &["amount"], false).is_some(),
                )
                .await?;
                expect_idx("H6", "links", &got, CASE_H6.declared)?;
                let keys: Vec<&String> = got
                    .iter()
                    .map(|(n, ..)| n)
                    .filter(|n| engine_key(n))
                    .collect();
                ensure!(
                    !keys.is_empty() && keys.iter().all(|n| n.starts_with("links")),
                    "H6 (c) PG: the engine's own keys of `links` are not all there: {got:?} (the \
                     engine names them `links_pkey` and `links_lv_*`, src/target/postgres.rs; the \
                     declared index belongs beside them, never in place of one)",
                );
                ensure!(
                    pg_invalid(&client, &schema, "links").await?.is_empty(),
                    "H6 (c) PG: a converged declared set left an INVALID index behind: {:?}",
                    pg_invalid(&client, &schema, "links").await?
                );
                let cols: Vec<String> = pg::columns(&client, &schema, "links")
                    .await?
                    .into_iter()
                    .map(|c| c.name)
                    .collect();
                ensure!(
                    eq_strs(&cols, &["id", "name", "amount"]),
                    "H6 (c) PG: the view's own columns changed on the target: {cols:?}",
                );
                eng.stop().await
            },
        )
        .await
    });
}

/// H5 — declared **later**, on a live view, reconciled online (D6, D9). `happy · MYF · PG`
/// (a) the row is created without the index and reaches `ready` with the rows verified; then the
/// user appends `CREATE INDEX i_total ON item_totals (total);` to the same row's definition.
/// (b) corpus `B`, with 3 further `items` rows through the binlog so the view is being fed while
/// the reconcile runs. (c) the **same** table (never a replacement) ends as `IDX = E ∪ { i_total
/// (total) }`, `SELECT` results and row count unchanged across the reconcile,
/// `_lazyview_state.state` stays `ready`, no full-rebuild counter movement (the metric gate of
/// tests/regressions/availability.rs:165-172). The reconcile is the standard online statement,
/// `CREATE INDEX … ON t (parts) ALGORITHM=INPLACE LOCK=NONE` on MySQL/Percona and the same statement
/// with `ALGORITHM=NOCOPY` on MariaDB (whose server takes no `LOCK=NONE` at all for a table that
/// carries a `FULLTEXT`), `CREATE INDEX CONCURRENTLY` on PostgreSQL (online-ddl-research.md item 2 —
/// the clause is an assertion, not an optimization).
#[test]
fn idx_declared_later_online() {
    scenario("idx_declared_later_online", |ctx| async move {
        let spec = ViewSpec::new("item_totals", Kind::Incremental, SEL_TOTALS);
        let (db, mut eng, mut sc) = open(&ctx, "idx_h5", B, &spec, &[]).await?;
        settle(
            &mut eng,
            &mut sc,
            "H5",
            "item_totals",
            "source",
            "ready",
            t_ready(),
        )
        .await?;
        // (b) the view is being fed while the reconcile runs.
        exec(
            &mut sc,
            "INSERT INTO items VALUES (6,1,1.00),(7,2,2.00),(8,3,3.00)",
        )
        .await?;
        verify(
            &ctx,
            &mut eng,
            &db,
            std::slice::from_ref(&spec),
            "H5 (b): before the declaration",
        )
        .await?;
        let before = myf_idx(&mut sc, "item_totals").await?;
        let snap = eng.snapshot();
        // (c)'s observable reads the binlog from here on, so it sees this case's DDL and not a
        // concurrent case's (`--test-threads=2`, and `item_totals` is a name several cases share).
        let since = myf_binlog_pos(&mut sc).await?;
        let schema = scalar(&mut sc, "SELECT DATABASE()")
            .await?
            .with_context(|| "SELECT DATABASE() on the source")?;

        // (a) the user appends the follow-up statement to the same row's definition.
        append_statement(
            &mut sc,
            "item_totals",
            "CREATE INDEX i_total ON item_totals (total)",
        )
        .await?;
        let case = Case {
            id: "H5",
            tag: "idx_h5_live",
            ddl: B,
            view: "item_totals",
            select: SEL_TOTALS,
            decls: own_strs(vec!["CREATE INDEX i_total ON item_totals (total)"]),
            declared: own_decls(vec![decl("i_total", &["total"])]),
            err: own_strs(vec![]),
            pg: false,
        };
        let case: &'static Case = Box::leak(Box::new(case));
        check_myf(&mut eng, &mut sc, case, "source").await?;

        // (c) the same table, never a replacement — asserted from this case's own binlog window, in
        // the same read as the online clause below (a replaced table leaves a
        // `CREATE TABLE …__lv_new` + `RENAME TABLE` there; `target::shadow_name`/`old_name`).
        // (c) row count and results unchanged, state still `ready`.
        verify(
            &ctx,
            &mut eng,
            &db,
            std::slice::from_ref(&spec),
            "H5 (c): after the reconcile",
        )
        .await?;
        let row = settle(
            &mut eng,
            &mut sc,
            "H5",
            "item_totals",
            "source",
            "ready",
            Duration::from_secs(10),
        )
        .await?;
        ensure!(
            row.last_error.is_none(),
            "H5 (c): the reconciled view reports last_error {:?} while staying `ready`",
            row.last_error,
        );
        // (c) no full rebuild: the online path, not a repopulate.
        let d = eng.snapshot().since(&snap);
        ensure!(
            d.full_rebuilds == 0,
            "H5 (c): the reconcile rebuilt the view (full_rebuilds {}): the metric gate of \
             tests/regressions/availability.rs:165-172 says index DDL must not move it",
            d.full_rebuilds,
        );
        // (c) the per-flavor online clause really reached the server
        // (online-ddl-research.md item 2: emit ALGORITHM/LOCK explicitly — they are assertions).
        let is_mariadb = {
            let v = rows(&mut sc, "SELECT VERSION()").await?;
            v.first()
                .and_then(|r| r.first().cloned().flatten())
                .unwrap_or_default()
                .to_ascii_lowercase()
                .contains("mariadb")
        };
        let evs = myf_binlog_statements(&mut sc, &since, &schema).await?;
        let quoted = format!("`{schema}`.`item_totals`").to_ascii_lowercase();
        // The add is the standard statement, per owner ruling msg_0603b675b361: `CREATE [UNIQUE|
        // FULLTEXT] INDEX name ON t (parts)` with the product's online clause, and `DROP INDEX n ON t`
        // with MySQL's clause (MariaDB's `DROP INDEX` grammar has no ALGORITHM/LOCK, so there the drop
        // is the `ALTER TABLE … DROP INDEX` list it is mapped to).
        let adds: Vec<String> = evs
            .iter()
            .filter(|a| {
                let a = a.to_ascii_lowercase();
                a.contains("create") && a.contains("index") && a.contains(&quoted)
            })
            .cloned()
            .collect();
        let joined = adds.join("\n").to_ascii_lowercase();
        ensure!(
            adds.iter().any(|a| {
                let a = a.to_ascii_lowercase();
                a.contains("algorithm=nocopy") || a.contains("algorithm=inplace")
            }) && joined.contains("lock=none"),
            "H5 (c): no online clause reached the server{}: expected a \
             `CREATE INDEX … ON {schema}`.`item_totals` (…) ALGORITHM=INPLACE, LOCK=NONE` (MariaDB \
             answers NOCOPY); the server binlogged these statements for `{schema}`: {evs:?}",
            if is_mariadb { " (MariaDB)" } else { "" },
        );
        // And the form it replaced is gone: `ALTER TABLE … ADD INDEX` is MySQL's alias for the same
        // statement, and the ruling says the standard one (one index per statement, which is also what
        // MariaDB's one-FULLTEXT-at-a-time rule requires).
        let legacy: Vec<String> = evs
            .iter()
            .filter(|a| {
                let a = a.to_ascii_lowercase();
                a.contains("alter table") && a.contains(&quoted) && a.contains("add index")
            })
            .cloned()
            .collect();
        ensure!(
            legacy.is_empty(),
            "H5 (c): the declared-index add went out as `ALTER TABLE … ADD INDEX` instead of the \
             standard `CREATE INDEX`: {legacy:?}",
        );
        // (c) and the live table was ALTERed, never rebuilt and swapped in: the shapes that replace
        // a table (`target::shadow_name` + `target::old_name`, or an `ALGORITHM=COPY` rebuild, which
        // the clauses above cannot produce — they are assertions, a server that would copy refuses)
        // each leave a `CREATE TABLE`/`RENAME TABLE` for the view in this same window.
        let swaps: Vec<String> = evs
            .iter()
            .filter(|a| {
                let a = a.to_ascii_lowercase();
                (a.contains("create table") || a.contains("rename table"))
                    && a.contains("item_totals")
            })
            .cloned()
            .collect();
        ensure!(
            swaps.is_empty(),
            "H5 (c): the reconcile replaced the live table instead of altering it online: \
             `CREATE TABLE`/`RENAME TABLE` for the view in this case's binlog window: {swaps:?}",
        );
        // The engine set E is untouched by the reconcile.
        for (n, cols, uniq, kind) in &before {
            ensure!(
                myf_idx(&mut sc, "item_totals")
                    .await?
                    .iter()
                    .any(|(n2, c2, u2, k2)| n2 == n && c2 == cols && u2 == uniq && k2 == kind),
                "H5 (c): the reconcile changed the engine key `{n}`",
            );
        }
        eng.stop().await?;
        // (c) the same expectation on a PostgreSQL target. The leg holds to what (c) owes the target
        // family and leaves the binlog to the leg above: PostgreSQL answers no `ALGORITHM=`/`LOCK=`
        // clause at all — its online statement is `CREATE INDEX CONCURRENTLY`, which
        // `converge_declarations` (src/target/postgres.rs) renders and whose failure shape (the `INVALID` index a killed
        // or refused concurrent build leaves) `idx_pg_concurrently_invalid_swept` pins. What is
        // proved here is the other half of (c) — **the same table, never a replacement**: the live
        // relation's OID is the witness, because a swap renames a new relation under the live name
        // (`pg_table_oid`, the same witness the PG hand-made case uses), and the declared set
        // converged while the view stayed `ready` with no `last_error`, on a view that is being fed.
        with_pg(
            &ctx,
            &CASE_H5_LIVE,
            Some("pg"),
            &[],
            |client, schema, mut eng, mut sc| async move {
                settle(
                    &mut eng,
                    &mut sc,
                    "H5",
                    "item_totals",
                    "pg",
                    "ready",
                    t_ready(),
                )
                .await?;
                // (b) the view is being fed while the reconcile runs.
                exec(&mut sc, "INSERT INTO items VALUES (61,4,4.00)").await?;
                let live = pg_table_oid(&client, &schema, "item_totals").await?;
                let keys = pg_idx(&client, &schema, "item_totals").await?;
                let snap = eng.snapshot();
                // (a) the user appends the follow-up statement to the same row's definition.
                append_statement(
                    &mut sc,
                    "item_totals",
                    "CREATE INDEX i_total ON item_totals (total)",
                )
                .await?;
                // (c) the declared key arrives, over its column, non-unique and VALID; the engine's
                // own keys of the table are the only other things on it.
                let got = pg_wait_idx_where(
                    &mut eng,
                    &client,
                    "H5",
                    &schema,
                    "item_totals",
                    t_ready(),
                    |g| pg_has(g, &["total"], false).is_some(),
                )
                .await?;
                expect_idx("H5", "item_totals", &got, CASE_H5_LIVE.declared)?;
                let extra: Vec<String> = got
                    .iter()
                    .map(|(n, ..)| n.clone())
                    .filter(|n| !engine_key(n) && n != "i_total")
                    .collect();
                ensure!(
                    extra.is_empty(),
                    "H5 (c) PG: the reconcile added `{}` to a table owed only `i_total`: {got:?}",
                    extra.join("`, `"),
                );
                for (n, cols, uniq, kind) in &keys {
                    ensure!(
                        got.iter().any(|(n2, c2, u2, k2)| n2 == n
                            && c2 == cols
                            && u2 == uniq
                            && k2 == kind),
                        "H5 (c) PG: the reconcile changed the engine key `{n}` of the target table",
                    );
                }
                // (c) the same table, never a replacement: the live name still points at the relation
                // that stood here before the declaration, and nothing was left INVALID by the build.
                let now = pg_table_oid(&client, &schema, "item_totals").await?;
                ensure!(
                    now == live,
                    "H5 (c) PG: the online reconcile replaced the table instead of altering it \
                     (the live name moved from relation {live} to {now})",
                );
                ensure!(
                    pg_invalid(&client, &schema, "item_totals")
                        .await?
                        .is_empty(),
                    "H5 (c) PG: the converged declaration left an INVALID index behind: {:?}",
                    pg_invalid(&client, &schema, "item_totals").await?
                );
                // (c) no full rebuild, and the row is still `ready` with nothing to say.
                let d = eng.snapshot().since(&snap);
                ensure!(
                    d.full_rebuilds == 0,
                    "H5 (c) PG: the reconcile rebuilt the view on the target ({})",
                    d.full_rebuilds,
                );
                let row = settle(
                    &mut eng,
                    &mut sc,
                    "H5",
                    "item_totals",
                    "pg",
                    "ready",
                    Duration::from_secs(10),
                )
                .await?;
                ensure!(
                    row.last_error.is_none(),
                    "H5 (c) PG: the reconciled view reports last_error {:?} while staying `ready`",
                    row.last_error,
                );
                // (c) and the flush served the row written while the build ran: the target holds one
                // row per group of the source, the same groups the oracle groups.
                let want = rows(
                    &mut sc,
                    "SELECT owner_id FROM items GROUP BY owner_id ORDER BY owner_id",
                )
                .await?
                .into_iter()
                .map(|r| vec![r.first().and_then(|v| v.clone()).unwrap_or_default()])
                .collect::<Vec<Vec<String>>>();
                pg_wait_rows(
                    &mut eng,
                    &client,
                    "H5",
                    &schema,
                    "item_totals",
                    &["owner_id"],
                    &want,
                )
                .await?;
                eng.stop().await
            },
        )
        .await
    });
}

/// H5's (a) script as the PostgreSQL leg runs it: the view is created WITHOUT the declaration and
/// the statement is appended to the live row, which is the case's whole subject. Its own tag, so
/// the
/// leg's source schema and PG schema cannot meet the MySQL leg's.
const CASE_H5_LIVE: Case = Case {
    id: "H5",
    tag: "idx_h5_pg",
    ddl: B,
    view: "item_totals",
    select: SEL_TOTALS,
    decls: &[],
    declared: &[decl("i_total", &["total"])],
    err: &[],
    pg: true,
};

/// H7 — one view, several targets, one declared set (D2 destination-only).
/// `happy · MYF + PG (fan-out) · MYF + MYF (two schemas)`
/// (a) the `links` view of H6 with `targets = 'source,mysql2,pg'` + `CREATE INDEX i_amount ON
/// links (amount);` and `CREATE INDEX i_id_name ON links (id, name);` (b) corpus `B` on the
/// source; (c) every target's own table carries `E ∪ { i_amount (amount), i_id_name (id, name) }`.
/// On the PostgreSQL seat the physical names follow the engine's naming rule
/// (`Engine::decl_naming`, the same `{table}_{suffix}` form `create_index` uses for the engine's own
/// keys): a name this seat's single view declares keeps the declared spelling, and the `{view}_`
/// prefix appears when a second view of the same schema declares the same name — that collision is
/// E7 (c)'s subject, not this case's. A target that is down does not block the others (the fan-out
/// rule tests/targets.rs already asserts).
///
/// The view declares `pg` only when the cell publishes a PostgreSQL target (`b,pg,down`), and
/// `b,down` otherwise: a cell without one (shard D) runs the MySQL-family fan-out, and CI's
/// `indexes (postgres target)` step runs the PostgreSQL seat. Declaring `pg` unconditionally put
/// the view in `error` ("unknown target `pg`") in every cell without a PostgreSQL server.
///
/// CASE fix (deputy H7, 2026-11-24): (id, name) is **not** unique in corpus `B` — `items`
/// (1,1,10.50) and (2,1,20.25) both carry `owner_id = 1`, so `SEL_LINKS` projects `(1, 'alpha')`
/// twice and a `UNIQUE` over (id, name) is refused by the server (`ERROR 1062 '1-alpha'`, verified
/// at the `lvt_idx_*` engine logs on both flavors): a UNIQUE the seed violates cannot be built by
/// anyone. The declared pair is therefore a plain key, which keeps this case a test of *fan-out
/// convergence* over the declared set — its real subject — rather than of uniqueness (E12 owns the
/// violated-UNIQUE path); the corpus stays the pinned `B`, nothing in the seed is changed.
#[test]
fn idx_fanout_all_targets_converge() {
    scenario_multi("idx_fanout_all_targets_converge", 2, |ctx| async move {
        let src = ctx.new_db("idx_h7_src").await?;
        let mut c = src.conn().await?;
        exec_all(&mut c, B).await?;
        ensure_lazyview_table(&mut c).await?;
        let tb = ctx.new_db_on(1, "idx_h7_b").await?;
        // The PostgreSQL seat, when one is published; the `down` seat is a closed port either way.
        let pgdb = match pg::pg_target_or_note(&ctx, "H7", "indexes (postgres target)") {
            Some(server) => {
                let pgdb = pg::new_pg_db(&server, "idx_h7_pg").await?;
                pg::leg_ran(&ctx.test, "H7", &server);
                Some(pgdb)
            }
            None => None,
        };
        // One seat list is both the view's `targets` and the engine's `LAZYVIEW_TARGETS`: the view
        // names a target only when this cell publishes it (`with_pg`'s rule). A view naming a
        // target the engine does not know is refused as a configuration error, so a `pg` the cell
        // has no server for would put the view in `error` before any index is declared.
        let mut seats: Vec<(&str, &str)> = vec![("b", &tb.dsn)];
        if let Some(p) = pgdb.as_ref() {
            seats.push(("pg", &p.dsn));
        }
        seats.push(("down", "mysql://lv:lv@127.0.0.1:1/nowhere"));
        let names: Vec<&str> = seats.iter().map(|s| s.0).collect();
        let mut spec =
            ViewSpec::new("links", Kind::Incremental, SEL_LINKS).with_targets(&names.join(","));
        spec.definition = script(
            "links",
            SEL_LINKS,
            &[
                "CREATE INDEX i_amount ON links (amount)",
                "CREATE INDEX i_id_name ON links (id, name)",
            ],
        );
        add_views(&mut c, std::slice::from_ref(&spec)).await?;
        let env = target_env(&seats);
        let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
        // (c) the MySQL-family seat converges to the declared set, and the unreachable target does
        // not block it (the fan-out rule tests/targets.rs already asserts).
        settle(&mut eng, &mut c, "H7", "links", "b", "ready", t_ready()).await?;
        let mut cc = tb.conn().await?;
        // The fan-out seat's set arrives on the same async pass as every other declaration's, so
        // it is waited for rather than sampled once: see [`wait_myf_idx`].
        let (got, _) = wait_myf_idx(
            &mut eng,
            &mut cc,
            "H7",
            "links",
            "b",
            H7_DECLARED,
            t_ready(),
        )
        .await?;
        expect_idx("H7", "links", &got, H7_DECLARED)?;
        if let Some(e) = eng.exited() {
            bail!("H7 (c): the engine died while one target was unreachable: {e:?}");
        }
        drop(cc);
        // (c) the PostgreSQL seat of the same view: physical names `<view>_<name>`
        // (src/target/postgres.rs:754-762).
        if let Some(pgdb) = pgdb.as_ref() {
            eng.stop().await?;
            let mut c2 = src.conn().await?;
            drop_definition(&mut c2, "links").await?;
            let mut pg_spec = spec.clone();
            pg_spec.targets = Some("pg".to_string());
            add_views(&mut c2, std::slice::from_ref(&pg_spec)).await?;
            let mut eng2 = ctx.start_engine(&src, &ov_refs(&target_env(&[("pg", &pgdb.dsn)])))?;
            settle(&mut eng2, &mut c2, "H7", "links", "pg", "ready", t_ready()).await?;
            let client = pg::connect(&pgdb.dsn).await?;
            // The PostgreSQL seat converges on the same async pass, so the set is waited for
            // ([`wait_myf_idx`]'s rule, applied to `pg_idx`): the state row says `ready` while the
            // pass is still owed, and a single read of the set loses that race.
            let deadline = std::time::Instant::now() + t_ready();
            let rows = loop {
                eng2.check_alive()?;
                let rows = pg_idx(&client, &pgdb.schema, "links").await?;
                if expect_idx("H7", "links", &rows, H7_DECLARED).is_ok() {
                    break rows;
                }
                ensure!(
                    std::time::Instant::now() < deadline,
                    "H7 (c) PG: the PostgreSQL seat never converged to E ∪ declared within {:?}: \
                     the table carries {rows:?}",
                    t_ready(),
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            // The physical spelling of THIS seat's indexes is the engine's PostgreSQL naming rule
            // (`Engine::decl_naming`): PostgreSQL names indexes per schema, so a name only this
            // view declares keeps the spelling the user wrote, and a name a second view of the same
            // schema also declares carries the `{view}_` prefix. This seat holds one view alone in
            // its schema, so the declared spelling is what must be on the table — exactly what H1
            // and H2 (c) PG read back, and the two expectations could never both hold otherwise. The
            // prefixed half of the rule is covered too, by the case that can produce a collision:
            // E7 (c) PG puts `i_total` under two views of one schema and asserts both survive with
            // their own columns and no 42P07.
            for d in H7_DECLARED {
                ensure!(
                    rows.iter().any(|(n, ..)| n == d.name),
                    "H7 (c) PG: the seat of a view alone in its schema must carry `{}` as declared \
                     (a name no other view of the schema declares is not renamed); it carries \
                     {rows:?}",
                    d.name,
                );
            }
            drop(client);
            eng2.stop().await?;
            pg::drop_dbs(std::slice::from_ref(pgdb)).await.ok();
        } else {
            eng.stop().await?;
        }
        Ok(())
    });
}

const H7_DECLARED: &[Decl] = &[
    decl("i_amount", &["amount"]),
    decl("i_id_name", &["id", "name"]),
];

/// H9 — the same declaration the dump way: `ALTER TABLE <view> ADD [UNIQUE|FULLTEXT] {INDEX|KEY}
/// <name> (cols)`. `happy · MYF · PG` (owner's ruling of 2026-12-03: "we should support reading
/// alter table statement"; lv-super's binding: READING is an accepted input spelling, what lazyview
/// RUNS on the target is unchanged — it is still one `CREATE INDEX` per declaration).
/// (a) H1's view with its index declared as `ALTER TABLE item_totals ADD INDEX i_total (total);`
/// plus one statement carrying two comma-separated clauses, `ADD UNIQUE KEY u_owner (owner_id),
/// ADD INDEX i_n (n);` (the shape `mysqldump` writes); (b) corpus `B`, no writes; (c) the view
/// table carries exactly `E ∪ { i_total (total), i_n (n) }` — the same set the `CREATE INDEX`
/// spelling of these two gives (H1, H2) — and the view is `ready` with no failed declaration.
///
/// `u_owner (owner_id)` is in the script and NOT on the table, on purpose: `owner_id` is this view's
/// whole key, and a `UNIQUE` over exactly the key forbids nothing the key does not already forbid, so
/// lazyview records it as satisfied by the key instead of building a second copy of it (owner ruling of
/// 2026-12-03, rule (d)). The declaration is still the statement's own clause, so its spelling is still
/// what this case tests; that it is reported as covered is what the (c) below asserts.
#[test]
fn idx_declared_with_alter_spelling() {
    scenario("idx_declared_with_alter_spelling", |ctx| async move {
        case_both(&ctx, &CASE_H9).await?;
        // (c) ONE statement carrying all four kinds of clause the owner's ruling of 2026-12-03
        // distinguishes, so the four answers cannot be confused with each other or attributed to a
        // different statement:
        //   ADD INDEX i_total (total)                      → built online, as always;
        //   ADD CONSTRAINT pk_owner PRIMARY KEY (owner_id)  → a declared key the table already is:
        //                                                     rule (a), nothing is done for it;
        //   ADD UNIQUE KEY u_owner (owner_id)               → over exactly that key: rule (d), covered
        //                                                     by it and never created;
        //   DROP PRIMARY KEY                               → the clause that IS still read and
        //                                                     ignored: one WARN, no failure (the key of
        //                                                     a managed table always stands).
        // The ignored clause says one WARN and costs nothing: the index clauses are applied, and
        // neither the key nor the covered declaration records a failure or takes an ERROR line.
        let case = Box::leak(Box::new(Case {
            id: "H9",
            tag: "idx_h9_ign",
            decls: Box::leak(Box::new([
                "ALTER TABLE item_totals ADD INDEX i_total (total), \
                 ADD CONSTRAINT pk_owner PRIMARY KEY (owner_id), \
                 ADD UNIQUE KEY u_owner (owner_id), DROP PRIMARY KEY",
            ])),
            declared: own_decls(vec![decl("i_total", &["total"])]),
            err: &[],
            pg: false,
            ..CASE_H9
        }));
        let (db, mut eng, mut sc) = open(&ctx, "idx_h9_ign", B, &spec_of(case, None), &[]).await?;
        check_myf(&mut eng, &mut sc, case, "source").await?;
        let rec = failed_record(&mut sc, "item_totals", "source").await?;
        ensure!(
            rec.is_empty(),
            "H9 (c): an ignored clause writes no failed record, and neither a key the table already \
             is nor a declaration that key covers is a failure — \
             `_lazyview_state.failed_indexes` of `item_totals` holds {rec:?}",
        );
        let log = std::fs::read_to_string(&eng.log_path)?;
        let said: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("ADD CONSTRAINT pk_owner PRIMARY KEY"))
            .collect();
        ensure!(
            said.iter().all(|l| !l.contains("ERROR")),
            "H9 (c): a key the table already is must not be an error: {said:?}",
        );
        ensure!(
            said.iter().all(|l| !l.contains("not implemented yet")),
            "H9 (c): `ADD … PRIMARY KEY` became a declaration (owner ruling of 2026-12-03), so it is \
             never an ignored clause and never says `not implemented yet`: {said:?}",
        );
        let noisy: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("DROP PRIMARY KEY"))
            .collect();
        ensure!(
            noisy.iter().all(|l| !l.contains("ERROR")),
            "H9 (c): dropping the key is read and ignored, never an ERROR: {noisy:?}",
        );
        let n = warn_lines(&eng.log_path, "not implemented yet: DROP PRIMARY KEY")?;
        ensure!(
            n == 1,
            "H9 (c): the clause that is still read and ignored is ONE `not implemented yet` WARN, it \
             is {n}: {noisy:?}",
        );
        // And the two answers the key gives are the ones `/stats` reports: the declared key as the key
        // the table is, under the name the operator wrote, and `u_owner` as satisfied by it rather than
        // as an index the view runs without. Read off the reconcile pass's own record, so the wait is
        // for that pass and not for a pause (no fixed sleep).
        let deadline = std::time::Instant::now() + t_ready();
        loop {
            eng.check_alive()?;
            let st = eng.stats_of(&db, "item_totals")?;
            let covered: Vec<(String, Vec<String>, bool)> = st
                .covered_keys
                .iter()
                .map(|k| (k.name.clone(), k.columns.clone(), k.primary))
                .collect();
            let key_said = covered
                .iter()
                .any(|(n, c, p)| n == "pk_owner" && c == &vec!["owner_id".to_string()] && *p);
            let covers = covered
                .iter()
                .any(|(n, c, p)| n == "u_owner" && c == &vec!["owner_id".to_string()] && !*p);
            if key_said && covers && st.pending_indexes.is_empty() && st.failed_indexes.is_empty() {
                break;
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "H9 (c): `/stats` never said the declared key is the key the table is (`pk_owner`) and \
                 that the declaration over exactly it is satisfied by it (`u_owner`), with nothing owed \
                 and nothing refused: covered {covered:?}, pending {:?}, failed {:?}",
                st.pending_indexes,
                st.failed_indexes
            );
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
        drop(db);
        eng.stop().await
    });
}

const CASE_H9: Case = Case {
    id: "H9",
    tag: "idx_h9",
    ddl: B,
    view: "item_totals",
    select: SEL_TOTALS,
    decls: &[
        "ALTER TABLE item_totals ADD INDEX i_total (total)",
        "ALTER TABLE item_totals ADD UNIQUE KEY u_owner (owner_id), ADD INDEX i_n (n)",
    ],
    declared: &[decl("i_total", &["total"]), decl("i_n", &["n"])],
    err: &[],
    pg: true,
};

// ---------------------------------------------------------------------------------------------
// PART 2 — WEIRD EDGE CASES (E1-E12)
// ---------------------------------------------------------------------------------------------

/// Replaces the whole `definition` of a view (the user editing the row the way docs/views.md
/// documents: an UPDATE on `_lazyview`). The row is addressed by `_lazyview.id`: see [`def_id`].
async fn set_definition(c: &mut Conn, view: &str, def: &str) -> Result<()> {
    let id = def_id(c, view).await?;
    exec(
        c,
        &format!(
            "UPDATE _lazyview SET definition = {} WHERE id = {id}",
            q(def)
        ),
    )
    .await
}

/// Removes `view`'s definition row (the management user deleting a view). Addressed by
/// `_lazyview.id`: see [`def_id`].
async fn drop_definition(c: &mut Conn, view: &str) -> Result<()> {
    let id = def_id(c, view).await?;
    exec(c, &format!("DELETE FROM _lazyview WHERE id = {id}")).await
}

/// Touches `view`'s definition row without changing its text: the reload must re-read the row and
/// re-applies nothing when the shape already matches (E2 (c)). Addressed by `_lazyview.id`:
/// see [`def_id`].
async fn touch_definition(c: &mut Conn, view: &str) -> Result<()> {
    let id = def_id(c, view).await?;
    exec(
        c,
        &format!("UPDATE _lazyview SET updated_at = CURRENT_TIMESTAMP WHERE id = {id}"),
    )
    .await
}

const CASE_E1_NEW: &str = "CREATE INDEX i_total ON item_totals (n)";

/// E1 — an index of the same name already exists on the view table, with different columns.
/// `edge · MYF · PG`
/// (a) H1's script, but the declaration is `CREATE INDEX i_total ON item_totals (n);`; (b) corpus
/// `B`, and the live view table already carries `KEY i_total (total)` (an earlier declaration — the
/// real shape of the brief's "same name via create_table_like", corrected by facts.md: no
/// `CREATE TABLE … LIKE` exists); (c) converges to `IDX = E ∪ { i_total (n) }`, and no error 1061
/// (MYF, duplicate key name) / 42P07 (PG, relation exists) reaches the user — the engine may drop
/// and re-create freely (D7/D9: no ownership check, no report-only).
#[test]
fn idx_reconciles_same_name_different_columns() {
    scenario(
        "idx_reconciles_same_name_different_columns",
        |ctx| async move {
            let (_db, mut eng, mut sc) =
                open(&ctx, "idx_e1", B, &spec_of(&CASE_H1, None), &[]).await?;
            settle(
                &mut eng,
                &mut sc,
                "E1",
                "item_totals",
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            // (b) the live view table already carries `KEY i_total (total)`.
            expect_idx(
                "E1",
                "item_totals",
                &myf_idx(&mut sc, "item_totals").await?,
                CASE_H1.declared,
            )?;
            // (a) the declaration now says `(n)`.
            set_definition(
                &mut sc,
                "item_totals",
                &script("item_totals", SEL_TOTALS, &[CASE_E1_NEW]),
            )
            .await?;
            let c = Case {
                id: "E1",
                tag: "idx_e1",
                ddl: B,
                view: "item_totals",
                select: SEL_TOTALS,
                decls: own_strs(vec![CASE_E1_NEW]),
                declared: own_decls(vec![decl("i_total", &["n"])]),
                err: own_strs(vec![]),
                pg: false,
            };
            let c: &'static Case = Box::leak(Box::new(c));
            check_myf(&mut eng, &mut sc, c, "source").await?;
            // (c) the duplicate-key error never reaches the user.
            let row = settle(
                &mut eng,
                &mut sc,
                "E1",
                "item_totals",
                "source",
                "ready",
                Duration::from_secs(10),
            )
            .await?;
            let err = row.last_error.clone().unwrap_or_default();
            ensure!(
                !carries_server_error(&err, "1061")
                    && !err.to_ascii_lowercase().contains("duplicate key name"),
                "E1 (c): error 1061 reached the user: {err:?}",
            );
            eng.stop().await?;
            // (c) the same on a PostgreSQL target, where the collision is the sharper one: names are
            // schema-wide there, so the pass must DROP the operator-shaped `i_total` and re-CREATE it
            // under the same name — and PostgreSQL's answer to the second statement, 42P07 (`relation
            // "i_total" already exists`), is the error this leg's (c) must never let reach the user,
            // exactly as 1061 is the MySQL family's. What the leg reads is the catalog: the key the
            // table ends with is the one the NEW declaration names, it is VALID, nothing else of the
            // operator's or of the old shape is on the table, and nothing was recorded as failed.
            with_pg(
                &ctx,
                &CASE_E1_PG,
                Some("pg"),
                &[],
                |client, schema, mut eng, mut sc| async move {
                    settle(
                        &mut eng,
                        &mut sc,
                        "E1",
                        "item_totals",
                        "pg",
                        "ready",
                        t_ready(),
                    )
                    .await?;
                    // (b) the live table carries `i_total (total)` — the shape the old declaration gave.
                    let before = pg_wait_idx_where(
                        &mut eng,
                        &client,
                        "E1",
                        &schema,
                        "item_totals",
                        t_ready(),
                        |g| pg_has(g, &["total"], false).is_some(),
                    )
                    .await?;
                    expect_idx("E1", "item_totals", &before, CASE_H1.declared)?;
                    // (a) the declaration now says `(n)`.
                    set_definition(
                        &mut sc,
                        "item_totals",
                        &script("item_totals", SEL_TOTALS, &[CASE_E1_NEW]),
                    )
                    .await?;
                    let got = pg_wait_idx_where(
                        &mut eng,
                        &client,
                        "E1",
                        &schema,
                        "item_totals",
                        t_ready(),
                        |g| {
                            pg_has(g, &["n"], false).is_some()
                                && pg_has(g, &["total"], false).is_none()
                        },
                    )
                    .await?;
                    let declared = own_decls(vec![decl("i_total", &["n"])]);
                    expect_idx("E1", "item_totals", &got, declared)?;
                    let extra: Vec<String> = got
                        .iter()
                        .map(|(n, ..)| n.clone())
                        .filter(|n| !engine_key(n) && n != "i_total")
                        .collect();
                    ensure!(
                        extra.is_empty(),
                        "E1 (c) PG: the re-key left `{}` beside the re-created `i_total` — the old \
                         shape and the new one cannot both be on the table under one name: {got:?}",
                        extra.join("`, `"),
                    );
                    ensure!(
                        pg_invalid(&client, &schema, "item_totals")
                            .await?
                            .is_empty(),
                        "E1 (c) PG: the re-key left an INVALID index behind: {:?}",
                        pg_invalid(&client, &schema, "item_totals").await?
                    );
                    // (c) no 42P07, and no failed record: the engine dropped and re-created freely.
                    let row = settle(
                        &mut eng,
                        &mut sc,
                        "E1",
                        "item_totals",
                        "pg",
                        "ready",
                        Duration::from_secs(10),
                    )
                    .await?;
                    let err = row.last_error.clone().unwrap_or_default();
                    ensure!(
                        !carries_server_error(&err, "42P07")
                            && !err.to_ascii_lowercase().contains("already exists"),
                        "E1 (c) PG: PostgreSQL's 42P07 reached the user: {err:?}",
                    );
                    let rec = failed_record(&mut sc, "item_totals", "pg").await?;
                    ensure!(
                        rec.is_empty(),
                        "E1 (c) PG: re-keying an index the same name covers is not a failed \
                         declaration: {rec:?}",
                    );
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// E1's (a) script for the PostgreSQL leg: H1's declaration first, `(n)` from the (a) edit. Its own
/// tag, so the leg's schemas cannot meet the MySQL leg's.
const CASE_E1_PG: Case = Case {
    id: "E1",
    tag: "idx_e1_pg",
    ddl: B,
    view: "item_totals",
    select: SEL_TOTALS,
    decls: &["CREATE INDEX i_total ON item_totals (total)"],
    declared: &[decl("i_total", &["total"])],
    err: &[],
    pg: true,
};

/// E2 — the same index declared twice. `edge · MYF · PG`
/// (a) H1's script with the follow-up statement written twice; (b) corpus `B`; (c) exactly one
/// index `i_total (total)`, the view is `ready`, `last_error` NULL, no error in the log beyond at
/// most one warning, and repeated reconciles (restart, drift check) are idempotent — the statement
/// is not re-applied once the shape matches.
#[test]
fn idx_declared_twice_is_idempotent() {
    scenario("idx_declared_twice_is_idempotent", |ctx| async move {
        let case = Case {
            id: "E2",
            tag: "idx_e2",
            ddl: B,
            view: "item_totals",
            select: SEL_TOTALS,
            decls: own_strs(vec![
                "CREATE INDEX i_total ON item_totals (total)",
                "CREATE INDEX i_total ON item_totals (total)",
            ]),
            declared: own_decls(vec![decl("i_total", &["total"])]),
            err: own_strs(vec![]),
            pg: false,
        };
        let case: &'static Case = Box::leak(Box::new(case));
        let (_db, mut eng, mut sc) = open(&ctx, "idx_e2", B, &spec_of(case, None), &[]).await?;
        check_myf(&mut eng, &mut sc, case, "source").await?;
        // (c) exactly one `i_total`, whatever else the shape says.
        let got = myf_idx(&mut sc, "item_totals").await?;
        let n = got.iter().filter(|(name, ..)| name == "i_total").count();
        ensure!(
            n == 1,
            "E2 (c): {n} indexes are named `i_total`, exactly one is declared: {got:?}"
        );
        // (c) `last_error` NULL, and no error in the log beyond at most one warning.
        let row = settle(
            &mut eng,
            &mut sc,
            "E2",
            "item_totals",
            "source",
            "ready",
            Duration::from_secs(10),
        )
        .await?;
        ensure!(
            row.last_error.is_none(),
            "E2 (c): the duplicated declaration left last_error = {:?}",
            row.last_error,
        );
        let log = std::fs::read_to_string(&eng.log_path)?;
        let noisy: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("i_total") && (l.contains("ERROR") || l.contains("WARN")))
            .collect();
        ensure!(
            noisy.iter().all(|l| !l.contains("ERROR")) && noisy.len() <= 1,
            "E2 (c): the duplicate declaration is more than a warning: {noisy:?}",
        );
        // (c) a repeated reconcile re-applies nothing: the shape already matches.
        let before = myf_create_time(&mut sc, "item_totals").await?;
        touch_definition(&mut sc, "item_totals").await?;
        tokio::time::sleep(Duration::from_millis(1200)).await;
        expect_idx(
            "E2",
            "item_totals",
            &myf_idx(&mut sc, "item_totals").await?,
            case.declared,
        )?;
        ensure!(
            myf_create_time(&mut sc, "item_totals").await? == before,
            "E2 (c): a repeated reconcile replaced the table",
        );
        eng.stop().await?;
        // (c) the same on a PostgreSQL target, where a re-applied statement is not merely wasteful:
        // `CREATE INDEX CONCURRENTLY` under a name the table already carries answers 42P07, and the
        // sweep-then-rebuild that dodges it would replace the operator's view of the key — a new
        // `pg_class.oid` under the same name. So the leg pins idempotence by the relation itself:
        // the periodic pass runs (its read of the target is the gate, not a pause), and the one
        // index keeps the OID it had. One `i_total`, VALID, no INVALID twin, no ERROR line.
        with_pg(
            &ctx,
            case,
            Some("pg"),
            &[],
            move |client, schema, mut eng, mut sc| async move {
                settle(
                    &mut eng,
                    &mut sc,
                    "E2",
                    "item_totals",
                    "pg",
                    "ready",
                    t_ready(),
                )
                .await?;
                let got = pg_wait_idx_where(
                    &mut eng,
                    &client,
                    "E2",
                    &schema,
                    "item_totals",
                    t_ready(),
                    |g| pg_has(g, &["total"], false).is_some(),
                )
                .await?;
                // The key, not the spelling: a declaration given TWICE to one view makes
                // `Engine::decl_naming` (src/engine/indexes.rs) counts the name twice among the
                // schema's owners, so the physical relation comes out `{view}_{name}` while the
                // duplicate still creates exactly ONE index. The leg therefore asks for the key and
                // for the count of what the table carries, never for a name it would have to guess.
                let hit = pg_has(&got, &["total"], false)
                    .expect("pg_wait_idx_where converged on the key of the declared index");
                let ours: Vec<&String> = got
                    .iter()
                    .filter(|(name, ..)| !engine_key(name))
                    .map(|(name, ..)| name)
                    .collect();
                ensure!(
                    ours.len() == 1 && ours[0] == &hit.0,
                    "E2 (c) PG: the table carries {got:?}; a declaration given twice owes exactly \
                     one index over (`total`) besides the engine's own keys",
                );
                let oid = pg_table_oid(&client, &schema, &hit.0).await?;
                let row = settle(
                    &mut eng,
                    &mut sc,
                    "E2",
                    "item_totals",
                    "pg",
                    "ready",
                    Duration::from_secs(10),
                )
                .await?;
                ensure!(
                    row.last_error.is_none(),
                    "E2 (c) PG: the duplicated declaration left last_error = {:?}",
                    row.last_error,
                );
                // (c) a repeated reconcile, witnessed as having RUN rather than having had time.
                let base = eng.snapshot().index_catalog_reads;
                let deadline = std::time::Instant::now() + t_ready();
                loop {
                    eng.check_alive()?;
                    if eng.snapshot().index_catalog_reads >= base + 2 {
                        break;
                    }
                    ensure!(
                        std::time::Instant::now() <= deadline,
                        "E2 (c) PG: the periodic pass never asked this target twice, so \
                         idempotence was never measured",
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                let said = reported_lines(&eng.log_path, "i_total")?;
                ensure!(
                    said.iter().all(|l| !l.contains("ERROR")),
                    "E2 (c) PG: the duplicate declaration is more than a warning: {said:?}",
                );
                ensure!(
                    pg_table_oid(&client, &schema, &hit.0).await? == oid,
                    "E2 (c) PG: a repeated reconcile re-applied the declaration and replaced the \
                     index under its own name (it was relation {oid})"
                );
                ensure!(
                    pg_invalid(&client, &schema, "item_totals")
                        .await?
                        .is_empty(),
                    "E2 (c) PG: a re-applied declaration left an INVALID twin: {:?}",
                    pg_invalid(&client, &schema, "item_totals").await?
                );
                eng.stop().await
            },
        )
        .await
    });
}

const CASE_E3: Case = Case {
    id: "E3",
    tag: "idx_e3",
    ddl: A,
    view: "entity_status",
    select: SEL_STATUS,
    decls: &["CREATE INDEX i_sig ON entity_status (sig)"],
    declared: &[decl("i_sig", &["sig"])],
    err: &["sig"],
    pg: true,
};

/// E3 — an index over a column the view does not project. `edge · MYF · PG`
/// (a) `CREATE VIEW entity_status AS SELECT id, grp, status FROM entities;` + `CREATE INDEX i_sig
/// ON
/// entity_status (sig);`; (b) corpus `A`; (c) no index appears, the refusal is recorded with a
/// named
/// error naming the column and the missing declaration, and the view is `ready` and keeps serving
/// rows (owner 2026-12-01). D4 requires the explicit column statement, so the engine must not
/// invent
/// the column: the generated column of the old H8 case is phase 4 (#470, owner's ruling of
/// 2026-12-03), the clause that would ask for it is read and ignored (owner 2026-12-03), so an
/// index
/// over a column only such a clause spoke of stays refused by name.
#[test]
fn idx_over_undeclared_column_errors() {
    scenario("idx_over_undeclared_column_errors", |ctx| async move {
        case_both(&ctx, &CASE_E3).await
    });
}

/// #543 — a view written with a column list: `CREATE VIEW v (a, b, c) AS SELECT …`. The
/// materialized table carries the LIST's names (`ViewPlan::output_names` renames the probed
/// columns positionally, src/mv.rs), so a declaration names those: the parse check used to answer
/// from the SELECT's output names only and refused every declaration of such a view, while the
/// target check read the layout — the two checks disagreed and a column-list view could never get
/// a declared index. Both halves of the shared source of truth
/// (`analyze::decls::view_column_names`) are proven against the real target here.
const CL_VIEW: &str = "entity_named";
/// (a) the script: the list view declares one index over a LIST name (must be built) and one over
/// the SELECT's own name (must be refused once, recorded failed — the #469 rule).
fn cl_definition() -> String {
    format!(
        "CREATE VIEW {CL_VIEW} (ident, group_id, state) AS {SEL_STATUS}; \
         CREATE INDEX i_state ON {CL_VIEW} (state); \
         CREATE INDEX i_status ON {CL_VIEW} (status);"
    )
}

/// (c) on one MySQL-family target: `IDX = E ∪ { i_state (state) }` with the list name as the key
/// column, and `i_status` refused once — one ERROR line, the record in
/// `_lazyview_state.failed_indexes`, `/stats` listing it, the view `ready` without it and the
/// refused statement never reaching the table.
async fn cl_check_myf(eng: &mut Engine, c: &mut Conn, target: &str) -> Result<()> {
    settle(eng, c, "543", CL_VIEW, target, "ready", t_ready()).await?;
    let declared = [decl("i_state", &["state"])];
    let (got, ddl) = wait_myf_idx(eng, c, "543", CL_VIEW, target, &declared, t_ready()).await?;
    expect_idx("543", CL_VIEW, &got, &declared)?;
    let shape = key_shape(&declared[0]);
    ensure!(
        ddl.contains(&shape),
        "543 (c): SHOW CREATE TABLE must render {shape} (`state`, the list's name for `status`) — \
         it renders:\n{ddl}",
    );
    // The SELECT-only name is not a column of the view: refused once and recorded (owner
    // 2026-12-01/2026-12-02, #469), the view maintained without it.
    expect_recorded(
        eng,
        c,
        "543",
        CL_VIEW,
        target,
        &["i_status"],
        &["status", "does not define"],
    )
    .await?;
    let got = myf_idx(c, CL_VIEW).await?;
    ensure!(
        !got.iter().any(|(n, ..)| n == "i_status"),
        "543 (c): the refused declaration must never reach the target — `i_status` exists on \
         `{CL_VIEW}` while the statement was refused ({got:?})",
    );
    Ok(())
}

/// (c) on the PostgreSQL target leg of the same script.
async fn cl_check_pg(eng: &mut Engine, c: &mut Conn, client: &Client, schema: &str) -> Result<()> {
    settle(eng, c, "543", CL_VIEW, "pg", "ready", t_ready()).await?;
    let declared = [decl("i_state", &["state"])];
    let got = pg_wait_idx(eng, client, "543", schema, CL_VIEW, &["i_state"], t_ready()).await?;
    expect_idx("543", CL_VIEW, &got, &declared)?;
    expect_recorded(
        eng,
        c,
        "543",
        CL_VIEW,
        "pg",
        &["i_status"],
        &["status", "does not define"],
    )
    .await?;
    let got = pg_idx(client, schema, CL_VIEW).await?;
    ensure!(
        got.iter().all(|(n, ..)| !n.ends_with("i_status")),
        "543 (c) PG: the refused declaration reached the target: {got:?}",
    );
    Ok(())
}

/// #543 — the column-list view builds its list-named index and refuses the SELECT-only one once.
/// `happy+edge · MYF · PG` (a) the script above; (b) corpus `A`; (c) both targets converge to
/// `E ∪ { i_state (state) }` and carry the failure record of `i_status` — logged once, `/stats`
/// listed, the view `ready`. The PostgreSQL leg is the one PG target flavor of this ladder (it
/// runs wherever `LAZYVIEW_TEST_PG_DSNS` is published, as CI's `indexes (postgres target)` does).
#[test]
fn idx_column_list_view_names() {
    scenario("idx_column_list_view_names", |ctx| async move {
        let mut spec = ViewSpec::new(CL_VIEW, Kind::Incremental, SEL_STATUS);
        spec.definition = cl_definition();
        // — the MySQL-family leg.
        let (_db, mut eng, mut sc) = open(&ctx, "idx_543", A, &spec, &[]).await?;
        let r = cl_check_myf(&mut eng, &mut sc, "source").await;
        eng.stop().await?;
        r?;
        // — one PostgreSQL target leg: the same (a) script, `targets = 'pg'`.
        let Some(server) = pg::pg_target_or_note(&ctx, "543", "indexes (postgres target)") else {
            return Ok(());
        };
        let pgdb = pg::new_pg_db(&server, "idx_543").await?;
        pg::leg_ran(&ctx.test, "543", &server);
        let spec2 = spec.with_targets("pg");
        let env = target_env(&[("pg", &pgdb.dsn)]);
        let ov: Vec<(&str, &str)> = ov_refs(&env).iter().map(|(a, b)| (*a, *b)).collect();
        let (_db, mut eng, mut sc) = open(&ctx, "idx_543", A, &spec2, &ov).await?;
        let client = pg::connect(&pgdb.dsn).await?;
        let r = cl_check_pg(&mut eng, &mut sc, &client, &pgdb.schema).await;
        // Cleanup whatever the assertions said.
        let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
        r
    });
}

/// E4 — a declaration arrives while a shadow rebuild / backfill is in flight. `edge · MYF · PG`
/// (a) H1's script; while the build runs (`LAZYVIEW_TEST_BUILD_DELAY`, cf.
/// tests/regressions/availability.rs:24, builds.rs:17-19) the user appends `CREATE INDEX i_total ON
/// item_totals (total);`; (b) corpus `B` plus 200 `items` inserts so the backfill lasts; (c) after
/// the swap settles, exactly one live table named `item_totals` with `IDX = E ∪ { i_total (total) }`
/// and no `_lv_new`/`_lv_old` leftover carrying a different index set (both side tables gone, names
/// from src/target/mod.rs:304-318); whichever path served it, rows are never lost or duplicated
/// (oracle diff).
#[test]
fn idx_declared_during_inflight_build() {
    scenario("idx_declared_during_inflight_build", |ctx| async move {
        // (b) 200 more `items` rows so the backfill lasts.
        let vals: Vec<String> = (100..300).map(|i| format!("({i},1,{i}.50)")).collect();
        let extra = format!(
            "INSERT INTO items (id, owner_id, amount) VALUES {}",
            vals.join(",")
        );
        let mut all: Vec<&str> = B.to_vec();
        all.push(extra.as_str());
        // (a) the build is slowed by the test hook; the marker goes in the definition text
        // (src/config.rs:132 `LAZYVIEW_TEST_BUILD_DELAY=<marker>:<ms>`).
        let def = format!("/*long_build*/ CREATE VIEW item_totals AS {SEL_TOTALS};");
        let mut spec = ViewSpec::new("item_totals", Kind::Incremental, SEL_TOTALS);
        spec.definition = def;
        let (db, mut eng, mut sc) = open(
            &ctx,
            "idx_e4",
            &all,
            &spec,
            &[("LAZYVIEW_TEST_BUILD_DELAY", "/*long_build*/:5000")],
        )
        .await?;
        // Wait for the admitted build, not for a fixed part of its test hold.
        settle(
            &mut eng,
            &mut sc,
            "E4",
            "item_totals",
            "source",
            "building",
            t_ready(),
        )
        .await?;
        // (a) the user appends the declaration while that build is in flight.
        append_statement(
            &mut sc,
            "item_totals",
            "CREATE INDEX i_total ON item_totals (total)",
        )
        .await?;
        settle(
            &mut eng,
            &mut sc,
            "E4",
            "item_totals",
            "source",
            "ready",
            Duration::from_secs(120),
        )
        .await?;
        // (c) exactly one live table with the declared index… (the version that was swapped in
        // predates the appended declaration — it was built with the build's own `decl_hash` — so the
        // declaration reaches it through the reconcile pass, on the engine's clock: waited for, see
        // [`wait_myf_idx`].)
        let (got, _) = wait_myf_idx(
            &mut eng,
            &mut sc,
            "E4",
            "item_totals",
            "source",
            CASE_H1.declared,
            t_ready(),
        )
        .await?;
        expect_idx("E4", "item_totals", &got, CASE_H1.declared)?;
        // …and no shadow/leftover side table at all (src/target/mod.rs:304-318).
        let sides = rows(
            &mut sc,
            "SELECT TABLE_NAME FROM information_schema.TABLES WHERE TABLE_SCHEMA = DATABASE() \
             AND (TABLE_NAME LIKE 'item\\_totals\\_\\_lv\\_new' OR TABLE_NAME LIKE 'item\\_totals\\_\\_lv\\_old' \
                  OR TABLE_NAME LIKE '\\_lv\\_%')",
        )
        .await?;
        let sides: Vec<String> = sides
            .into_iter()
            .filter_map(|r| r.first().cloned().flatten())
            .collect();
        ensure!(
            sides.is_empty(),
            "E4 (c): side tables left behind by the interrupted swap: {sides:?}",
        );
        // (c) rows are never lost or duplicated: the oracle matches.
        let mut spec2 = ViewSpec::new("item_totals", Kind::Incremental, SEL_TOTALS);
        spec2.definition = script(
            "item_totals",
            SEL_TOTALS,
            &["CREATE INDEX i_total ON item_totals (total)"],
        );
        verify(
            &ctx,
            &mut eng,
            &db,
            std::slice::from_ref(&spec2),
            "E4 (c): after the swap settles",
        )
        .await?;
        eng.stop().await?;
        // (c) the same on a PostgreSQL target, where the two hazards of an in-flight build are the
        // engine's own: the shadow it builds arrives through
        // `src/target/postgres.rs`'s `CREATE TABLE …__lv_new` + rename, so a declaration appended
        // mid-build must reach the swapped-in table through the ONLINE pass afterwards (a declaration
        // the swapped table never gets is the bug), and a swap that dies halfway leaves a
        // `__lv_new`/`__lv_old` relation in the leg's schema, which no MySQL-side
        // `information_schema` read can see. Both are read here, plus the oracle's rows.
        let Some(server) = pg::pg_target_or_note(&ctx, "E4", "indexes (postgres target)") else {
            return Ok(());
        };
        let pgdb = pg::new_pg_db(&server, "idx_e4_pg").await?;
        pg::leg_ran(&ctx.test, "E4-pg", &server);
        let mut spec =
            ViewSpec::new("item_totals", Kind::Incremental, SEL_TOTALS).with_targets("pg");
        spec.definition = format!("/*long_build*/ CREATE VIEW item_totals AS {SEL_TOTALS};");
        let env = target_env(&[("pg", &pgdb.dsn)]);
        let mut ov = ov_refs(&env);
        ov.push(("LAZYVIEW_TEST_BUILD_DELAY", "/*long_build*/:5000"));
        let (src, mut eng, mut sc) = open(&ctx, "idx_e4_pg", &all, &spec, &ov).await?;
        // Wait for the admitted build before the client connection and the declaration append.
        settle(
            &mut eng,
            &mut sc,
            "E4",
            "item_totals",
            "pg",
            "building",
            t_ready(),
        )
        .await?;
        let cl = pg::connect(&pgdb.dsn).await?;
        // (a) the user appends the declaration while that build is in flight.
        append_statement(
            &mut sc,
            "item_totals",
            "CREATE INDEX i_total ON item_totals (total)",
        )
        .await?;
        settle(
            &mut eng,
            &mut sc,
            "E4",
            "item_totals",
            "pg",
            "ready",
            Duration::from_secs(120),
        )
        .await?;
        // (c) the declaration reaches the table the swap left, over its column, VALID.
        let got = pg_wait_idx_where(
            &mut eng,
            &cl,
            "E4",
            &pgdb.schema,
            "item_totals",
            t_ready(),
            |g| pg_has(g, &["total"], false).is_some(),
        )
        .await?;
        expect_idx("E4", "item_totals", &got, CASE_H1.declared)?;
        // (c) no side relation left behind by the interrupted swap (the PG twins of the MySQL
        // `__lv_new`/`__lv_old` names: `target::shadow_name` / `target::old_name`).
        for side in ["item_totals__lv_new", "item_totals__lv_old"] {
            ensure!(
                !pg::table_exists(&cl, &pgdb.schema, side).await?,
                "E4 (c) PG: the interrupted swap left `{side}` behind in `{}`",
                pgdb.schema
            );
        }
        // (c) rows are never lost or duplicated on the target either: the oracle, on PostgreSQL.
        oracle::check_views_pg_targets(
            &src,
            &[("pg".to_string(), pgdb.clone())].into_iter().collect(),
            std::slice::from_ref(&spec),
        )
        .await
        .with_context(|| "E4 (c) PG: the target's rows after the swap settled")?;
        drop(cl);
        eng.stop().await?;
        pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
        Ok(())
    });
}

/// E5 — restart / resume in the middle of a reconcile. `edge · MYF`
/// (a) H5's script: the view is live without the index, the declaration is appended, then the
/// process is killed (tests/common/engineproc.rs is the engine-as-process harness) **after** its
/// `CREATE INDEX` reached the server and before the index exists: an idle transaction holds the
/// table's metadata lock, so the statement cannot finish; (b) corpus `B`; (c) on restart the engine
/// resumes from the binlog position (not a rebuild) and serves, and **until the index is there the
/// state row and `/stats` list it as pending** (lv-super ruling 2026-12-16: a restarted view may serve
/// without an index it still owes, #806). Once the lock is gone it re-converges to `IDX = E ∪
/// { i_total (total) }`, the record goes empty, and the rows are the oracle's.
///
/// **No PostgreSQL leg, on purpose (pg-parity row 2, 2026-12-13):** what this case is about — an index
/// pass interrupted midway still converges on the next start — has its PostgreSQL proof in
/// `idx_pg_interrupted_index_build_converges_after_restart` and
/// `idx_pg_restart_serves_while_owed_builds_wait`, whose devices are that family's own.
#[test]
fn idx_resume_after_interrupted_reconcile() {
    scenario("idx_resume_after_interrupted_reconcile", |ctx| async move {
        const VIEW: &str = "item_totals";
        const ENV: &[(&str, &str)] = &[("LAZYVIEW_POSITION_PERSIST_MS", "200")];
        let spec = ViewSpec::new(VIEW, Kind::Incremental, SEL_TOTALS);
        let (db, mut eng, mut sc) = open(&ctx, "idx_e5", B, &spec, &[]).await?;
        settle(&mut eng, &mut sc, "E5", VIEW, "source", "ready", t_ready()).await?;
        expect_idx("E5", VIEW, &myf_idx(&mut sc, VIEW).await?, &[])?;
        eng.stop().await?;
        // (a) the declaration, behind an idle transaction that keeps its statement from finishing.
        append_statement(&mut sc, VIEW, "CREATE INDEX i_total ON item_totals (total)").await?;
        let mut blocker = db.conn().await?;
        exec(&mut blocker, "START TRANSACTION").await?;
        exec(&mut blocker, "SELECT COUNT(*) FROM item_totals").await?;
        let sc = tokio::sync::Mutex::new(sc);
        let in_flight = || async { decl_ddl_in_flight(&mut *sc.lock().await, VIEW).await };
        let mut p = engineproc::EngineProc::start(&ctx, &db, ENV).await?;
        p.wait_ready(Duration::from_secs(120)).await?;
        wait_until(
            "E5 (a): the pass's statement on the server",
            t_ready(),
            in_flight,
        )
        .await
        .with_context(|| format!("log tail:\n{}", p.log_tail(20)))?;
        let pid = p.pid();
        p.kill_now()?;
        engineproc::EngineProc::wait_pid_gone(pid, Duration::from_secs(30))?;
        drop(p);
        // The killed engine's statement ends with its own lock wait (`MDL_WAIT_S`), so every
        // statement seen from here on is the next engine's.
        wait_until(
            "E5 (a): the killed engine's statement gone from the server",
            t_ready(),
            || async { Ok(!in_flight().await?) },
        )
        .await?;
        let mut c2 = sc.into_inner();
        expect_idx("E5", VIEW, &myf_idx(&mut c2, VIEW).await?, &[])?;
        // (c) the next start serves without the index and says so, on the row and in /stats.
        let mut p2 = engineproc::EngineProc::start(&ctx, &db, ENV).await?;
        p2.wait_ready(Duration::from_secs(120)).await?;
        settle_proc(&mut c2, VIEW, "ready", Duration::from_secs(120)).await?;
        let row = pending_record(&mut c2, VIEW, "source").await?.flatten();
        ensure!(
            row.as_deref().unwrap_or("").contains("i_total"),
            "E5 (c): the restarted engine serves `{VIEW}` without `i_total` and its state row lists \
             {row:?} as pending; log tail:\n{}",
            p2.log_tail(20),
        );
        let stats = first_stats_pending(&p2, &db.name, VIEW, t_ready()).await?;
        ensure!(
            stats.contains("i_total"),
            "E5 (c): the restarted engine serves `{VIEW}` without `i_total` and /stats lists {stats} \
             as pending",
        );
        // (c) the declared set is there again after the interrupted reconcile, and nothing is owed…
        exec(&mut blocker, "COMMIT").await?;
        let c2 = tokio::sync::Mutex::new(c2);
        wait_until(
            "E5 (c): `i_total` built and off the record",
            t_ready(),
            || async {
                let mut c = c2.lock().await;
                let there = myf_idx(&mut c, VIEW)
                    .await?
                    .iter()
                    .any(|i| i.0 == "i_total");
                let owed = pending_record(&mut c, VIEW, "source").await?.flatten();
                Ok(there && owed.unwrap_or_default().is_empty())
            },
        )
        .await
        .with_context(|| format!("log tail:\n{}", p2.log_tail(20)))?;
        let mut c2 = c2.into_inner();
        expect_idx("E5", VIEW, &myf_idx(&mut c2, VIEW).await?, CASE_H1.declared)?;
        // (c) …and the engine resumed from the binlog position instead of rebuilding.
        let scraped = p2.scrape().await?;
        ensure!(
            scraped.counter("full_rebuilds") == 0,
            "E5 (c): the restart rebuilt the view instead of resuming from the binlog position \
             (full_rebuilds {}); log tail:\n{}",
            scraped.counter("full_rebuilds"),
            p2.log_tail(20),
        );
        // (c) the rows are the oracle's.
        let got = rows(
            &mut c2,
            "SELECT owner_id, total, n FROM item_totals ORDER BY owner_id",
        )
        .await?;
        let want = rows(
            &mut c2,
            "SELECT owner_id, SUM(amount), COUNT(*) FROM items GROUP BY owner_id ORDER BY owner_id",
        )
        .await?;
        ensure!(
            got == want,
            "E5 (c): after the restart the view does not match its oracle: {got:?} vs {want:?}",
        );
        p2.stop()?;
        Ok(())
    });
}

/// [`settle`] for the engine-as-process of E5 (no in-process `Engine` to keep alive).
async fn settle_proc(c: &mut Conn, view: &str, want: &str, budget: Duration) -> Result<()> {
    let deadline = std::time::Instant::now() + budget;
    loop {
        let rows = view_state(c, view).await?;
        if rows.iter().any(|s| s.state == want) {
            return Ok(());
        }
        if std::time::Instant::now() > deadline {
            bail!("{view} never reached `{want}` within {budget:?}; state rows: {rows:?}");
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

/// E6 — the operator edits the view table by hand (drift). `edge · MYF · PG`
/// (a) H1's script (declares `i_total (total)`); then by hand on the target: `DROP INDEX i_total ON
/// item_totals;` and `CREATE INDEX hand_made ON item_totals (n);`; (b) corpus `B`; (c) the engine
/// re-converges the kind it owns — the missing DECLARED index comes back — and leaves the hand-made
/// one exactly where it is (the index model of 2026-12-04: kind 3 is normal, never dropped, never
/// logged), and it still does not merely report the declared one (D9 killed the report-only
/// category). Triggers to pin in the plan: after each swap, on definition change, and on resume —
/// this row pins the resume trigger; and the existing rule that the binlog seeing index DDL on a
/// view table does not trigger a rebuild must still hold
/// (tests/regressions/availability.rs:132-175).
#[test]
fn idx_drift_reconverges_without_report_only() {
    scenario(
        "idx_drift_reconverges_without_report_only",
        |ctx| async move {
            let (db, mut eng, mut sc) =
                open(&ctx, "idx_e6", B, &spec_of(&CASE_H1, None), &[]).await?;
            check_myf(&mut eng, &mut sc, &CASE_H1, "source").await?;
            let snap = eng.snapshot();
            // (a) the operator's hand edits on the view table.
            exec(&mut sc, "DROP INDEX i_total ON item_totals").await?;
            exec(&mut sc, "CREATE INDEX hand_made ON item_totals (n)").await?;
            // (c) the hand-made index is not treated as a source change (no rebuild).
            settle(
                &mut eng,
                &mut sc,
                "E6",
                "item_totals",
                "source",
                "ready",
                Duration::from_secs(20),
            )
            .await?;
            let d = eng.snapshot().since(&snap);
            ensure!(
                d.full_rebuilds == 0,
                "E6 (c): index DDL on the view table triggered a rebuild ({}): the rule of \
             tests/regressions/availability.rs:132-175 must hold",
                d.full_rebuilds,
            );
            // (c) on the next reconcile (pinned here as the resume trigger) the set converges again.
            eng.stop().await?;
            let mut eng = ctx.start_engine(&db, &[])?;
            settle(
                &mut eng,
                &mut sc,
                "E6",
                "item_totals",
                "source",
                "ready",
                Duration::from_secs(120),
            )
            .await?;
            let (got, _) = wait_myf_idx(
                &mut eng,
                &mut sc,
                "E6",
                "item_totals",
                "source",
                CASE_H1.declared,
                t_ready(),
            )
            .await?;
            // (c) the DECLARED index the operator dropped came back: the pass converges the kind it
            // owns, it does not report it (D9 killed the report-only category)…
            ensure!(
                got.iter().any(|(n, ..)| n == "i_total"),
                "E6 (c): the declared index the operator dropped by hand never came back: {got:?}",
            );
            // (c) …and the hand-made one is still there (the index model of 2026-12-04: an index
            // lazyview never built from a declaration is the operator's own — normal, never dropped),
            // across a resume as well as across the live pass.
            ensure!(
                got.iter().any(|(n, ..)| n == "hand_made"),
                "E6 (c): the reconcile DROPPED the operator's hand-made index — kind 3 is not the \
                 engine's to remove, and rebuilding the view to erase it is not an answer either: \
                 {got:?}",
            );
            // (c) and it said NOTHING about it: no ERROR and no WARN names it (no "unexpected
            // index", no refusal, no reconcile notice — kind 3 is not the engine's to comment on).
            let said = reported_lines(&eng.log_path, "hand_made")?;
            ensure!(
                said.is_empty(),
                "E6 (c): a hand-made index is never reported; the engine said: {said:?}"
            );
            eng.stop().await?;
            // (c) the same drift on a PostgreSQL target, where the two halves of the model meet a
            // catalog that reads them differently: the index the operator dropped is gone from
            // `pg_index` with no trace (MySQL's `information_schema` answers the same), and the one
            // the operator made is a row of that same catalog that the pass must *not* fold into
            // what it owns — on this family the only thing separating kind 2 from kind 3 is
            // lazyview's own record, never a naming convention or a shape. The live pass, not a
            // start: what the resume owes is the dropped-index case's PostgreSQL leg
            // (`idx_dropped_declared_index_returns_during_the_recheck_and_at_a_start`), and the
            // rebuild's is `idx_hand_made_survives_recheck_start_and_rebuild_pg_target`.
            with_pg(
                &ctx,
                &CASE_H1,
                Some("pg"),
                &[],
                |client, schema, mut eng, mut sc| async move {
                    settle(
                        &mut eng,
                        &mut sc,
                        "E6",
                        "item_totals",
                        "pg",
                        "ready",
                        t_ready(),
                    )
                    .await?;
                    let live = pg_table_oid(&client, &schema, "item_totals").await?;
                    pg_wait_idx_where(
                        &mut eng,
                        &client,
                        "E6",
                        &schema,
                        "item_totals",
                        t_ready(),
                        |g| pg_has(g, &["total"], false).is_some(),
                    )
                    .await?;
                    // (a) the operator's hand edits on the view table, on the target itself.
                    pg_exec(
                        &client,
                        "E6 (a): the operator's hand edits",
                        &format!(
                            "DROP INDEX CONCURRENTLY \"{schema}\".\"i_total\"; \
                             CREATE INDEX hand_made ON \"{schema}\".\"item_totals\" (n)"
                        ),
                    )
                    .await?;
                    // (c) the declared one comes back on the pass's own clock, the operator's stays.
                    let got = pg_wait_idx_where(
                        &mut eng,
                        &client,
                        "E6",
                        &schema,
                        "item_totals",
                        t_ready(),
                        |g| {
                            pg_has(g, &["total"], false).is_some()
                                && pg_has(g, &["n"], false).is_some()
                        },
                    )
                    .await?;
                    expect_idx("E6", "item_totals", &got, CASE_H1.declared)?;
                    ensure!(
                        got
                            .iter()
                            .any(|(n, cols, uniq, kind)| n == "hand_made"
                                && cols.iter().map(String::as_str).eq(["n"])
                                && !uniq
                                && kind.eq_ignore_ascii_case("BTREE")),
                        "E6 (c) PG: the reconcile changed or removed the operator's own index: \
                         {got:?}",
                    );
                    // (c) the pass that did it was online and said nothing: the live relation is the
                    // same one the drift was planted on, nothing is INVALID, nothing failed, and no
                    // line of the log names the operator's index.
                    ensure!(
                        pg_table_oid(&client, &schema, "item_totals").await? == live,
                        "E6 (c) PG: index DDL on the view table triggered a rebuild on the target \
                         (the live name moved off relation {live})"
                    );
                    ensure!(
                        pg_invalid(&client, &schema, "item_totals").await?.is_empty(),
                        "E6 (c) PG: re-building the dropped index left an INVALID index behind: {:?}",
                        pg_invalid(&client, &schema, "item_totals").await?
                    );
                    let rec = failed_record(&mut sc, "item_totals", "pg").await?;
                    ensure!(
                        rec.is_empty(),
                        "E6 (c) PG: a hand-dropped declared index is not a failed declaration: \
                         {rec:?}",
                    );
                    let said = reported_lines(&eng.log_path, "hand_made")?;
                    ensure!(
                        said.is_empty(),
                        "E6 (c) PG: a hand-made index is never reported; the engine said: {said:?}",
                    );
                    eng.stop().await
                },
            )
            .await
        },
    );
}

const DECL_V_ITEMS: &str = "CREATE INDEX i_total ON v_items (total)";
const DECL_V_ENT: &str = "CREATE INDEX i_total ON v_ent (status)";

/// E7 — an index-name collision between two views on the same target database.
/// `edge · MYF (per-table names) · PG (schema-wide names)`
/// (a) `v_items` = `CREATE VIEW v_items AS SELECT owner_id, SUM(amount) AS total FROM items GROUP BY
/// owner_id;` + `CREATE INDEX i_total ON v_items (total);`, and `v_ent` = `CREATE VIEW v_ent AS
/// SELECT id, status FROM entities;` + `CREATE INDEX i_total ON v_ent (status);`, both on the same
/// instance/schema; (b) corpus `BS` (`B` widened by the `status` column (a) names, which plain `B`
/// does not have); (c) MYF: both tables keep `i_total` with their own columns, no
/// error; PG: names are schema-wide (the reason src/target/postgres.rs:721-723 prefixes the table
/// name), so the engine must either physically name them `v_items_i_total` / `v_ent_i_total` (the
/// recommended reading, Q3) or fail with a named error — silently letting the second build die with
/// 42P07 is a failure.
#[test]
fn idx_name_collision_two_views() {
    scenario("idx_name_collision_two_views", |ctx| async move {
        let src = ctx.new_db("idx_e7").await?;
        let mut c = src.conn().await?;
        exec_all(&mut c, BS).await?;
        ensure_lazyview_table(&mut c).await?;
        let mut s1 = ViewSpec::new("v_items", Kind::Incremental, SEL_V_ITEMS);
        s1.definition = script("v_items", SEL_V_ITEMS, &[DECL_V_ITEMS]);
        let mut s2 = ViewSpec::new(
            "v_ent",
            Kind::Incremental,
            "SELECT id, status FROM entities",
        );
        s2.definition = script("v_ent", "SELECT id, status FROM entities", &[DECL_V_ENT]);
        add_views(&mut c, &[s1.clone(), s2.clone()]).await?;
        let mut eng = ctx.start_engine(&src, &[])?;
        // (c) MYF: index names are per-table, so both keep `i_total` with their own columns.
        settle(
            &mut eng,
            &mut c,
            "E7",
            "v_items",
            "source",
            "ready",
            t_ready(),
        )
        .await?;
        settle(
            &mut eng,
            &mut c,
            "E7",
            "v_ent",
            "source",
            "ready",
            t_ready(),
        )
        .await?;
        // The two rows are `ready`, which since the ruling of 2026-12-02 (#278 PR-4) is the promise
        // about the ROWS and not about the shape: both views serve theirs while the pass that owes
        // each table its key is still to come, so the keys are waited for on the tables.
        let vi = myf_wait_idx(&mut eng, &mut c, "E7", "v_items", &["i_total"], t_ready()).await?;
        let ve = myf_wait_idx(&mut eng, &mut c, "E7", "v_ent", &["i_total"], t_ready()).await?;
        expect_idx("E7", "v_items", &vi, &[decl("i_total", &["total"])])?;
        expect_idx("E7", "v_ent", &ve, &[decl("i_total", &["status"])])?;
        // #453: a collision *surfaces* on WARN/ERROR lines — an INFO line quoting the server's
        // answer is the recovery path talking — and the bare substring check over the whole
        // file even matched a timestamp's microseconds (`.106177Z`), which is how this check
        // failed at random. Read the level lines only, and the code only as reported.
        let log = std::fs::read_to_string(&eng.log_path)?;
        let surfaced: String = log
            .lines()
            .filter(|l| {
                let (head, _) = l.split_once(": ").unwrap_or((l, ""));
                soakcheck::word(head, "WARN") || soakcheck::word(head, "ERROR")
            })
            .collect::<Vec<_>>()
            .join("\n");
        ensure!(
            !carries_server_error(&surfaced, "1061")
                && !surfaced.to_ascii_lowercase().contains("duplicate key name"),
            "E7 (c) MYF: a per-table index name collision surfaced as an error",
        );
        eng.stop().await?;
        // (c) PG: schema-wide names — physical prefixing (recommended, Q3) or a named error; a
        // silent 42P07 death of the second build is the failure this clause forbids.
        if let Some(server) = pg::pg_target_or_note(&ctx, "E7", "indexes (postgres target)") {
            let pgdb = pg::new_pg_db(&server, "idx_e7_pg").await?;
            pg::leg_ran(&ctx.test, "E7", &server);
            let mut c2 = src.conn().await?;
            for v in ["v_items", "v_ent"] {
                drop_definition(&mut c2, v).await?;
            }
            let mut p1 = s1.clone();
            let mut p2 = s2.clone();
            p1.targets = Some("pg".to_string());
            p2.targets = Some("pg".to_string());
            add_views(&mut c2, &[p1, p2]).await?;
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let mut eng2 = ctx.start_engine(&src, &ov_refs(&env))?;
            let mut both_ready = true;
            for v in ["v_items", "v_ent"] {
                match settle(&mut eng2, &mut c2, "E7", v, "pg", "ready", t_ready()).await {
                    Ok(_) => {}
                    Err(_) => both_ready = false,
                }
            }
            let cl = pg::connect(&pgdb.dsn).await?;
            if both_ready {
                // As on MYF: `ready` is the rows. The prefixed physical names (recommended, Q3)
                // are the pass's work, so they are waited for on the tables, where they land — the
                // two waits are the assertion, each timeout naming the set the table did carry.
                pg_wait_idx(
                    &mut eng2,
                    &cl,
                    "E7",
                    &pgdb.schema,
                    "v_items",
                    &["v_items_i_total"],
                    t_ready(),
                )
                .await?;
                pg_wait_idx(
                    &mut eng2,
                    &cl,
                    "E7",
                    &pgdb.schema,
                    "v_ent",
                    &["v_ent_i_total"],
                    t_ready(),
                )
                .await?;
            } else {
                let errs = view_state(&mut c2, "v_ent").await?;
                let msg: String = errs
                    .iter()
                    .filter_map(|s| s.last_error.clone())
                    .collect::<Vec<_>>()
                    .join(" | ");
                ensure!(
                    !msg.contains("42P07") && !msg.to_ascii_lowercase().contains("already exists"),
                    "E7 (c) PG: the second view died with the raw 42P07 / `already exists` instead of \
                     a named error or a prefixed name: {msg:?}",
                );
            }
            drop(cl);
            eng2.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
        } else {
            ctx.log("E7: PostgreSQL leg skipped (LAZYVIEW_TEST_PG_DSNS unset; CI runs it in the integration-pg job, step `indexes (postgres target)`)");
        }
        Ok(())
    });
}

const SEL_V_ITEMS: &str = "SELECT owner_id, SUM(amount) AS total FROM items GROUP BY owner_id";

/// E8 — text the declaration grammar cannot read stays a parse failure, and it is that statement's
/// failure alone. `edge · MYF · PG`
/// (a) H1's view with `CREATE INDEX i_total ON item_totals (total) GARBAGE;` and with the
/// unterminated `CREATE INDEX i_bad ON item_totals (;` appended in turn; (b) corpus `B` (no data
/// is written — nothing of it may reach the target); (c) no `CREATE INDEX` is ever sent to the target
/// (the resulting DDL is exactly `E`: no partial index, no `_lv_`-prefixed surprise), and the refusal
/// names the statement, the offending construct and the supported subset. Owner 2026-12-01: the
/// refused statement is recorded as failed and forgotten, the view stays `ready` and maintained.
/// Trailing garbage after the statement is refused the way `parse_sql` refuses anything that does
/// not end at EOF (src/analyze.rs:52-58). What the parser *can* read and does not implement is not
/// part of this case any more — the owner re-ruled that on 2026-12-03 ("allow syntax … just log
/// warnings as 'not implemented yet'") and it is
/// [`idx_unimplemented_forms_are_ignored_or_skipped`].
#[test]
fn idx_unsupported_forms_fail_at_parse() {
    scenario("idx_unsupported_forms_fail_at_parse", |ctx| async move {
        for decl in [
            "CREATE INDEX i_total ON item_totals (total) GARBAGE",
            "CREATE INDEX i_bad ON item_totals (",
        ] {
            let name = decl
                .split_whitespace()
                .nth(2)
                .unwrap_or("i_bad")
                .to_string();
            let case = Box::leak(Box::new(Case {
                id: "E8",
                tag: "idx_e8",
                ddl: B,
                view: "item_totals",
                select: SEL_TOTALS,
                // the (a) script appends the `;` itself, so the statement goes in without it.
                decls: Box::leak(Box::new([then_strip_semicolon(decl)])),
                // (c) the target must show nothing of it: no declared index at all.
                declared: own_decls(vec![]),
                err: own_strs(vec!["CREATE INDEX"]),
                pg: true,
            }));
            case_both(&ctx, case).await?;
            // (c) "no partial index, no `_lv_`-prefixed surprise": whatever the refused statement
            // was, the target's index set stayed exactly the engine's own.
            let (_db, mut eng, mut sc) =
                open(&ctx, "idx_e8_check", B, &spec_of(case, None), &[]).await?;
            expect_recorded(
                &mut eng,
                &mut sc,
                "E8",
                "item_totals",
                "source",
                &[],
                case.err,
            )
            .await?;
            let got = myf_idx(&mut sc, "item_totals").await?;
            let stray: Vec<&String> = got
                .iter()
                .map(|(n, ..)| n)
                .filter(|n| !engine_key(n))
                .collect();
            ensure!(
                stray.is_empty(),
                "E8 (c): `{decl}` leaked something to the target ({}): {stray:?}",
                name,
            );
            drop(_db);
            eng.stop().await?;
        }
        Ok(())
    });
}

/// E8 (c) as the owner re-ruled it on 2026-12-03 ("lets allow syntax to work so m2-cdc will be able
/// to finish the job earlier, just log warnings as 'not implemented yet'"): an index OPTION
/// lazyview does not implement is read and ignored and the index is built from its name, its kind
/// and its columns; an index lazyview cannot *mean* at all — an expression (functional) part, a
/// partial-index `WHERE`, `SPATIAL` — is skipped whole. Neither is a failure: one WARN each, no
/// failed record, the view `ready` with no `last_error`, and nothing else about the target.
/// `edge · MYF · PG`
/// (a) H1's view with `CREATE INDEX … (total(4))`, `… (total) USING HASH`,
/// `… (total) WITH (fillfactor=70)` and the same option on the `ALTER TABLE … ADD INDEX` spelling
/// (options), and with `… ((UPPER(total)))`, `… (total) WHERE total > 0`, `CREATE SPATIAL INDEX`
/// and the functional part on the ALTER spelling (indexes that are skipped), appended in turn;
/// (b) corpus `B`; (c) the index of an ignored option sits on the table exactly as the plain
/// declaration of it would (H1), a skipped index leaves the table at `E` and nothing else,
/// `_lazyview_state.failed_indexes` stays empty, and the engine log says one
/// `not implemented yet` WARN and no ERROR for it.
#[test]
fn idx_unimplemented_forms_are_ignored_or_skipped() {
    scenario(
        "idx_unimplemented_forms_are_ignored_or_skipped",
        |ctx| async move {
            for (stmt, name, cols) in [
                // An ignored option: the index is built, the option is left out.
                (
                    "CREATE INDEX i_pre ON item_totals (total(4))",
                    "i_pre",
                    &["total"][..],
                ),
                (
                    "CREATE INDEX i_h ON item_totals (total) USING HASH",
                    "i_h",
                    &["total"][..],
                ),
                (
                    "CREATE INDEX i_o ON item_totals (total) WITH (fillfactor=70)",
                    "i_o",
                    &["total"][..],
                ),
                (
                    "ALTER TABLE item_totals ADD INDEX i_au (total) USING BTREE",
                    "i_au",
                    &["total"][..],
                ),
                // Skipped whole: this is another index than the one lazyview knows how to build.
                (
                    "CREATE INDEX i_up ON item_totals ((UPPER(total)))",
                    "i_up",
                    &[][..],
                ),
                (
                    "CREATE INDEX i_e ON item_totals (total) WHERE total > 0",
                    "i_e",
                    &[][..],
                ),
                (
                    "CREATE SPATIAL INDEX i_sp ON item_totals (total)",
                    "i_sp",
                    &[][..],
                ),
                (
                    "ALTER TABLE item_totals ADD INDEX i_up2 ((UPPER(total)))",
                    "i_up2",
                    &[][..],
                ),
            ] {
                let declared: Vec<Decl> = if cols.is_empty() {
                    vec![]
                } else {
                    vec![decl(name, cols)]
                };
                let case = Box::leak(Box::new(Case {
                    id: "E8",
                    tag: "idx_e8_ign",
                    ddl: B,
                    view: "item_totals",
                    select: SEL_TOTALS,
                    decls: Box::leak(Box::new([then_strip_semicolon(stmt)])),
                    declared: own_decls(declared),
                    // Not a refusal: nothing is recorded, so `case_both` takes the happy path —
                    // `ready`, and the index set exactly `E ∪ declared`.
                    err: &[],
                    pg: true,
                }));
                case_both(&ctx, case).await?;
                // (c) the half `case_both` cannot see: no failed record, no ERROR, one WARN.
                let (_db, mut eng, mut sc) =
                    open(&ctx, "idx_e8_ign_check", B, &spec_of(case, None), &[]).await?;
                let row = settle(
                    &mut eng,
                    &mut sc,
                    "E8",
                    "item_totals",
                    "source",
                    "ready",
                    t_ready(),
                )
                .await?;
                ensure!(
                row.last_error.is_none(),
                "E8 (c): `{stmt}` must not become the view's `last_error` (it is read and ignored, \
                 not failed); it says {:?}",
                row.last_error,
            );
                let rec = failed_record(&mut sc, "item_totals", "source").await?;
                ensure!(
                rec.is_empty(),
                "E8 (c): `{stmt}` writes no failed record — `_lazyview_state.failed_indexes` of \
                 `item_totals` holds {rec:?}",
            );
                let log = std::fs::read_to_string(&eng.log_path)?;
                let noisy: Vec<&str> = log.lines().filter(|l| l.contains(name)).collect();
                ensure!(
                noisy.iter().all(|l| !l.contains("ERROR")),
                "E8 (c): a clause lazyview reads and ignores is never an ERROR (`{stmt}`): {noisy:?}",
            );
                let n = warn_lines(&eng.log_path, name)?;
                ensure!(
                n == 1,
                "E8 (c): `{stmt}` says exactly ONE `not implemented yet` WARN for `{name}`, it is \
                 {n}: {noisy:?}",
            );
                ensure!(
                    noisy.iter().any(|l| l.contains("not implemented yet")),
                    "E8 (c): the WARN of `{stmt}` must say `not implemented yet`: {noisy:?}",
                );
                drop(_db);
                eng.stop().await?;
            }
            Ok(())
        },
    );
}

/// `CREATE INDEX …;` without the trailing `;` (the (a) script adds it).
fn then_strip_semicolon(decl: &str) -> &'static str {
    let d = decl.strip_suffix(';').unwrap_or(decl);
    Box::leak(d.to_string().into_boxed_str())
}

fn decl_(name: &'static str) -> Decl {
    Decl {
        name,
        cols: &[],
        unique: false,
        fulltext: false,
    }
}

const CASE_E9_PG: Case = Case {
    id: "E9",
    tag: "idx_e9_pg",
    ddl: B,
    view: "entity_names",
    select: SEL_NAMES,
    decls: &["CREATE FULLTEXT INDEX ft_name ON entity_names (name)"],
    declared: &[fulltext("ft_name", &["name"])],
    err: &["FULLTEXT"],
    pg: true,
};

/// E9 — a flavor/engine without the feature: FULLTEXT. `edge · PG (no FULLTEXT index type exists) ·
/// MYF where the storage engine or product lacks it`
/// (a) H3's script declared for a PG target; and on MYF a FULLTEXT index over a column the family
/// will not index (`CREATE FULLTEXT INDEX ft_amt ON item_totals (total);` over `DECIMAL`); (b) corpus
/// `B`; (c) a **named, decided error** — one taxonomy entry per unsupported combination, e.g.
/// `index kind FULLTEXT is not supported on target <flavor>: <what to write instead>` — recorded in
/// `_lazyview_state.failed_indexes` with the view `ready` (owner 2026-12-01), the live table and its
/// existing indexes untouched, the other targets unaffected (today `create_index` renders no method clause at all,
/// src/target/postgres.rs:754-762). Whether a capability gate is consulted per target product/version
/// is Q5/OPEN (facts.md: `Kind` has no MariaDB/Percona distinction); the per-flavor capability split
/// itself is the `index_kind_supported_per_flavor` case in this file (#332), the case lv-super filed
/// for it. (The generated-column half of #332 is phase 4, #470: an `ADD COLUMN` clause of a
/// definition belongs there and is read and ignored until then, owner's ruling of 2026-12-03.)
#[test]
fn idx_fulltext_refused_on_pg() {
    scenario("idx_fulltext_refused_on_pg", |ctx| async move {
        // The PostgreSQL leg: FULLTEXT is not an index type PostgreSQL has.
        let case = Box::leak(Box::new(Case {
            pg: true,
            ..CASE_E9_PG
        }));
        with_pg(
            &ctx,
            case,
            Some("pg"),
            &[],
            |client, schema, mut eng, mut sc| async move {
                // The refusal names FULLTEXT as unsupported on this target, in the record.
                expect_recorded(
                    &mut eng,
                    &mut sc,
                    "E9",
                    "entity_names",
                    "pg",
                    &["ft_name"],
                    &["fulltext"],
                )
                .await?;
                let got = pg_idx(&client, &schema, "entity_names").await?;
                ensure!(
                    got.iter().all(|(n, ..)| !n.contains("ft_name")),
                    "E9 (c) PG: the refused FULLTEXT index reached the target: {got:?}",
                );
                Ok(())
            },
        )
        .await?;
        // The MYF leg of the same row: FULLTEXT over a column the family will not index.
        let case2 = Case {
            id: "E9",
            tag: "idx_e9_myf",
            ddl: B,
            view: "item_totals",
            select: SEL_TOTALS,
            decls: own_strs(vec!["CREATE FULLTEXT INDEX ft_amt ON item_totals (total)"]),
            declared: own_decls(vec![fulltext("ft_amt", &["total"])]),
            err: own_strs(vec!["FULLTEXT"]),
            pg: false,
        };
        let case2: &'static Case = Box::leak(Box::new(case2));
        let (_db, mut eng, mut sc) =
            open(&ctx, "idx_e9_myf", B, &spec_of(case2, None), &[]).await?;
        check_myf(&mut eng, &mut sc, case2, "source").await?;
        eng.stop().await
    });
}

const CASE_E10: Case = Case {
    id: "E10",
    tag: "idx_e10",
    ddl: B,
    view: "item_totals",
    select: SEL_TOTALS,
    decls: &["CREATE INDEX i_nope ON item_totals (nope)"],
    declared: &[decl("i_nope", &["nope"])],
    err: &["nope"],
    pg: true,
};

/// E10 — the declared column is not a column of the view. `edge · MYF · PG`
/// (a) H1's script with `CREATE INDEX i_nope ON item_totals (nope);`; (b) corpus `B`; (c) it never
/// reaches the target: `IDX = E`, the recorded refusal names `nope` and lists the view's columns,
/// and the view itself is built, `ready` and maintained without it (owner 2026-12-01: an index
/// never takes its view down).
#[test]
fn idx_unknown_column_errors() {
    scenario("idx_unknown_column_errors", |ctx| async move {
        case_both(&ctx, &CASE_E10).await
    });
}

/// E11 — a declared index too wide for the engine's key budget. `edge · MYF · PG`
/// (a) H1's view plus a wide text column: `CREATE INDEX i_wide ON item_totals (name, total,
/// owner_id);` where `name` is `VARCHAR(2000)` (so `(3072|2704) * 4` bytes overflow), and separately
/// a 17-column index; (b) corpus `B` widened by the extra column; (c) a named error from the existing
/// budget seam (`MY_KEY_BYTES 3072` / `PG_KEY_BYTES 2704` / `MAX_KEY_PARTS 16`, `fit_key` → `None`,
/// src/target/mod.rs:575-596, 695-752) that quotes the budget and the offending index; `IDX = E` on
/// **every** target the view has, including the one whose budget alone was too tight (`min_key_budget`
/// is the tightest over targets — the error must say which target); no partial index is created
/// anywhere. Two further legs pin WHAT the budget is computed FROM, not just the words it quotes:
/// the composite key `(id INT, big BIGINT UNSIGNED, small TINYINT, wide VARCHAR(K))` over corpus
/// `bu(K)`, accepted at K = 764 (13 fixed bytes + 764 characters at 4 bytes) and refused at
/// K = 765, so a plan that sizes the unsigned 64-bit part like the 1-byte one, or that renders the
/// wider key with a prefix the user never wrote, fails one of the two.
#[test]
fn idx_over_budget_errors_with_reason() {
    scenario("idx_over_budget_errors_with_reason", |ctx| async move {
        for (tag, decl, name) in [
            (
                "idx_e11_wide",
                "CREATE INDEX i_wide ON item_totals (name, total, owner_id)",
                "i_wide",
            ),
            (
                "idx_e11_parts",
                "CREATE INDEX i_many ON item_totals (owner_id, total, n, name, name, name, name, \
                 name, name, name, name, name, name, name, name, name, name)",
                "i_many",
            ),
        ] {
            let case = Box::leak(Box::new(Case {
                id: "E11",
                tag,
                ddl: BW,
                view: "item_totals",
                select: "SELECT owner_id, SUM(amount) AS total, COUNT(*) AS n, MAX(name) AS name \
                         FROM items GROUP BY owner_id",
                decls: own_strs(vec![decl]),
                declared: own_decls(vec![decl_(name)]),
                err: own_strs(vec![name]),
                pg: true,
            }));
            // (c) on every target the view has, the declared index is refused, not created.
            case_both(&ctx, case).await?;
            budget_refusal(&ctx, tag, case, name).await?;
        }
        // The same key at the two sides of the BYTE budget, over corpus `bu(K)`: `(id, big, small,
        // wide)` is 4 (INT, the target id) + 8 (`BIGINT UNSIGNED`) + 1 (`TINYINT`) fixed bytes plus
        // `K` characters at 4 bytes each, so `wide` fits whole up to (3072 - 13) / 4 = 764
        // characters. `idx_e11_width_fit` must carry the key exactly as declared, and one character
        // more must be refused rather than silently rendered as `wide(764)` (E8 refuses a prefix the
        // user never wrote). Together the two legs pin the per-part width and signedness the decision
        // is made from: size `BIGINT UNSIGNED` like `TINYINT` and the boundary moves to 766/767, so
        // the refused leg renders an index; size it like two `INT`s and the fitting leg is refused.
        // The MySQL family is the flavor with a byte boundary for this key: on the PostgreSQL widths
        // a `varchar` part is `must_prefix` (src/target/postgres.rs:786-831) so `fit_key` has no whole
        // size for it at ANY `K` — its flip is the 16/17-part one, pinned with the same mix of signed
        // and unsigned widths in `index_key_budget_refused_before_render` (src/target/mod.rs).
        for (tag, k, refused) in [
            ("idx_e11_width_fit", 764u32, false),
            ("idx_e11_width_over", 765u32, true),
        ] {
            let ddl = bu(k);
            let case = Box::leak(Box::new(Case {
                id: "E11",
                tag,
                ddl,
                view: "item_wide",
                select: SEL_WIDE,
                decls: &["CREATE INDEX i_width ON item_wide (id, big, small, wide)"],
                declared: own_decls(vec![decl("i_width", &["id", "big", "small", "wide"])]),
                err: if refused {
                    own_strs(vec!["i_width"])
                } else {
                    &[][..]
                },
                // myf-only, for the reason in the comment above.
                pg: false,
            }));
            // (c) the fitting key is created whole (cols, order and SHOW CREATE shape are asserted
            // by `case_both`); the one-character-wider key is refused by the budget seam.
            case_both(&ctx, case).await?;
            if refused {
                budget_refusal(&ctx, tag, case, "i_width").await?;
            }
        }
        Ok(())
    });
}

/// (c) E11: the refusal is the budget seam's own error — it quotes the budget (`MY_KEY_BYTES` 3072 /
/// `PG_KEY_BYTES` 2704 / `MAX_KEY_PARTS` 16) and names the target whose budget was the tightest —
/// and no partial index of the declared key is created on the source.
async fn budget_refusal(ctx: &Ctx, tag: &str, case: &Case, name: &str) -> Result<()> {
    let (_db, mut eng, mut sc) = open(ctx, tag, case.ddl, &spec_of(case, None), &[]).await?;
    let rec = expect_recorded(
        &mut eng,
        &mut sc,
        case.id,
        case.view,
        "source",
        &[name],
        &[],
    )
    .await?;
    let msg = rec
        .iter()
        .find(|f| f.index == name)
        .map(|f| f.reason.clone())
        .unwrap_or_default();
    let quoted = ["3072", "2704", "16", "key", "budget"];
    ensure!(
        quoted.iter().any(|w| msg.to_ascii_lowercase().contains(w)),
        "{} (c): {name}: the error must quote the key budget (MY_KEY_BYTES 3072 / PG_KEY_BYTES 2704 \
         / MAX_KEY_PARTS 16); it says: {msg:?}",
        case.id,
    );
    ensure!(
        msg.to_ascii_lowercase().contains("target")
            || msg.to_ascii_lowercase().contains("postgres")
            || msg.to_ascii_lowercase().contains("mysql"),
        "{} (c): {name}: the error must say which target's budget was too tight; it says: {msg:?}",
        case.id,
    );
    // (c) no partial index anywhere.
    let got = myf_idx(&mut sc, case.view).await?;
    ensure!(
        got.iter().all(|(n, ..)| n != name),
        "{} (c): the over-budget index `{name}` was created anyway: {got:?}",
        case.id,
    );
    drop(_db);
    eng.stop().await?;
    Ok(())
}

// ---------------------------------------------------------------------------------------------
// #648 — a declared FULLTEXT is a FULLTEXT: its own rules, not the B-tree's byte budget
// ---------------------------------------------------------------------------------------------

/// Corpus `BX` — corpus `B`'s shape widened by the seventeen character/text columns #648's
/// declarations index: `t1`…`t5` are `VARCHAR(255)` and `body`/`notes` are `TEXT` (the seven the
/// wide declaration is over — as a B-tree key that is 5 × 255 × 4 = 5100 bytes before the two
/// columns no B-tree indexes whole, so it is far past `MY_KEY_BYTES` 3072), and `x1`…`x10` are ten
/// more `VARCHAR(255)` columns so the 17-part case declares over columns the view really has rather
/// than over the same one twice, and `blb` is one `BLOB` — the type #660's guard is about: InnoDB
/// builds a FULLTEXT over character and text columns only, so a FULLTEXT over it is refused by
/// lazyview's own rule and never handed to the server. The rows are neutral text; `ftsneedle` is the
/// token the `MATCH … AGAINST` leg searches for — longer than `innodb_ft_min_token_size` (3) and no
/// stopword.
fn bx() -> &'static [&'static str] {
    let mut create = String::from("CREATE TABLE documents (id INT PRIMARY KEY");
    for i in 1..=5 {
        create.push_str(&format!(", t{i} VARCHAR(255) NOT NULL"));
    }
    create.push_str(", body TEXT NOT NULL, notes TEXT NOT NULL");
    for i in 1..=10 {
        create.push_str(&format!(", x{i} VARCHAR(255) NOT NULL"));
    }
    // Last, so the pinned value list below keeps its positions: the BINARY string of the corpus,
    // the one column no FULLTEXT rule of either product accepts.
    create.push_str(", blb BLOB NULL)");
    let mut insert = String::from("INSERT INTO documents VALUES ");
    for (i, name) in ["alpha", "beta", "gamma"].iter().enumerate() {
        if i > 0 {
            insert.push(',');
        }
        // The search token goes into row 1's `body` and nowhere else, so the MATCH leg has exactly
        // one answer to find.
        let body = if i == 0 { "ftsneedle" } else { "quiet" };
        insert.push_str(&format!(
            "({},'{}','row','row','row','row','{body}','note'",
            i + 1,
            name
        ));
        for _ in 1..=10 {
            insert.push_str(",'x'");
        }
        insert.push_str(",'blb')");
    }
    own_strs(vec![
        Box::leak(create.into_boxed_str()),
        Box::leak(insert.into_boxed_str()),
    ])
}

/// The (a) script's projection: every column of `BX` keeps its own type in the view, which is what
/// the FULLTEXT rules are read from.
const SEL_DOCS: &str = "SELECT id, t1, t2, t3, t4, t5, body, notes, x1, x2, x3, x4, x5, x6, x7, \
                        x8, x9, x10, blb FROM documents";

/// (a) the six declarations of the case, over `BX`'s view: the wide FULLTEXT #648 says is refused,
/// the same columns twice as a B-tree (the 7-column key, and the 5-column one whose ONLY fault is
/// its 5100 bytes), a FULLTEXT over 17 columns, a FULLTEXT over the view's `INT` column, and a
/// FULLTEXT over its `BLOB` column (#660's guard).
const FT_WIDE: &str =
    "CREATE FULLTEXT INDEX ft_wide ON doc_search (t1, t2, t3, t4, t5, body, notes)";
const BT_WIDE: &str = "CREATE INDEX i_wide ON doc_search (t1, t2, t3, t4, t5, body, notes)";
const BT_BYTES: &str = "CREATE INDEX i_bytes ON doc_search (t1, t2, t3, t4, t5)";
const FT_MANY: &str = "CREATE FULLTEXT INDEX ft_many ON doc_search (t1, t2, t3, t4, t5, body, \
                       notes, x1, x2, x3, x4, x5, x6, x7, x8, x9, x10)";
const FT_INT: &str = "CREATE FULLTEXT INDEX ft_id ON doc_search (id)";
/// #660's guard: `BLOB` is a BINARY string, which neither product builds a FULLTEXT over, so the
/// refusal is lazyview's own rule and the statement is never sent.
const FT_BLOB: &str = "CREATE FULLTEXT INDEX ft_blb ON doc_search (blb)";

/// The seven columns of `FT_WIDE`, as `SHOW CREATE TABLE` and `MATCH … AGAINST` must spell them.
const FT_WIDE_COLS: &[&str] = &["t1", "t2", "t3", "t4", "t5", "body", "notes"];

/// (c) #648: a `FULLTEXT` declaration of the MySQL family is measured by the FULLTEXT rules and
/// built as written, while every B-tree keeps the byte budget.
/// `happy + edge · MYF (mysql80, mysql84, mariadb1011 — the flavors the issue names) · PG: n/a,
/// E9 (`idx_fulltext_refused_on_pg`) owns the PostgreSQL refusal`
/// (a) `CREATE VIEW doc_search AS SELECT id, t1 … x10, blb FROM documents;` + `CREATE FULLTEXT INDEX
/// ft_wide ON doc_search (t1, t2, t3, t4, t5, body, notes);` — five `VARCHAR(255)` (5100 bytes at
/// utf8mb4) plus two `TEXT`, a key no B-tree of this family can hold; (b) corpus `BX`; (c) the
/// index is BUILT as `FULLTEXT KEY `ft_wide` (`t1`, `t2`, `t3`, `t4`, `t5`, `body`, `notes`)` —
/// whole columns, no prefix on any of them — and `MATCH … AGAINST` is answered from it, `EXPLAIN`
/// naming `ft_wide` as the key it chose. (d) the refusals that ARE the FULLTEXT's own rules, each
/// one ERROR line naming the index, the view and the rule, with the view `ready` and maintained
/// without it (owner 2026-12-01): 17 columns over `MAX_KEY_PARTS` 16, an `INT` column and a `BLOB`
/// column where the family indexes only character and text (#660) — and none of the three is ever a
/// statement the server was asked to refuse, which the binlog says. (e) the B-tree legs, which #648
/// must not touch: the same columns as a B-tree are still refused by `MY_KEY_BYTES`, both the
/// 7-column key and the 5-`VARCHAR(255)` one.
#[test]
fn idx_fulltext_wide_builds_and_its_own_rules_refuse() {
    scenario(
        "idx_fulltext_wide_builds_and_its_own_rules_refuse",
        |ctx| async move {
            let case = Box::leak(Box::new(Case {
                id: "FT-648",
                tag: "idx_ft_wide",
                ddl: bx(),
                view: "doc_search",
                select: SEL_DOCS,
                decls: own_strs(vec![FT_WIDE]),
                declared: own_decls(vec![fulltext("ft_wide", FT_WIDE_COLS)]),
                err: &[],
                // PostgreSQL has no FULLTEXT index type at all: E9 owns that leg.
                pg: false,
            }));
            // (a)+(b)+(c) the declaration the family builds: the view is ready, the index set is
            // E ∪ { ft_wide }, and SHOW CREATE TABLE renders it (`check_myf` waits for the pass).
            let (db, mut eng, mut sc) =
                open(&ctx, "idx_ft_wide", case.ddl, &spec_of(case, None), &[]).await?;
            check_myf(&mut eng, &mut sc, case, "source").await?;
            // (c) the key as the SERVER stores it: whole columns, no `(\d+)` prefix on any part.
            // Compared with the whitespace gone, because `SHOW CREATE TABLE` renders the key parts
            // comma-separated without spaces — the assertion is about the PARTS (whole columns, in
            // order), not about how the server lays them out on the line.
            let ddl = myf_show_create(&mut sc, "doc_search").await?;
            let head = "FULLTEXT KEY `ft_wide` (";
            let rendered = ddl
                .lines()
                .find_map(|l| {
                    let i = l.find(head)?;
                    l[i + head.len()..].split(')').next()
                })
                .map(|s| s.to_ascii_lowercase().replace(' ', ""))
                .unwrap_or_default();
            let want = FT_WIDE_COLS
                .iter()
                .map(|c| format!("`{c}`"))
                .collect::<Vec<_>>()
                .join(",")
                .to_ascii_lowercase();
            ensure!(
                rendered == want,
                "FT-648 (c): SHOW CREATE TABLE must render the FULLTEXT key over whole columns as \
                 `{want}` — a prefix length on a FULLTEXT part is something neither product \
                 accepts, and the byte budget that would have invented one has no say here; the \
                 table renders {rendered:?} in:\n{ddl}"
            );
            // (c) the index is not decoration: the text search the declaration exists for is
            // answered from it. The rows are the corpus's, so the answer is exactly row 1 — the one
            // whose `body` holds the token.
            let hits = rows(
                &mut sc,
                &format!(
                    "SELECT id FROM doc_search WHERE MATCH({}) AGAINST ('ftsneedle' IN NATURAL \
                     LANGUAGE MODE) ORDER BY id",
                    FT_WIDE_COLS.join(", ")
                ),
            )
            .await?;
            let ids: Vec<String> = hits
                .into_iter()
                .filter_map(|r| r.into_iter().next().flatten())
                .collect();
            ensure!(
                ids == ["1"],
                "FT-648 (c): MATCH … AGAINST over the indexed columns must find the one row that \
                 holds the token; it found {ids:?}"
            );
            // The plan the SERVER made for that search: it must name `ft_wide` as the index it
            // chose. Read through the harness's reader, which knows both of the family's JSON plan
            // shapes — the 8.x/MariaDB `"key"` and the `"index_name"` of MySQL 9.x's version-2
            // output (`explain_json_format_version` 2) — so the claim is the same one on every
            // flavor, and a plan that names no index at all can never read as a choice.
            let plan = explain_plan(
                &mut sc,
                &format!(
                    "SELECT id FROM doc_search WHERE MATCH({}) AGAINST ('ftsneedle' IN NATURAL \
                     LANGUAGE MODE)",
                    FT_WIDE_COLS.join(", ")
                ),
            )
            .await?;
            ensure!(
                plan.chose("ft_wide"),
                "FT-648 (c): EXPLAIN must show the server choosing the FULLTEXT key `ft_wide` for \
                 MATCH … AGAINST; its plan names {:?} in:\n{}",
                plan.keys,
                plan.text
            );
            // The view still maintains its rows with the index on the table.
            verify(
                &ctx,
                &mut eng,
                &db,
                std::slice::from_ref(&spec_of(case, None)),
                "FT-648: the view with its built FULLTEXT",
            )
            .await?;
            drop(db);
            eng.stop().await?;

            // (d) the B-tree over the SAME columns keeps the byte budget #648 takes off the FULLTEXT
            // arm: 5100 bytes of VARCHAR(255) (and two columns no B-tree indexes whole) are still
            // the named budget refusal, and nothing is created.
            for (tag, decl, name) in [
                ("idx_ft_wide_btree", BT_WIDE, "i_wide"),
                // The five columns alone: 5 × 255 × 4 = 5100 > 3072, so the refusal here can only
                // be the BYTE sum — the FULLTEXT arm of the seam must not have leaked into the
                // B-tree one.
                ("idx_ft_bytes_btree", BT_BYTES, "i_bytes"),
            ] {
                let c = Box::leak(Box::new(Case {
                    id: "FT-648",
                    tag,
                    ddl: bx(),
                    view: "doc_search",
                    select: SEL_DOCS,
                    decls: own_strs(vec![decl]),
                    declared: own_decls(vec![decl_(name)]),
                    err: own_strs(vec![name]),
                    pg: false,
                }));
                budget_refusal(&ctx, tag, c, name).await?;
            }

            // (e) the three refusals that ARE the FULLTEXT's own rules: each one recorded, each one
            // ONE ERROR line, none of them ever a statement the server was asked to refuse.
            for (tag, decl, name, words) in [
                (
                    "idx_ft_parts_cap",
                    FT_MANY,
                    "ft_many",
                    // The rule, quoted as the seam states it, plus the index and the view it names.
                    &["fulltext", "max_key_parts", "16", "ft_many", "doc_search"][..],
                ),
                (
                    "idx_ft_int_column",
                    FT_INT,
                    "ft_id",
                    &["fulltext", "int", "ft_id", "doc_search"][..],
                ),
                (
                    // #660's guard (owner, 2026-12-13): a `BLOB` is a BINARY string and InnoDB
                    // builds a FULLTEXT over `CHAR`/`VARCHAR`/`TEXT` only, so this is lazyview's own
                    // named refusal — the same line the `INT` column earns — and not whatever raw
                    // error the server would have answered with.
                    "idx_ft_blob_column",
                    FT_BLOB,
                    "ft_blb",
                    &[
                        "fulltext",
                        "blob",
                        "char",
                        "varchar",
                        "text",
                        "ft_blb",
                        "doc_search",
                    ][..],
                ),
            ] {
                let c = Box::leak(Box::new(Case {
                    id: "FT-648",
                    tag,
                    ddl: bx(),
                    view: "doc_search",
                    select: SEL_DOCS,
                    decls: own_strs(vec![decl]),
                    declared: own_decls(vec![decl_(name)]),
                    err: own_strs(vec![name]),
                    pg: false,
                }));
                let (_db, mut eng, mut sc) = open(&ctx, tag, c.ddl, &spec_of(c, None), &[]).await?;
                // The index-failure rule, end to end: recorded in `failed_indexes`, ONE ERROR line,
                // listed by /stats, and the view `ready` with no `last_error` of its own.
                let rec =
                    expect_recorded(&mut eng, &mut sc, c.id, c.view, "source", &[name], words)
                        .await?;
                let msg = rec
                    .iter()
                    .find(|f| f.index == name)
                    .map(|f| f.reason.clone())
                    .unwrap_or_default();
                // The ONE line names the three things an operator needs to fix it.
                for w in [name, "doc_search", "fulltext"] {
                    ensure!(
                        msg.to_ascii_lowercase().contains(&w.to_ascii_lowercase()),
                        "FT-648 (e): {name}: the refusal must name the index, the view and the \
                         rule it breaks (it says {msg:?})"
                    );
                }
                // (e) and nothing of the refused key reaches the table.
                let got = myf_idx(&mut sc, c.view).await?;
                ensure!(
                    got.iter().all(|(n, ..)| n != name),
                    "FT-648 (e): the refused FULLTEXT `{name}` was created anyway: {got:?}",
                );
                // …and the SERVER never answered it either: the reason is lazyview speaking for the
                // product (#332), not a server error quoted back. That is the witness here, and not
                // the binlog: a `CREATE INDEX` the server refuses is an atomic DDL that failed, and a
                // failed DDL leaves no event at all, so the binlog reads the same whether the
                // statement was asked and refused or never asked. The record says which.
                ensure!(
                    !msg.contains("Server error") && !msg.contains("ERROR 1"),
                    "FT-648 (e): {name}: a FULLTEXT the product's own rule refuses is refused \
                     before anything is sent, so the record must be lazyview's own words and not a \
                     server error quoted back: {msg:?}"
                );
                drop(_db);
                eng.stop().await?;
            }
            Ok(())
        },
    );
}

/// The UNIQUE declaration of the E12 cases, over H2's view.
const UNIQUE_STATUS: &str = "CREATE UNIQUE INDEX u_status_grp ON entity_status (status, grp)";
const UNIQUE_STATUS_DECL: Decl = unique("u_status_grp", &["status", "grp"]);

/// The view's rows on its target (`(id, grp, status)` as text, by `id`): the MySQL-family table on
/// the source, or the PostgreSQL one when `pg` names the client and schema.
async fn status_rows(
    c: &mut Conn,
    pg: Option<(&Client, &str)>,
) -> Result<Vec<Vec<Option<String>>>> {
    match pg {
        None => rows(c, "SELECT id, grp, status FROM entity_status ORDER BY id").await,
        Some((client, schema)) => Ok(client
            .query(
                &format!(
                    "SELECT id::text, grp::text, status::text FROM \"{schema}\".entity_status \
                     ORDER BY id"
                ),
                &[],
            )
            .await?
            .iter()
            .map(|r| (0..3).map(|i| r.get::<_, Option<String>>(i)).collect())
            .collect()),
    }
}

/// The view's declared (non-engine) index names on its target.
async fn status_idx(c: &mut Conn, pg: Option<(&Client, &str)>) -> Result<Vec<String>> {
    let got = match pg {
        None => myf_idx(c, "entity_status").await?,
        Some((client, schema)) => pg_idx(client, schema, "entity_status").await?,
    };
    Ok(got
        .into_iter()
        .map(|(n, ..)| n)
        .filter(|n| !engine_key(n))
        .collect())
}

/// Waits (bounded, 50 ms) until the view holds exactly the source's rows. The callers write and
/// then stop, so this compares at convergence — the only comparison that proves anything.
async fn converged(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    pg: Option<(&Client, &str)>,
) -> Result<()> {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        eng.check_alive()?;
        let want = rows(c, "SELECT id, grp, status FROM entities ORDER BY id").await?;
        let got = status_rows(c, pg).await?;
        if got == want {
            return Ok(());
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{case} (c): the view never reached the source's rows (the flush must never stall on a \
             declared index, and a row must never replace another): view {got:?}, source {want:?}",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// [`converged`] with one row in the view's table the source does not have, `extra` (a row written
/// there by hand, `(id, grp, status)` as text): the view holds exactly the source's rows and it.
async fn converged_beside(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    pg: Option<(&Client, &str)>,
    extra: &[Option<String>],
) -> Result<()> {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        eng.check_alive()?;
        // Compared as sets of rows: the hand-written row has no place in the source's order.
        let mut want = rows(c, "SELECT id, grp, status FROM entities").await?;
        want.push(extra.to_vec());
        want.sort();
        let mut got = status_rows(c, pg).await?;
        got.sort();
        if got == want {
            return Ok(());
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{case} (c): the view never reached the source's rows beside the hand-written one (the \
             flush must never stall on a declared index, and a row must never replace another): \
             view {got:?}, wanted {want:?}",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// Opens a case like [`open`], with the MySQL family's binlog position taken after the corpus and
/// before the engine starts: what [`unproven_refused`] reads to prove no `CREATE` of a refused
/// declaration ever reached the target.
async fn open_marked(
    ctx: &Ctx,
    tag: &str,
    ddl: &[&str],
    spec: &ViewSpec,
    ov: &[(&str, &str)],
) -> Result<(Db, Engine, Conn, (String, u64))> {
    let db = ctx.new_db(tag).await?;
    let mut c = db.conn().await?;
    exec_all(&mut c, ddl).await?;
    ensure_lazyview_table(&mut c).await?;
    add_views(&mut c, std::slice::from_ref(spec)).await?;
    let since = myf_binlog_pos(&mut c).await?;
    let eng = ctx.start_engine(&db, ov)?;
    Ok((db, eng, c, since))
}

/// The proof gate's refusal contract at the start of a case whose declared UNIQUEs the view's
/// SELECT cannot prove — a join or a keyless view, which only the later join rung (R4) could prove
/// and which stays refused (owner 2026-12-29): the view `ready` with no `last_error`, every
/// declaration recorded with the gate's reason and said by ONE ERROR line, none of them on the
/// table, and on the MySQL family (`since`) no `CREATE` of any of them in the binlog.
async fn unproven_refused(
    eng: &mut Engine,
    sc: &mut Conn,
    case: &Case,
    target: &str,
    pg: Option<(&Client, &str)>,
    since: Option<&(String, u64)>,
) -> Result<()> {
    let names: Vec<&str> = case.declared.iter().map(|d| d.name).collect();
    expect_recorded(
        eng,
        sc,
        case.id,
        case.view,
        target,
        &names,
        &["does not prove"],
    )
    .await?;
    unproven_absent(eng, sc, case, pg, "the build").await?;
    if let Some(since) = since {
        for d in case.declared {
            let ddl = myf_index_ddl(sc, since, d.name).await?;
            ensure!(
                ddl.is_empty(),
                "{} (c): `{}`, which the SELECT does not prove, reached the target: {ddl:?}",
                case.id,
                d.name,
            );
        }
    }
    Ok(())
}

/// After `what`: none of the refused declarations is on the table, and each is still said by
/// exactly ONE ERROR line of this engine's log.
async fn unproven_absent(
    eng: &mut Engine,
    sc: &mut Conn,
    case: &Case,
    pg: Option<(&Client, &str)>,
    what: &str,
) -> Result<()> {
    let got = idx_names(sc, pg, case.view).await?;
    for d in case.declared {
        ensure!(
            !got.iter().any(|n| n.ends_with(d.name)),
            "{} (c) after {what}: `{}`, which the SELECT does not prove, is on the table: {got:?}",
            case.id,
            d.name,
        );
        let n = failed_error_lines(&eng.log_path, d.name)?;
        ensure!(
            n == 1,
            "{} (c) after {what}: the refusal of `{}` must be ONE ERROR line, it is {n}: {:?}",
            case.id,
            d.name,
            reported_lines(&eng.log_path, d.name)?,
        );
    }
    Ok(())
}

/// The end of a refused case: a further recheck period (two more reads of the target are the
/// period coming round, not time having passed) adds no ERROR and builds nothing, the record still
/// names every declaration, and nothing was rebuilt since `snap`.
async fn unproven_quiet(
    eng: &mut Engine,
    sc: &mut Conn,
    case: &Case,
    target: &str,
    pg: Option<(&Client, &str)>,
    snap: &lazyview::Snapshot,
) -> Result<()> {
    let reads = eng.snapshot().index_catalog_reads;
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        if eng.snapshot().index_catalog_reads >= reads + 2 {
            break;
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{} (c): no recheck period ran, so the pass that must stay silent was never measured",
            case.id,
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    unproven_absent(eng, sc, case, pg, "a recheck period").await?;
    let rec = failed_record(sc, case.view, target).await?;
    for d in case.declared {
        ensure!(
            rec.iter().any(|f| f.index == d.name),
            "{} (c): the record lost `{}`: {rec:?}",
            case.id,
            d.name,
        );
    }
    let d = eng.snapshot().since(snap);
    ensure!(
        d.full_rebuilds == 0,
        "{} (c): the refused declarations rebuilt the view ({})",
        case.id,
        d.full_rebuilds,
    );
    Ok(())
}

/// A restart of a refused case's MySQL-family leg: the record is read back, the start says each
/// refusal once more (owner 2026-12-04: one line per recorded declaration per target per start),
/// nothing is built, and the view is `ready` again. Returns the new engine.
async fn unproven_restart(
    ctx: &Ctx,
    db: &Db,
    eng: Engine,
    sc: &mut Conn,
    case: &Case,
) -> Result<Engine> {
    eng.stop().await?;
    let mut eng = ctx.start_engine(db, &[])?;
    let reads_at_start = eng.snapshot().index_catalog_reads;
    settle(
        &mut eng,
        sc,
        case.id,
        case.view,
        "source",
        "ready",
        t_ready(),
    )
    .await?;
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        if eng.snapshot().index_catalog_reads > reads_at_start {
            break;
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{} (c) restart: the restarted engine never asked the target for its indexes",
            case.id,
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    unproven_absent(&mut eng, sc, case, None, "a restart").await?;
    let rec = failed_record(sc, case.view, "source").await?;
    for d in case.declared {
        ensure!(
            rec.iter().any(|f| f.index == d.name),
            "{} (c) restart: the record of `{}` did not survive the restart: {rec:?}",
            case.id,
            d.name,
        );
    }
    Ok(eng)
}

/// Waits (bounded, 50 ms) until the declared `u_status_grp` is on the view's table.
async fn unique_built(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    pg: Option<(&Client, &str)>,
) -> Result<()> {
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        let got = status_idx(c, pg).await?;
        if got.iter().any(|n| n == UNIQUE_STATUS_DECL.name) {
            return Ok(());
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{case} (c): the satisfiable UNIQUE `u_status_grp` was never built: the table carries \
             {got:?}",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// E12 — a declared UNIQUE index the view's SELECT does not prove. `edge · MYF · PG`
/// (a) H2's view, the UNIQUE declaration appended **after** the view is live; (b) corpus `A` (no
/// source key on `(grp, status)`, so the query proves nothing over those columns) plus `INSERT INTO
/// entities VALUES (14, 1, 'new')` through the binlog (a second `('new',1)`); (c) the owner's failure
/// rule (2026-12-01, 2026-12-02) with the proof gate (owner 2026-12-29) as the reason: ONE ERROR line
/// and the record (`_lazyview_state.failed_indexes`, GET /stats and its gauge) naming what the SELECT
/// does not prove, no `CREATE` of it in the binlog; the view stays `ready`, keeps its rows and its
/// previous index set and is not rebuilt. The declaration is FORGOTTEN: whatever the data, neither the
/// passes, nor a reload, nor a restart build it — no retry, no repair. The record it leaves is what
/// the next start reads back, and that start says the refusal AGAIN — exactly one line per recorded
/// declaration per target (owner, 2026-12-04) — while the periodic recheck adds none. A CHANGED
/// declaration — one the SELECT proves, as it holds the view's key `id` — gets its one new attempt,
/// and is built. The server's own refusal of a proven declaration is
/// [`idx_unique_proven_refused_by_the_rows_reports_and_survives`]. RED before the gate: the
/// declaration was built over the seeded rows and refused only by the duplicate.
#[test]
fn idx_unique_violated_reports_and_survives() {
    scenario(
        "idx_unique_violated_reports_and_survives",
        |ctx| async move {
            let spec = ViewSpec::new("entity_status", Kind::Incremental, SEL_STATUS);
            let (db, mut eng, mut sc) = open(
                &ctx,
                "idx_e12",
                A,
                &spec,
                &[("LAZYVIEW_TEST_INDEX_RECHECK_MS", "400")],
            )
            .await?;
            unique_refused(&mut eng, &mut sc, "source", None, Refused::Unproven).await?;
            // (c) forgotten: the user fixes the data, and nothing builds the index any more.
            exec(&mut sc, "DELETE FROM entities WHERE id = 14").await?;
            converged(&mut eng, &mut sc, "E12", None).await?;
            for round in 0..2u32 {
                // A restart: the record is read back, and the pass after it skips it.
                eng.stop().await?;
                eng = ctx.start_engine(
                    &db,
                    &[("LAZYVIEW_TEST_INDEX_RECHECK_MS", "400")],
                )?;
                // The counter the two waits below measure the start's index pass against: the pass
                // that judges the record the start read back is the pass that asks this target for
                // its indexes, so its read is the witness that the line was written (or never was).
                let reads_at_start = eng.snapshot().index_catalog_reads;
                settle(
                    &mut eng,
                    &mut sc,
                    "E12",
                    "entity_status",
                    "source",
                    "ready",
                    t_ready(),
                )
                .await?;
                // A reload of the row, then writes applied after it: the start's pass and the
                // passes of the flushes that applied them all ran with the declaration in place.
                touch_definition(&mut sc, "entity_status").await?;
                for k in 0..2u32 {
                    let id = 20 + 2 * round + k;
                    exec(
                        &mut sc,
                        &format!("INSERT INTO entities VALUES ({id}, 7, 'r{id}')"),
                    )
                    .await?;
                    converged(&mut eng, &mut sc, "E12", None).await?;
                }
                let got = status_idx(&mut sc, None).await?;
                ensure!(
                    got.is_empty(),
                    "E12 (c) round {round}: the failed declaration was tried again (no retry, no \
                     repair: owner 2026-12-01): the table carries {got:?}",
                );
                ensure!(
                    failed_record(&mut sc, "entity_status", "source")
                        .await?
                        .iter()
                        .any(|f| f.index == "u_status_grp"),
                    "E12 (c) round {round}: the record did not survive the restart",
                );
                // (c) the owner's ruling of 2026-12-04: a broken declaration is said AGAIN at every
                // START — one line per recorded declaration per target, in the same words the pass
                // used when the declaration was refused — and NEVER on the periodic recheck, which
                // the record deduplicates. The start's line is waited for as the start's own work
                // (`start_engine` returns while the engine is still connecting, and counting the
                // lines before its first read counts an empty file: engine-1.log held 0 lines).
                let deadline = std::time::Instant::now() + t_ready();
                loop {
                    eng.check_alive()?;
                    if eng.snapshot().index_catalog_reads > reads_at_start {
                        break;
                    }
                    ensure!(
                        std::time::Instant::now() <= deadline,
                        "E12 (c) round {round}: the restarted engine never asked this target for \
                         its indexes, so the record the start read back was never judged",
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                let n = failed_error_lines(&eng.log_path, "u_status_grp")?;
                ensure!(
                    n == 1,
                    "E12 (c) round {round}: a start says the forgotten failure exactly once (owner \
                     2026-12-04: at every start, in the words the pass used); it said it {n} times: \
                     {:?}",
                    reported_lines(&eng.log_path, "u_status_grp")?,
                );
                // (c) and ZERO lines from a further recheck period: two more reads of the target is
                // the period coming round again (the read window is half of it, `IDX_READ_TTL`), not
                // time having passed. The declaration stays forgotten, so nothing here re-arms a
                // pass with work to do: what the pass asks, it only asks.
                let reads_after_start = eng.snapshot().index_catalog_reads;
                let deadline = std::time::Instant::now() + t_ready();
                loop {
                    eng.check_alive()?;
                    if eng.snapshot().index_catalog_reads >= reads_after_start + 2 {
                        break;
                    }
                    ensure!(
                        std::time::Instant::now() <= deadline,
                        "E12 (c) round {round}: no recheck period ran after the start, so the pass \
                         that must stay silent was never measured",
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                let n = failed_error_lines(&eng.log_path, "u_status_grp")?;
                ensure!(
                    n == 1,
                    "E12 (c) round {round}: the periodic recheck added to the forgotten failure's \
                     ERROR ({n} lines, the start owes one): {:?}",
                    reported_lines(&eng.log_path, "u_status_grp")?,
                );
                let rebuilt = eng.snapshot().full_rebuilds;
                ensure!(
                    rebuilt == 0,
                    "E12 (c) round {round}: the restart rebuilt the view ({rebuilt})",
                );
            }
            // (c) a CHANGED declaration gets its one new attempt — built, as the SELECT proves
            // it (it holds the view's key `id`) — and its record is gone.
            set_definition(
                &mut sc,
                "entity_status",
                &script(
                    "entity_status",
                    SEL_STATUS,
                    &["CREATE UNIQUE INDEX u_status_grp ON entity_status (grp, status, id)"],
                ),
            )
            .await?;
            wait_myf_idx(
                &mut eng,
                &mut sc,
                "E12",
                "entity_status",
                "source",
                &[unique("u_status_grp", &["grp", "status", "id"])],
                t_ready(),
            )
            .await?;
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            while !failed_record(&mut sc, "entity_status", "source")
                .await?
                .is_empty()
            {
                ensure!(
                    std::time::Instant::now() < deadline,
                    "E12 (c): the changed declaration was built but its old record stayed",
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            drop(db);
            eng.stop().await?;
            with_pg(
                &ctx,
                &CASE_E12_PG,
                Some("pg"),
                &[("LAZYVIEW_TEST_INDEX_RECHECK_MS", "400")],
                |client, schema, mut eng, mut sc| async move {
                    let pg = Some((&client, schema.as_str()));
                    unique_refused(&mut eng, &mut sc, "pg", pg, Refused::Unproven).await?;
                    let invalid = pg_invalid(&client, &schema, "entity_status").await?;
                    ensure!(
                        invalid.is_empty(),
                        "E12 (c) PG: the refused declaration left an INVALID index: {invalid:?}",
                    );
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// E12's PostgreSQL leg: the same view, nothing declared at create.
const CASE_E12_PG: Case = Case {
    id: "E12",
    tag: "idx_e12_pg",
    ddl: A,
    view: "entity_status",
    select: SEL_STATUS,
    decls: &[],
    declared: &[],
    err: &[],
    pg: true,
};

/// Who refuses [`unique_refused`]'s declaration.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Refused {
    /// The proof gate: over corpus `A` the SELECT proves nothing over `(status, grp)`, so the
    /// declaration is refused before any statement reaches the target, whatever the rows hold.
    Unproven,
    /// The target itself: over corpus `AU` the SELECT proves the declaration, and a row written into
    /// the view's table by hand holds a second `('new',1)`, so the server answers the `CREATE` with
    /// the duplicate. A source change cannot produce that row: the source key forbids it.
    ByRows,
}

/// Writes one row into a view's own table by hand: an operator writing where only lazyview writes,
/// which is the one way a declaration the SELECT proves meets a duplicate on its target.
async fn hand_row(
    sc: &mut Conn,
    pg: Option<(&Client, &str)>,
    view: &str,
    cols: &str,
    values: &str,
) -> Result<()> {
    match pg {
        None => {
            exec(
                sc,
                &format!("INSERT INTO {view} ({cols}) VALUES ({values})"),
            )
            .await
        }
        Some((client, schema)) => {
            client
                .execute(
                    &format!("INSERT INTO \"{schema}\".{view} ({cols}) VALUES ({values})"),
                    &[],
                )
                .await
                .with_context(|| format!("a hand-written row into {view}"))?;
            Ok(())
        }
    }
}

/// Deletes the rows [`hand_row`] wrote (`cond` names them) from a view's own table.
async fn drop_hand_row(
    sc: &mut Conn,
    pg: Option<(&Client, &str)>,
    view: &str,
    cond: &str,
) -> Result<()> {
    match pg {
        None => exec(sc, &format!("DELETE FROM {view} WHERE {cond}")).await,
        Some((client, schema)) => {
            client
                .execute(
                    &format!("DELETE FROM \"{schema}\".{view} WHERE {cond}"),
                    &[],
                )
                .await
                .with_context(|| format!("deleting the hand-written row of {view}"))?;
            Ok(())
        }
    }
}

/// The index DDL of the binlog since `since` that names `index` (MySQL family): what the target was
/// asked to build. A declaration the gate refuses must leave this empty.
async fn myf_index_ddl(sc: &mut Conn, since: &(String, u64), index: &str) -> Result<Vec<String>> {
    let schema = rows(sc, "SELECT DATABASE()")
        .await?
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next().flatten())
        .context("SELECT DATABASE()")?;
    let needle = index.to_ascii_lowercase();
    Ok(myf_binlog_statements(sc, since, &schema)
        .await?
        .into_iter()
        .filter(|st| {
            let st = st.to_ascii_lowercase();
            st.contains(&needle)
                && (st.contains("create") || st.contains(" add "))
                && (st.contains("index") || st.contains("key"))
                && !st.contains("_lazyview")
        })
        .collect())
}

/// E12 (b)+(c) on one target: the UNIQUE is appended to the live view and refused — by the proof
/// gate or by the target (`how`) — and the refusal is recorded while the view stays `ready` with its
/// rows and its index set, with no rebuild.
async fn unique_refused(
    eng: &mut Engine,
    sc: &mut Conn,
    target: &str,
    pg: Option<(&Client, &str)>,
    how: Refused,
) -> Result<()> {
    settle(eng, sc, "E12", "entity_status", target, "ready", t_ready()).await?;
    match how {
        // (b) a second ('new',1) through the binlog, in the view before (c) samples what it keeps:
        // the gate's answer does not depend on it.
        Refused::Unproven => {
            exec(sc, "INSERT INTO entities VALUES (14, 1, 'new')").await?;
            converged(eng, sc, "E12", pg).await?;
        }
        // (b) the source key forbids a second ('new',1); the view's table gets one by hand.
        Refused::ByRows => {
            converged(eng, sc, "E12", pg).await?;
            hand_row(sc, pg, "entity_status", "id, grp, status", "99, 1, 'new'").await?;
        }
    }
    let before = status_idx(sc, pg).await?;
    let rows_before = status_rows(sc, pg).await?;
    let snap = eng.snapshot();
    let since = match pg {
        None => Some(myf_binlog_pos(sc).await?),
        Some(_) => None,
    };
    // (a) the UNIQUE declaration is appended after the view is live.
    append_statement(sc, "entity_status", UNIQUE_STATUS).await?;
    // (c) one ERROR, the record naming the gate's reason, or the server's refusal and, on MySQL, the
    // duplicate itself.
    let words: &[&str] = match (how, pg.is_some()) {
        (Refused::Unproven, _) => &["does not prove"],
        (Refused::ByRows, true) => &["duplicate"],
        (Refused::ByRows, false) => &["duplicate", "new-1"],
    };
    expect_recorded(
        eng,
        sc,
        "E12",
        "entity_status",
        target,
        &["u_status_grp"],
        words,
    )
    .await?;
    // PIN (lv-super ruling 2026-12-03, #469's merge of #484): FAILED wins over PENDING — a
    // declaration is never in both records. This is the case where the two could meet: the live
    // pass asked the table what it lacks BEFORE its `ALTER` went out, so `u_status_grp` entered the
    // pending record while it was owed, and only `Slot::idx_failed_named` (in
    // `Engine::record_idx_failures`) takes it out again as the refusal lands. One published
    // snapshot carries all three readouts, so the failed entry `expect_recorded` just waited for
    // and the pending ones below describe the same instant: on a tree without the seam this fails.
    let schema = rows(sc, "SELECT DATABASE()")
        .await?
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next().flatten())
        .context("E12 (c): SELECT DATABASE() for the /stats key")?;
    let key = format!("{schema}.entity_status");
    // The name the target knows the declaration under: the declared one, or PostgreSQL's physical
    // `{view}_{name}` (`crate::target::decls::desired`), the two `idx_failed_named` compares.
    let owed_her = |n: &str| n == "u_status_grp" || n == "entity_status_u_status_grp";
    let vsnap = eng.metrics.view_stats.snapshot();
    let st = vsnap
        .views
        .get(&key)
        .with_context(|| format!("E12 (c): /stats publishes no entry for `{key}`"))?;
    let owed: Vec<&str> = st
        .pending_indexes
        .iter()
        .filter(|p| p.target == target && owed_her(&p.index))
        .map(|p| p.index.as_str())
        .collect();
    // Everything the record holds apart from the refused one: what the count and the gauge owe.
    let apart = st
        .pending_indexes
        .iter()
        .filter(|p| !(p.target == target && owed_her(&p.index)))
        .count();
    ensure!(
        owed.is_empty() && st.pending_index_count as usize == apart,
        "E12 (c): `u_status_grp` on `{target}` is recorded FAILED and still counted as PENDING — \
         a refused declaration is owed nothing (`Slot::idx_failed_named`, lv-super ruling \
         2026-12-03). /stats `pending_indexes` names {owed:?} of {:?}, `pending_index_count` is {} \
         and {} entries do not name it; the failure record is {:?}",
        st.pending_indexes,
        st.pending_index_count,
        apart,
        st.failed_indexes,
    );
    // The Prometheus half of the same instant: the same snapshot, rendered as `/metrics` renders it.
    let mut prom = String::new();
    vsnap.write_prometheus(&mut prom, |v| {
        v.replace('\\', "\\\\")
            .replace('"', "\\\"")
            .replace('\n', "\\n")
    });
    let gauge = lpr_gauge(&prom, &key);
    ensure!(
        gauge == Some(apart as f64),
        "E12 (c): `lazyview_view_pending_indexes{{view=\"{key}\"}}` counts the refused \
         `u_status_grp` — it is {gauge:?}, {} is what the record owes without it (a refused \
         declaration is failed, never pending; lv-super ruling 2026-12-03)",
        apart,
    );
    // (c) the live table keeps its rows and its previous index set, and is not rebuilt.
    let after = status_idx(sc, pg).await?;
    ensure!(
        after == before,
        "E12 (c): the refused UNIQUE changed the live table's index set: {before:?} → {after:?}",
    );
    ensure!(
        status_rows(sc, pg).await? == rows_before,
        "E12 (c): the refused UNIQUE changed the live table's rows",
    );
    let d = eng.snapshot().since(&snap);
    ensure!(
        d.full_rebuilds == 0,
        "E12 (c): the refused UNIQUE rebuilt the view ({})",
        d.full_rebuilds,
    );
    // (c) the gate's refusal is no statement at all: the target was never asked to build it.
    if let (Refused::Unproven, Some(since)) = (how, &since) {
        let ddl = myf_index_ddl(sc, since, "u_status_grp").await?;
        ensure!(
            ddl.is_empty(),
            "E12 (c): the declaration the SELECT does not prove reached the target: {ddl:?}",
        );
    }
    Ok(())
}

/// The server's refusal of a declaration the SELECT proves (owner 2026-12-29: the proof gate keeps
/// the index-failure rule for what only the target can see). `edge · MYF · PG`
/// (a) H2's view over corpus `AU`, whose source key `(grp, status)` makes the SELECT prove
/// `u_status_grp (status, grp)`, appended after the view is live; (b) a row written into the view's
/// table by hand holds a second `('new',1)` (an operator writing where lazyview writes: no source
/// change can, the source key forbids it); (c) the gate lets the declaration through and the server
/// refuses its `CREATE` with the duplicate (MYF 1062 naming `new-1`, PG 23505): ONE ERROR line, the
/// record, FAILED and never PENDING (/stats and its gauge), the view `ready` with its rows and its
/// index set, no rebuild, no INVALID index left on PostgreSQL. Not red before the gate: it shows the
/// target's own refusal still runs, now only for what the query proves.
#[test]
fn idx_unique_proven_refused_by_the_rows_reports_and_survives() {
    scenario(
        "idx_unique_proven_refused_by_the_rows_reports_and_survives",
        |ctx| async move {
            let case = &CASE_E12_ROWS;
            let (_db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            unique_refused(&mut eng, &mut sc, "source", None, Refused::ByRows).await?;
            eng.stop().await?;
            with_pg(
                &ctx,
                case,
                Some("pg"),
                &[],
                |client, schema, mut eng, mut sc| async move {
                    let pg = Some((&client, schema.as_str()));
                    unique_refused(&mut eng, &mut sc, "pg", pg, Refused::ByRows).await?;
                    let invalid = pg_invalid(&client, &schema, "entity_status").await?;
                    ensure!(
                        invalid.is_empty(),
                        "E12-rows (c) PG: the refused CONCURRENTLY build left an INVALID index: \
                         {invalid:?}",
                    );
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// [`idx_unique_proven_refused_by_the_rows_reports_and_survives`]'s view: H2's, nothing declared at
/// create, over the corpus whose source key proves the declaration appended later.
const CASE_E12_ROWS: Case = Case {
    id: "E12-rows",
    tag: "idx_e12_rows",
    ddl: AU,
    view: "entity_status",
    select: SEL_STATUS,
    decls: &[],
    declared: &[],
    err: &[],
    pg: true,
};

/// The view of the apply-time cases: H2's, with the UNIQUE declared at create over corpus `AU`,
/// whose source key `(grp, status)` makes the SELECT prove it, so it is built.
const CASE_E12_APPLY: Case = Case {
    id: "E12-apply",
    tag: "idx_e12_apply",
    ddl: AU,
    view: "entity_status",
    select: SEL_STATUS,
    decls: &[UNIQUE_STATUS],
    declared: &[UNIQUE_STATUS_DECL],
    err: &[],
    pg: true,
};

/// E12, at apply time (owner 2026-12-01: "a later violation drops the index the same way"; #463).
/// `edge · MYF · PG`
/// (a) H2's view with `u_status_grp (status, grp)` declared, proven by corpus `AU`'s source key and
/// built; (b) a row written into the view's table by hand holds `(5,'h')` (no source change can
/// break a proven key: an operator writing where lazyview writes can), then the source takes
/// `(5,'h')` for a new row 14 through the binlog; (c) the write the UNIQUE refuses does not stall
/// the flush and does not replace another row (MySQL's `ON DUPLICATE KEY UPDATE` fires on ANY
/// unique index, so an upsert overwrote the holder with row 14 — #463): the view reaches the
/// source's rows beside the hand-written one, the index is dropped, the failure is recorded and
/// logged once; once the hand-written row is gone the view is the source exactly, and later writes
/// neither build the index again nor log it again; nothing is rebuilt. Not red before the gate: it
/// shows the later-violation defense still runs for a declaration the query proves.
#[test]
fn idx_unique_violated_at_apply_drops_the_index() {
    scenario(
        "idx_unique_violated_at_apply_drops_the_index",
        |ctx| async move {
            let case = &CASE_E12_APPLY;
            let (_db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            apply_violation(&mut eng, &mut sc, "source", None).await?;
            eng.stop().await?;
            with_pg(
                &ctx,
                case,
                Some("pg"),
                &[],
                |client, schema, mut eng, mut sc| async move {
                    apply_violation(&mut eng, &mut sc, "pg", Some((&client, &schema))).await?;
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// [`idx_unique_violated_at_apply_drops_the_index`] on one target.
async fn apply_violation(
    eng: &mut Engine,
    sc: &mut Conn,
    target: &str,
    pg: Option<(&Client, &str)>,
) -> Result<()> {
    let id = "E12-apply";
    settle(eng, sc, id, "entity_status", target, "ready", t_ready()).await?;
    unique_built(eng, sc, id, pg).await?;
    converged(eng, sc, id, pg).await?;
    let snap = eng.snapshot();
    // (b) the holder, by hand; then the duplicate, through the binlog; then the writer stops.
    hand_row(sc, pg, "entity_status", "id, grp, status", "99, 5, 'h'").await?;
    exec(sc, "INSERT INTO entities VALUES (14, 5, 'h')").await?;
    // (c) at convergence the view is the source beside the holder: row 14 written, row 99 kept as
    // it was (no row replaced another through the UNIQUE).
    let holder = vec![
        Some("99".to_string()),
        Some("5".to_string()),
        Some("h".to_string()),
    ];
    converged_beside(eng, sc, id, pg, &holder).await?;
    expect_recorded(
        eng,
        sc,
        id,
        "entity_status",
        target,
        &["u_status_grp"],
        &["duplicate"],
    )
    .await?;
    let got = status_idx(sc, pg).await?;
    ensure!(
        got.is_empty(),
        "{id} (c): the UNIQUE the data broke must be dropped; the table carries {got:?}",
    );
    // The hand-written row goes; the view is the source exactly.
    drop_hand_row(sc, pg, "entity_status", "id = 99").await?;
    converged(eng, sc, id, pg).await?;
    // (c) forgotten: later writes are applied, the index is not built again, the ERROR not repeated.
    for k in [15, 16] {
        exec(sc, &format!("INSERT INTO entities VALUES ({k}, 8, 'w{k}')")).await?;
        converged(eng, sc, id, pg).await?;
    }
    let got = status_idx(sc, pg).await?;
    ensure!(
        got.is_empty(),
        "{id} (c): the dropped UNIQUE came back: {got:?}"
    );
    let n = failed_error_lines(&eng.log_path, "u_status_grp")?;
    ensure!(
        n == 1,
        "{id} (c): the failure must be ONE ERROR line, it is {n}"
    );
    let d = eng.snapshot().since(&snap);
    ensure!(
        d.full_rebuilds == 0,
        "{id} (c): the violation rebuilt the view ({})",
        d.full_rebuilds,
    );
    Ok(())
}

/// The declared index names (not the engine's own keys) of `view`'s table on its target.
async fn idx_names(c: &mut Conn, pg: Option<(&Client, &str)>, view: &str) -> Result<Vec<String>> {
    let got = match pg {
        None => myf_idx(c, view).await?,
        Some((client, schema)) => pg_idx(client, schema, view).await?,
    };
    Ok(got
        .into_iter()
        .map(|(n, ..)| n)
        .filter(|n| !engine_key(n))
        .collect())
}

/// Waits (bounded, 50 ms) until the declared `index` is on `view`'s table.
async fn idx_built(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    pg: Option<(&Client, &str)>,
    view: &str,
    index: &str,
) -> Result<()> {
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        let got = idx_names(c, pg, view).await?;
        if got.iter().any(|n| n.ends_with(index)) {
            return Ok(());
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{case} (c): the satisfiable UNIQUE `{index}` was never built: the table carries \
             {got:?}",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// #650 (c) after each step of a case whose every state satisfies the declared UNIQUE `index`:
/// the index is still on the table — a write order that let a row take a value another row still
/// held would have been refused, and the refusal retires the index for good.
async fn idx_kept(
    c: &mut Conn,
    case: &str,
    pg: Option<(&Client, &str)>,
    view: &str,
    target: &str,
    index: &str,
    what: &str,
) -> Result<()> {
    let got = idx_names(c, pg, view).await?;
    ensure!(
        got.iter().any(|n| n.ends_with(index)),
        "{case} (c) after {what}: the write order retired the satisfiable UNIQUE `{index}` \
         (#650: every source state holds it, so a later violation is a lazyview bug); the table \
         carries {got:?}, the record says {:?}",
        failed_record(c, view, target).await?,
    );
    Ok(())
}

/// #650 (c) at the end of a case that kept its index: nothing recorded, no ERROR, nothing rebuilt.
async fn idx_kept_quietly(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    view: &str,
    target: &str,
    index: &str,
    snap: &lazyview::Snapshot,
) -> Result<()> {
    let rec = failed_record(c, view, target).await?;
    ensure!(
        rec.is_empty(),
        "{case} (c): a write order recorded a failed index: {rec:?}"
    );
    let n = failed_error_lines(&eng.log_path, index)?;
    ensure!(n == 0, "{case} (c): {n} ERROR line(s) for `{index}`");
    let d = eng.snapshot().since(snap);
    ensure!(
        d.full_rebuilds == 0,
        "{case} (c): the case rebuilt the view ({})",
        d.full_rebuilds
    );
    Ok(())
}

/// #650 (lv-super 2026-12-08): unique values that change rows inside one flush, none of them a
/// violation — every source state satisfies `u_status_grp (status, grp)`. Without a transaction the
/// flush's writes must free a value before a row takes it. `edge · MYF · PG`
/// (a) H2's view with `u_status_grp` declared, proven by corpus `AU`'s source key and built;
/// (b) corpus `AU` (each statement keeps the source key, the flush sees only the final rows), then
/// one source transaction per step: `('new',2)` handed from a deleted row 12 to a new row 15; values passed
/// along a chain against the key order (13 gives up `('paid',3)`, 10 takes it and gives up
/// `('new',1)`, a new row 16 takes that); the row key itself changed (`id` 11 -> 30). (c) after
/// every step the view is the source and the index is still on the table; nothing is recorded or
/// logged as ERROR, nothing is rebuilt. RED before #650: the vanished key was deleted after the
/// insert that took its value, the upserts ran in key order, and the 1062 retired the index.
#[test]
fn idx_unique_move_within_flush_keeps_the_index() {
    scenario(
        "idx_unique_move_within_flush_keeps_the_index",
        |ctx| async move {
            let case: &'static Case = Box::leak(Box::new(Case {
                id: "E12-move",
                tag: "idx_e12_move",
                ..CASE_E12_APPLY
            }));
            let (_db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            move_kept(&mut eng, &mut sc, "source", None).await?;
            eng.stop().await?;
            with_pg(
                &ctx,
                case,
                Some("pg"),
                &[],
                |client, schema, mut eng, mut sc| async move {
                    move_kept(&mut eng, &mut sc, "pg", Some((&client, &schema))).await?;
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// [`idx_unique_move_within_flush_keeps_the_index`] on one target.
async fn move_kept(
    eng: &mut Engine,
    sc: &mut Conn,
    target: &str,
    pg: Option<(&Client, &str)>,
) -> Result<()> {
    let id = "E12-move";
    settle(eng, sc, id, "entity_status", target, "ready", t_ready()).await?;
    unique_built(eng, sc, id, pg).await?;
    let snap = eng.snapshot();
    let steps: [(&str, &[&str]); 3] = [
        (
            "a value handed from a deleted row to a new one",
            &[
                "START TRANSACTION",
                "DELETE FROM entities WHERE id = 12",
                "INSERT INTO entities VALUES (15, 2, 'new')",
                "COMMIT",
            ],
        ),
        (
            "values passed along a chain against the key order",
            &[
                "START TRANSACTION",
                "UPDATE entities SET status = 'done' WHERE id = 13",
                "UPDATE entities SET grp = 3, status = 'paid' WHERE id = 10",
                "INSERT INTO entities VALUES (16, 1, 'new')",
                "COMMIT",
            ],
        ),
        (
            "a changed row key",
            &["UPDATE entities SET id = 30 WHERE id = 11"],
        ),
    ];
    for (what, sqls) in steps {
        for sql in sqls {
            exec(sc, sql).await?;
        }
        converged(eng, sc, id, pg)
            .await
            .with_context(|| format!("{id} (b) {what}"))?;
        idx_kept(sc, id, pg, "entity_status", target, "u_status_grp", what).await?;
    }
    idx_kept_quietly(eng, sc, id, "entity_status", target, "u_status_grp", &snap).await
}

/// #650 corpus: parents with at most one child and at most one address each; `(code, part)` is
/// unique on the parent table itself, so a view of one row per parent satisfies a UNIQUE over it in
/// every source state.
const RK: &[&str] = &[
    "CREATE TABLE parents (id INT PRIMARY KEY, code VARCHAR(16) NOT NULL, part INT NOT NULL, \
     addr_id INT NULL, UNIQUE KEY (code, part))",
    "CREATE TABLE children (id INT PRIMARY KEY, parent_id INT NOT NULL, note VARCHAR(16) NOT \
     NULL, KEY (parent_id))",
    "CREATE TABLE addrs (id INT PRIMARY KEY, city VARCHAR(16) NOT NULL)",
    "INSERT INTO parents VALUES (1,'c1',1,7),(2,'c2',1,8),(3,'c3',1,NULL),(4,'c4',2,NULL)",
    "INSERT INTO children VALUES (10,1,'n10'),(20,2,'n20')",
    "INSERT INTO addrs VALUES (7,'a7'),(8,'a8'),(9,'a9')",
];

/// The evidence's shape (#650: a grid over a main table and LEFT JOINs, one of them traced by the
/// unit itself like a payment row by its order, and a UNIQUE the main table carries declared on the
/// view): the children are reached through the unit, so the view's rows have no row key and a
/// changed unit is written as a multiset — its new row values in before its old ones go (#399).
const CASE_REKEY_GRID: Case = Case {
    id: "E12-rekey",
    tag: "idx_e12_rekey",
    ddl: RK,
    view: "parent_grid",
    select: "SELECT p.id AS id, p.code AS code, p.part AS part, c.note AS j FROM parents p \
             LEFT JOIN children c ON c.parent_id = p.id",
    decls: &["CREATE UNIQUE INDEX u_code_part ON parent_grid (code, part)"],
    declared: &[unique("u_code_part", &["code", "part"])],
    err: &[],
    pg: true,
};

/// The keyed shape: the address is reached through a column of the parent, so the view's row key
/// is the parent's id AND the address's (lineage, `_lv_row`), and a row whose LEFT JOIN finds, loses
/// or replaces its match changes its key, not its unique value.
const CASE_REKEY_KEYED: Case = Case {
    id: "E12-rekey-keyed",
    tag: "idx_e12_rekey_k",
    ddl: RK,
    view: "parent_addr",
    select: "SELECT p.id AS id, p.code AS code, p.part AS part, a.city AS j FROM parents p \
             LEFT JOIN addrs a ON a.id = p.addr_id",
    decls: &["CREATE UNIQUE INDEX u_code_part ON parent_addr (code, part)"],
    declared: &[unique("u_code_part", &["code", "part"])],
    err: &[],
    pg: true,
};

/// The view's rows on its target (`(id, code, part, j)` as text, by `id`).
async fn rk_rows(
    c: &mut Conn,
    case: &Case,
    pg: Option<(&Client, &str)>,
) -> Result<Vec<Vec<Option<String>>>> {
    let view = case.view;
    match pg {
        None => {
            rows(
                c,
                &format!("SELECT id, code, part, j FROM {view} ORDER BY id"),
            )
            .await
        }
        Some((client, schema)) => Ok(client
            .query(
                &format!(
                    "SELECT id::text, code::text, part::text, j::text FROM \"{schema}\".{view} \
                     ORDER BY id"
                ),
                &[],
            )
            .await?
            .iter()
            .map(|r| (0..4).map(|i| r.get::<_, Option<String>>(i)).collect())
            .collect()),
    }
}

/// Waits (bounded, 50 ms) until the view holds exactly the source's rows. The callers write and
/// then stop, so this compares at convergence.
async fn rk_converged(
    eng: &mut Engine,
    c: &mut Conn,
    case: &Case,
    pg: Option<(&Client, &str)>,
) -> Result<()> {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        eng.check_alive()?;
        let want = rows(c, &format!("{} ORDER BY p.id", case.select)).await?;
        let got = rk_rows(c, case, pg).await?;
        if got == want {
            return Ok(());
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{} (c): the view never reached the source's rows: view {got:?}, source {want:?}",
            case.id,
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// #650's join shapes under the proof gate (owner 2026-12-29): a UNIQUE declared over a LEFT JOIN
/// view is refused, because only the later join rung (R4) could prove it — and over the keyless
/// grid it really is not unique (a parent with two children repeats its `(code, part)`). `edge · MYF
/// · PG`
/// (a) `u_code_part (code, part)` declared on two views over corpus `RK`: `CASE_REKEY_GRID`, the
///     #650 evidence's keyless grid, and `CASE_REKEY_KEYED`, a keyed one (the shape still asserted:
///     `_lv_row` on the keyed table only);
/// (b) one source transaction per step, #650's own: grid — parent 3's LEFT JOIN finds a child;
///     parent 1's child changes; parent 1 loses its child; parent 2's child is replaced; parent 4's
///     own key changes (`id` 4 -> 40); parent 2 is deleted while a new parent 50 takes its
///     `('c2', 1)`; keyed — parent 3's LEFT JOIN finds an address (row key `(3, NULL)` -> `(3, 9)`),
///     parent 1's loses it, parent 2's is replaced, then the same unit re-key and hand-over;
/// (c) the refusal contract: the view `ready`, the declaration recorded with the gate's reason and
///     said by ONE ERROR line, no `CREATE` of it in the binlog (MySQL family), never on the table;
///     after every step the view is the source; a recheck period adds no ERROR; nothing is rebuilt;
///     and after a restart the start says it once more and builds nothing. RED before the gate: the
///     index was built. #650's write order for a UNIQUE whose row changes key or value in one flush
///     keeps its E2E proof on a key the SELECT proves —
///     [`idx_unique_move_within_flush_keeps_the_index`] (a re-key and a hand-over) — and the join
///     legs return with R4.
#[test]
fn idx_unique_over_a_join_is_refused_through_rekeys() {
    scenario(
        "idx_unique_over_a_join_is_refused_through_rekeys",
        |ctx| async move {
            for (case, steps, keyed) in [
                (&CASE_REKEY_GRID, REKEY_GRID_STEPS, false),
                (&CASE_REKEY_KEYED, REKEY_KEYED_STEPS, true),
            ] {
                let (db, mut eng, mut sc, since) =
                    open_marked(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
                rekey_refused(
                    &mut eng,
                    &mut sc,
                    case,
                    steps,
                    keyed,
                    "source",
                    None,
                    Some(&since),
                )
                .await?;
                let eng = unproven_restart(&ctx, &db, eng, &mut sc, case).await?;
                eng.stop().await?;
                with_pg(
                    &ctx,
                    case,
                    Some("pg"),
                    &[],
                    move |client, schema, mut eng, mut sc| async move {
                        let pg = Some((&client, schema.as_str()));
                        rekey_refused(&mut eng, &mut sc, case, steps, keyed, "pg", pg, None)
                            .await?;
                        eng.stop().await
                    },
                )
                .await?;
            }
            Ok(())
        },
    );
}

/// The steps of [`idx_unique_over_a_join_is_refused_through_rekeys`], each one source transaction.
type Steps = &'static [(&'static str, &'static [&'static str])];

/// The keyless grid's steps: the joined child found, changed, lost and replaced, then the unit's
/// own key changed and a value handed from a deleted parent to a new one.
const REKEY_GRID_STEPS: Steps = &[
    (
        "a LEFT JOIN that finds its match",
        &["INSERT INTO children VALUES (30, 3, 'n30')"],
    ),
    (
        "a joined row that changes",
        &["UPDATE children SET note = 'n11' WHERE id = 10"],
    ),
    (
        "a LEFT JOIN that loses its match",
        &["DELETE FROM children WHERE id = 10"],
    ),
    (
        "a joined row replaced",
        &[
            "START TRANSACTION",
            "DELETE FROM children WHERE id = 20",
            "INSERT INTO children VALUES (21, 2, 'n21')",
            "COMMIT",
        ],
    ),
    (
        "a changed unit key",
        &["UPDATE parents SET id = 40 WHERE id = 4"],
    ),
    (
        "a value handed from a deleted row to a new one",
        &[
            "START TRANSACTION",
            "DELETE FROM parents WHERE id = 2",
            "INSERT INTO parents VALUES (50, 'c2', 1, 8)",
            "COMMIT",
        ],
    ),
];

/// The keyed view's steps: the joined address found (row key `(3, NULL)` -> `(3, 9)`), lost and
/// replaced, then the same unit re-key and hand-over as the grid's.
const REKEY_KEYED_STEPS: Steps = &[
    (
        "a LEFT JOIN that finds its match",
        &["UPDATE parents SET addr_id = 9 WHERE id = 3"],
    ),
    (
        "a LEFT JOIN that loses its match",
        &["UPDATE parents SET addr_id = NULL WHERE id = 1"],
    ),
    (
        "a joined row replaced",
        &["UPDATE parents SET addr_id = 7 WHERE id = 2"],
    ),
    (
        "a changed unit key",
        &["UPDATE parents SET id = 40 WHERE id = 4"],
    ),
    (
        "a value handed from a deleted row to a new one",
        &[
            "START TRANSACTION",
            "DELETE FROM parents WHERE id = 2",
            "INSERT INTO parents VALUES (50, 'c2', 1, 8)",
            "COMMIT",
        ],
    ),
];

/// [`idx_unique_over_a_join_is_refused_through_rekeys`] for one view on one target.
#[allow(clippy::too_many_arguments)]
async fn rekey_refused(
    eng: &mut Engine,
    sc: &mut Conn,
    case: &Case,
    steps: Steps,
    keyed: bool,
    target: &str,
    pg: Option<(&Client, &str)>,
    since: Option<&(String, u64)>,
) -> Result<()> {
    let (id, view) = (case.id, case.view);
    settle(eng, sc, id, view, target, "ready", t_ready()).await?;
    unproven_refused(eng, sc, case, target, pg, since).await?;
    let all = match pg {
        None => myf_idx(sc, view).await?,
        Some((client, schema)) => pg_idx(client, schema, view).await?,
    };
    let has_row_key = all.iter().any(|(n, ..)| n.ends_with("lv_row"));
    ensure!(
        has_row_key == keyed,
        "{id} (a): the view was meant to be {} and its table carries {:?}",
        if keyed { "keyed" } else { "keyless" },
        all.iter().map(|(n, ..)| n).collect::<Vec<_>>(),
    );
    rk_converged(eng, sc, case, pg).await?;
    let snap = eng.snapshot();
    for &(what, sqls) in steps {
        for sql in sqls {
            exec(sc, sql).await?;
        }
        rk_converged(eng, sc, case, pg)
            .await
            .with_context(|| format!("{id} (b) {what}"))?;
        unproven_absent(eng, sc, case, pg, what).await?;
    }
    unproven_quiet(eng, sc, case, target, pg, &snap).await
}

/// #650 — the case no write order applies without a transaction: two rows that SWAP their unique
/// values in one flush. `edge · MYF · PG`
/// (a) H2's view with `u_status_grp (status, grp)` declared, proven by corpus `AU`'s source key and
/// built; (b) ONE source transaction in which rows 10 and 11 trade their `status` (`('new',1)` <->
/// `('paid',1)`, both keys upserted in place) through a value neither keeps, as the source key
/// demands — the flush sees only the exchanged rows; (c) whichever row is written first takes a value the other still holds, so
/// the server refuses it: the index is dropped and recorded once, and the ONE ERROR line and the
/// record name the swap — both rows — instead of blaming the view's rows; no row is overwritten
/// through the UNIQUE (the view reaches the source's rows exactly), nothing is rebuilt.
#[test]
fn idx_unique_swap_within_flush_is_named_and_drops_the_index() {
    scenario(
        "idx_unique_swap_within_flush_is_named_and_drops_the_index",
        |ctx| async move {
            let case: &'static Case = Box::leak(Box::new(Case {
                id: "E12-swap",
                tag: "idx_e12_swap",
                ..CASE_E12_APPLY
            }));
            let (_db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            swap_named(&mut eng, &mut sc, "source", None).await?;
            eng.stop().await?;
            with_pg(
                &ctx,
                case,
                Some("pg"),
                &[],
                |client, schema, mut eng, mut sc| async move {
                    swap_named(&mut eng, &mut sc, "pg", Some((&client, &schema))).await?;
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// [`idx_unique_swap_within_flush_is_named_and_drops_the_index`] on one target.
async fn swap_named(
    eng: &mut Engine,
    sc: &mut Conn,
    target: &str,
    pg: Option<(&Client, &str)>,
) -> Result<()> {
    let id = "E12-swap";
    settle(eng, sc, id, "entity_status", target, "ready", t_ready()).await?;
    unique_built(eng, sc, id, pg).await?;
    let snap = eng.snapshot();
    for sql in [
        "START TRANSACTION",
        "UPDATE entities SET status = 'swap' WHERE id = 10",
        "UPDATE entities SET status = 'new' WHERE id = 11",
        "UPDATE entities SET status = 'paid' WHERE id = 10",
        "COMMIT",
    ] {
        exec(sc, sql).await?;
    }
    // (c) at convergence the view is the source: no row replaced another through the UNIQUE.
    converged(eng, sc, id, pg).await?;
    expect_recorded(
        eng,
        sc,
        id,
        "entity_status",
        target,
        &["u_status_grp"],
        &["rows (10) and (11) swap", "without a transaction"],
    )
    .await?;
    let got = status_idx(sc, pg).await?;
    ensure!(
        got.is_empty(),
        "{id} (c): the UNIQUE no order can keep through a swap must be dropped; the table carries \
         {got:?}",
    );
    let needle = "declared index `u_status_grp`";
    let lines: Vec<String> = std::fs::read_to_string(&eng.log_path)?
        .lines()
        .filter(|l| {
            let (head, _) = l.split_once(": ").unwrap_or((l, ""));
            soakcheck::word(head, "ERROR") && l.contains(needle)
        })
        .map(str::to_string)
        .collect();
    ensure!(
        lines.len() == 1 && lines[0].contains("rows (10) and (11) swap"),
        "{id} (c): the failure must be ONE ERROR line that names the swap; it is {lines:?}"
    );
    let d = eng.snapshot().since(&snap);
    ensure!(
        d.full_rebuilds == 0,
        "{id} (c): the swap rebuilt the view ({})",
        d.full_rebuilds
    );
    Ok(())
}

/// Corpus `A` with a text key under a case-insensitive collation (#469): the same rows and
/// `(status, grp)` values, the ids spelled so that a case-only change is collation-equal.
const ACI: &[&str] = &[
    "CREATE TABLE entities (id VARCHAR(16) CHARACTER SET utf8mb4 COLLATE utf8mb4_general_ci \
     PRIMARY KEY, grp INT NOT NULL, status VARCHAR(10) NOT NULL, \
     UNIQUE KEY u_grp_status (grp, status))",
    "INSERT INTO entities VALUES ('abc',1,'new'),('abd',1,'paid'),('abe',2,'new'),('xyz',3,'paid')",
];

/// #469 (lv-super ruling 2026-12-02: incremental views never rebuild; data = upsert + delete; a
/// broken index just fails): a row key changed only to a spelling its collation deems equal is
/// not a new row and not a broken index. `edge · MYF`
/// (a) H2's view with `u_status_grp (status, grp)` declared, proven by the source key
/// `(grp, status)` of corpus `ACI`, and built, over a `_ci` text key;
/// (b) corpus `ACI`, then ONE source transaction that changes the case of two keys ('abc' to
/// 'ABC', 'abe' to 'ABE', their `(status, grp)` unchanged, so the old row collides on the row key
/// AND on the declared UNIQUE) and adds a truly new key; (c) the view reaches the source's rows
/// byte for byte (the new spellings), the index is kept, nothing is recorded or logged as ERROR,
/// and nothing is rebuilt. Then (b') a row written into the view's table by hand holds `(6,'h')`
/// (the source key forbids a source duplicate; an operator writing where lazyview writes is the one
/// way a proven key meets one), and ONE transaction changes the case of 'xyz' and adds a truly new
/// key that takes `(6,'h')`: (c') the duplicate is still the declared index failing, not an
/// overwrite (#463): the view is the source beside the hand-written row, the index dropped and
/// recorded once, no rebuild; with the hand-written row gone, view == source.
/// No PostgreSQL leg (pg-parity row 2, 2026-12-13, note kept and cited): a PostgreSQL target
/// compares
/// keys by their bytes, so a case change is a real change of key there — the re-key of 4h 7(b),
/// not the
/// no-op a `_ci` collation makes of it on MySQL — and its writes are unchanged by #469. Nothing
/// is left
/// unproven by the exclusion: the byte-exact re-key of a declared UNIQUE on a PostgreSQL target,
/// kept
/// rather than dropped, is `idx_unique_move_within_flush_keeps_the_index` (c) PG (`id` 11 -> 30),
/// and a UNIQUE the rows refuse on that target — recorded once, the index gone, the view `ready` —
/// is `idx_unique_proven_refused_by_the_rows_reports_and_survives` (c) PG.
#[test]
fn idx_unique_case_only_rekey_keeps_the_index() {
    scenario(
        "idx_unique_case_only_rekey_keeps_the_index",
        |ctx| async move {
            let case: &'static Case = Box::leak(Box::new(Case {
                id: "E12-case",
                tag: "idx_e12_case",
                ddl: ACI,
                pg: false,
                ..CASE_E12_APPLY
            }));
            let (_db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            case_rekey_kept(&mut eng, &mut sc).await?;
            eng.stop().await
        },
    );
}

/// [`idx_unique_case_only_rekey_keeps_the_index`] on the source target.
async fn case_rekey_kept(eng: &mut Engine, sc: &mut Conn) -> Result<()> {
    let id = "E12-case";
    settle(eng, sc, id, "entity_status", "source", "ready", t_ready()).await?;
    unique_built(eng, sc, id, None).await?;
    let snap = eng.snapshot();
    for sql in [
        "START TRANSACTION",
        "UPDATE entities SET id = 'ABC' WHERE id = 'abc'",
        "UPDATE entities SET id = 'ABE' WHERE id = 'abe'",
        "INSERT INTO entities VALUES ('k15', 4, 'new')",
        "COMMIT",
    ] {
        exec(sc, sql).await?;
    }
    // (c) at convergence the view is the source, the new spellings included.
    converged(eng, sc, id, None).await?;
    settle(eng, sc, id, "entity_status", "source", "ready", t_ready()).await?;
    let got = status_idx(sc, None).await?;
    ensure!(
        got.iter().any(|n| n == UNIQUE_STATUS_DECL.name),
        "{id} (c): a case-only key change broke nothing, yet the UNIQUE is gone: {got:?}",
    );
    let rec = failed_record(sc, "entity_status", "source").await?;
    ensure!(
        rec.is_empty(),
        "{id} (c): a case-only key change recorded a failed index: {rec:?}",
    );
    let n = failed_error_lines(&eng.log_path, "u_status_grp")?;
    ensure!(
        n == 0,
        "{id} (c): {n} ERROR line(s) for a case-only key change"
    );
    let d = eng.snapshot().since(&snap);
    ensure!(
        d.full_rebuilds == 0,
        "{id} (c): the case-only key change rebuilt the view ({})",
        d.full_rebuilds
    );
    // (b') a case change beside a real duplicate in the same write: the holder by hand, the taker
    // through the binlog.
    hand_row(
        sc,
        None,
        "entity_status",
        "id, grp, status",
        "'h99', 6, 'h'",
    )
    .await?;
    for sql in [
        "START TRANSACTION",
        "UPDATE entities SET id = 'XYZ' WHERE id = 'xyz'",
        "INSERT INTO entities VALUES ('k16', 6, 'h')",
        "COMMIT",
    ] {
        exec(sc, sql).await?;
    }
    // (c') no row replaced another through the UNIQUE: 'h99' and 'k16' both, 'XYZ' respelled.
    let holder = vec![
        Some("h99".to_string()),
        Some("6".to_string()),
        Some("h".to_string()),
    ];
    converged_beside(eng, sc, id, None, &holder).await?;
    expect_recorded(
        eng,
        sc,
        id,
        "entity_status",
        "source",
        &["u_status_grp"],
        &["duplicate"],
    )
    .await?;
    let got = status_idx(sc, None).await?;
    ensure!(
        got.is_empty(),
        "{id} (c'): the UNIQUE the duplicate broke must be dropped; the table carries {got:?}",
    );
    drop_hand_row(sc, None, "entity_status", "id = 'h99'").await?;
    converged(eng, sc, id, None).await?;
    let n = failed_error_lines(&eng.log_path, "u_status_grp")?;
    ensure!(
        n == 1,
        "{id} (c'): the failure must be ONE ERROR line, it is {n}"
    );
    let d = eng.snapshot().since(&snap);
    ensure!(
        d.full_rebuilds == 0,
        "{id} (c'): the duplicate rebuilt the view ({})",
        d.full_rebuilds
    );
    Ok(())
}

/// Pins `Actual::matches()` on mysql84 and a pg17 target: when only the declaration's letter case
/// changes, the built index is carried, not dropped and rebuilt. The name and column cases are
/// separate so each comparison has its own red mutation. The declaration is changed while the
/// engine is stopped; the assertions run only after the restarted planner has folded a live round.
#[test]
fn idx_case_only_name_change_keeps_the_built_index() {
    scenario(
        "idx_case_only_name_change_keeps_the_built_index",
        |ctx| async move {
            case_only_declaration_mysql(
                &ctx,
                "idx_case_name",
                "CREATE INDEX I_TOTAL ON item_totals (total)",
            )
            .await?;
            case_only_declaration_pg(&ctx, "CREATE INDEX I_TOTAL ON item_totals (total)").await
        },
    );
}

#[test]
fn idx_case_only_column_change_keeps_the_built_index() {
    scenario(
        "idx_case_only_column_change_keeps_the_built_index",
        |ctx| async move {
            case_only_declaration_mysql(
                &ctx,
                "idx_case_column",
                "CREATE INDEX i_total ON item_totals (Total)",
            )
            .await?;
            case_only_declaration_pg(&ctx, "CREATE INDEX i_total ON item_totals (Total)").await
        },
    );
}

/// Replace the declaration without changing the view body, and clear the companion statements so
/// the old declaration cannot be read back through the other metadata column.
async fn case_only_declaration_update(sc: &mut Conn, declaration: &str) -> Result<()> {
    let id = def_id(sc, CASE_H1.view).await?;
    let definition = script(CASE_H1.view, CASE_H1.select, &[declaration]);
    exec(
        sc,
        &format!(
            "UPDATE _lazyview SET definition = {}, statements = NULL WHERE id = {id}",
            q(&definition)
        ),
    )
    .await?;
    let stored: Option<String> = typed_first(
        sc,
        format!("SELECT `definition` FROM `_lazyview` WHERE `id` = {id}"),
    )
    .await?
    .flatten();
    ensure!(
        stored.as_deref() == Some(definition.as_str()),
        "the metadata update did not store the case-only declaration"
    );
    Ok(())
}

/// Wait for the engine's published built-index record, rather than stopping after the catalog
/// happens to contain the index. This makes the restart read the record written by the first build.
async fn wait_built_record(
    eng: &mut Engine,
    schema: &str,
    view: &str,
    target: &str,
    want: &[&str],
) -> Result<()> {
    let metrics = eng.metrics.clone();
    let key = format!("{schema}.{view}");
    let target = target.to_string();
    let want: Vec<String> = want.iter().map(|s| (*s).to_string()).collect();
    wait_until("the built-index record to be published", t_ready(), || {
        let metrics = metrics.clone();
        let key = key.clone();
        let target = target.clone();
        let want = want.clone();
        async move {
            let got = metrics
                .view_stats
                .view(&key)
                .map(|s| {
                    s.built_indexes
                        .into_iter()
                        .filter(|b| b.target.as_str() == target.as_str())
                        .map(|b| b.index)
                        .collect::<Vec<_>>()
                })
                .unwrap_or_default();
            Ok(got == want)
        }
    })
    .await
    .with_context(|| format!("{key}: the built-index record never became {want:?}"))?;
    eng.check_alive()
}

/// Wait for the restart's resume read and the following live reconcile rounds. A fresh engine has
/// no reads yet: read one is the resume's `record_owed_at_start`, read two is the first live round,
/// and read three cannot be dispatched until that round has folded. Thus a drop/create planned by
/// that first live round is already visible when the assertions read the target. This is a bounded
/// condition wait, not a fixed observation window.
async fn wait_index_pass_after_restart(eng: &mut Engine) -> Result<()> {
    let metrics = eng.metrics.clone();
    wait_until(
        "the post-restart index planner to fold a live round",
        t_ready(),
        || {
            let metrics = metrics.clone();
            async move { Ok(metrics.snapshot().index_catalog_reads >= 3) }
        },
    )
    .await
    .with_context(|| "the restarted engine never completed the index planner rounds")?;
    eng.check_alive()
}

/// One mysql84 leg: build once, stop, change only the declaration's case, restart, and prove that
/// neither the original index nor the binlog was replaced.
async fn case_only_declaration_mysql(ctx: &Arc<Ctx>, tag: &str, declaration: &str) -> Result<()> {
    let (db, mut eng, mut sc) = open(
        ctx,
        tag,
        CASE_H1.ddl,
        &spec_of(&CASE_H1, None),
        &[("LAZYVIEW_TEST_INDEX_RECHECK_MS", "400")],
    )
    .await?;
    settle(
        &mut eng,
        &mut sc,
        tag,
        CASE_H1.view,
        "source",
        "ready",
        t_ready(),
    )
    .await?;
    myf_wait_idx(
        &mut eng,
        &mut sc,
        tag,
        CASE_H1.view,
        &["i_total"],
        t_ready(),
    )
    .await?;
    let schema = scalar(&mut sc, "SELECT DATABASE()")
        .await?
        .unwrap_or_default();
    wait_built_record(&mut eng, &schema, CASE_H1.view, "source", &["i_total"]).await?;
    eng.stop().await?;
    case_only_declaration_update(&mut sc, declaration).await?;
    // The marker is after the metadata UPDATE, so its definition text cannot be mistaken for DDL.
    let since = myf_binlog_pos(&mut sc).await?;
    let mut eng = ctx.start_engine(
        &db,
        &[("LAZYVIEW_TEST_INDEX_RECHECK_MS", "400")],
    )?;
    settle(
        &mut eng,
        &mut sc,
        tag,
        CASE_H1.view,
        "source",
        "ready",
        t_ready(),
    )
    .await?;
    wait_index_pass_after_restart(&mut eng).await?;
    let got = myf_idx(&mut sc, CASE_H1.view).await?;
    ensure!(
        got.iter().any(|(n, ..)| n == "i_total"),
        "{tag}: the original index was dropped: {got:?}"
    );
    ensure!(
        !got.iter().any(|(n, ..)| n != "i_total" && !engine_key(n)),
        "{tag}: a case-only declaration created another index: {got:?}"
    );
    let evs = myf_binlog_statements(&mut sc, &since, &schema).await?;
    let quoted = format!("`{schema}`.`item_totals`").to_ascii_lowercase();
    let ddl = evs
        .iter()
        .filter(|s| {
            let s = s.to_ascii_lowercase();
            let index_ddl = (s.contains("create") && s.contains("index"))
                || (s.contains("drop") && s.contains("index"));
            index_ddl && s.contains(&quoted) && !s.contains("_lazyview")
        })
        .cloned()
        .collect::<Vec<_>>();
    ensure!(
        ddl.is_empty(),
        "{tag}: the case-only declaration sent index DDL after the restart: {ddl:?}; \
         binlog events: {evs:?}"
    );
    eng.stop().await
}

/// The pg17 leg: the same stopped declaration-only change against a PostgreSQL target. The
/// relation OID proves that the original index was kept, not dropped and re-created under its name.
async fn case_only_declaration_pg(ctx: &Arc<Ctx>, declaration: &str) -> Result<()> {
    let Some(server) = pg::pg_servers().and_then(|v| v.into_iter().next()) else {
        return Ok(());
    };
    let pgdb = pg::new_pg_db(&server, "idx_case_pg").await?;
    pg::leg_ran(ctx.test.as_str(), "case-only declaration", &server);
    let spec = spec_of(&CASE_H1, Some("pg"));
    let mut env = target_env(&[("pg", &pgdb.dsn)]);
    env.push((
        "LAZYVIEW_TEST_INDEX_RECHECK_MS".to_string(),
        "400".to_string(),
    ));
    let ov = ov_refs(&env);
    let (db, mut eng, mut sc) = open(ctx, "idx_case_pg", CASE_H1.ddl, &spec, &ov).await?;
    settle(
        &mut eng,
        &mut sc,
        "case-only declaration",
        CASE_H1.view,
        "pg",
        "ready",
        t_ready(),
    )
    .await?;
    let client = pg::connect(&pgdb.dsn).await?;
    let schema = pgdb.schema.clone();
    pg_wait_idx(
        &mut eng,
        &client,
        "case-only declaration",
        &schema,
        CASE_H1.view,
        &["i_total"],
        t_ready(),
    )
    .await?;
    let index_oid = pg_index_oid(&client, &schema, "i_total").await?;
    let source_schema = scalar(&mut sc, "SELECT DATABASE()")
        .await?
        .unwrap_or_default();
    wait_built_record(&mut eng, &source_schema, CASE_H1.view, "pg", &["i_total"]).await?;
    eng.stop().await?;
    case_only_declaration_update(&mut sc, declaration).await?;
    let mut eng = ctx.start_engine(&db, &ov)?;
    settle(
        &mut eng,
        &mut sc,
        "case-only declaration",
        CASE_H1.view,
        "pg",
        "ready",
        t_ready(),
    )
    .await?;
    wait_index_pass_after_restart(&mut eng).await?;
    let got = pg_idx(&client, &schema, CASE_H1.view).await?;
    ensure!(
        got.iter().any(|(n, ..)| n == "i_total"),
        "PG: the original index was dropped: {got:?}"
    );
    ensure!(
        !got.iter().any(|(n, ..)| n != "i_total" && !engine_key(n)),
        "PG: a case-only declaration created another index: {got:?}"
    );
    ensure!(
        pg_index_oid(&client, &schema, "i_total").await? == index_oid,
        "PG: the original index was dropped and re-created"
    );
    eng.stop().await?;
    drop(client);
    let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
    Ok(())
}

/// The relation OID of one PostgreSQL index, used to prove the original index was kept rather than
/// dropped and re-created under the same name.
async fn pg_index_oid(client: &Client, schema: &str, index: &str) -> Result<i64> {
    let oid: Option<i64> = client
        .query(
            "SELECT c.oid::int8 FROM pg_class c JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2",
            &[&schema, &index],
        )
        .await
        .with_context(|| format!("the oid of index {schema}.{index}"))?
        .into_iter()
        .next()
        .map(|r| r.get(0));
    ensure!(
        oid.is_some(),
        "index `{schema}.{index}` does not exist on the target"
    );
    Ok(oid.unwrap())
}

// ---------------------------------------------------------------------------------------------
// #652 r5 (guard R4, findings 1 and 2): a view that declares TWO UNIQUEs, and the value shapes the
// order plan does not order.
//
// `order::plan` walks `layout.declared_unique` as a LIST (`for (s, u) in sets.iter().enumerate()`,
// order.rs:115, 121, 166), one frees/takes map per index, and `describe` names every index a cycle's
// edges span (order.rs:447). Every earlier case of this suite declared ONE index per view, so the
// two things only a list produces were untested at the level of a real server: a value handed to a
// row that the OTHER index puts in a later group, and a cycle no single index contains — each index
// alone orders the same writes in place, so only their union has no order.
//
// And every UNIQUE those cases declared sat on a NOT NULL text column, so the two branches that
// decide what the plan does NOT order met no real move on a server: `order::value`'s
// `Datum::Null => None` (a NULL never conflicts in a unique index, order.rs:601) and `order::fold`'
// "folds only `Datum::Bytes`" (a non-text UNIQUE column's value is compared as it is, order.rs:613).
// The WHERE of a keyless move depends on the same shapes: `exact_conj` (mv.rs:792) binds a NULL
// component as `(col) IS NULL` and a JSON one as `(col) <=> CAST(? AS JSON)`, and PostgreSQL's
// `filter_bind` (postgres.rs:209) binds the same key as `IS NULL`.
//
// The corpus therefore carries a NULLable `sku` (both arms above and the keyless move whose old row
// is NULL in the unique column) and a `ts TIMESTAMP(6)` plus a `doc JSON` (the non-text `fold` and
// `value` arms, and the JSON/NULL components of one move's WHERE). MySQL refuses to index JSON at
// all (3152) and PostgreSQL's `jsonb` has no b-tree operator class (postgres.rs:791), so the
// non-text UNIQUE sits on the TIMESTAMP and the JSON column is what a move's WHERE compares.
// The hour-widening arm of `exact_conj`'s TIMESTAMP branch belongs to a layout read without epochs
// (`epoch_prefix`, dialect/mysql.rs:683, gives every known-expression TIMESTAMP column of an
// incremental view its epoch companion, so a keyless move of one compares it as an instant); that
// arm is the unit case at mv.rs:4506 and its PostgreSQL twin.
//
// Corpus `TW` carries no UNIQUE of its own and its views are LEFT JOINs: since the proof gate (owner
// 2026-12-29) their declarations are refused — only the later join rung (R4) could prove the keyed
// one, and the keyless grid really is not unique — so those legs assert the refusal contract. The
// two-declaration subjects of the keyed shape run on corpus `TWK`, whose source keys make a
// single-table SELECT prove both declarations (R3): a source transaction there reaches each final
// state through statements that keep its keys, and the flush, which writes only the final rows, owes
// the same order as before — every FINAL state satisfies both declarations, so a retired index is a
// lazyview bug and not a data bug (owner 2026-12-01).
// ---------------------------------------------------------------------------------------------

/// #652 r5's corpus: five parents, reached one row each by a keyed LEFT JOIN (`addr_id` -> `addrs`,
/// which makes the row key `(p.id, a.id)`: every parent has a matching address, so no row key holds
/// a NULL and every changed row is an upsert in place) and by a keyless one (`children`, reached
/// through the unit, which leaves the view's rows without a row key). `sku` is NULL in parents 4 and
/// 5, `doc` is NULL in parents 3 and 5, and the six `ts` instants are distinct.
const TW: &[&str] = &[
    "CREATE TABLE parents (id INT PRIMARY KEY, code VARCHAR(16) NOT NULL, part INT NOT NULL, \
     sku VARCHAR(16) NULL, ts TIMESTAMP(6) NULL DEFAULT NULL, doc JSON, addr_id INT NOT NULL)",
    "CREATE TABLE addrs (id INT PRIMARY KEY, city VARCHAR(16) NOT NULL)",
    "CREATE TABLE children (id INT PRIMARY KEY, parent_id INT NOT NULL, note VARCHAR(16) NOT \
     NULL, KEY (parent_id))",
    "INSERT INTO addrs VALUES (1,'a1'),(2,'a2')",
    "INSERT INTO parents VALUES \
     (1,'c1',1,'s1','2026-03-01 10:00:00.000000','{\"a\": 1}',1), \
     (2,'c2',2,'s2','2026-03-01 11:00:00.000000','{\"b\": 2}',1), \
     (3,'c3',3,'s3','2026-03-02 09:00:00.000000',NULL,2), \
     (4,'c4',4,NULL,'2026-03-03 08:00:00.000000','{\"c\": 3}',2), \
     (5,'c5',5,NULL,'2026-03-04 07:00:00.000000',NULL,1)",
    "INSERT INTO children VALUES (10,1,'n10'),(20,2,'n20')",
];

/// #652 r5's corpus for a key the SELECT proves: `TW`'s parents without the joined tables, with
/// `sku` NOT NULL (fresh values where `TW` holds NULL) and both declarations as the table's own NOT
/// NULL UNIQUE keys, so `SELECT id, code, part, sku FROM parents` proves `u_code_part` and `u_sku`
/// (R3).
const TWK: &[&str] = &[
    "CREATE TABLE parents (id INT PRIMARY KEY, code VARCHAR(16) NOT NULL, part INT NOT NULL, \
     sku VARCHAR(16) NOT NULL, UNIQUE KEY u_cp (code, part), UNIQUE KEY u_s (sku))",
    "INSERT INTO parents VALUES (1,'c1',1,'s1'),(2,'c2',2,'s2'),(3,'c3',3,'s3'),(4,'c4',4,'w4'), \
     (5,'c5',5,'w5')",
];

/// The keyed shape: the view projects the source's primary key, so every changed parent is an
/// upsert of its own row, and the writes the plan orders are the rows of one multi-row statement
/// (which both families check row by row).
const CASE_TWO_KEYED: Case = Case {
    id: "E12-two",
    tag: "idx_e12_two",
    ddl: TWK,
    view: "parent_sku",
    select: "SELECT id, code, part, sku FROM parents",
    decls: &[
        "CREATE UNIQUE INDEX u_code_part ON parent_sku (code, part)",
        "CREATE UNIQUE INDEX u_sku ON parent_sku (sku)",
    ],
    declared: &[
        unique("u_code_part", &["code", "part"]),
        unique("u_sku", &["sku"]),
    ],
    err: &[],
    pg: true,
};

/// The keyless shape (`pair_moves`' home): the children are reached through the unit, so a changed
/// unit is a multiset — its new row values in, its surplus old ones after them — and a row that goes
/// while a new row of the same unit comes is one `UPDATE` of the old row in place.
const CASE_TWO_GRID: Case = Case {
    id: "E12-twog",
    tag: "idx_e12_twog",
    ddl: TW,
    view: "parent_notes",
    select: "SELECT p.id AS id, p.code AS code, p.part AS part, p.sku AS sku, c.note AS j \
             FROM parents p LEFT JOIN children c ON c.parent_id = p.id",
    decls: &[
        "CREATE UNIQUE INDEX u_code ON parent_notes (code)",
        "CREATE UNIQUE INDEX u_sku ON parent_notes (sku)",
    ],
    declared: &[unique("u_code", &["code"]), unique("u_sku", &["sku"])],
    err: &[],
    pg: true,
};

/// The same keyless view with the NULLable `u_sku` ALONE declared: the case for `value`'s NULL arm
/// and for the keyless move whose old row is NULL in the unique column.
const CASE_NULL_GRID: Case = Case {
    id: "E12-null",
    tag: "idx_e12_null",
    ddl: TW,
    view: "parent_notes",
    select: CASE_TWO_GRID.select,
    decls: &["CREATE UNIQUE INDEX u_sku ON parent_notes (sku)"],
    declared: &[unique("u_sku", &["sku"])],
    err: &[],
    pg: true,
};

/// The non-text UNIQUE: `u_ts` over the TIMESTAMP column, with the JSON and the NULLable column
/// beside it in the same keyless rows.
const CASE_TS_GRID: Case = Case {
    id: "E12-ts",
    tag: "idx_e12_ts",
    ddl: TW,
    view: "parent_ts",
    select: "SELECT p.id AS id, p.code AS code, p.ts AS ts, p.sku AS sku, p.doc AS doc, \
             c.note AS j FROM parents p LEFT JOIN children c ON c.parent_id = p.id",
    decls: &["CREATE UNIQUE INDEX u_ts ON parent_ts (ts)"],
    declared: &[unique("u_ts", &["ts"])],
    err: &[],
    pg: true,
};

/// The keyed view again under a tag of its own: the cycle leg retires the declaration the server
/// refused, so it needs a table no other case shares.
const CASE_TWO_CYCLE: Case = Case {
    id: "E12-twox",
    tag: "idx_e12_twox",
    ddl: TWK,
    view: "parent_sku",
    select: CASE_TWO_KEYED.select,
    decls: CASE_TWO_KEYED.decls,
    declared: CASE_TWO_KEYED.declared,
    err: &[],
    pg: true,
};

/// The three reads of one r5 case's rows — the source's own SELECT, the view's on the MySQL family,
/// and the view's on PostgreSQL — every column as text so the three agree byte for byte and the
/// comparison says what the flush wrote and nothing else. `{schema}` is the case's PostgreSQL
/// schema; a TIMESTAMP is read through `+00:00` on both families (the engine writes its rows under
/// `UTC_SESSION`, so an instant is the same instant on both sides of the session's own zone) and a
/// JSON value as the canonical text the engine writes it in.
struct Read {
    src: &'static str,
    mf: &'static str,
    pg: &'static str,
    cols: usize,
}

/// The keyed view's reads: `(id, code, part, sku)` of the one table.
const READ_ONE: Read = Read {
    src: "SELECT id, code, part, sku FROM parents ORDER BY id",
    mf: "SELECT id, code, part, sku FROM parent_sku ORDER BY id",
    pg: "SELECT id::text, code::text, part::text, sku::text \
         FROM \"{schema}\".parent_sku ORDER BY id",
    cols: 4,
};

/// The keyless view's reads: the same columns, the child's `note` in place of the city.
const READ_GRID: Read = Read {
    src: "SELECT p.id, p.code, p.part, p.sku, c.note FROM parents p \
          LEFT JOIN children c ON c.parent_id = p.id ORDER BY p.id",
    mf: "SELECT id, code, part, sku, j FROM parent_notes ORDER BY id",
    pg: "SELECT id::text, code::text, part::text, sku::text, j::text \
         FROM \"{schema}\".parent_notes ORDER BY id",
    cols: 5,
};

/// `parent_ts`'s reads: `ts` in one fixed layout on both families (`%f` is MySQL's six fractional
/// digits, `US` PostgreSQL's) and `doc` as text.
const READ_TS: Read = Read {
    src: "SELECT p.id, p.code, \
          DATE_FORMAT(CONVERT_TZ(p.ts, @@SESSION.time_zone, '+00:00'), '%Y-%m-%d %H:%i:%s.%f'), \
          p.sku, CAST(p.doc AS CHAR), c.note FROM parents p LEFT JOIN children c \
          ON c.parent_id = p.id ORDER BY p.id",
    mf: "SELECT id, code, \
         DATE_FORMAT(CONVERT_TZ(ts, @@SESSION.time_zone, '+00:00'), '%Y-%m-%d %H:%i:%s.%f'), \
         sku, CAST(doc AS CHAR), j FROM parent_ts ORDER BY id",
    pg: "SELECT id::text, code::text, \
         to_char(ts AT TIME ZONE 'UTC', 'YYYY-MM-DD HH24:MI:SS.US'), sku, doc::text, j::text \
         FROM \"{schema}\".parent_ts ORDER BY id",
    cols: 6,
};

/// Waits (bounded, 50 ms polls) until the view holds exactly the source's rows. Every caller writes
/// and then stops, so this compares at convergence — the only comparison that proves anything.
async fn conv(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    what: &str,
    pg: Option<(&Client, &str)>,
    r: &Read,
) -> Result<()> {
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        eng.check_alive()?;
        let want = rows(c, r.src).await?;
        let got = match pg {
            None => rows(c, r.mf).await?,
            Some((client, schema)) => {
                let sql = r.pg.replace("{schema}", schema);
                client
                    .query(&sql, &[])
                    .await?
                    .iter()
                    .map(|row| {
                        (0..r.cols)
                            .map(|i| row.get::<_, Option<String>>(i))
                            .collect::<Vec<Option<String>>>()
                    })
                    .collect::<Vec<Vec<Option<String>>>>()
            }
        };
        if got == want {
            return Ok(());
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{case} (c) after {what}: the view never reached the source's rows (a flush must never \
             stall on a declared index, and no row may take another's place through one): view \
             {got:?}, source {want:?}",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// The write shape an r5 case is written for, as the view table's engine keys show it.
#[derive(Clone, Copy, PartialEq, Debug)]
enum Shape {
    /// Keyed by the source's primary key: the table's own PRIMARY KEY, no `_lv_row`.
    Primary,
    /// Rows reached through the unit: neither a PRIMARY KEY nor `_lv_row`, a changed unit written
    /// as a multiset (#399).
    Keyless,
}

/// The table's engine keys prove `shape`.
async fn two_shape(
    sc: &mut Conn,
    case: &Case,
    pg: Option<(&Client, &str)>,
    shape: Shape,
) -> Result<()> {
    let all = match pg {
        None => myf_idx(sc, case.view).await?,
        Some((client, schema)) => pg_idx(client, schema, case.view).await?,
    };
    let has_row_key = all.iter().any(|(n, ..)| n.ends_with("lv_row"));
    let has_primary = all
        .iter()
        .any(|(n, ..)| n == "PRIMARY" || n.ends_with("_pkey"));
    let got = match (has_primary, has_row_key) {
        (true, false) => Some(Shape::Primary),
        (false, false) => Some(Shape::Keyless),
        _ => None,
    };
    ensure!(
        got == Some(shape),
        "{} (a): the view was meant to be {shape:?} and its table carries {:?}",
        case.id,
        all.iter().map(|(n, ..)| n).collect::<Vec<_>>(),
    );
    Ok(())
}

/// A case's start: `ready`, every declared UNIQUE of the case built, and the table's engine keys
/// proving the shape the case is written for.
async fn two_setup(
    eng: &mut Engine,
    sc: &mut Conn,
    case: &Case,
    target: &str,
    pg: Option<(&Client, &str)>,
    shape: Shape,
) -> Result<()> {
    settle(eng, sc, case.id, case.view, target, "ready", t_ready()).await?;
    for d in case.declared {
        idx_built(eng, sc, case.id, pg, case.view, d.name).await?;
    }
    two_shape(sc, case, pg, shape).await
}

/// #652 r5 (c) after a step whose every state satisfies the declarations: EVERY declared UNIQUE of
/// the case is still on the table — an order that let a row take a value another row still held
/// would have been refused, and the refusal retires the index for good.
async fn all_kept(
    sc: &mut Conn,
    case: &Case,
    pg: Option<(&Client, &str)>,
    target: &str,
    what: &str,
) -> Result<()> {
    for d in case.declared {
        idx_kept(sc, case.id, pg, case.view, target, d.name, what).await?;
    }
    Ok(())
}

/// #652 r5 at the end of a kept case: nothing recorded, no ERROR line for any declaration, nothing
/// rebuilt.
async fn all_quiet(
    eng: &mut Engine,
    sc: &mut Conn,
    case: &Case,
    target: &str,
    snap: &lazyview::Snapshot,
) -> Result<()> {
    for d in case.declared {
        idx_kept_quietly(eng, sc, case.id, case.view, target, d.name, snap).await?;
    }
    Ok(())
}

/// One r5 leg: the case, the shape its table must carry, and the three reads that compare its rows
/// on the source and on both target families.
#[derive(Clone, Copy)]
struct Leg {
    case: &'static Case,
    shape: Shape,
    read: &'static Read,
}

/// Runs one case's steps on one target: (a) the view with its declarations built and the shape the
/// case is written for, (b) one source transaction per step, (c) at every convergence the view is
/// the source and the indexes are kept, and in the end nothing was recorded, logged or rebuilt.
async fn steps_kept(
    eng: &mut Engine,
    sc: &mut Conn,
    leg: &Leg,
    steps: Steps,
    target: &str,
    pg: Option<(&Client, &str)>,
) -> Result<()> {
    let (case, read) = (leg.case, leg.read);
    two_setup(eng, sc, case, target, pg, leg.shape).await?;
    conv(eng, sc, case.id, "the corpus", pg, read).await?;
    let snap = eng.snapshot();
    for &(what, sqls) in steps {
        for sql in sqls {
            exec(sc, sql).await?;
        }
        conv(eng, sc, case.id, what, pg, read)
            .await
            .with_context(|| format!("{} (b) {what}", case.id))?;
        all_kept(sc, case, pg, target, what).await?;
    }
    all_quiet(eng, sc, case, target, &snap).await
}

/// One keyless r5 leg under the proof gate: (a) the view `ready` in the shape the case is written
/// for, its declarations refused ([`unproven_refused`]); (b) the case's own source transactions;
/// (c) at every convergence the view is the source and none of the declarations is on the table,
/// and in the end a recheck period adds nothing and nothing was rebuilt.
async fn steps_refused(
    eng: &mut Engine,
    sc: &mut Conn,
    leg: &Leg,
    steps: Steps,
    target: &str,
    pg: Option<(&Client, &str)>,
    since: Option<&(String, u64)>,
) -> Result<()> {
    let (case, read) = (leg.case, leg.read);
    settle(eng, sc, case.id, case.view, target, "ready", t_ready()).await?;
    unproven_refused(eng, sc, case, target, pg, since).await?;
    two_shape(sc, case, pg, leg.shape).await?;
    conv(eng, sc, case.id, "the corpus", pg, read).await?;
    let snap = eng.snapshot();
    for &(what, sqls) in steps {
        for sql in sqls {
            exec(sc, sql).await?;
        }
        conv(eng, sc, case.id, what, pg, read)
            .await
            .with_context(|| format!("{} (b) {what}", case.id))?;
        unproven_absent(eng, sc, case, pg, what).await?;
    }
    unproven_quiet(eng, sc, case, target, pg, &snap).await
}

/// One keyless r5 case on both targets under the proof gate: the MySQL-family leg with its binlog
/// read and a restart ([`unproven_restart`]), then the PostgreSQL leg.
async fn refused_both(ctx: &Arc<Ctx>, leg: Leg, steps: Steps) -> Result<()> {
    let case = leg.case;
    let (db, mut eng, mut sc, since) =
        open_marked(ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
    steps_refused(&mut eng, &mut sc, &leg, steps, "source", None, Some(&since)).await?;
    let eng = unproven_restart(ctx, &db, eng, &mut sc, case).await?;
    eng.stop().await?;
    with_pg(
        ctx,
        case,
        Some("pg"),
        &[],
        move |client, schema, mut eng, mut sc| async move {
            let pg = Some((&client, schema.as_str()));
            steps_refused(&mut eng, &mut sc, &leg, steps, "pg", pg, None).await?;
            eng.stop().await
        },
    )
    .await
}

/// #652 r5 (guard R4 finding 1) — a view that declares TWO UNIQUEs, keyed: the edges of both are
/// satisfied by one order, and neither index alone needs the order the merged plan gives. `edge · MYF · PG`
/// (a) `u_code_part (code, part)` and `u_sku (sku)` declared on `parent_sku`, a single-table view
///     over corpus `TWK` whose source keys make the SELECT prove both (R3); the keyed shape: the
///     view's own PRIMARY KEY, every changed parent an upsert of its own row;
/// (b) two steps, each ONE source transaction (its statements ordered so each keeps the source
///     keys; the flush writes only the final rows, whose hand-offs are these):
///     - row 1 takes `('c3', 3)` from row 3 and row 2 takes `'s3'` from row 3 (row 3 gives both up
///       in the same transaction) while row 4 takes `'s1'` from row 1: `u_code_part` alone puts row
///       1 in a later group (3 hands to 1, after the statement's own row-key order), `u_sku` alone
///       puts row 2 in one (3 hands to 2), and the 1 -> 4 hand-off runs in place inside the one
///       statement, whose rows the server checks against the UNIQUE one after the other;
///     - row 1 hands `('c3', 3)` to row 4 — in place, 1 sorts first, so `u_code_part` alone needs
///       no later group at all — while row 2 takes `'s1'` from row 4, after that order: that edge
///       is `u_sku`'s alone, and it is what makes the plan write row 2 in a group of its own;
/// (c) at every convergence the view is the source and BOTH indexes are still on the table; nothing
///     is recorded, no ERROR is logged, nothing is rebuilt. RED before #650: both steps wrote their
///     upserts in key order in one statement, so the row that took a value was written while the row
///     that freed it still held it — step 1 is refused on `u_code_part` and step 2 on `u_sku`, and
///     the first 1062/23505 retired the index it named.
#[test]
fn idx_unique_two_declared_keyed_moves_keep_both() {
    scenario(
        "idx_unique_two_declared_keyed_moves_keep_both",
        |ctx| async move {
            let steps: Steps = &[
                (
                    "one index orders a row in place, the second forces a later group",
                    &[
                        "START TRANSACTION",
                        "UPDATE parents SET code = 'x3', part = 9, sku = 'z3' WHERE id = 3",
                        "UPDATE parents SET code = 'c3', part = 3, sku = 'n1' WHERE id = 1",
                        "UPDATE parents SET code = 'c2b', part = 2, sku = 's3' WHERE id = 2",
                        "UPDATE parents SET sku = 's1' WHERE id = 4",
                        "COMMIT",
                    ],
                ),
                (
                    "a hand-off in place on one index and a later group on the other",
                    &[
                        "START TRANSACTION",
                        "UPDATE parents SET code = 'q1', part = 1 WHERE id = 1",
                        "UPDATE parents SET code = 'c3', part = 3, sku = 'k4' WHERE id = 4",
                        "UPDATE parents SET code = 'c2c', part = 2, sku = 's1' WHERE id = 2",
                        "COMMIT",
                    ],
                ),
            ];
            let leg = Leg {
                case: &CASE_TWO_KEYED,
                shape: Shape::Primary,
                read: &READ_ONE,
            };
            let (_db, mut eng, mut sc) = open(
                &ctx,
                CASE_TWO_KEYED.tag,
                TWK,
                &spec_of(&CASE_TWO_KEYED, None),
                &[],
            )
            .await?;
            steps_kept(&mut eng, &mut sc, &leg, steps, "source", None).await?;
            eng.stop().await?;
            with_pg(
                &ctx,
                &CASE_TWO_KEYED,
                Some("pg"),
                &[],
                move |client, schema, mut eng, mut sc| async move {
                    let pg = Some((&client, schema.as_str()));
                    steps_kept(&mut eng, &mut sc, &leg, steps, "pg", pg).await?;
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// #652 r5 (guard R4 finding 1) — the same two declarations over the KEYLESS view, where a row that
/// goes and a new row of its unit that comes would become ONE move in place (`pair_moves`). Since
/// the proof gate (owner 2026-12-29) both are REFUSED: the view LEFT JOINs a child that is not
/// at most one per parent, so `code` and `sku` really can repeat; the case asserts the refusal
/// contract through its own steps, and its write-order leg returns with the join rung (R4).
/// `edge · MYF · PG`
/// (a) `u_code (code)` and `u_sku (sku)` on `parent_notes` (no `_lv_row`: the children are reached
///     through the unit); (b) two steps, each ONE source transaction:
///     - parent 2's joined child changes AND parent 2 takes `'c4'` from parent 4 and `'s3'` from
///       parent 3, which give both up: parent 2's row is ONE `UPDATE`, and both indexes put it in a
///       later group because the units that free its values sort after it;
///     - parent 1 gives up `'s1'` and parent 2 takes it while both rows change: the plan keeps the
///       two moves in the one group, in the unit order, so the free precedes the take inside the one
///       statement (no later group: the order the plan needed is the one it already had);
/// (c) the refusal contract ([`steps_refused`]): both declarations recorded with the gate's reason,
///     ONE ERROR line each, no `CREATE` in the binlog, never on the table; the view is the source at
///     every convergence; a recheck period adds nothing; nothing is rebuilt; a restart says each
///     once more and builds neither. RED before the gate: both were built.
#[test]
fn idx_unique_two_declared_keyless_are_refused() {
    scenario(
        "idx_unique_two_declared_keyless_are_refused",
        |ctx| async move {
            let steps: Steps = &[
                (
                    "one move taking a value from a later unit on both indexes",
                    &[
                        "START TRANSACTION",
                        "UPDATE children SET note = 'n21' WHERE id = 20",
                        "UPDATE parents SET code = 'c4', sku = 's3' WHERE id = 2",
                        "UPDATE parents SET code = 'q4' WHERE id = 4",
                        "UPDATE parents SET sku = 'w3' WHERE id = 3",
                        "COMMIT",
                    ],
                ),
                (
                    "two moves ordered in place by the unit order",
                    &[
                        "START TRANSACTION",
                        "UPDATE children SET note = 'n22' WHERE id = 10",
                        "UPDATE parents SET sku = 't1' WHERE id = 1",
                        "UPDATE parents SET sku = 's1' WHERE id = 2",
                        "COMMIT",
                    ],
                ),
            ];
            let leg = Leg {
                case: &CASE_TWO_GRID,
                shape: Shape::Keyless,
                read: &READ_GRID,
            };
            refused_both(&ctx, leg, steps).await
        },
    );
}

/// #652 r5 (guard R4 finding 1) — the cross-index cycle: TWO UNIQUEs whose writes every SINGLE index
/// orders in place, and which only their LIST puts in a cycle. `edge · MYF · PG`
/// (a) `u_code_part (code, part)` and `u_sku (sku)` on `parent_sku`, the single-table view over
/// corpus `TWK` whose source keys make the SELECT prove both (R3); (b) ONE source transaction: row 1
/// takes `('c3', 3)` from row 3 and row 3 takes `'s1'` from row 1 (through a value neither keeps,
/// as the source keys demand; the flush writes only the exchanged rows). Over
/// `(code, part)` alone the two writes need one edge, 3 before 1; over `(sku)` alone they need the
/// other, 1 before 3; no single declaration contains a cycle, and `u_sku`'s edge is what closes one
/// in the union — so `describe` names both indexes for it;
/// (c) the one order the plan writes is refused (1062 / 23505), so the exchange is recorded once
/// with an ERROR line and the refused index is dropped; the text names BOTH declarations, since it
/// is their union that has no order; the index the server did not name stays on the table with no
/// record and no ERROR of its own; the view reaches the source's rows exactly (a refusal costs a
/// write, it never takes a row over another through a UNIQUE) and nothing is rebuilt;
/// (d) afterwards a hand-off across both indexes still applies, with no new record: whatever
/// survived still orders its own writes.
#[test]
fn idx_unique_two_declared_cycle_names_both_declarations() {
    scenario(
        "idx_unique_two_declared_cycle_names_both_declarations",
        |ctx| async move {
            let case = &CASE_TWO_CYCLE;
            let id = case.id;
            let read: &'static Read = &READ_ONE;
            let cycle: &[&str] = &[
                "START TRANSACTION",
                "UPDATE parents SET code = 'y3', part = 8, sku = 'cycle3' WHERE id = 3",
                "UPDATE parents SET code = 'c3', part = 3, sku = 'k1' WHERE id = 1",
                "UPDATE parents SET sku = 's1' WHERE id = 3",
                "COMMIT",
            ];
            let (_db, mut eng, mut sc) =
                open(&ctx, case.tag, TWK, &spec_of(case, None), &[]).await?;
            two_setup(&mut eng, &mut sc, case, "source", None, Shape::Primary).await?;
            conv(&mut eng, &mut sc, id, "the corpus", None, read).await?;
            let snap = eng.snapshot();
            for sql in cycle {
                exec(&mut sc, sql).await?;
            }
            // (c) no order of autocommit writes applies, so the flush ends as a recorded failure. The
            // record comes first (the batch cannot land until the refused declaration is off the
            // table) and then the view is the source: the refusal cost a write, it took no row over
            // another through a UNIQUE.
            let rec = expect_recorded(
                &mut eng,
                &mut sc,
                id,
                case.view,
                "source",
                &[],
                &["without a transaction"],
            )
            .await?;
            conv(&mut eng, &mut sc, id, "the cross-index cycle", None, read).await?;
            let got = idx_names(&mut sc, None, case.view).await?;
            let has = |n: &str| got.iter().any(|g| g.ends_with(n));
            ensure!(
                ["u_code_part", "u_sku"].iter().any(|n| !has(n)),
                "{id} (c): a cycle no single declaration contains must retire the index the server \
                 refused; the table still carries {got:?}"
            );
            // The union of the two declarations is what has no order, so the text names both.
            for f in &rec {
                for n in ["u_code_part", "u_sku"] {
                    ensure!(
                        f.reason.contains(&format!("`{n}`")),
                        "{id} (c): the failure of `{}` must name BOTH declarations (the cycle \
                         exists only in their union); its reason is {:?}",
                        f.index,
                        f.reason,
                    );
                }
                ensure!(
                    !has(&f.index),
                    "{id} (c): `{}` was refused and recorded, so it is off the table; {got:?}",
                    f.index,
                );
            }
            for n in ["u_code_part", "u_sku"] {
                if has(n) {
                    // The survivor: never refused, so never recorded and never said.
                    ensure!(
                        rec.iter().all(|f| f.index != n),
                        "{id} (c): `{n}` is still on the table but is in the record {rec:?}"
                    );
                    let lines = failed_error_lines(&eng.log_path, n)?;
                    ensure!(
                        lines == 0,
                        "{id} (c): `{n}` was not the index the server refused, yet its retirement \
                         is said {lines} time(s) in the engine log"
                    );
                }
            }
            let d = eng.snapshot().since(&snap);
            ensure!(
                d.full_rebuilds == 0,
                "{id} (c): the cycle rebuilt the view ({})",
                d.full_rebuilds
            );
            // (d) a hand-off across both indexes still applies afterwards: what survived still
            // orders its writes, and no new failure is recorded.
            let before = rec.len();
            for sql in [
                "START TRANSACTION",
                "UPDATE parents SET sku = 'm1' WHERE id = 1",
                "UPDATE parents SET code = 'c4b', part = 6, sku = 'k1' WHERE id = 4",
                "COMMIT",
            ] {
                exec(&mut sc, sql).await?;
            }
            conv(
                &mut eng,
                &mut sc,
                id,
                "the hand-off after the cycle",
                None,
                read,
            )
            .await?;
            let now = failed_record(&mut sc, case.view, "source").await?;
            ensure!(
                now.len() == before,
                "{id} (d): the writes after the retired declaration added a failure: {now:?}"
            );
            eng.stop().await?;
            with_pg(
                &ctx,
                case,
                Some("pg"),
                &[],
                move |client, schema, mut eng, mut sc| async move {
                    let view = case.view;
                    let pg = Some((&client, schema.as_str()));
                    two_setup(&mut eng, &mut sc, case, "pg", pg, Shape::Primary).await?;
                    conv(&mut eng, &mut sc, id, "the corpus", pg, read).await?;
                    let snap = eng.snapshot();
                    for sql in cycle {
                        exec(&mut sc, sql).await?;
                    }
                    let rec = expect_recorded(
                        &mut eng,
                        &mut sc,
                        id,
                        view,
                        "pg",
                        &[],
                        &["without a transaction"],
                    )
                    .await?;
                    conv(&mut eng, &mut sc, id, "the cross-index cycle", pg, read).await?;
                    ensure!(
                        rec.iter().all(|f| {
                            f.reason.contains("`u_code_part`") && f.reason.contains("`u_sku`")
                        }),
                        "{id} (c) PG: every retired declaration's reason names BOTH of them (their \
                         union is the cycle): {rec:?}",
                    );
                    let got = idx_names(&mut sc, pg, view).await?;
                    ensure!(
                        got.len() < 2,
                        "{id} (c) PG: a cycle no single declaration contains must retire the index \
                         23505 named; the table still carries {got:?}",
                    );
                    let d = eng.snapshot().since(&snap);
                    ensure!(
                        d.full_rebuilds == 0,
                        "{id} (c) PG: the cycle rebuilt the view ({})",
                        d.full_rebuilds
                    );
                    // (d) the hand-off across both indexes still applies afterwards.
                    let before = rec.len();
                    for sql in [
                        "START TRANSACTION",
                        "UPDATE parents SET sku = 'm1' WHERE id = 1",
                        "UPDATE parents SET code = 'c4b', part = 6, sku = 'k1' WHERE id = 4",
                        "COMMIT",
                    ] {
                        exec(&mut sc, sql).await?;
                    }
                    conv(
                        &mut eng,
                        &mut sc,
                        id,
                        "the hand-off after the cycle",
                        pg,
                        read,
                    )
                    .await?;
                    let now = failed_record(&mut sc, view, "pg").await?;
                    ensure!(
                        now.len() == before,
                        "{id} (d) PG: the writes after the retired declaration added a failure: \
                         {now:?}",
                    );
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// #652 r5 (guard R4 finding 2) — the UNIQUE over a NULLABLE column of a keyless LEFT JOIN view.
/// Since the proof gate (owner 2026-12-29) it is REFUSED: no rule proves a nullable column of a
/// join unique (R3 takes only NOT NULL keys of one table, the join rung R4 is not enabled); the case
/// asserts the refusal contract through its own NULL moves, whose write-order leg returns with R4.
/// `edge · MYF · PG`
/// (a) `u_sku (sku)` ALONE on `parent_notes`, with `sku` NULL in parents 4 and 5 of corpus `TW`;
/// (b) two steps, each ONE source transaction:
///     - parent 1 takes `'s2'` from parent 2 while parent 4 holds NULL and changes another column
///       and parent 5 holds NULL untouched: `value` is `None` for every NULL row, so the plan puts
///       no edge on them and orders the one pair (2 before 1, a later group against the unit order);
///     - parent 4, whose `sku` is NULL, takes `'s3'` from parent 3 and parent 3 gains a child at the
///       same time: parent 4's row is one `UPDATE` whose WHERE matches its old row with
///       `(sku) IS NULL` (`exact_conj`; PostgreSQL's `filter_bind` binds the same key as `IS NULL`),
///       the NULL is no value the plan moves, and parent 3's surplus new copy still waits behind its
///       unit's own move (#399);
/// (c) the refusal contract ([`steps_refused`]): recorded with the gate's reason, ONE ERROR line, no
///     `CREATE` in the binlog, never on the table, a recheck period adds nothing, nothing is
///     rebuilt, a restart says it once more; at every convergence the view is the source; at the end
///     `sku` is NULL exactly where it was and holds what each step handed it. RED before the gate:
///     the index was built.
#[test]
fn idx_unique_nullable_over_a_join_is_refused() {
    scenario("idx_unique_nullable_over_a_join_is_refused", |ctx| {
        async move {
            let steps: Steps = &[
                (
                    "a value moving between two rows while two others hold NULL",
                    &[
                        "START TRANSACTION",
                        "UPDATE parents SET sku = 's2' WHERE id = 1",
                        "UPDATE parents SET sku = 's5' WHERE id = 2",
                        "UPDATE parents SET code = 'c4b' WHERE id = 4",
                        "COMMIT",
                    ],
                ),
                (
                    "a keyless move whose old row is NULL in the unique column",
                    &[
                        "START TRANSACTION",
                        "INSERT INTO children VALUES (30, 3, 'n30')",
                        "UPDATE parents SET sku = 'w3' WHERE id = 3",
                        "UPDATE parents SET sku = 's3' WHERE id = 4",
                        "COMMIT",
                    ],
                ),
            ];
            let leg = Leg {
                case: &CASE_NULL_GRID,
                shape: Shape::Keyless,
                read: &READ_GRID,
            };
            let (db, mut eng, mut sc, since) = open_marked(
                &ctx,
                CASE_NULL_GRID.tag,
                TW,
                &spec_of(&CASE_NULL_GRID, None),
                &[],
            )
            .await?;
            steps_refused(&mut eng, &mut sc, &leg, steps, "source", None, Some(&since)).await?;
            // The NULLs are still there and no row took one over: `sku` is NULL exactly for the row
            // that never held a value, and the moved ones hold what the step handed them.
            let skus = rows(&mut sc, "SELECT id, sku FROM parent_notes ORDER BY id").await?;
            ensure!(
                skus == vec![
                    vec![Some("1".into()), Some("s2".into())],
                    vec![Some("2".into()), Some("s5".into())],
                    vec![Some("3".into()), Some("w3".into())],
                    vec![Some("4".into()), Some("s3".into())],
                    vec![Some("5".into()), None],
                ],
                "E12-null (c): a NULL is no value a move takes or gives, yet the column reads \
                 {skus:?}"
            );
            let eng = unproven_restart(&ctx, &db, eng, &mut sc, &CASE_NULL_GRID).await?;
            eng.stop().await?;
            with_pg(
                &ctx,
                &CASE_NULL_GRID,
                Some("pg"),
                &[],
                move |client, schema, mut eng, mut sc| async move {
                    let pg = Some((&client, schema.as_str()));
                    steps_refused(&mut eng, &mut sc, &leg, steps, "pg", pg, None).await?;
                    eng.stop().await
                },
            )
            .await
        }
    });
}

/// #652 r5 (guard R4 finding 2) — the UNIQUE over a non-text column of a keyless LEFT JOIN view:
/// `u_ts` over `ts TIMESTAMP(6)`, with the JSON and the NULLable column in the same keyless rows.
/// Since the proof gate (owner 2026-12-29) it is REFUSED (a join, and a nullable column: no rule
/// proves it); the case asserts the refusal contract through its own moves, whose write-order leg
/// returns with the join rung (R4). `edge · MYF · PG`
/// (a) `u_ts` on `parent_ts`, which projects `ts`, the NULLable `sku` and `doc JSON` (the JSON is a
///     WHERE component and not a key: MySQL refuses to index JSON, 3152, and PostgreSQL's `jsonb`
///     has no b-tree operator class); (b) two steps, each ONE source transaction:
///     - parent 1 takes parent 2's instant and parent 2 takes a fresh one, against the unit order,
///       so the instant must be freed before it is taken — and `fold` compares the two `Datum::Date`
///       values as they are (no case or space folding is defined for a TIMESTAMP);
///     - parent 3 takes parent 5's instant (again against the unit order) while parent 4's `doc` goes
///       from NULL to a value: the moves' WHEREs match their old rows with `(sku) IS NULL` and
///       `(doc) IS NULL` — `exact_conj`'s null-key arms on the MySQL family, `IS NULL` in
///       `filter_bind` on PostgreSQL — and with `(doc) <=> CAST(? AS JSON)` for the rows that hold
///       one;
/// (c) at every convergence the view is the source, the `ts` and `doc` texts included, read the same
///     way on both families; the refusal contract ([`steps_refused`]): recorded with the gate's
///     reason, ONE ERROR line, no `CREATE` in the binlog, never on the table, a recheck period adds
///     nothing, nothing is rebuilt, a restart says it once more. RED before the gate: the index was
///     built.
#[test]
fn idx_unique_timestamp_over_a_join_is_refused() {
    scenario(
        "idx_unique_timestamp_over_a_join_is_refused",
        |ctx| async move {
            let steps: Steps = &[
                (
                    "an instant handed from a later unit to an earlier one",
                    &[
                        "START TRANSACTION",
                        "UPDATE parents SET ts = '2026-03-01 11:00:00.000000' WHERE id = 1",
                        "UPDATE parents SET ts = '2026-03-05 08:00:00.000000' WHERE id = 2",
                        "COMMIT",
                    ],
                ),
                (
                    "an instant against the unit order and a JSON value from NULL",
                    &[
                        "START TRANSACTION",
                        "UPDATE parents SET doc = '{\"d\": 4}' WHERE id = 4",
                        "UPDATE parents SET ts = '2026-03-04 07:00:00.000000' WHERE id = 3",
                        "UPDATE parents SET ts = '2026-03-06 06:00:00.000000' WHERE id = 5",
                        "COMMIT",
                    ],
                ),
            ];
            let leg = Leg {
                case: &CASE_TS_GRID,
                shape: Shape::Keyless,
                read: &READ_TS,
            };
            refused_both(&ctx, leg, steps).await
        },
    );
}

/// #471 — a declaration appended to a definition that ends in `;`. `edge · MYF · PG`
/// (a) `CREATE VIEW entity_status AS SELECT id, grp, status FROM entities;` (one statement ended
/// by its `;`, as `script` writes it; nothing declared), then `CREATE INDEX i_status` appended;
/// (b) corpus `A`; (c) appended to the live view, or while the engine is stopped (the restart
/// resumes the table), the index is built, the view is not rebuilt and keeps the source's rows.
/// A one-statement definition is hashed whole, its `;` included, and by the statement alone once
/// a declaration follows it: neither is a change of the view.
#[test]
fn idx_declared_after_semicolon_never_rebuilds() {
    scenario(
        "idx_declared_after_semicolon_never_rebuilds",
        |ctx| async move {
            for restart in [false, true] {
                semicolon_leg(&ctx, None, restart).await?;
            }
            let Some(server) = pg::pg_target_or_note(&ctx, "E-semi", "indexes (postgres target)")
            else {
                return Ok(());
            };
            for restart in [false, true] {
                let pgdb = pg::new_pg_db(&server, "idx_semi_pg").await?;
                pg::leg_ran(&ctx.test, "E-semi", &server);
                let r = semicolon_leg(&ctx, Some(&pgdb), restart).await;
                // Cleanup whatever the assertions said.
                let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
                r?;
            }
            Ok(())
        },
    );
}

/// [`idx_declared_after_semicolon_never_rebuilds`] on the source, or on the PostgreSQL target
/// `pg` when `pgdb` names its database; the declaration is appended to the live view, or with
/// the engine stopped when `restart`.
async fn semicolon_leg(ctx: &Arc<Ctx>, pgdb: Option<&pg::PgDb>, restart: bool) -> Result<()> {
    let id = if restart {
        "E-semi-restart"
    } else {
        "E-semi-live"
    };
    let case = Case {
        id,
        tag: match (pgdb.is_some(), restart) {
            (false, false) => "idx_semi",
            (false, true) => "idx_semi_r",
            (true, false) => "idx_semi_pg",
            (true, true) => "idx_semi_pgr",
        },
        ddl: A,
        view: "entity_status",
        select: SEL_STATUS,
        decls: &[],
        declared: &[],
        err: &[],
        pg: true,
    };
    let (target, targets) = match pgdb {
        Some(_) => ("pg", Some("pg")),
        None => ("source", None),
    };
    let env = pgdb
        .map(|p| target_env(&[("pg", &p.dsn)]))
        .unwrap_or_default();
    let ov = ov_refs(&env);
    let spec = spec_of(&case, targets);
    ensure!(
        spec.definition.trim_end().ends_with(';'),
        "{id} (a): the definition must end in `;`: {:?}",
        spec.definition
    );
    let (db, mut eng, mut sc) = open(ctx, case.tag, case.ddl, &spec, &ov).await?;
    let client = match pgdb {
        Some(p) => Some(pg::connect(&p.dsn).await?),
        None => None,
    };
    let pg = client.as_ref().zip(pgdb.map(|p| p.schema.as_str()));
    settle(
        &mut eng,
        &mut sc,
        id,
        "entity_status",
        target,
        "ready",
        t_ready(),
    )
    .await?;
    let decl = "CREATE INDEX i_status ON entity_status (status)";
    // A restarted engine counts its rebuilds from zero; a live one from here.
    let snap = if restart {
        eng.stop().await?;
        append_statement(&mut sc, "entity_status", decl).await?;
        eng = ctx.start_engine(&db, &ov)?;
        settle(
            &mut eng,
            &mut sc,
            id,
            "entity_status",
            target,
            "ready",
            t_ready(),
        )
        .await?;
        None
    } else {
        let snap = eng.snapshot();
        append_statement(&mut sc, "entity_status", decl).await?;
        Some(snap)
    };
    // (c) built, not rebuilt, and the rows are the source's.
    declared_now(&mut eng, &mut sc, id, pg, &["i_status"]).await?;
    settle(
        &mut eng,
        &mut sc,
        id,
        "entity_status",
        target,
        "ready",
        t_ready(),
    )
    .await?;
    let rebuilt = match &snap {
        Some(s) => eng.snapshot().since(s).full_rebuilds,
        None => eng.snapshot().full_rebuilds,
    };
    ensure!(
        rebuilt == 0,
        "{id} (c): a declaration appended to a definition ending in `;` rebuilt the view \
         ({rebuilt})"
    );
    converged(&mut eng, &mut sc, id, pg).await?;
    eng.stop().await
}

/// Waits (bounded, 50 ms) until the view's declared indexes on its target are exactly `want`
/// (sorted).
async fn declared_now(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    pg: Option<(&Client, &str)>,
    want: &[&str],
) -> Result<()> {
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        let mut got = status_idx(c, pg).await?;
        got.sort();
        if eq_strs(&got, want) {
            return Ok(());
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{case} (c): the declared indexes never became {want:?}: the table carries {got:?}",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// ---------------------------------------------------------------------------------------------
// The failure-mode seeds of plan/online-ddl-research.md (binding input): FULLTEXT is never online on
// MySQL-family, so these assert "no write-blocking observed" + convergence by whichever path ran —
// never a live `ALTER … ADD FULLTEXT`. (The 1799 seed needs `innodb_online_alter_log_max_size`, a
// server-level variable: it is NOT tested here and is flagged OPEN for the deputy.)
// ---------------------------------------------------------------------------------------------

const CASE_FT_LIVE: Case = Case {
    id: "FT-live",
    tag: "idx_ft_live",
    ddl: B,
    view: "entity_names",
    select: SEL_NAMES,
    decls: &["CREATE FULLTEXT INDEX ft_name ON entity_names (name)"],
    declared: &[fulltext("ft_name", &["name"])],
    err: &[],
    pg: false,
};

/// Research seed 1 — a FULLTEXT index declared against a **live, populated** view table.
/// `research · MYF · PG` (mysql, percona, mariadb)
/// FULLTEXT can never be built online on the MySQL family (MySQL: "Permits Concurrent DML: No",
/// `LOCK=NONE` errors 1846 "Fulltext index creation requires a lock", and the first FULLTEXT
/// rebuilds for the hidden FTS_DOC_ID; MariaDB: a one-time INPLACE rebuild, one FULLTEXT at a time,
/// and once a table has a FULLTEXT no ALTER may run with `LOCK=NONE` at all). So the correct asserted
/// outcome is **no write-blocking observed** while the reconcile runs, with the index present when
/// the pass completes, whichever path served it (the shadow/swap path of breakdown.md P6/P8) — a test
/// that demanded a live `ALTER … ADD FULLTEXT … LOCK=NONE` would be asserting an impossibility.
#[test]
fn idx_fulltext_declared_later_never_blocks_writes() {
    scenario(
        "idx_fulltext_declared_later_never_blocks_writes",
        |ctx| async move {
            let spec = ViewSpec::new("entity_names", Kind::Incremental, SEL_NAMES);
            let (db, mut eng, mut sc) = open(&ctx, "idx_ft_live", B, &spec, &[]).await?;
            settle(
                &mut eng,
                &mut sc,
                "FT-live",
                "entity_names",
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            // (b) the table is populated and being fed before the declaration arrives.
            exec(
                &mut sc,
                "INSERT INTO entities VALUES (4,'delta'),(5,'epsilon')",
            )
            .await?;
            settle(
                &mut eng,
                &mut sc,
                "FT-live",
                "entity_names",
                "source",
                "ready",
                Duration::from_secs(30),
            )
            .await?;
            let mut writer = db.conn().await?;
            let seq = 100i64;
            exec(
                &mut writer,
                &format!("INSERT INTO entities VALUES ({seq},'written-during-reconcile')"),
            )
            .await?;
            // (a) the FULLTEXT declaration arrives against the live, populated table.
            append_statement(
                &mut sc,
                "entity_names",
                "CREATE FULLTEXT INDEX ft_name ON entity_names (name)",
            )
            .await?;
            // (c) writes keep flowing while the reconcile runs: another row must be materialized in the
            // view while the index pass is (or was) in flight — a blocking ALTER would stall the flush
            // loop and this would time out.
            exec(
                &mut writer,
                &format!("INSERT INTO entities VALUES ({}, 'flow-1')", seq + 1),
            )
            .await?;
            let deadline = std::time::Instant::now() + Duration::from_secs(60);
            loop {
                let n: i64 = scalar_i64(
                    &mut sc,
                    "SELECT COUNT(*) FROM entity_names WHERE name = 'flow-1'",
                )
                .await?;
                if n == 1 {
                    break;
                }
                ensure!(
                    std::time::Instant::now() < deadline,
                    "FT-live (c): writes stopped flowing while the FULLTEXT reconcile ran \
                 (FULLTEXT cannot be built online on MySQL-family, so the engine must serve this \
                 declaration by the shadow/swap path, never by a write-blocking ALTER)",
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            // (c) and the index ends up there, whichever path ran. The row is no witness of that: an
            // index pass never moves it out of `ready`, and the one rebuild this declaration owes is
            // planned by the pass's round, which runs off the binlog loop — the write above can reach
            // the view before the rebuild is even planned (measured on mariadb114: `flow-1` applied at
            // .785, the rebuild planned at .787, the row `ready` throughout). So the wait is for the
            // index itself, and the set it ends with is asserted exactly as before.
            settle(
                &mut eng,
                &mut sc,
                "FT-live",
                "entity_names",
                "source",
                "ready",
                Duration::from_secs(120),
            )
            .await?;
            let got = myf_wait_idx(
                &mut eng,
                &mut sc,
                "FT-live",
                "entity_names",
                &["ft_name"],
                Duration::from_secs(120),
            )
            .await?;
            expect_idx("FT-live", "entity_names", &got, CASE_FT_LIVE.declared)?;
            // (c) the 1846 failure mode is designed for, not surfaced.
            let row = settle(
                &mut eng,
                &mut sc,
                "FT-live",
                "entity_names",
                "source",
                "ready",
                Duration::from_secs(5),
            )
            .await?;
            let msg = row
                .last_error
                .clone()
                .unwrap_or_default()
                .to_ascii_lowercase();
            ensure!(
            !carries_server_error(&msg, "1846") && !msg.contains("requires a lock"),
            "FT-live (c): the reconcile surfaced MySQL's 1846 (`Fulltext index creation requires a \
             lock`) instead of taking the shadow path: {msg:?}",
        );
            drop(writer);
            eng.stop().await?;
            // (c) the same declaration against a live, populated PostgreSQL target. The case's subject
            // transfers exactly, and the hazard is the family's own: MySQL's risk is the 1846 that would
            // make the ADD take a write-blocking lock, PostgreSQL's is the `CREATE INDEX CONCURRENTLY`
            // that leaves an `INVALID` index behind when it cannot finish — which still costs the table
            // its write overhead and, swept wrongly, its name. So the leg holds the two things (c) claims,
            // read at the target: the flush never stopped (the row written while the index pass ran reaches
            // the target), and the refused declaration left NOTHING there — no index under its name, no
            // `INVALID` aftermath, and the view still `ready` with nothing to say. E9
            // (`idx_fulltext_refused_on_pg`) owns the WORDS of the refusal at create time; this is the same
            // statement arriving on a table that is already serving rows.
            let Some(server) = pg::pg_target_or_note(&ctx, "FT-live", "indexes (postgres target)")
            else {
                return Ok(());
            };
            let case_pg: &'static Case = Box::leak(Box::new(Case {
                id: "FT-live",
                tag: "idx_ft_live_pg",
                ddl: B,
                view: "entity_names",
                select: SEL_NAMES,
                decls: own_strs(vec![]),
                declared: own_decls(vec![]),
                err: own_strs(vec![]),
                pg: true,
            }));
            let pgdb = pg::new_pg_db(&server, "idx_ft_live_pg").await?;
            pg::leg_ran(&ctx.test, "FT-live", &server);
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let (_src, mut eng, mut sc) = open(
                &ctx,
                "idx_ft_live_pg",
                case_pg.ddl,
                &spec_of(case_pg, Some("pg")),
                &ov_refs(&env),
            )
            .await?;
            let cl = pg::connect(&pgdb.dsn).await?;
            let sch = pgdb.schema.clone();
            settle(
                &mut eng,
                &mut sc,
                "FT-live",
                "entity_names",
                "pg",
                "ready",
                t_ready(),
            )
            .await?;
            /// The ids the source holds, in the text shape [`pg_rows`] answers them in.
            async fn ent_ids(c: &mut Conn) -> Result<Vec<Vec<String>>> {
                Ok(rows(c, "SELECT id FROM entities ORDER BY id")
                    .await?
                    .into_iter()
                    .map(|r| vec![r.first().and_then(|x| x.clone()).unwrap_or_default()])
                    .collect())
            }
            // (b) the table is populated and being fed BEFORE the declaration arrives.
            exec(
                &mut sc,
                "INSERT INTO entities VALUES (4,'delta'),(5,'epsilon')",
            )
            .await?;
            let want = ent_ids(&mut sc).await?;
            pg_wait_rows(
                &mut eng,
                &cl,
                "FT-live",
                &sch,
                "entity_names",
                &["id"],
                &want,
            )
            .await?;
            // (a) the FULLTEXT declaration arrives against the live, populated table.
            append_statement(
                &mut sc,
                "entity_names",
                "CREATE FULLTEXT INDEX ft_name ON entity_names (name)",
            )
            .await?;
            // (c) the claim itself, measured on the target: a row written while the index pass is running
            // still arrives. A pass that took a write-blocking lock, or that stalled the flush loop, is
            // what this gate catches; the arrival is waited for, never given a pause.
            exec(&mut sc, "INSERT INTO entities VALUES (101,'flow-1')").await?;
            let want = ent_ids(&mut sc).await?;
            pg_wait_rows(
                &mut eng,
                &cl,
                "FT-live",
                &sch,
                "entity_names",
                &["id"],
                &want,
            )
            .await?;
            // (c) the refusal is recorded where operators look, with its taxonomy word, and none of it
            // took the view down (`expect_recorded` holds the view `ready` and settles for the record).
            let rec = expect_recorded(
                &mut eng,
                &mut sc,
                "FT-live",
                "entity_names",
                "pg",
                &["ft_name"],
                &["fulltext"],
            )
            .await?;
            ensure!(
                rec.iter().any(|f| f.index == "ft_name"),
                "FT-live (c) PG: the recorded refusal is not the declaration this case makes: {rec:?}"
            );
            // (c) and the target's index set is exactly what it was before the pass: nothing under the
            // declared name, and no `INVALID` aftermath of a concurrent build the server refused.
            let got = pg_idx(&cl, &sch, "entity_names").await?;
            ensure!(
                got.iter().all(|(n, ..)| !n.contains("ft_name")),
                "FT-live (c) PG: the refused FULLTEXT index reached the target: {got:?}"
            );
            let invalid = pg_invalid(&cl, &sch, "entity_names").await?;
            ensure!(
                invalid.is_empty(),
                "FT-live (c) PG: the refused build left an INVALID index behind: {invalid:?}"
            );
            drop(cl);
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
            Ok(())
        },
    );
}

/// Research seed 3 — the `INVALID` aftermath of a failed `CREATE INDEX CONCURRENTLY`.
/// `research · PG`
/// A failed concurrent build leaves an `INVALID` index that still costs write overhead, and
/// `CREATE INDEX CONCURRENTLY IF NOT EXISTS` sees that invalid index and **silently skips** it
/// (online-ddl-research.md item 3): retry-by-rerun is a trap, so the reconciler must sweep
/// (`pg_index.indisvalid`) + `DROP INDEX CONCURRENTLY` + re-create. This case plants the trap — a
/// stale `INVALID` index under the physical name of the view's declaration (a failed unique build on
/// duplicate `id` values, the seed's own "unique violation seed") — and asserts the next pass ends
/// with a **valid** index.
///
/// The physical name is the declared spelling `i_dup`: the view is alone in its schema, so the
/// naming rule (`Engine::decl_naming`, H7 (c) PG) adds no prefix. The trap is planted while the
/// engine is stopped, so no reconcile pass can race the plant, and the restarted engine's first
/// pass is the one that must sweep it. Run for real by CI's `indexes (postgres target)` step of the
/// integration-pg job; a cell without a PostgreSQL target filters it out by name.
#[test]
fn idx_pg_concurrently_invalid_swept() {
    scenario("idx_pg_concurrently_invalid_swept", |ctx| async move {
        let Some(server) = pg::pg_servers().and_then(|v| v.into_iter().next()) else {
            skip_scenario(
                "idx_pg_concurrently_invalid_swept",
                "no PostgreSQL target (LAZYVIEW_TEST_PG_DSNS unset; LAZYVIEW_TEST_REQUIRE_PG=1 fails instead)",
            );
            return Ok(());
        };
        let pgdb = pg::new_pg_db(&server, "idx_pg_inv").await?;
        pg::leg_ran(&ctx.test, "PG-invalid", &server);
        let mut spec = ViewSpec::new("links", Kind::Incremental, SEL_LINKS).with_targets("pg");
        spec.definition = script("links", SEL_LINKS, &["CREATE INDEX i_dup ON links (id)"]);
        let env = target_env(&[("pg", &pgdb.dsn)]);
        let (src, mut eng, mut sc) = open(&ctx, "idx_pg_inv", B, &spec, &ov_refs(&env)).await?;
        let cl = pg::connect(&pgdb.dsn).await?;
        settle(
            &mut eng,
            &mut sc,
            "PG-invalid",
            "links",
            "pg",
            "ready",
            t_ready(),
        )
        .await?;
        // The case's one observable, read the same way before the trap and after it: no INVALID
        // index on the view table, and the declared `i_dup` there as a valid, non-unique btree.
        let (clr, schema) = (&cl, pgdb.schema.clone());
        let converged = move || {
            let schema = schema.clone();
            async move {
                let got = pg_idx(clr, &schema, "links").await?;
                let invalid = pg_invalid(clr, &schema, "links").await?;
                Ok(invalid.is_empty()
                    && got.iter().any(|(n, cols, uniq, kind)| {
                        n == "i_dup" && kind == "BTREE" && !uniq && eq_strs(cols, &["id"])
                    }))
            }
        };
        // (a) the declared index converged on the PG table before the trap is planted.
        wait_until(
            "PG-invalid (a): the declared i_dup on the view",
            t_ready(),
            converged.clone(),
        )
        .await?;
        // (b) the aftermath of a failed concurrent build of the declared index, under its own
        // physical name: a UNIQUE `CONCURRENTLY` build over the duplicated `id` of the join, which
        // the server refuses — leaving the INVALID `i_dup` behind.
        eng.stop().await?;
        cl.batch_execute(&format!("DROP INDEX \"{}\".\"i_dup\"", pgdb.schema))
            .await
            .context("PG-invalid (b): dropping the valid i_dup before planting the trap")?;
        let stale = format!(
            "CREATE UNIQUE INDEX CONCURRENTLY \"i_dup\" ON \"{}\".links (id)",
            pgdb.schema
        );
        let seeded = cl.batch_execute(&stale).await;
        let invalid = pg_invalid(&cl, &pgdb.schema, "links").await?;
        ensure!(
            seeded.is_err() && invalid.iter().any(|n| n == "i_dup"),
            "PG-invalid (b): seeding the INVALID aftermath failed (build said {seeded:?}, invalid now \
             {invalid:?}): the case cannot test the sweep",
        );
        // (c) the next reconcile pass must sweep the INVALID index and re-create the declared one
        // (an `IF NOT EXISTS` short-circuit leaves the view with an invalid index forever).
        let eng = ctx.start_engine(&src, &ov_refs(&env))?;
        let swept = wait_until(
            "the INVALID i_dup swept and the declared i_dup re-created valid",
            t_ready(),
            converged,
        )
        .await;
        if let Err(e) = swept {
            let got = pg_idx(&cl, &pgdb.schema, "links").await?;
            let invalid = pg_invalid(&cl, &pgdb.schema, "links").await?;
            bail!(
                "PG-invalid (c): the reconciler never swept the INVALID `i_dup` (a `CREATE INDEX \
                 CONCURRENTLY IF NOT EXISTS` would silently skip it): {e:#}; indexes {got:?}, \
                 still invalid {invalid:?}"
            );
        }
        drop(cl);
        eng.stop().await?;
        pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// pg-parity row 2 (2026-12-14): the hazard this file's MySQL-family lock cases exclude with
// "every observable here is MySQL's" (E5, `idx_mdl_wait_does_not_stall_writes`, and the RPR case
// by it). MySQL spells it with a queued exclusive metadata lock; a PostgreSQL target has its own
// shape of the same failure, and it is observable on the PostgreSQL server itself: the pass's own
// index DDL parked behind a lock another session holds, where nothing but the session
// `lock_timeout` `session_setup` puts on every target connection bounds it — and the target's turn
// task and its one `ddl_conn` are shared by every view of that target, so an unbounded park is a
// whole target's index service stopped (`idx_pg_index_ddl_lock_wait_does_not_stall_writes`). The
// other shape that inventory row lists — the `INVALID` aftermath of a concurrent build whose
// session died mid-wait — is the row's other PR's case; the aftermath without a crash is pinned
// here already by `idx_pg_concurrently_invalid_swept`.
// ---------------------------------------------------------------------------------------------

// ── What THIS file adds to the shared gate: the settings that keep a gate session alive ─────────
// The gate itself is the shared `pg::pg_park_gate` of `tests/common/pg.rs`: an open transaction that
// has WRITTEN the built table and never finishes, `WHERE 1 = 0` so it holds a `ROW EXCLUSIVE`
// relation lock and ZERO tuple locks — the shape measured to park a `CREATE INDEX CONCURRENTLY` on
// `Lock/virtualxid` while a new row still lands in 0.15 s and an `UPDATE` of an existing row in
// 0.21 s. What is this file's own: the three session settings that keep a server default from ending
// the gate mid-case, and the `application_name` `pg_gate_parked` reads back. Everything the case
// OBSERVES is shared too, including `pg::pg_index_ddl_any`, the witness that also sees the
// `DROP INDEX CONCURRENTLY` the pass sends for the INVALID orphan a cancelled build leaves —
// `pg::pg_ddl_in_flight` matches CREATE only, and after the first build is cancelled that DROP is
// the statement the pass is really on (it too parks behind the gate), so a CREATE-only witness calls
// a healthy, cycling pass dead.
// ---------------------------------------------------------------------------------------------

/// The `application_name` the gate of this case sets on its own session, so the case can ask
/// whether its gate is still parked without naming a pid (which the gate never reports).
const PG_GATE_APP: &str = "lazyview-pg-park-gate";

/// The gate of `idx_pg_index_ddl_lock_wait_does_not_stall_writes`: the settings that make a gate
/// session survive the case (no server default may end the open transaction out from under it), then
/// the shared [`pg::pg_park_gate`] write on `{schema}`.`{table}` that is the actual blocker. The gate
/// locks no row, so the writes this case takes on the source during the park are the case's probe
/// and not something the gate could have queued: `pg::pg_park_gate`'s own doc carries that
/// measurement.
async fn pg_park_gate_held(client: &Client, schema: &str, table: &str) -> Result<()> {
    client
        .batch_execute(&format!("SET application_name = '{PG_GATE_APP}'"))
        .await
        .context("pg gate: naming the session")?;
    for set in [
        "SET statement_timeout = 0",
        "SET idle_in_transaction_session_timeout = 0",
        "SET lock_timeout = 0",
    ] {
        client
            .batch_execute(set)
            .await
            .with_context(|| format!("pg gate: its own session setting ({set})"))?;
    }
    pg::pg_park_gate(client, schema, table).await
}

/// Whether the gate a case planted is still doing its job: the session that ran
/// [`pg_park_gate_held`] is still `idle in transaction` — it holds the table and row locks of a
/// transaction that has written and has not finished, which is the whole of its job. State and
/// presence, never a counter: the no-`pg_stat_*`-counts rule of these cases forbids a reliability
/// claim out of a statistic, and this is the live server's own account of one session, the class
/// of thing MySQL's `SHOW PROCESSLIST` is for `idx_mdl_wait_does_not_stall_writes`.
async fn pg_gate_parked(client: &Client) -> Result<bool> {
    let n: i64 = client
        .query_one(
            "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() \
             AND pid <> pg_backend_pid() AND application_name = $1 \
             AND state = 'idle in transaction'",
            &[&PG_GATE_APP.to_string()],
        )
        .await
        .context("is the parked gate still parked? (pg_stat_activity)")?
        .get(0);
    Ok(n >= 1)
}

/// A refusal has to name the wait it refused without burying the case under its own evidence.
/// `waits` is one entry per sample of the target's process list — a poll every 50 ms, so hundreds in
/// a bounded window, and a 90 s window of them is tens of kilobytes of log that says the same thing
/// fifty times. The shape that matters at a failure is the head (how the wait began), the tail (how
/// it stood when the budget ran out) and the count between them, so that is what a message gets.
fn sample_view(samples: &[String]) -> String {
    const HEAD: usize = 3;
    const TAIL: usize = 5;
    if samples.len() <= HEAD + TAIL {
        return format!("{samples:?}");
    }
    let mut shown = String::from("[");
    for (i, w) in samples.iter().enumerate() {
        if i < HEAD || i >= samples.len() - TAIL {
            if shown.len() > 1 {
                shown.push_str(", ");
            }
            shown.push_str(w);
        } else if i == HEAD {
            shown.push_str(&format!(
                ", … {} sample(s) elided … ",
                samples.len() - HEAD - TAIL
            ));
        }
    }
    shown.push(']');
    shown
}

/// Waits for a scalar the case reads off **its own** target table to satisfy `have`: 50 ms polls, a
/// bound, and a timeout that names the question. The probe is the case's own hands on the table —
/// the shape of `idx_mdl_wait_does_not_stall_writes`' `SELECT COUNT(*) … WHERE owner_id = 3 AND
/// total >= 11.5` — so a write that stops reaching the view is an assertion failure here, never a
/// hang of the suite. Returns the value that satisfied `have`.
async fn pg_wait_scalar<F>(
    client: &Client,
    case: &str,
    what: &str,
    sql: &str,
    have: F,
    budget: Duration,
) -> Result<i64>
where
    F: Fn(i64) -> bool,
{
    let deadline = std::time::Instant::now() + budget;
    loop {
        let got: i64 = client
            .query_one(sql, &[])
            .await
            .with_context(|| format!("{case}: reading {what} off the target table"))?
            .get::<_, i64>(0);
        if have(got) {
            return Ok(got);
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{case}: {what} never became true within {budget:?} (last read {got} from `{sql}`)",
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// pg-parity row 2 (2026-12-14) — the index pass's own DDL parked behind another session's lock
/// must be bounded by the target session's `lock_timeout`, and the park must stay *inside* the
/// pass: the other view of the same target gets its index while the first view's build waits, and
/// writes keep reaching both tables.
///
/// `research · MYF` (mysql, percona, mariadb), as the PostgreSQL half of the hazard
/// `idx_mdl_wait_does_not_stall_writes` pins for the MySQL family. That case's exclusion note said
/// a PostgreSQL leg "could only park a target transaction and time a wait that has no bound to
/// measure"; the bound exists, and this case measures it. MySQL's hazard is a queued **exclusive
/// metadata lock** that makes later DML queue behind it; PostgreSQL has no such queue (its
/// `CREATE INDEX CONCURRENTLY` asks for `SHARE UPDATE EXCLUSIVE`, which neither writers nor readers
/// queue behind — so nothing here waits on a writer), and what it does have is the pass's own
/// serialization:
///
/// * one turn task per **target**, and one `ddl_conn` per target, shared by every view of it
///   (`Engine::decl_conn`; `Engine::idx_dispatch`, which runs one turn per target at a time and
///   queues the rest);
/// * `while_answering` deliberately does **not** cut a statement that is
///   merely slow — "a slow target is waited for, because an online index on a large table takes as
///   long as it takes" — so while the server keeps answering probes, the only thing between one
///   parked `CREATE INDEX CONCURRENTLY` and a whole target's index service being stopped forever
///   is the session `lock_timeout` that `session_setup` applies to every session the target opens,
///   taken from the target config's `lock_wait_s`);
/// * the resulting `LOCK_NOT_AVAILABLE` (55P03) is a wait and not a verdict: `is_refusal` excludes
///   it, so the declaration is retried instead of recorded and forgotten, and `is_mdl_wait` routes
///   it to that index's own pause (`IdxWaits`, #807): as long as the wait it lost, then twice as
///   long after each further one, while every other index of the target goes on.
///
/// The gate is the blessed [`pg::pg_park_gate`] (its own doc carries the measurement that chose its
/// shape): an open transaction that has written the gated table with `WHERE 1 = 0` and never
/// finishes — a `ROW EXCLUSIVE` relation lock and zero tuple locks, enough for the build's
/// wait-for-lockers phase to park on (`Lock/virtualxid`) and none for it to queue a writer behind.
/// So (c) SEES the build waiting at the lock manager — [`pg::pg_wait_build_parked`], the family's process
/// list, which refuses to call a build parked without a `Lock` sample — instead of inferring a park
/// from a timer; a build that was never held would make every bound below vacuous, and one that only
/// waits on a scratch-table writer would too (this case's first run measured the engine walking past
/// that shape in 0.04 s with no wait event at all).
///
/// What it does **not** claim: that a parked `CREATE INDEX CONCURRENTLY` queues the target's later
/// DML behind it the way MySQL's pending exclusive metadata lock does. It does not — measured on
/// pg17 of this host, at 300k and again at 3 M and 8 M rows: beside a build parked in
/// `Lock:virtualxid` a fresh `INSERT` landed in 0.14 s, an `UPDATE` of an existing row in 0.14 s and
/// a `SELECT` in 0.16 s. The
/// three rows written during the park are exactly the MySQL case's `301/302/303` probe: they must
/// land on BOTH view tables while the first view's build is provably still waiting. That is why this
/// case is its own and not a leg of the MySQL one, and why its assertions are about the statement's
/// own wait (the process list's seconds, and the fact that the parked statement LEAVES while the
/// gate stays up) rather than about a queue PostgreSQL does not form here. Note also #763, which
/// bounds the target's **write** sessions: the DDL session's bound is the family default this case
/// pins by name, and a short pass-owned bound of the MySQL kind (`MDL_WAIT_S`, 2 s) is NOT the
/// answer here — lv-super ruled on it: MySQL's metadata wait comes BEFORE the
/// work, while `CREATE INDEX CONCURRENTLY` waits again AFTER the build, for every older snapshot in
/// the database, so a 2 s bound would throw a finished build away every time a long query or a
/// `pg_dump` happens to run. The general `lock_timeout` stays the bound of the live pass, which is
/// the promise this case pins; that an engine coming back behind a parked build serves is
/// `idx_pg_restart_serves_while_owed_builds_wait`.
#[test]
fn idx_pg_index_ddl_lock_wait_does_not_stall_writes() {
    const FN: &str = "idx_pg_index_ddl_lock_wait_does_not_stall_writes";
    const CASE: &str = "PG-parked-ddl";
    const VA: &str = "parked";
    const VB: &str = "flowing";
    /// A plain projection of corpus `B`: every view column keeps its source type, which is what a
    /// declared btree over `amount` is declared on.
    const SEL_ITEMS: &str = "SELECT id, amount FROM items";
    const BUILD: &str = "CREATE INDEX CONCURRENTLY";
    // The engine's own bound, shortened so the case measures it instead of waiting out a default:
    // `LAZYVIEW_TEST_LOCK_WAIT_S` is what `session_setup` puts in `lock_timeout`, from the target
    // config's `lock_wait_s`. Every bound below is a multiple of it plus a pass's cadence, and
    // no wait in the case is a fixed pause.
    const LOCK_WAIT_S: u64 = 4;
    // What (d) gives the parked statement to give its wait up, and the other view's index to be
    // built after it: the {LOCK_WAIT_S} s bound, once more for the drop of what the build left (it
    // waits behind the same gate), and the other view's turn. A statement with no bound at all sits
    // out this window — which is exactly what the teeth control measures red.
    const WINDOW_S: u64 = 90;
    scenario(FN, |ctx| async move {
        let Some(server) = pg::pg_servers().and_then(|v| v.into_iter().next()) else {
            skip_scenario(
                FN,
                "no PostgreSQL target (LAZYVIEW_TEST_PG_DSNS unset; LAZYVIEW_TEST_REQUIRE_PG=1 fails instead)",
            );
            return Ok(());
        };
        pg::leg_ran(&ctx.test, "PG-parked-ddl", &server);
        let pgdb = pg::new_pg_db(&server, "idx_pg_park").await?;
        let rel_a = format!("\"{}\".\"{VA}\"", pgdb.schema);
        let rel_b = format!("\"{}\".\"{VB}\"", pgdb.schema);
        let mut env = target_env(&[("pg", &pgdb.dsn)]);
        env.push((
            "LAZYVIEW_TEST_LOCK_WAIT_S".to_string(),
            LOCK_WAIT_S.to_string(),
        ));
        let ov = ov_refs(&env);

        // (a) two views on the ONE target — the case's premise is that the pass serializes per
        // target, so what parks one view's DDL has every chance to park the other's too. Neither
        // declares anything yet: the declarations arrive while the park is up.
        let spec_a = ViewSpec::new(VA, Kind::Incremental, SEL_LINKS).with_targets("pg");
        let spec_b = ViewSpec::new(VB, Kind::Incremental, SEL_ITEMS).with_targets("pg");
        let db = ctx.new_db("idx_pg_park").await?;
        let mut sc = db.conn().await?;
        exec_all(&mut sc, B).await?;
        ensure_lazyview_table(&mut sc).await?;
        add_views(&mut sc, &[spec_a, spec_b]).await?;
        let mut eng = ctx.start_engine(&db, &ov)?;
        for v in [VA, VB] {
            settle(&mut eng, &mut sc, CASE, v, "pg", "ready", t_ready()).await?;
        }
        let cl = pg::connect(&pgdb.dsn).await?;

        // (b) the gate: an open transaction that has written on `parked`'s table (its scratch
        // write is the blessed helper's, and assigns the XID). Its unfinished write on the gated
        // table is what the build's first phase waits behind; its row locks cover only rows that
        // already exist, and the target takes new INSERTs beside it — which is what makes
        // "writes keep flowing" the case's question and not a tautology.
        let gate = pg::connect(&pgdb.dsn).await?;
        pg_park_gate_held(&gate, &pgdb.schema, VA)
            .await
            .with_context(|| format!("{CASE} (b): parking the gate's transaction on {rel_a}"))?;
        ensure!(
            pg_gate_parked(&cl).await?,
            "{CASE} (b): the gate session never came to sit `idle in transaction`, so nothing \
             downstream of it can park and the case would measure nothing",
        );

        // (c) the declaration arrives behind the gate, and the pass parks on it — observed AT the
        // lock manager, not inferred from a timer. The blessed waiter is the unskippable form of
        // that: it returns the process-list row only when a sample said `Lock` (a build that merely
        // appeared on the list was in its table scan — this case's first run measured one at 0.04 s
        // `IO:WalSync` with no wait at all), and it fails with the rows it saw when the gate held
        // nothing. Everything the bounds below rest on is behind that.
        append_statement(&mut sc, VA, "CREATE INDEX i_parked ON parked (amount)").await?;
        let parked =
            match pg::pg_wait_build_parked(&cl, &pgdb.schema, VA, Duration::from_secs(40)).await {
                Ok(p) => p,
                Err(e) => {
                    // The evidence of a park that never happened, read at the moment of failure: the
                    // gate's own state and what the gated table ended up carrying.
                    let gate_now = pg_gate_parked(&cl).await?;
                    let idx_now = pg_idx(&cl, &pgdb.schema, VA).await?;
                    bail!(
                    "{CASE} (c): the engine's {BUILD} for `i_parked` was never seen WAITING on a \
                     lock behind the gate (gate parked: {gate_now}, the gated table carries \
                     {idx_now:?}): the hazard this case is about never became real, so its bounds \
                     would prove nothing — {e:#}"
                );
                }
            };
        let (p_pid, p_start, p_secs, p_type, p_event) =
            (&parked.0, &parked.1, parked.2, &parked.3, &parked.4);
        // The server's own word for the phase, not this file's paraphrase of a wait event: with the
        // gate's write holding the build, `pg_stat_progress_create_index` reads
        // `waiting for writers before build`; `building index: loading tuples in tree` would be the
        // build WORKING, which is the moment no bound in this case could be attributed to the gate.
        let p_phase = pg::pg_build_phase(&cl, &pgdb.schema, VA)
            .await?
            .unwrap_or_else(|| "-".to_string());
        engineproc::measured(format!(
            "{CASE} (c) [{}]: the engine's {BUILD} for `i_parked` is parked on backend \
             {p_pid} (query_start {p_start}) at {p_secs:.2} s in, waiting on {p_type}:{p_event}, \
             the server's own phase `{p_phase}`, with the gate provably an open transaction that \
             wrote {rel_a}",
            server.flavor,
        ));
        let mut sends: Vec<(i32, String)> = vec![(*p_pid, p_start.clone())];
        let mut longest = p_secs;
        let mut waits: Vec<String> = vec![format!("{p_secs:.2}s {p_type}:{p_event}")];

        // (d) the other half of the target, while that statement is still held: the second view
        // declares its own index, and the target keeps taking writes. Both are things the shared
        // per-target turn and connection put directly at risk — the second view's pass cannot even
        // ask the catalog what its table carries until the parked statement leaves (it is the same
        // `ddl_conn`) — and neither is allowed to wait for it.
        append_statement(&mut sc, VB, "CREATE INDEX i_flowing ON flowing (amount)").await?;
        exec(
            &mut sc,
            "INSERT INTO items VALUES (301,1,1.25),(302,2,2.50),(303,3,3.75)",
        )
        .await?;
        // The writes reach the GATED table — the view whose build the gate holds up. A pass that
        // stalled the flush loop behind its own DDL fails right here. (PostgreSQL forms no queue of
        // later DML behind a pending build — measured, in the doc of `pg_park_gate` and of this
        // case: 0.14 s for a fresh INSERT, 0.14 s for an UPDATE of an existing row and 0.16 s for a
        // SELECT beside a build parked in `Lock:virtualxid`, measured on pg17. MySQL's
        // pending exclusive metadata lock is what queues them; nothing here does.)
        let flowed = pg_wait_scalar(
            &cl,
            CASE,
            "the three rows written while the pass was parked, on the gated view's table",
            &format!("SELECT count(*) FROM {rel_a} WHERE amount IN (1.25, 2.50, 3.75)"),
            |n| n >= 3,
            Duration::from_secs(30),
        )
        .await?;
        ensure!(
            flowed == 3,
            "{CASE} (d): {rel_a} carries {flowed} of the three rows written while the index pass \
             was parked — writes must keep reaching the view its pass cannot finish"
        );
        // Then the wait for two things that are each other's proof, sampled all the while: the
        // parked statement has to LEAVE while the gate is still up — nothing but the session's own
        // `lock_timeout` ({LOCK_WAIT_S} s, `LAZYVIEW_TEST_LOCK_WAIT_S`) can free it, because the
        // gate is not going anywhere — and the OTHER view's `i_flowing` has to converge in the same
        // window, which the target's one `ddl_conn` only allows once the parked statement is off it.
        // A statement with no bound at all sits out the window and takes the whole target's index
        // service with it: that is the failure this waits for, and the teeth control
        // (the same tree with `session_setup`'s `SET lock_timeout`
        // removed) is measured red exactly there.
        let (got_b, left_at_polls) = {
            let deadline = std::time::Instant::now() + Duration::from_secs(WINDOW_S);
            let mut left = false;
            let mut polls = 0usize;
            loop {
                polls += 1;
                eng.check_alive().with_context(|| {
                    format!("{CASE} (d): the engine died on the parked index DDL")
                })?;
                ensure!(
                    pg_gate_parked(&cl).await?,
                    "{CASE} (d): the gate stopped being an open transaction mid-window, after {} \
                     polls — the parked statement left because the gate let go, not because the pass \
                     gave its wait up on the {LOCK_WAIT_S} s `lock_timeout`, which is the guard this \
                     case exists to pin",
                    polls,
                );
                let owed = vec!["i_parked".to_string()];
                let in_flight = pg::pg_index_ddl_any(&cl, &pgdb.schema, VA, &owed).await?;
                for s in &in_flight {
                    let key = (s.0, s.1.clone());
                    if !sends.contains(&key) {
                        sends.push(key);
                    }
                    if s.2 > longest {
                        longest = s.2;
                    }
                    waits.push(format!("{}: {:.2}s {}:{}", s.0, s.2, s.3, s.4));
                }
                if in_flight
                    .iter()
                    .any(|(pid, started, ..)| *pid == *p_pid && started == p_start)
                {
                    left = false; // it is back on the server: a NEW wait, counted below
                } else if !left {
                    left = true;
                    engineproc::measured(format!(
                        "{CASE} (d) [{}]: the parked {BUILD} of backend {p_pid} left the \
                         target's process list at poll {polls} with the gate still parked; longest \
                         single wait seen so far {longest:.2} s against the {LOCK_WAIT_S} s \
                         `lock_timeout` of `session_setup`",
                        server.flavor,
                    ));
                }
                let got = pg_idx(&cl, &pgdb.schema, VB).await?;
                let flowing = got.iter().any(|(n, cols, uniq, kind)| {
                    n == "i_flowing" && kind == "BTREE" && !uniq && eq_strs(cols, &["amount"])
                });
                if left && flowing {
                    break (got, polls);
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{CASE} (d): after {WINDOW_S} s and {polls} polls, the other view's `i_flowing` \
                     had converged: {flowing}, and the parked statement of backend {p_pid} had left \
                     the process list: {left} — the parked {BUILD} was supposed to leave the target's \
                     one `ddl_conn` on `session_setup`'s `lock_timeout` = {LOCK_WAIT_S} s \
                     (`session_setup` puts it there), so the pass could serve the other view from \
                     the same connection while the gate stayed up (`is_refusal` keeps 55P03 out of the \
                     verdicts, and only `i_parked` waits for its pause, `IdxWaits`). It had been sent \
                     {} time(s) (CREATE or DROP, \
                     `pg_index_ddl_any`). Samples: {}",
                    sends.len(),
                    sample_view(&waits),
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
        };
        expect_idx(CASE, VB, &got_b, &[decl("i_flowing", &["amount"])])?;
        // And the other view's table took the same writes, while the first view's build was still
        // parked: the pass's wait is its own, not the target's.
        let flowed_b = pg_wait_scalar(
            &cl,
            CASE,
            "the three rows written while the pass was parked, on the OTHER view's table",
            &format!("SELECT count(*) FROM {rel_b} WHERE amount IN (1.25, 2.50, 3.75)"),
            |n| n >= 3,
            Duration::from_secs(30),
        )
        .await?;
        ensure!(
            flowed_b == 3,
            "{CASE} (d): {rel_b} carries {flowed_b} of the three rows written while the index \
             pass was parked on the other view's table — both views of the target keep serving \
             writes behind a parked build"
        );
        ensure!(
            pg_gate_parked(&cl).await?,
            "{CASE} (d): `i_flowing` converged while the gate had already gone — the pass was \
             freed by the gate leaving, not by its own `lock_timeout` ({LOCK_WAIT_S} s), which is \
             the guard this case exists to pin: the gated table carries {:?}",
            pg_idx(&cl, &pgdb.schema, VA).await?,
        );
        ensure!(
            longest <= LOCK_WAIT_S as f64 + 4.0,
            "{CASE} (d): ONE {BUILD} waited {longest:.2} s for a lock while an idle transaction \
             held it, against the {LOCK_WAIT_S} s the case set in `LAZYVIEW_TEST_LOCK_WAIT_S`: \
             the DDL session is not carrying the bound its connection is supposed to have \
             (`session_setup` puts that bound on the session); samples: {}",
            sample_view(&waits),
        );
        engineproc::measured(format!(
            "{CASE} (d) [{}]: the parked statement left on the session's own bound, the \
             target's index DDL was sent {} distinct time(s) in the window (CREATE and DROP, \
             `pg_index_ddl_any`), longest single wait {longest:.2} s (session lock_timeout \
             {LOCK_WAIT_S} s), {} samples over {} polls, and the other view's `i_flowing` converged \
             meanwhile with both view tables taking the writes",
            server.flavor,
            sends.len(),
            waits.len(),
            left_at_polls,
        ));
        eng.check_alive()
            .with_context(|| format!("{CASE} (d): the engine died on the parked index DDL"))?;
        let invalid_b = pg_invalid(&cl, &pgdb.schema, VB).await?;
        ensure!(
            invalid_b.is_empty(),
            "{CASE} (d): the other view's table carries INVALID indexes {invalid_b:?} while one \
             parked build was being waited out",
        );

        // (e) and when the lock is finally free, the parked declaration converges too — the wait
        // was retried, not forgotten (`is_refusal` keeps 55P03 out of the verdicts,
        // `is_refusal`, so the declaration is still owed). And it is owed WITH its
        // aftermath: the statement `lock_timeout` cancelled left an `INVALID` index on the table
        // (`valid=false ready=false`, measured on pg17). The pass drops it at once, but that drop
        // waits behind the same gate and gives up too, so the reconcile still
        // owes the drop and re-create of it — `Actual::matches` refuses to call an INVALID index a
        // match (`Actual::matches`), because `CREATE INDEX CONCURRENTLY IF NOT EXISTS` would
        // have kept it forever (`create_index_concurrently`). So this is the half of the case that
        // no amount of "the pass is alive" reasoning can fake: the parked view ends up with its
        // index, VALID, with nothing INVALID left on the table. (`idx_pg_concurrently_invalid_swept`
        // covers the aftermath of a build the SERVER refused; the aftermath of one whose engine
        // process was killed is the row's other PR's case.)
        pg::pg_release_gate(&gate)
            .await
            .with_context(|| format!("{CASE} (e): releasing the gate"))?;
        let got_a = pg_wait_idx_where(
            &mut eng,
            &cl,
            CASE,
            &pgdb.schema,
            VA,
            Duration::from_secs(120),
            |got| {
                got.iter().any(|(n, cols, uniq, kind)| {
                    n == "i_parked" && kind == "BTREE" && !uniq && eq_strs(cols, &["amount"])
                })
            },
        )
        .await?;
        expect_idx(CASE, VA, &got_a, &[decl("i_parked", &["amount"])])?;
        ensure!(
            pg_invalid(&cl, &pgdb.schema, VA).await?.is_empty(),
            "{CASE} (e): the gated table still carries an INVALID `i_parked` after the release — \
             the pass cancelled the build on its bound, owed the orphan's drop and re-create, and \
             never finished it. The view's index set is {got_a:?} and the whole DDL stream the case \
             saw was {}",
            sample_view(&waits),
        );
        eng.check_alive()
            .with_context(|| format!("{CASE} (e): the engine died on the metadata-lock wait"))?;
        // The settled moment: every row the source has taken reached both tables exactly, so the
        // park cost the views nothing but the time its own statement waited.
        for (rel, gated) in [(&rel_a, "the gated view's"), (&rel_b, "the other view's")] {
            let rows = pg::pg_count(&cl, &format!("SELECT count(*) FROM {rel}")).await?;
            ensure!(
                rows == 8,
                "{CASE} (e): {rel} — {gated} table — carries {rows} rows instead of the 8 the \
                 source has taken (corpus `B`'s five and the three written during the park): the \
                 parked build cost the view more than its index",
            );
        }
        let n_sends = sends.len();
        engineproc::measured(format!(
            "{CASE} (e) [{}]: after the release the owed declaration converged — \
             `i_parked` VALID, no INVALID left, both view tables at the 8 rows the source has \
             taken ({n_sends} index DDL statement(s) of `parked` seen in the window, longest single \
             wait {longest:.2} s)",
            server.flavor,
        ));
        drop(cl);
        eng.stop().await?;
        pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
        Ok(())
    });
}

/// Research seed 3 + 4, PostgreSQL target — the aftermath of an interrupted
/// `CREATE INDEX CONCURRENTLY` is detected and converges, with `RECHECK`s in between and no stall.
/// `edge · PG` (pg17, pg18, pg19; the PostgreSQL twin of
/// `idx_resume_after_interrupted_reconcile`, whose kill is the same `kill -9` of the real binary).
///
/// Why this is not the model case again: `idx_pg_concurrently_invalid_swept` PLANTS the INVALID
/// index (a `UNIQUE` build the server refuses, while no engine runs) and asks the next pass to sweep
/// it. That proves the sweep, not the interruption. Here the INVALID index is the aftermath of the
/// ENGINE's own build, killed half-way: a parked idle transaction holds the build in its
/// "waiting for writers" phase (where `target::postgres::converge_declarations`'s statement sits
/// until the session's `lock_timeout` expires), and the engine process is `kill -9`'d while the
/// server itself reports that statement WAITING on the transaction — `wait_event_type = 'Lock'`
/// (`virtualxid`) on `pg_stat_activity`, asked for by name, so the kill lands in the wait and not in
/// the table scan (which on a table this size is over in milliseconds). What each half saw is printed
/// with `engineproc::measured`, so a GREEN run's log carries the numbers too. What the case then owes the operator is the answer to "did my index
/// come back, or did the view silently stop needing one":
///
/// * **(d) the aftermath is real**: the build left exactly one INVALID index behind, and no valid
///   one over the declared key — the state a `CREATE INDEX CONCURRENTLY IF NOT EXISTS` would skip.
/// * **(e) the restart serves while its own pass is parked** (#782): the crash orphan's backend is
///   terminated (a backend parked in a lock wait does not notice its dead client), the gate stays
///   HELD, and the restarted engine answers `/readyz` well inside the one `lock_timeout` its parked
///   statement may wait, reports the view `ready`, lands the row taken while it was down, and
///   resumes from its saved position (`full_rebuilds == 0`). The server's process list shows the
///   pass's own statement waiting behind the gate, so the serve is "while" and not merely "fast".
///   Before #782 the start sent that statement itself and answered nothing until it gave up.
///
/// * **(f)+(g) it converges, ONCE, and never loops**: after the gate is released the INVALID index
///   is gone, exactly one valid index over the declared key is there under the SAME physical name
///   the killed build had — the invariant (g) holds is that **physical build**, `(pg_class.oid,
///   pg_class.relfilenode)`: it must not change while the engine's own periodic pass runs at least two
///   ANSWERED rounds (`index_catalog_reads`, the counter the recheck-period cases read) with rows
///   landing. Waiting for rounds rather than for a window is the point: a recheck clock that never woke
///   up leaves the same quiet table as one that found nothing to do, and a pass that dropped and rebuilt
///   the index every period would keep the view "converging" forever, which is the stall this half pins.
/// * **the crash costs the view nothing else**: the restart resumed from its saved position
///   (`full_rebuilds == 0`, asserted with (e), where the restart is measured) — the same assertion the
///   MySQL twin makes.
#[test]
fn idx_pg_interrupted_index_build_converges_after_restart() {
    scenario(
        "idx_pg_interrupted_index_build_converges_after_restart",
        |ctx| async move {
            let Some(servers) = pg::servers_or_skip(&ctx.test) else {
                return Ok(());
            };
            for server in servers {
                pg_interrupted_build_leg(&ctx, &server).await?;
            }
            Ok(())
        },
    );
}

/// One PostgreSQL major of `idx_pg_interrupted_index_build_converges_after_restart`: the whole
/// case against one target server (the step's `LAZYVIEW_TEST_PG_DSNS` lists the majors the grid
/// blocks on, so one leg per published server is what "on pg17 + pg18 + pg19" means here).
async fn pg_interrupted_build_leg(ctx: &Ctx, server: &pg::Server) -> Result<()> {
    const CASE: &str = "PG-intb";
    const VIEW: &str = "item_totals";
    const DECL: &str = "CREATE INDEX i_total ON item_totals (total)";
    /// The engine's own period: "once" is only a claim across more than two of them.
    const RECHECK: Duration = Duration::from_secs(8);
    /// (g)'s bound on **waiting for the engine's own rounds**, not a window it concludes from: two
    /// answered rounds at RECHECK=8s need >= 16 s, and 60 s leaves room for a slow round trip or a
    /// scrape behind a busy pass. The loop leaves as soon as the two rounds and the landed row are
    /// there, so the number is only ever what a STALLED recheck clock pays before it is refused.
    const RECHECK_BUDGET: Duration = Duration::from_secs(60);
    /// The general bound every target session carries (`target::postgres::session_setup`'s
    /// `SET lock_timeout`, from the config's `lock_wait_s`), pinned here so the case cannot drift with
    /// a later default — the env override below sends this same number and the two have to agree.
    ///
    /// 60 s, the config's default: the build this case interrupts must still be PARKED when the
    /// `kill -9` lands, and a start that waited for its own parked statement would cost (e) this long.
    const LOCK_WAIT_S: &str = "60";
    /// (e)'s budget for a start with the gate held: an ordinary "the service comes up" budget, the one
    /// the MySQL sibling `idx_resume_pending_record_keeps_ready` uses, and a third of the one
    /// `lock_timeout` a start that waits for its index DDL pays.
    const SERVE_BUDGET: Duration = Duration::from_secs(20);

    pg::leg_ran(&ctx.test, "PG-interrupted", server);
    let tag = format!("idx_pg_intb_{}", server.flavor);
    let pgdb = pg::new_pg_db(server, &tag).await?;
    let mut spec = ViewSpec::new(VIEW, Kind::Incremental, SEL_TOTALS).with_targets("pg");
    spec.definition = script(VIEW, SEL_TOTALS, &[]);
    let env = target_env(&[("pg", &pgdb.dsn)]);
    let mut ov: Vec<(&str, &str)> = ov_refs(&env).iter().map(|(a, b)| (*a, *b)).collect();
    ov.push(("LAZYVIEW_POSITION_PERSIST_MS", "200"));
    ov.push(("LAZYVIEW_TEST_LOCK_WAIT_S", LOCK_WAIT_S));

    let (db, mut eng, mut sc) = open(ctx, &tag, B, &spec, &ov).await?;
    settle(&mut eng, &mut sc, CASE, VIEW, "pg", "ready", t_ready()).await?;
    // (b) the view runs with no declared index yet, so the build this case interrupts is the one the
    // declaration owes — and the engine is the REAL BINARY, because "interrupted" here is `kill -9`.
    let cl = pgdb.client().await?;
    eng.stop().await?;
    let mut p = engineproc::EngineProc::start_with(ctx, &db, &ov, &[]).await?;
    p.wait_ready(Duration::from_secs(120)).await?;

    // (c) the gate parks the build, the declaration arrives, and the kill is on the engine's own
    // statement: the wait ends on the server's process list, never on a pause.
    let gate = pgdb.client().await?;
    let schema = pgdb.schema.clone();
    pg::pg_park_gate(&gate, &schema, VIEW).await?;
    append_statement(&mut sc, VIEW, DECL).await?;
    // WAITING, not merely running: a build that is still scanning its table would also be interrupted
    // by the kill, but it is not the interruption this case is about (and on a table this small the
    // scan is over in milliseconds, so a "is it there?" poll alone would usually kill the wrong
    // phase — an earlier run of this case did exactly that and its log said so: 0.0 s on IO/WalSync).
    // The shared waiter returns the process-list row it sampled a `Lock` wait on, so the kill is
    // taken in the wait and the evidence names the backend and how long the wait had already been.
    let (bpid, _, bsecs, bwait_type, bwait) =
        pg::pg_wait_build_parked(&cl, &schema, VIEW, Duration::from_secs(120))
            .await
            .with_context(|| {
                format!(
                    "{CASE} (c): the declaration never reached the server as a build WAITING \
                     behind the gate; engine log tail:\n{}",
                    p.log_tail(20)
                )
            })?;
    // The server's own name for the phase the kill lands in, quoted rather than inferred from the
    // wait event's shape: `waiting for writers before build` is the phase a table write holds a
    // build in, and `building index: loading tuples in tree` would have been the build working.
    let bphase = pg::pg_build_phase(&cl, &schema, VIEW)
        .await
        .unwrap_or(None)
        .unwrap_or_else(|| "(the progress view gave no row)".to_string());
    let pid = p.pid();
    p.kill_now()?;
    engineproc::EngineProc::wait_pid_gone(pid, Duration::from_secs(30))?;
    drop(p);

    // (d) the orphan goes with its client. A backend parked in a LOCK WAIT does not notice that the
    // socket closed — the crash does not end the build, and the build is what holds the INVALID
    // index's name. An operator's restart leaves it too, so the case ends it the way the operator
    // does, by name, and only then reads the aftermath.
    wait_until(
        "the killed build's backend gone from the server",
        Duration::from_secs(60),
        || async {
            let stuck = pg::pg_ddl_in_flight(&cl, &schema, VIEW).await?;
            for (pid, _, _, _, _) in &stuck {
                cl.query("SELECT pg_terminate_backend($1)", &[pid])
                    .await
                    .with_context(|| format!("pg_terminate_backend({pid})"))?;
            }
            Ok(stuck.is_empty())
        },
    )
    .await?;
    let invalid = pg_invalid(&cl, &schema, VIEW).await?;
    let got = pg_idx(&cl, &schema, VIEW).await?;
    ensure!(
        invalid.len() == 1 && (invalid[0] == "i_total" || invalid[0].ends_with("_i_total")),
        "{CASE} (d): the killed build left {invalid:?} behind on `{schema}`.`{VIEW}` (the table \
         carries {got:?}): the interruption did not produce the INVALID aftermath this case exists \
         to converge, so it would prove nothing about the sweep",
    );
    let dead_name = invalid[0].clone();
    ensure!(
        pg_has(&got, &["total"], false).is_none(),
        "{CASE} (d): `{schema}`.`{VIEW}` already carries a VALID index over (total) ({got:?}) \
         although the only build of it was killed while it waited — the aftermath this case plants \
         is not there",
    );
    engineproc::measured(format!(
        "{CASE} (c,d) [{}]: the engine's own build of `{dead_name}` had waited {bsecs:.1} s on \
         {bwait_type}/{bwait}, in the server's phase {bphase:?}, when the engine was `kill -9`'d \
         (backend {bpid}); the aftermath is exactly one INVALID index and no valid one over (total) \
         (the table carries {got:?})",
        server.flavor,
    ));

    // (e) rows are taken while the engine is down, and the restart serves behind the SAME held gate.
    // Taken while the engine is still down, so its landing on the target is a real test of the flush
    // after a crash — and the view is `GROUP BY owner_id`, so the aggregate over that one group can
    // only have grown by this row.
    exec(&mut sc, "INSERT INTO items VALUES (201,3,3.75)").await?;
    let mut p2 = engineproc::EngineProc::start_with(ctx, &db, &ov, &[]).await?;
    let served = p2.wait_ready(SERVE_BUDGET).await.with_context(|| {
        format!(
            "{CASE} (e): the restarted engine did not serve within {SERVE_BUDGET:?} while a writer's \
             open transaction holds the view table. The interrupted build is an INDEX, and an index \
             is an optimisation: a start records what it owes and leaves the statement to the live \
             pass, because on PostgreSQL it waits for other sessions' transactions, up to \
             lock_wait_s = {LOCK_WAIT_S} s each (#782); log tail:\n{}",
            p2.log_tail(25)
        )
    })?;
    ensure!(
        engineproc::pid_alive(p2.pid()),
        "{CASE} (e): the engine died on the interrupted build's aftermath; log tail:\n{}",
        p2.log_tail(25)
    );
    let mut sc2 = db.conn().await?;
    settle_proc(&mut sc2, VIEW, "ready", SERVE_BUDGET)
        .await
        .with_context(|| {
            format!(
                "{CASE} (e): the restarted engine answered /readyz but left `{VIEW}` out of `ready`: a \
                 resumed view says `ready` (src/engine/startup.rs) and an owed index is a pending \
                 record, not a view state"
            )
        })?;
    wait_until(
        "the row taken during the restart to reach the target",
        Duration::from_secs(45),
        || async {
            Ok(pg::pg_count(
                &cl,
                &format!(
                    "SELECT count(*) FROM \"{schema}\".\"{VIEW}\" WHERE owner_id = 3 AND \
                          total >= 11.50"
                ),
            )
            .await?
                >= 1)
        },
    )
    .await
    .with_context(|| {
        format!(
            "{CASE} (e): writes stopped reaching the view while its index pass waited behind the \
             gate — the index is an optimisation, the flush is not"
        )
    })?;
    let scraped = p2.scrape().await?;
    ensure!(
        scraped.counter("full_rebuilds") == 0,
        "{CASE} (e): the restart rebuilt the view instead of resuming from the saved position \
         (full_rebuilds {}): a lost index is not a reason to re-read the source; log tail:\n{}",
        scraped.counter("full_rebuilds"),
        p2.log_tail(25)
    );
    // "While": the live pass's own statement waits behind the gate right now. Either statement counts
    // ([`pg::pg_index_ddl_any`]): a pass that owes an INVALID index sends the orphan's `DROP INDEX
    // CONCURRENTLY` first, and that names the index and not its table.
    let pass_ddl = std::sync::Mutex::new(Vec::new());
    wait_until(
        "the live pass's index DDL to wait behind the held gate",
        Duration::from_secs(60),
        || async {
            let ddl = pg::pg_index_ddl_any(&cl, &schema, VIEW, std::slice::from_ref(&dead_name))
                .await?;
            let waiting = ddl
                .iter()
                .any(|(_, _, _, ty, ev)| pg::pg_build_is_waiting(ty, ev));
            *pass_ddl.lock().unwrap() = ddl;
            Ok(waiting)
        },
    )
    .await
    .with_context(|| {
        format!(
            "{CASE} (e): the restarted engine serves, but no index DDL of its own ever waited behind \
             the gate: the live pass never took over what the start recorded; log tail:\n{}",
            p2.log_tail(25)
        )
    })?;
    let served_idx = pg_idx(&cl, &schema, VIEW).await?;
    ensure!(
        pg_has(&served_idx, &["total"], false).is_none(),
        "{CASE} (e): the declared key over (total) is on the table ({served_idx:?}) although the gate \
         was never released: the wait this bullet serves behind was not there",
    );
    let pass_ddl = pass_ddl.into_inner().unwrap_or_default();
    engineproc::measured(format!(
        "{CASE} (e) [{}]: serving {} ms after the spawn with the gate HELD (lock_wait_s \
         {LOCK_WAIT_S}); the live pass's own statement waits on the server: {pass_ddl:?}",
        server.flavor,
        served.as_millis()
    ));

    // (f) the gate goes and the sweep runs: the INVALID index is dropped and the declared key is built
    // valid, under the SAME physical name the killed build had.
    let t_sweep = std::time::Instant::now();
    pg::pg_release_gate(&gate).await?;
    let swept = wait_until(
        "the INVALID index swept and the declared index built valid",
        t_ready(),
        || async {
            let got = pg_idx(&cl, &schema, VIEW).await?;
            let invalid = pg_invalid(&cl, &schema, VIEW).await?;
            Ok(invalid.is_empty() && pg_has(&got, &["total"], false).is_some())
        },
    )
    .await;
    if let Err(e) = swept {
        let still = pg_invalid(&cl, &schema, VIEW).await?;
        let got = pg_idx(&cl, &schema, VIEW).await?;
        bail!(
            "{CASE} (f): the reconciler never swept the INVALID `{dead_name}` and re-built the \
             declared key (a `CREATE INDEX CONCURRENTLY IF NOT EXISTS` would skip it forever): \
             {e:#}; still invalid {still:?}, indexes {got:?}; log tail:\n{}",
            p2.log_tail(25)
        );
    }
    let got = pg_idx(&cl, &schema, VIEW).await?;
    let (name, _, _, _) = pg_has(&got, &["total"], false)
        .with_context(|| format!("{CASE} (f): no valid index over (total) in {got:?}"))?
        .clone();
    ensure!(
        name == dead_name,
        "{CASE} (f): the sweep built the declared key as `{name}` while the interrupted build had \
         left `{dead_name}`: the same declaration must converge under one physical name, or every \
         interrupted build leaves a differently-named index behind ({got:?})",
    );
    engineproc::measured(format!(
        "{CASE} (f) [{}]: `{dead_name}` swept and `{name}` built valid {} ms after the gate was \
         released",
        server.flavor,
        t_sweep.elapsed().as_millis(),
    ));

    // (g) ONCE, and not again: proven against the engine's periodic pass HAVING RUN, never against a
    // quiet stretch of wall clock. `index_catalog_reads` counts one per answered round trip of that
    // pass (`src/engine/reconcile.rs`, the Ok arm of its catalog read) — the same oracle
    // `idx_the_recheck_asks_a_target_once_per_period` and the two idempotence cases read. A fixed
    // window here would stay green with a recheck clock that never woke up: no round, no rebuild,
    // "converged once" by pure silence, which is the failure this part exists to catch. So the part
    // waits for at least two answered rounds AND for the row taken in the window to have landed.
    let ident = pg::pg_index_ident(&cl, &schema, VIEW, &name)
        .await?
        .with_context(|| format!("{CASE} (g): `{name}` vanished from `{schema}`.`{VIEW}`"))?;
    exec(&mut sc, "INSERT INTO items VALUES (202,3,1.25)").await?;
    let reads_at_convergence = p2.scrape().await?.counter("index_catalog_reads");
    let started = std::time::Instant::now();
    // Deliberately uninitialized: every poll assigns it from a scrape before the break or the refusal
    // reads it, so the number a refusal prints is always a number the engine actually answered with.
    let mut rounds;
    let mut polls = 0usize;
    let mut landed = false;
    loop {
        // Three checks on every poll: the engine is still the process we started, the identity
        // underneath the name has not moved, and nothing on the table has turned INVALID.
        ensure!(
            engineproc::pid_alive(p2.pid()),
            "{CASE} (g): the engine died while its periodic pass was being watched for rechecks; \
             log tail:\n{}",
            p2.log_tail(25)
        );
        let now_ident = pg::pg_index_ident(&cl, &schema, VIEW, &name).await?;
        ensure!(
            now_ident == Some(ident),
            "{CASE} (g): the pass rebuilt `{name}` again while the table needed nothing from it \
             (was {ident:?}, now {now_ident:?}): convergence is one build, not a drop-and-rebuild \
             loop the view never settles out of",
        );
        let invalid = pg_invalid(&cl, &schema, VIEW).await?;
        ensure!(
            invalid.is_empty(),
            "{CASE} (g): `{name}` turned INVALID again after it had converged ({invalid:?})",
        );
        if !landed {
            // 7.75 (corpus `B`) + 3.75 (during the restart) + 1.25 (in this window) = 12.75.
            landed = pg::pg_count(
                &cl,
                &format!(
                    "SELECT count(*) FROM \"{schema}\".\"{VIEW}\" WHERE owner_id = 3 AND total >= \
                     12.75"
                ),
            )
            .await?
                >= 1;
        }
        rounds = p2
            .scrape()
            .await?
            .counter("index_catalog_reads")
            .saturating_sub(reads_at_convergence);
        polls += 1;
        if rounds >= 2 && landed {
            break;
        }
        ensure!(
            started.elapsed() < RECHECK_BUDGET,
            "{CASE} (g): within {RECHECK_BUDGET:?} the engine's periodic pass answered only {rounds} \
             catalog read(s) since the sweep, and the row taken here {}landed on \
             `{schema}`.`{VIEW}` ({polls} polls): this part owes at least two RECHECK rounds of \
             RECHECK={RECHECK:?} to have RUN, because a recheck that never woke up leaves exactly the \
             same quiet table as one that found nothing to do",
            if landed { "has " } else { "has not " },
        );
        tokio::time::sleep(Duration::from_millis(250)).await;
    }
    ensure!(
        engineproc::pid_alive(p2.pid()),
        "{CASE} (g): the engine died after converging the interrupted build; log tail:\n{}",
        p2.log_tail(25)
    );
    engineproc::measured(format!(
        "{CASE} (g) [{}]: {rounds} of the engine's own RECHECK rounds (index_catalog_reads) in {:.1} \
         s of polling ({polls} polls): `{name}` still (oid {}, relfilenode {}), no INVALID index, rows \
         still landing",
        server.flavor,
        started.elapsed().as_secs_f64(),
        ident.0,
        ident.1,
    ));
    p2.stop()?;
    drop(gate);
    drop(cl);
    pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
    Ok(())
}

/// #782 — a start never waits for index DDL on a PostgreSQL target, whatever it owes.
/// `edge · PG` (pg17, pg18, pg19)
///
/// (a) two views on one target, each with an index declared while the engine was down; (b) corpus
/// `B`; a transaction that writes each view's table stays open across every restart, so no
/// `CREATE INDEX CONCURRENTLY` on either can get past its first wait.
///
/// * **(c) serves at once**: `/readyz` answers well inside ONE `lock_timeout` although the target
///   owes two builds, and both indexes are in the pending record on the state rows and in the first
///   `/stats` answer that lists their view.
/// * **(d) the live pass took the work over**: its `CREATE INDEX CONCURRENTLY` is on the server,
///   `waiting for writers before build` ([`pg::pg_wait_build_parked`]), while a row written on the
///   source still reaches the target.
/// * **(e) a crash loses nothing**: `kill -9` before either index exists, and the next start serves
///   as fast, with the same two records — `since_unix` included, so an operator still reads how long
///   the view has run without its index.
/// * **(f) both converge** once the transactions end: one valid index per declaration, nothing
///   INVALID, both records empty, no rebuild.
#[test]
fn idx_pg_restart_serves_while_owed_builds_wait() {
    scenario(
        "idx_pg_restart_serves_while_owed_builds_wait",
        |ctx| async move {
            let Some(servers) = pg::servers_or_skip(&ctx.test) else {
                return Ok(());
            };
            for server in servers {
                pg_owed_builds_leg(&ctx, &server).await?;
            }
            Ok(())
        },
    );
}

/// What the two owed-at-a-start cases declare while the engine is down: view, declared index, its
/// column.
const OWED_VIEWS: &[(&str, &str, &str)] = &[
    ("item_totals", "i_total", "total"),
    ("entity_names", "i_name", "name"),
];

/// What the state rows of [`OWED_VIEWS`] say `target` is owed: each view's `pending_indexes` text.
async fn owed_records(c: &mut Conn, target: &str) -> Result<Vec<String>> {
    let mut out = Vec::new();
    for (view, _, _) in OWED_VIEWS {
        out.push(
            pending_record(c, view, target)
                .await?
                .flatten()
                .unwrap_or_default(),
        );
    }
    Ok(out)
}

/// The `pending_indexes` of the first `/stats` answer that lists `view` of schema `db`: statistics
/// arrive with a view's first flush, and that answer is the one that must already name what the view
/// runs without.
async fn first_stats_pending(
    p: &engineproc::EngineProc,
    db: &str,
    view: &str,
    budget: Duration,
) -> Result<String> {
    let key = format!("{db}.{view}");
    let seen = std::sync::Mutex::new(None);
    wait_until(&format!("/stats to list `{view}`"), budget, || async {
        let (code, body) = p.get("/stats", true).await?;
        ensure!(code == 200, "/stats answered {code}: {body}");
        let doc: serde_json::Value = serde_json::from_str(&body)?;
        let listed = doc["views"]
            .get(&key)
            .map(|v| v["pending_indexes"].to_string());
        let found = listed.is_some();
        *seen.lock().unwrap() = listed;
        Ok(found)
    })
    .await?;
    Ok(seen.into_inner().unwrap_or_default().unwrap_or_default())
}

/// The start under test serves, and by then says what it runs without: each of [`OWED_VIEWS`]'
/// indexes is in its state row and in the first `/stats` answer that lists the view. Returns the
/// records.
async fn owed_on_record(
    case: &str,
    p: &engineproc::EngineProc,
    c: &mut Conn,
    db: &str,
    target: &str,
    budget: Duration,
) -> Result<Vec<String>> {
    let records = owed_records(c, target).await?;
    for ((view, index, _), rec) in OWED_VIEWS.iter().zip(&records) {
        ensure!(
            rec.contains(index),
            "{case}: the service answers but `{view}`'s pending record is {rec:?} and does not name \
             `{index}`, which its table does not carry",
        );
    }
    for (view, index, _) in OWED_VIEWS {
        let pending = first_stats_pending(p, db, view, budget).await?;
        ensure!(
            pending.contains(index),
            "{case}: the first /stats answer that lists `{view}` names {pending} as pending, not \
             `{index}`",
        );
    }
    Ok(records)
}

/// One PostgreSQL major of `idx_pg_restart_serves_while_owed_builds_wait`.
async fn pg_owed_builds_leg(ctx: &Ctx, server: &pg::Server) -> Result<()> {
    const CASE: &str = "PG-owed";
    const VIEWS: &[(&str, &str, &str)] = OWED_VIEWS;
    /// The bound of one parked statement, the config's default. A start that waits for its own index
    /// DDL pays it once per owed table.
    const LOCK_WAIT_S: &str = "60";
    /// An ordinary start, a third of ONE parked statement.
    const SERVE_BUDGET: Duration = Duration::from_secs(20);

    pg::leg_ran(&ctx.test, "PG-owed", server);
    let tag = format!("idx_pg_owed_{}", server.flavor);
    let pgdb = pg::new_pg_db(server, &tag).await?;
    let schema = pgdb.schema.clone();
    let env = target_env(&[("pg", &pgdb.dsn)]);
    let mut ov = ov_refs(&env);
    ov.push(("LAZYVIEW_POSITION_PERSIST_MS", "200"));
    ov.push(("LAZYVIEW_TEST_LOCK_WAIT_S", LOCK_WAIT_S));

    // (a) both tables built with nothing declared, then the declarations while the engine is down.
    let spec = ViewSpec::new(VIEWS[0].0, Kind::Incremental, SEL_TOTALS).with_targets("pg");
    let names = ViewSpec::new(VIEWS[1].0, Kind::Incremental, SEL_NAMES).with_targets("pg");
    let (db, mut eng, mut sc) = open(ctx, &tag, B, &spec, &ov).await?;
    add_views(&mut sc, std::slice::from_ref(&names)).await?;
    for (view, _, _) in VIEWS {
        settle(&mut eng, &mut sc, CASE, view, "pg", "ready", t_ready()).await?;
    }
    eng.stop().await?;
    for (view, index, col) in VIEWS {
        append_statement(
            &mut sc,
            view,
            &format!("CREATE INDEX {index} ON {view} ({col})"),
        )
        .await?;
    }
    let cl = pgdb.client().await?;
    let mut gates = Vec::new();
    for (view, _, _) in VIEWS {
        let gate = pgdb.client().await?;
        pg::pg_park_gate(&gate, &schema, view).await?;
        gates.push(gate);
    }

    let mut first: Option<Vec<String>> = None;
    for start in ["first start", "start after the crash"] {
        // (c) the service answers, and both debts are on record by then.
        let mut p = engineproc::EngineProc::start_with(ctx, &db, &ov, &[]).await?;
        let served = p.wait_ready(SERVE_BUDGET).await.with_context(|| {
            format!(
                "{CASE} (c) {start}: no /readyz within {SERVE_BUDGET:?} with two index builds owed \
                 on tables a writer's open transaction holds: the start waited for index DDL, which \
                 may take lock_wait_s = {LOCK_WAIT_S} s per table; log tail:\n{}",
                p.log_tail(25)
            )
        })?;
        let records = owed_on_record(
            &format!("{CASE} (c) {start}"),
            &p,
            &mut sc,
            &db.name,
            "pg",
            SERVE_BUDGET,
        )
        .await?;

        // (d) the live pass's build really waits, and the flush does not wait with it. Each start has
        // its own row, so a landed one says that this start's flush wrote it.
        let parked = if first.is_none() {
            let row = pg::pg_wait_build_parked(&cl, &schema, VIEWS[0].0, Duration::from_secs(60))
                .await
                .with_context(|| format!("{CASE} (d) {start}: log tail:\n{}", p.log_tail(25)))?;
            format!("its CREATE waits {:.1} s on {}/{}", row.2, row.3, row.4)
        } else {
            "its orphan's DROP comes first".to_string()
        };
        let id = if first.is_none() { 301 } else { 302 };
        exec(
            &mut sc,
            &format!("INSERT INTO entities VALUES ({id},'owed_{id}')"),
        )
        .await?;
        wait_until(
            "a row written during the parked pass to reach the target",
            Duration::from_secs(45),
            || async {
                let sql = format!(
                    "SELECT count(*) FROM \"{schema}\".\"{}\" WHERE id = {id}",
                    VIEWS[1].0
                );
                Ok(pg::pg_count(&cl, &sql).await? == 1)
            },
        )
        .await?;
        for (view, _, col) in VIEWS {
            let got = pg_idx(&cl, &schema, view).await?;
            ensure!(
                pg_has(&got, &[col], false).is_none(),
                "{CASE} (d) {start}: `{view}` carries a valid index over ({col}) ({got:?}) while its \
                 gate is held: nothing was parked",
            );
        }
        engineproc::measured(format!(
            "{CASE} (c,d) [{}] {start}: serving {} ms after the spawn, two builds owed, both gates \
             held (lock_wait_s {LOCK_WAIT_S}); {parked}; records {records:?}",
            server.flavor,
            served.as_millis(),
        ));

        match &first {
            // (e) the crash, with both indexes still owed.
            None => {
                first = Some(records);
                let pid = p.pid();
                p.kill_now()?;
                engineproc::EngineProc::wait_pid_gone(pid, Duration::from_secs(30))?;
                drop(p);
                // A backend parked in a lock wait does not notice its dead client.
                wait_until(
                    "the killed engine's build gone from the server",
                    Duration::from_secs(60),
                    || async {
                        let mut left = 0;
                        for (view, _, _) in VIEWS {
                            for row in pg::pg_ddl_in_flight(&cl, &schema, view).await? {
                                cl.query("SELECT pg_terminate_backend($1)", &[&row.0])
                                    .await?;
                                left += 1;
                            }
                        }
                        Ok(left == 0)
                    },
                )
                .await?;
                let kept = owed_records(&mut sc, "pg").await?;
                ensure!(
                    first.as_ref() == Some(&kept),
                    "{CASE} (e): the crash changed the pending records from {first:?} to {kept:?}",
                );
            }
            // (e) the same debt, with the same stamp; (f) the transactions end and both converge.
            Some(before) => {
                ensure!(
                    *before == records,
                    "{CASE} (e): the start after the crash records {records:?}, the one before it \
                     {before:?}: the debt and the moment it began must survive",
                );
                for gate in &gates {
                    pg::pg_release_gate(gate).await?;
                }
                let t0 = std::time::Instant::now();
                let state = tokio::sync::Mutex::new(db.conn().await?);
                wait_until("both owed indexes built", t_ready(), || async {
                    for (view, _, col) in VIEWS {
                        let got = pg_idx(&cl, &schema, view).await?;
                        if pg_has(&got, &[col], false).is_none()
                            || !pg_invalid(&cl, &schema, view).await?.is_empty()
                        {
                            return Ok(false);
                        }
                    }
                    let left = owed_records(&mut *state.lock().await, "pg").await?;
                    Ok(left.iter().all(|r| r.is_empty()))
                })
                .await
                .with_context(|| format!("{CASE} (f): log tail:\n{}", p.log_tail(25)))?;
                let rebuilds = p.scrape().await?.counter("full_rebuilds");
                ensure!(
                    rebuilds == 0,
                    "{CASE} (f): an owed index cost {rebuilds} rebuild(s) of its view",
                );
                engineproc::measured(format!(
                    "{CASE} (f) [{}]: both indexes valid and both records empty {} ms after the \
                     gates were released",
                    server.flavor,
                    t0.elapsed().as_millis(),
                ));
                p.stop()?;
            }
        }
    }
    drop(gates);
    drop(cl);
    pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
    Ok(())
}

/// #806 — a restart serves before an index it owes is built, however long the build takes.
/// `edge · MYF` (mysql, percona, mariadb)
///
/// (a) two views on one target, each with an index declared while the engine was down; (b) corpus
/// `B`. The target is reached through an [`endpoint::Endpoint`] that parks every `CREATE INDEX` on
/// its way to the server. That holds the BUILD, not a lock: the target answers everything else, the
/// engine's liveness probes included, and the statement stays unanswered until the test lets it go,
/// which is all an engine can see of a build that takes long. A start that waits for its build waits
/// for as long as the test holds it, so no table size and no duration decides the outcome.
///
/// * **(c) serves at once**, with both debts on the state rows and in the first `/stats` answer that
///   lists their view.
/// * **(d) the live pass took the work over**: its `CREATE INDEX` is at the gate, while a row written
///   on the source still reaches the target and neither table carries its index.
/// * **(e) a crash loses nothing**: `kill -9` with the build unfinished, and the next start serves as
///   fast, with the same two records, `since_unix` included.
/// * **(f) both converge** once the gate opens: both indexes on their tables, both records empty, no
///   rebuild.
/// * **(g) the statement is the one a running engine sends** for a declaration appended to it: same
///   `ALGORITHM` and `LOCK`, so what a write may wait for during the build is what it was before a
///   start stopped building.
///
/// The PostgreSQL twin is `idx_pg_restart_serves_while_owed_builds_wait`.
#[test]
fn idx_restart_serves_while_an_owed_build_runs() {
    scenario(
        "idx_restart_serves_while_an_owed_build_runs",
        |ctx| async move {
            const CASE: &str = "MY-owed";
            const BUILD: &str = "CREATE INDEX";
            /// An ordinary start takes about a second.
            const SERVE_BUDGET: Duration = Duration::from_secs(20);

            let t1 = ctx.new_db("idx_my_owed_t1").await?;
            let name = endpoint::Endpoint::bind(&endpoint::host_port(&t1.dsn)?)?;
            let via = name.dsn(&t1.dsn)?;
            // Or the driver moves a loopback connection to the server's unix socket, past the gate.
            let via = format!(
                "{via}{}prefer_socket=false",
                if via.contains('?') { '&' } else { '?' }
            );
            let env = target_env(&[("t1", &via)]);
            let mut ov = ov_refs(&env);
            ov.push(("LAZYVIEW_POSITION_PERSIST_MS", "200"));

            // (a) both tables built with nothing declared, then the declarations while it is down.
            let totals = ViewSpec::new(OWED_VIEWS[0].0, Kind::Incremental, SEL_TOTALS);
            let names = ViewSpec::new(OWED_VIEWS[1].0, Kind::Incremental, SEL_NAMES);
            let (db, mut eng, mut sc) =
                open(&ctx, "idx_my_owed", B, &totals.with_targets("t1"), &ov).await?;
            add_views(&mut sc, &[names.with_targets("t1")]).await?;
            for (view, _, _) in OWED_VIEWS {
                settle(&mut eng, &mut sc, CASE, view, "t1", "ready", t_ready()).await?;
            }
            eng.stop().await?;
            for (view, index, col) in OWED_VIEWS {
                append_statement(
                    &mut sc,
                    view,
                    &format!("CREATE INDEX {index} ON {view} ({col})"),
                )
                .await?;
            }
            let tc = tokio::sync::Mutex::new(t1.conn().await?);
            let built = |view: &'static str, index: &'static str| {
                let tc = &tc;
                async move {
                    let got = myf_idx(&mut *tc.lock().await, view).await?;
                    Ok::<_, anyhow::Error>(got.iter().any(|i| i.0 == index))
                }
            };
            name.hold(BUILD);

            let mut first: Option<Vec<String>> = None;
            for start in ["first start", "start after the crash"] {
                let before = name.parked().len();
                let mut p = engineproc::EngineProc::start_with(&ctx, &db, &ov, &[]).await?;
                // (c) the service answers, and both debts are on record by then.
                let served = p.wait_ready(SERVE_BUDGET).await.with_context(|| {
                    format!(
                        "{CASE} (c) {start}: no /readyz within {SERVE_BUDGET:?} while the target works \
                         on an owed index and answers everything else: the start waits for the build; \
                         statements held: {:?}; log tail:\n{}",
                        name.parked(),
                        p.log_tail(25)
                    )
                })?;
                let records = owed_on_record(
                    &format!("{CASE} (c) {start}"),
                    &p,
                    &mut sc,
                    &db.name,
                    "t1",
                    SERVE_BUDGET,
                )
                .await?;
                // (d) the live pass sent the build, and the flush does not wait with it. Each start
                // has its own row, so a landed one says that this start's flush wrote it.
                wait_until("the live pass's build at the gate", t_ready(), || async {
                    Ok(name.parked().len() > before)
                })
                .await
                .with_context(|| format!("{CASE} (d) {start}: log tail:\n{}", p.log_tail(25)))?;
                let id = if first.is_none() { 301 } else { 302 };
                exec(
                    &mut sc,
                    &format!("INSERT INTO entities VALUES ({id},'owed_{id}')"),
                )
                .await?;
                wait_until(
                    "a row written during the build to reach the target",
                    Duration::from_secs(45),
                    || async {
                        let sql = format!("SELECT COUNT(*) FROM entity_names WHERE id = {id}");
                        Ok(scalar_i64(&mut *tc.lock().await, &sql).await? == 1)
                    },
                )
                .await
                .with_context(|| format!("{CASE} (d) {start}: log tail:\n{}", p.log_tail(25)))?;
                for (view, index, _) in OWED_VIEWS {
                    ensure!(
                        !built(view, index).await?,
                        "{CASE} (d) {start}: `{view}` carries `{index}` while its build is held",
                    );
                }
                engineproc::measured(format!(
                    "{CASE} (c,d) [{}] {start}: serving {} ms after the spawn, two builds owed and \
                     held; records {records:?}",
                    db.flavor,
                    served.as_millis(),
                ));
                // (e) the crash, with both indexes still owed: the same debt, with the same stamp.
                let Some(before) = &first else {
                    first = Some(records);
                    let pid = p.pid();
                    p.kill_now()?;
                    engineproc::EngineProc::wait_pid_gone(pid, Duration::from_secs(30))?;
                    continue;
                };
                ensure!(
                    *before == records,
                    "{CASE} (e): the start after the crash records {records:?}, the one before it \
                     {before:?}: the debt and the moment it began must survive",
                );

                // (f) the gate opens and both converge.
                name.release();
                let state = tokio::sync::Mutex::new(db.conn().await?);
                wait_until("both owed indexes built", t_ready(), || async {
                    for (view, index, _) in OWED_VIEWS {
                        if !built(view, index).await? {
                            return Ok(false);
                        }
                    }
                    let left = owed_records(&mut *state.lock().await, "t1").await?;
                    Ok(left.iter().all(|r| r.is_empty()))
                })
                .await
                .with_context(|| format!("{CASE} (f): log tail:\n{}", p.log_tail(25)))?;

                // (g) the same statement for a declaration appended to the running engine.
                let at_start = name.parked();
                name.hold(BUILD);
                append_statement(
                    &mut sc,
                    "item_totals",
                    "CREATE INDEX i_n ON item_totals (n)",
                )
                .await?;
                wait_until("the appended declaration's build", t_ready(), || async {
                    Ok(name.parked().len() > at_start.len())
                })
                .await?;
                name.release();
                wait_until("the appended index built", t_ready(), || {
                    built("item_totals", "i_n")
                })
                .await?;
                let clause = |sql: &String| sql.rsplit(')').next().unwrap_or("").trim().to_string();
                let want = if ctx.server().is_mariadb() {
                    "ALGORITHM=NOCOPY LOCK=NONE"
                } else {
                    "ALGORITHM=INPLACE LOCK=NONE"
                };
                let sent = name.parked();
                ensure!(
                    sent.iter().all(|s| clause(s) == want),
                    "{CASE} (g): every online build must assert `{want}`, the ones a restart owed \
                     like the one appended to the running engine; they said {sent:?}",
                );
                engineproc::measured(format!("{CASE} (g) [{}]: {sent:?}", db.flavor));

                let rebuilds = p.scrape().await?.counter("full_rebuilds");
                ensure!(
                    rebuilds == 0,
                    "{CASE} (f): an owed index cost {rebuilds} rebuild(s) of its view",
                );
                p.stop()?;
            }
            Ok(())
        },
    );
}

/// #807 — a transaction that keeps its snapshot open costs a declared index a few attempts, not one
/// build per pass. `edge · PG` (pg17, pg18, pg19)
///
/// (a) a live view with nothing declared, then one `CREATE INDEX` appended to its definition while a
/// `REPEATABLE READ` transaction that never touched the view's table is open on the target; (b)
/// corpus `B`, `lock_wait_s` 1. `CREATE INDEX CONCURRENTLY` finishes the build and then waits for
/// that snapshot until its `lock_timeout`.
///
/// * **(c) the pause doubles**: each `CREATE INDEX` the target receives comes at least twice as long
///   after the one before it as the last time (2, 4, 8 s of pause). The statements are counted by an
///   event trigger on the target, which writes one row in the statement's own first transaction: no
///   statistic and no sampling, so an attempt cannot be missed.
/// * **(d) nothing waits with it**: a row written on the source arrives, the index is in the pending
///   record, the view is `ready`, and the unfinished index does not stay on the table.
/// * **(e) the operator is told once**: one WARN that names the index, the view and the pid of the
///   transaction it waits for.
/// * **(f) it converges** once the transaction ends: a valid index, an empty record, one INFO.
#[test]
fn idx_pg_open_snapshot_doubles_the_pause() {
    scenario("idx_pg_open_snapshot_doubles_the_pause", |ctx| async move {
        let Some(servers) = pg::servers_or_skip(&ctx.test) else {
            return Ok(());
        };
        for server in servers {
            pg_open_snapshot_leg(&ctx, &server).await?;
        }
        Ok(())
    });
}

/// One PostgreSQL major of `idx_pg_open_snapshot_doubles_the_pause`.
async fn pg_open_snapshot_leg(ctx: &Ctx, server: &pg::Server) -> Result<()> {
    const CASE: &str = "PG-snapshot";
    const VIEW: &str = "item_totals";
    /// The pauses the engine owes after the first, second and third attempt: the first is at least
    /// `MDL_PARK` (2 s), whatever `lock_wait_s` is. Read as lower bounds, so a slow host cannot fail
    /// them.
    const PAUSES: &[f64] = &[2.0, 4.0, 8.0];

    pg::leg_ran(&ctx.test, CASE, server);
    let tag = format!("idx_pg_snap_{}", server.flavor);
    let pgdb = pg::new_pg_db(server, &tag).await?;
    let schema = pgdb.schema.clone();
    let env = target_env(&[("pg", &pgdb.dsn)]);
    let mut ov = ov_refs(&env);
    ov.push(("LAZYVIEW_TEST_LOCK_WAIT_S", "1"));
    let cl = pgdb.client().await?;
    cl.batch_execute(
        "CREATE TABLE public.sent (n bigserial, at timestamptz NOT NULL DEFAULT clock_timestamp());
         CREATE FUNCTION public.note_sent() RETURNS event_trigger LANGUAGE plpgsql AS
           $$ BEGIN INSERT INTO public.sent DEFAULT VALUES; END $$;",
    )
    .await?;
    let spec = ViewSpec::new(VIEW, Kind::Incremental, SEL_TOTALS).with_targets("pg");
    let (_db, mut eng, mut sc) = open(ctx, &tag, B, &spec, &ov).await?;
    settle(&mut eng, &mut sc, CASE, VIEW, "pg", "ready", t_ready()).await?;

    // (a) the snapshot, and only then the declaration.
    let holder = pgdb.client().await?;
    holder
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await?;
    let pid: i32 = holder
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);
    cl.batch_execute(
        "CREATE EVENT TRIGGER note_sent ON ddl_command_start WHEN TAG IN ('CREATE INDEX') \
         EXECUTE FUNCTION public.note_sent()",
    )
    .await?;
    append_statement(
        &mut sc,
        VIEW,
        &format!("CREATE INDEX i_total ON {VIEW} (total)"),
    )
    .await?;

    // (c) every CREATE the target received, as seconds after the one before it.
    let gaps = || async {
        let rows = cl
            .query(
                "SELECT extract(epoch FROM at - lag(at) OVER (ORDER BY n))::float8 \
                 FROM public.sent ORDER BY n",
                &[],
            )
            .await?;
        Ok::<Vec<f64>, anyhow::Error>(rows.iter().filter_map(|r| r.get(0)).collect())
    };
    let pauses_hold = |got: &[f64]| {
        ensure!(
            got.iter().zip(PAUSES).all(|(g, p)| g >= p),
            "{CASE} (c) [{}]: the target received the same CREATE INDEX again after {got:.1?} s, and \
             the pauses owed are {PAUSES:?} s and longer: the index is rebuilt while the snapshot \
             that keeps it from finishing is still open",
            server.flavor,
        );
        Ok(())
    };
    wait_until("the fourth attempt", Duration::from_secs(90), || async {
        let got = gaps().await?;
        pauses_hold(&got)?;
        Ok(got.len() >= PAUSES.len())
    })
    .await
    .with_context(|| format!("log: {}", eng.log_path.display()))?;

    // (d) the view goes on without it.
    exec(&mut sc, "INSERT INTO items VALUES (301,3,1.25)").await?;
    wait_until("a row written meanwhile", t_catchup(), || async {
        let sql = format!(
            "SELECT count(*) FROM \"{schema}\".\"{VIEW}\" WHERE owner_id = 3 AND total >= 9.00"
        );
        Ok(pg::pg_count(&cl, &sql).await? == 1)
    })
    .await?;
    settle(&mut eng, &mut sc, CASE, VIEW, "pg", "ready", t_ready()).await?;
    let owed = pending_record(&mut sc, VIEW, "pg").await?.flatten();
    ensure!(
        owed.as_deref().is_some_and(|r| r.contains("i_total")),
        "{CASE} (d) [{}]: the pending record is {owed:?} and does not name `i_total`",
        server.flavor,
    );
    wait_until("the unfinished index to be gone", t_ready(), || async {
        Ok(pg_invalid(&cl, &schema, VIEW).await?.is_empty())
    })
    .await?;
    let got = pg_idx(&cl, &schema, VIEW).await?;
    ensure!(
        pg_has(&got, &["total"], false).is_none(),
        "{CASE} (d) [{}]: a valid index is there ({got:?}) while the snapshot is open: nothing waited",
        server.flavor,
    );

    // (e) one line for the whole episode.
    let said = warn_lines(&eng.log_path, "gave up after waiting")?;
    let line = engineproc::first_line_with(&eng.log_path, "gave up after waiting", &mut 0)
        .unwrap_or_default();
    ensure!(
        said == 1
            && ["i_total", VIEW, &format!("pid {pid},")]
                .iter()
                .all(|n| line.contains(n)),
        "{CASE} (e) [{}]: {said} WARN line(s) for one episode, and the first must name `i_total`, \
         `{VIEW}` and pid {pid}: {line:?}",
        server.flavor,
    );

    // (f) the transaction ends.
    holder.batch_execute("ROLLBACK").await?;
    let t0 = std::time::Instant::now();
    wait_until("the index to be built", t_ready(), || async {
        let got = pg_idx(&cl, &schema, VIEW).await?;
        Ok(pg_has(&got, &["total"], false).is_some()
            && pg_invalid(&cl, &schema, VIEW).await?.is_empty())
    })
    .await?;
    let built = t0.elapsed();
    let state = tokio::sync::Mutex::new(sc);
    wait_until("the pending record to be empty", t_ready(), || async {
        let rec = pending_record(&mut *state.lock().await, VIEW, "pg").await?;
        Ok(rec.flatten().unwrap_or_default().is_empty())
    })
    .await?;
    wait_until("the episode's last line", t_ready(), || async {
        Ok(engineproc::first_line_with(&eng.log_path, "is built on target", &mut 0).is_some())
    })
    .await?;
    let got = gaps().await?;
    pauses_hold(&got)?;
    engineproc::measured(format!(
        "{CASE} [{}]: CREATE INDEX sent {} times, {got:.1?} s apart; built {:.1} s after the \
         snapshot ended",
        server.flavor,
        got.len() + 1,
        built.as_secs_f64(),
    ));
    eng.stop().await?;
    drop(holder);
    drop(cl);
    pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
    Ok(())
}

/// #819 — the FIRST build of a view builds its declared indexes without waiting for a stranger.
/// `edge · PG` (pg17, pg18, pg19)
///
/// (a) one `REPEATABLE READ` transaction that has read a table this view has never seen, open on the
/// target before the view exists and held open for the whole build; (b) corpus `B`, `lock_wait_s` 1,
/// and a definition that declares four indexes, one per thing the first build owes:
///
/// * `i_total` — a plain index, which the build must create;
/// * `u_owner` — a `UNIQUE` over **exactly** the table's key (`owner_id`, the group key of
///   `SEL_TOTALS`), which rule (d) of the owner's ruling of 2026-12-03 says the key already IS: it is
///   never created, and `/stats` reports it satisfied (`covered_keys`, `covered_by_pk` in
///   `src/target/decls.rs`) rather than pending or failed;
/// * `u_owner_total` — a `UNIQUE` the key does **not** cover (two columns) and the rows satisfy, which
///   is the plain `CREATE UNIQUE INDEX` the build must actually send;
/// * `u_dup` — a `UNIQUE` on `n` (the rows per owner), whose values corpus `B` repeats: 2, 2, 1, and
///   which the SELECT does not prove (`n` is an aggregate, not the `GROUP BY` cover).
///
/// The table the view builds into is new and nobody has read it, yet `CREATE INDEX CONCURRENTLY`
/// waits for every snapshot older than itself — that transaction's included, though it holds nothing
/// of the table — so the build meets its `lock_timeout`, is retried, and meets it again: the state
/// row sits in `building` for as long as the stranger is open, and the view first serves seconds
/// after it ends (measured pg17: 10 failed builds in 45 s, `ready` 15.8 s after the transaction
/// committed).
///
/// * **(c) the view is `ready`** with that snapshot still open, and its table carries `i_total` and
///   `u_owner_total`, both valid: the shadow table has no readers, so its statements are the plain
///   ones and pay no wait for a snapshot of no concern to them. `u_owner` is the one thing the build
///   must NOT send: no second structure over the key's own columns, and `/stats` says it is satisfied
///   by the key — the plain form changes which statements a wanted index costs, never what is wanted.
///   The definition declares no `PRIMARY KEY` itself (the engine derived it from the group key), so
///   that key is read off the table (`pg_index.indisprimary`, `pg_pk` below) and `/stats` carries exactly
///   the declaration's own entry.
/// * **(d) a UNIQUE the SELECT does not prove is refused once**: since the proof gate (owner
///   2026-12-29) the build never sends it — the view is `ready` without `u_dup`, the record names the
///   gate's reason (`does not prove`) in ONE ERROR line, and nothing INVALID is left behind — the same
///   refusal rule as the online form. (Before the gate the server refused it, `could not create unique
///   index`; a declaration the SELECT proves cannot meet that on a first build, whose rows are the
///   source's, so the server's own verdict is asserted on a live table by
///   `idx_unique_proven_refused_by_the_rows_reports_and_survives`.)
/// * **(e) the view serves all the while**: a row written on the source arrives, and the state row
///   stays `ready`.
/// * **(f) nothing ever waited**: no `gave up after waiting` WARN in the log, the line a statement
///   leaves when it dies at its lock bound — the wait belongs to a live table, where readers are the
///   reason `CONCURRENTLY` is there at all.
#[test]
fn idx_pg_first_build_waits_for_no_stranger() {
    scenario(
        "idx_pg_first_build_waits_for_no_stranger",
        |ctx| async move {
            let Some(servers) = pg::servers_or_skip(&ctx.test) else {
                return Ok(());
            };
            for server in servers {
                pg_first_build_leg(&ctx, &server).await?;
            }
            Ok(())
        },
    );
}

/// One PostgreSQL major of [`idx_pg_first_build_waits_for_no_stranger`].
async fn pg_first_build_leg(ctx: &Ctx, server: &pg::Server) -> Result<()> {
    const CASE: &str = "PG-first-build";
    const VIEW: &str = "item_totals";

    pg::leg_ran(&ctx.test, CASE, server);
    let tag = format!("idx_pg_first_{}", server.flavor);
    let pgdb = pg::new_pg_db(server, &tag).await?;
    let schema = pgdb.schema.clone();
    let env = target_env(&[("pg", &pgdb.dsn)]);
    let mut ov = ov_refs(&env);
    // The bound one parked statement dies at (tests/common/pg.rs, src/config.rs): one second, so a
    // build that waits cannot hide behind the 60 s a session carries by default.
    ov.push(("LAZYVIEW_TEST_LOCK_WAIT_S", "1"));

    // (a) the stranger, and the snapshot it keeps.
    let cl = pgdb.client().await?;
    cl.batch_execute(
        "CREATE TABLE public.stranger (a int);
         INSERT INTO public.stranger SELECT g FROM generate_series(1, 50) g",
    )
    .await?;
    let holder = pgdb.client().await?;
    holder
        .batch_execute("BEGIN ISOLATION LEVEL REPEATABLE READ")
        .await?;
    let rows: i64 = holder
        .query_one("SELECT count(*) FROM public.stranger", &[])
        .await?
        .get(0);
    let pid: i32 = holder
        .query_one("SELECT pg_backend_pid()", &[])
        .await?
        .get(0);

    // (b) the view and its four declarations, all in the one definition: this is the FIRST build,
    // there is no live table whose copy of a name could collide with it. One per thing the build owes:
    // build a plain one, build a UNIQUE, leave the key's own columns to the key, refuse what the rows
    // refuse.
    let mut spec = ViewSpec::new(VIEW, Kind::Incremental, SEL_TOTALS);
    spec.definition = script(
        VIEW,
        SEL_TOTALS,
        &[
            "CREATE INDEX i_total ON item_totals (total)",
            // Over EXACTLY the table's primary key (`owner_id`, the group key), so the key already IS
            // it: never built, reported satisfied (rule (d), `covered_by_pk`).
            "CREATE UNIQUE INDEX u_owner ON item_totals (owner_id)",
            // A UNIQUE the key does not cover (two columns) and the rows satisfy: the plain
            // `CREATE UNIQUE INDEX` the build must really send.
            "CREATE UNIQUE INDEX u_owner_total ON item_totals (owner_id, total)",
            // `n` is the number of rows per owner (2, 2, 1 in corpus `B`): no set the SELECT proves,
            // so the proof gate refuses it.
            "CREATE UNIQUE INDEX u_dup ON item_totals (n)",
        ],
    );
    let spec = spec.with_targets("pg");
    let (db, mut eng, mut sc) = open(ctx, &tag, B, &spec, &ov).await?;

    // (c) `ready`, both buildable indexes valid, (a) still open.
    settle(&mut eng, &mut sc, CASE, VIEW, "pg", "ready", t_ready()).await?;
    let got = pg_idx(&cl, &schema, VIEW).await?;
    ensure!(
        pg_has(&got, &["total"], false).is_some()
            && pg_has(&got, &["owner_id", "total"], true).is_some(),
        "{CASE} (c) [{}]: the first build made `{VIEW}` `ready` without the indexes its definition \
         declares that its key does not already serve (`i_total`, `u_owner_total`): {got:?}. The \
         transaction of pid {pid} (it read {rows} rows of `public.stranger`) is still open: a CREATE \
         INDEX CONCURRENTLY waits for every snapshot older than itself, and a table nobody has read \
         yet has no reader to buy that wait for",
        server.flavor,
    );
    // The declaration over the key's own columns is the one thing this build must NOT send, and it is
    // not a refusal either: `/stats` says the key covers it. The form of the statements changes what
    // they cost, never what the definition asked for.
    ensure!(
        got.iter().all(|(name, ..)| name != "u_owner"),
        "{CASE} (c) [{}]: `u_owner` is over exactly the table's key, which already enforces those \
         columns in that order, so the build must not put a second structure there: {got:?}",
        server.flavor,
    );
    let deadline = std::time::Instant::now() + t_ready();
    let st = loop {
        eng.check_alive()?;
        let st = eng.stats_of(&db, VIEW)?;
        if st.covered_keys.iter().any(|k| k.name == "u_owner") {
            break st;
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{CASE} (c) [{}]: /stats never reported `u_owner` covered by the key (it is over exactly \
             those columns): covered {:?}",
            server.flavor,
            st.covered_keys,
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    ensure!(
        st.covered_keys.iter().any(|k| k.name == "u_owner"
            && !k.primary
            && k.columns == vec!["owner_id".to_string()]),
        "{CASE} (c) [{}]: `u_owner` is not reported as the declaration the key serves (name, not the \
         key itself, over `owner_id`): {:?}",
        server.flavor,
        st.covered_keys,
    );
    // The key that serves it is read from the SERVER, not from `/stats`: this definition declares no
    // `PRIMARY KEY` of its own (the engine derived the key from the group key), so `pk_state` answers
    // `None` and `/stats` promises only the declaration's own entry — `covered_by_pk`, never
    // `PkState::Satisfied`. What must be true is on the table: its key is over `owner_id`.
    let key = pg_pk(&cl, &schema, VIEW).await?;
    ensure!(
        key == vec!["owner_id".to_string()],
        "{CASE} (c) [{}]: `u_owner` is left to the table's key, so that key must be exactly over \
         `owner_id` (`pg_index.indisprimary`): the table's key is {key:?}",
        server.flavor,
    );
    ensure!(
        st.covered_keys.len() == 1,
        "{CASE} (c) [{}]: the definition declares no key of its own, so `/stats` covers exactly the \
         one declaration the derived key serves: {:?}",
        server.flavor,
        st.covered_keys,
    );
    ensure!(
        !st.covered_keys
            .iter()
            .any(|k| k.name == "u_owner_total" || k.name == "i_total" || k.name == "u_dup"),
        "{CASE} (c) [{}]: a built or refused index is covered by nothing: {:?}",
        server.flavor,
        st.covered_keys,
    );

    // (d) the declaration the SELECT does not prove: recorded once with the gate's reason, the build
    // goes on without it and never sends it.
    let rec = expect_recorded(
        &mut eng,
        &mut sc,
        CASE,
        VIEW,
        "pg",
        &["u_dup"],
        &["does not prove"],
    )
    .await?;
    ensure!(
        rec.iter()
            .all(|f| f.index != "i_total" && f.index != "u_owner" && f.index != "u_owner_total"),
        "{CASE} (d) [{}]: the record refuses more than the UNIQUE the SELECT does not prove: \
         {rec:?}",
        server.flavor,
    );
    let got = pg_idx(&cl, &schema, VIEW).await?;
    ensure!(
        pg_has(&got, &["n"], true).is_none(),
        "{CASE} (d) [{}]: the refused `u_dup` is on the table after all: {got:?}",
        server.flavor,
    );
    let invalid = pg_invalid(&cl, &schema, VIEW).await?;
    ensure!(
        invalid.is_empty(),
        "{CASE} (d) [{}]: a refused declaration left INVALID index(es) {invalid:?} on `{VIEW}`",
        server.flavor,
    );

    // (e) the view serves while the stranger holds its snapshot.
    exec(&mut sc, "INSERT INTO items VALUES (301,3,1.25)").await?;
    wait_until("a row written meanwhile", t_catchup(), || async {
        let sql = format!(
            "SELECT count(*) FROM \"{schema}\".\"{VIEW}\" WHERE owner_id = 3 AND total >= 9.00"
        );
        Ok(pg::pg_count(&cl, &sql).await? == 1)
    })
    .await?;
    settle(&mut eng, &mut sc, CASE, VIEW, "pg", "ready", t_ready()).await?;

    // (f) the pass never waited.
    let said = warn_lines(&eng.log_path, "gave up after waiting")?;
    ensure!(
        said == 0,
        "{CASE} (f) [{}]: the first build's index pass died at its lock bound {said} time(s) — the \
         WARN line `gave up after waiting` is what such a statement leaves. The snapshot of pid \
         {pid} is not the new table's concern: nothing wrote that table and nobody read it",
        server.flavor,
    );

    // The stranger never moved: the whole case ran beside its open snapshot.
    let still: i64 = holder
        .query_one("SELECT count(*) FROM public.stranger", &[])
        .await?
        .get(0);
    ensure!(
        still == rows,
        "{CASE} [{}]: the transaction of pid {pid} is no longer the one this case opened",
        server.flavor,
    );
    engineproc::measured(format!(
        "{CASE} [{}]: `ready` with i_total and u_owner_total valid, u_dup refused once and u_owner \
         left to the key (covered_keys), all of it while the transaction of pid {pid} held its \
         snapshot",
        server.flavor,
    ));
    eng.stop().await?;
    drop(holder);
    drop(cl);
    pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
    Ok(())
}

/// Research seed 5 — a metadata-lock wait must not stall the writer.
/// `research · MYF` (mysql, percona, mariadb)
/// "online" DDL still takes a brief exclusive MDL at start and end; a long or idle transaction
/// queues the ALTER and the pending X-MDL then blocks **all** subsequent DML on the table
/// (online-ddl-research.md item 5). The reconciler must run with a small session
/// `lock_wait_timeout`, treat MDL waits as retryable and never let the flush loop wait behind
/// itself. This case parks an idle transaction on the view table while the declaration arrives and
/// asserts the ingestion keeps flowing, the engine stays alive, and the set still converges.
///
/// **Its own PostgreSQL twin, not a leg of this case (pg-parity row 2, 2026-12-13; the twin added
/// 2026-12-14):** every observable here is MySQL's. The hazard is a queued **exclusive metadata
/// lock** blocking later DML on the table, and the guard is the pass's session
/// `lock_wait_timeout` (`MDL_WAIT_S`); the statement this case parks is a MySQL
/// `ALTER … ALGORITHM=INPLACE, LOCK=NONE`, which PostgreSQL does not have. `CREATE INDEX
/// CONCURRENTLY` asks for `SHARE UPDATE EXCLUSIVE`, which neither writers nor readers queue behind,
/// so the queue that stalls MySQL's writers does not form there at all — measured twice on pg17 of
/// this host (3 M and 8 M row tables): an `INSERT` landed
/// in ~0.1 s beside a build parked on `Lock:virtualxid`, and a `SELECT` never waited. A leg here
/// would answer a different product question, and that question is asked, with this case's own
/// device (the open write transaction on the gated table, `pg_park_gate_held`,
/// `LAZYVIEW_TEST_LOCK_WAIT_S`, the process list of the
/// family — `pg_stat_activity`), by `idx_pg_index_ddl_lock_wait_does_not_stall_writes`: what is
/// unbounded on PostgreSQL is the statement's own wait, and the one thing that bounds it is
/// `session_setup`'s `lock_timeout`. The other half of what a PostgreSQL pass can be hurt by — the
/// `INVALID` aftermath of a concurrent build whose session died mid-wait — is the row's other PR's
/// case; the aftermath
/// without a crash is `idx_pg_concurrently_invalid_swept`, and a pass that cannot finish while the
/// view keeps serving is H5 (c) PG and `idx_fulltext_declared_later_never_blocks_writes` (c) PG.
#[test]
fn idx_mdl_wait_does_not_stall_writes() {
    scenario("idx_mdl_wait_does_not_stall_writes", |ctx| async move {
        let spec = ViewSpec::new("item_totals", Kind::Incremental, SEL_TOTALS);
        let (db, mut eng, mut sc) = open(&ctx, "idx_mdl", B, &spec, &[]).await?;
        settle(
            &mut eng,
            &mut sc,
            "MDL",
            "item_totals",
            "source",
            "ready",
            t_ready(),
        )
        .await?;
        // (b) an idle transaction holding a metadata lock on the view table.
        let mut blocker = db.conn().await?;
        exec(&mut blocker, "START TRANSACTION").await?;
        exec(&mut blocker, "SELECT COUNT(*) FROM item_totals").await?;
        // (a) the declaration arrives while that transaction is parked.
        append_statement(
            &mut sc,
            "item_totals",
            "CREATE INDEX i_total ON item_totals (total)",
        )
        .await?;
        // (c) the writer keeps flowing: the pending X-MDL must not become a write stall behind
        // which every later DML queues. The probe reads with a small `lock_wait_timeout` so that a
        // blocked queue is an assertion failure here, never a hang of the suite.
        exec(
            &mut sc,
            "INSERT INTO items VALUES (201,1,1.25),(202,2,2.50),(203,3,3.75)",
        )
        .await?;
        let mut probe = db.conn().await?;
        exec(&mut probe, "SET SESSION lock_wait_timeout = 5").await?;
        let deadline = std::time::Instant::now() + Duration::from_secs(60);
        loop {
            // The view is `GROUP BY owner_id` (`SEL_TOTALS`), so the table carries ONE row per
            // owner: `COUNT(*) WHERE owner_id = 3` can never be more than 1, and waiting for `>= 2`
            // was red whatever the engine did (measured at the same head: the flush had already
            // applied the three rows — `refreshed concurrently view=item_totals chunks=1`,
            // `lvt_idx_mdl_exwgmb/engine-0.log:32`, 0.2 s after the INSERT — while this loop waited
            // out its 60 s). What (c) promises is that the write REACHED the view, so the probe
            // waits for the aggregate the INSERT must have moved: owner 3's total goes
            // 7.75 (corpus `B`, row 4) → 11.50 (plus the inserted 3.75).
            let seen = scalar_i64(
                &mut probe,
                "SELECT COUNT(*) FROM item_totals WHERE owner_id = 3 AND total >= 11.5",
            )
            .await
            .map_err(|e| {
                anyhow::anyhow!(
                    "MDL (c): reading the view table stalled behind the reconcile's pending \
                     exclusive metadata lock ({e:#}) — the reconcile must retry the MDL wait with \
                     a small lock_wait_timeout, not leave the table (and the flush loop) queued \
                     behind it",
                )
            })?;
            if seen >= 1 {
                break;
            }
            ensure!(
                std::time::Instant::now() < deadline,
                "MDL (c): writes stopped reaching the view while an idle transaction held a \
                 metadata lock on it — the reconcile must retry the MDL wait (small \
                 lock_wait_timeout), not stall the flush loop",
            );
            tokio::time::sleep(Duration::from_millis(200)).await;
        }
        ensure!(
            eng.exited().is_none(),
            "MDL (c): the engine died on the metadata-lock wait"
        );
        exec(&mut blocker, "COMMIT").await?;
        drop(blocker);
        // (c) and once the lock is free, the declared set converges — waited on where each half of
        // that promise lives now (lv-super ruling of 2026-12-02, #278 PR-4): the row is waited on
        // for what it says throughout, `ready`, and the key itself on the table's own index set,
        // which the pass reaches for on the engine's clock (the parked `ALTER` is retried after
        // `MDL_PARK`, 2 s). Waiting on the row for the key was the shape here before that ruling,
        // which is why this case read the index set straight after `settle`.
        settle(
            &mut eng,
            &mut sc,
            "MDL",
            "item_totals",
            "source",
            "ready",
            Duration::from_secs(120),
        )
        .await?;
        let got = myf_wait_idx(
            &mut eng,
            &mut sc,
            "MDL",
            "item_totals",
            &["i_total"],
            Duration::from_secs(60),
        )
        .await?;
        expect_idx("MDL", "item_totals", &got, CASE_H1.declared)?;
        eng.stop().await
    });
}

/// One sample of the PR-4 poll: the view's state row and "is the engine's `ALTER` for this table in
/// flight on the server right now", read in ONE statement so the two always describe the same
/// instant. A sample whose read failed says so rather than being dropped: a missing
/// `pending_indexes` column is exactly what a run of the code before the fix looks like.
#[derive(Debug, Clone)]
struct RprSample {
    at_ms: u128,
    state: String,
    pending: Option<String>,
    alter_in_flight: bool,
    read_err: Option<String>,
}

/// The predicate that says "one of the engine's own declared-index statements for this table is on
/// the server right now", as one answer to one question, used by both polls below
/// ([`rpr_poll_sql`], [`lpr_read`]). `ALTER TABLE` alone was the whole answer before #480, when the
/// pass spoke `ALTER TABLE … ADD INDEX`; the owner ruling of #480 (msg_0603b675b361) put the
/// MySQL-family declared-index DDL on the standard statements, so the pass now adds with
/// `CREATE [UNIQUE|FULLTEXT] INDEX … ON t (…)` and drops with `DROP INDEX … ON t`
/// ([`crate::target::decls::add_sql`], [`crate::target::decls::drop_sql`]). The `ALTER TABLE%`
/// arm stays for the one index statement the pass still spells that way: MariaDB's drop WITH an
/// online clause, which that product's grammar only allows as the `ALTER TABLE … DROP INDEX n,
/// ALGORITHM=…, LOCK=…` list (`drop_sql`'s `Product::MariaDb` branch; the shadow path passes no
/// clauses, so its drops are the standard form). All three spellings are one event — the pass's
/// own DDL for this table on the server — and both callers keep binding the row to the view's
/// table (`INFO LIKE '%<view>%'`) and to this schema (`DB = DATABASE()`), so the premise stays as
/// strong as it was and cannot match an unrelated statement.
const DECL_DDL_LIKE: &str = "(p.`INFO` LIKE 'ALTER TABLE%' OR p.`INFO` LIKE 'CREATE %INDEX%' \
                             OR p.`INFO` LIKE 'DROP INDEX%')";

/// The one statement behind [`RprSample`]. `information_schema.PROCESSLIST` is how a test sees what
/// the server is executing: the engine cannot ask it (its own read of the table's metadata queues
/// behind the `ALTER`'s pending exclusive lock, which is why the record has to be written first).
fn rpr_poll_sql(view: &str, target: &str) -> String {
    format!(
        "SELECT s.`state`, CAST(s.`pending_indexes` AS CHAR), {} \
           FROM `_lazyview_state` s WHERE s.`name` = {} AND s.`target` = {}",
        decl_ddl_count(view),
        q(view),
        q(target),
    )
}

/// The subquery that counts the engine's own index statements for `view`'s table on the server.
fn decl_ddl_count(view: &str) -> String {
    format!(
        "(SELECT COUNT(*) FROM information_schema.`PROCESSLIST` p \
           WHERE p.`COMMAND` = 'Query' AND {DECL_DDL_LIKE} \
             AND p.`INFO` LIKE {} AND p.`DB` = DATABASE())",
        q(&format!("%`{view}`%")),
    )
}

/// Whether one of the engine's own index statements for `view`'s table is on the server right now.
async fn decl_ddl_in_flight(c: &mut Conn, view: &str) -> Result<bool> {
    Ok(scalar_i64(c, &format!("SELECT {}", decl_ddl_count(view))).await? > 0)
}

/// Reads one view's persisted pending record (`_lazyview_state.pending_indexes`), or `None` when the
/// column is not there at all (a build without the feature) — the caller says which promise that
/// breaks.
async fn pending_record(c: &mut Conn, view: &str, target: &str) -> Result<Option<Option<String>>> {
    let has = scalar_i64(
        c,
        "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE `TABLE_SCHEMA` = DATABASE() \
             AND `TABLE_NAME` = '_lazyview_state' AND `COLUMN_NAME` = 'pending_indexes'",
    )
    .await?;
    if has == 0 {
        return Ok(None);
    }
    let r = rows(
        c,
        &format!(
            "SELECT CAST(`pending_indexes` AS CHAR) FROM `_lazyview_state` \
             WHERE `name` = {} AND `target` = {}",
            q(view),
            q(target)
        ),
    )
    .await?;
    let mut rec: Option<String> = None;
    if let Some(mut cols) = r.into_iter().next() {
        if let Some(v) = cols.pop() {
            rec = v;
        }
    }
    Ok(Some(rec))
}

/// #278 (PR-4) — an index pass records what the view runs without; it does not move the view out of
/// `ready`, and it does not share the writer's connection. `edge · MYF` (mysql, percona, mariadb).
///
/// The owner's rule (2026-12-02, "recording error and let view operate with degradation"; lv-super's
/// ruling of the same day, binding for both the live and the resume pass): an index is an
/// optimisation, so the view stays `ready` while a declaration is pending, being built, or refused.
/// What the view operates without is a record — `_lazyview_state.pending_indexes`, `/stats` and the
/// per-view gauge — beside the failed list of #278 PR-1.
///
/// The seam this pins is the restart ([`Engine::try_resume`]): a start records what the table lacks
/// and sends nothing, and the live pass sends the statement while the view serves (#806):
///
/// * **The record — the promise this case is red without.** It names the indexes the online pass
///   owes the table, and it is written BEFORE the `ALTER` is sent: while the statement waits for
///   the table's exclusive metadata lock the engine cannot read the table to find out (its read
///   queues behind that pending lock), so asking afterwards is asking a question that has no
///   answer. A poller that samples from before the restart sees `pending` and `ready` together,
///   which is the promise; without the feature the column does not exist and the sample says so.
/// * **The service.** Leg (c) is the ruling's guard: a lock that parks the owed `ALTER` must never
///   keep the whole service from answering, and the engine must not die on the wait. That a start
///   does not wait for the build itself is `idx_restart_serves_while_an_owed_build_runs`.
/// * **The connection.** The pass runs on the DDL connection of its own ([`Engine::decl_conn`],
///   [`target::decls::prepare_session`]), the live pass's connection. What that buys is not a
///   shorter wait — see above — but that neither the wait nor the session it lowers is the writer's:
///   `prepare_session` sets `lock_wait_timeout` once at connect so the pass's *reads* are bounded
///   too, and an `ALTER` sent on the flush thread's write connection made the write session the one
///   left with a 2 s lock wait and sat on the connection the target's batches write with. No
///   observable here separates the two (a session's variables belong to its connection), so this
///   half is the structure plus `idx_mdl_wait_does_not_stall_writes`, which measures the same
///   connection rule for the live pass by the writes that keep flowing while a pass is parked.
///
/// The device is the MDL case's (an idle transaction on the view table), held here across a restart
/// so the live pass's `ALTER` is provably in flight and provably stuck while the samples are read.
/// Nothing in this case waits on a fixed pause: each wait ends on an observable.
///
/// **No PostgreSQL leg, on purpose (pg-parity row 2, 2026-12-13):** the device is MySQL's — a
/// metadata lock, the pass's own `ALTER` queued behind it, and `MDL_WAIT_S`. What this case concludes
/// is proven there by `idx_pg_restart_serves_while_owed_builds_wait`: two owed builds, both parked,
/// the service serves.
/// The other half of the reason is PostgreSQL's own: it has no `lock_wait_timeout` for the pass to
/// lower (`prepare_session`'s `Conn::Postgres` arm, src/target/decls.rs) and it forms no
/// pending-exclusive-lock queue — what a concurrent build does instead is wait inside its own
/// statement. That wait IS parkable (the open write transaction `pg_park_gate_held`) and IS visible
/// from the server (`pg::pg_ddl_in_flight`, the family's own process list), but exactly one number
/// bounds it: `session_setup`'s `lock_timeout`, which the row 2 case
/// `idx_pg_index_ddl_lock_wait_does_not_stall_writes` measures.
#[test]
fn idx_resume_pending_record_keeps_ready() {
    scenario("idx_resume_pending_record_keeps_ready", |ctx| async move {
        // The general session lock wait of the engine's own connections (the config's default,
        // named here so a harness that sets the variable elsewhere cannot move the numbers), and
        // the budget leg (c) gives the service to come up with the lock held: an ordinary start
        // with a loaded host's jitter on top.
        const LOCK_WAIT_S: &str = "60";
        const SERVE_BUDGET: Duration = Duration::from_secs(20);
        let spec = ViewSpec::new("item_totals", Kind::Incremental, SEL_TOTALS);
        let (db, mut eng, mut sc) = open(&ctx, "idx_rpr", B, &spec, &[]).await?;
        settle(
            &mut eng,
            &mut sc,
            "RPR",
            "item_totals",
            "source",
            "ready",
            t_ready(),
        )
        .await?;
        expect_idx(
            "RPR",
            "item_totals",
            &myf_idx(&mut sc, "item_totals").await?,
            &[],
        )?;
        // (a) the device, then the declaration behind it: no online `ALTER` can get the table's
        // exclusive metadata lock while the idle transaction holds it.
        let mut blocker = db.conn().await?;
        exec(&mut blocker, "START TRANSACTION").await?;
        exec(&mut blocker, "SELECT COUNT(*) FROM item_totals").await?;
        append_statement(
            &mut sc,
            "item_totals",
            "CREATE INDEX i_total ON item_totals (total)",
        )
        .await?;
        drop(sc);
        eng.stop().await?;

        // (b) the restart, watched at one instant per sample from BEFORE the process exists: the
        // row the run above left says `ready`, so a poller that started earlier would only be
        // proving the row's old value — what the samples pair with it is the point.
        let mut poller = db.conn().await?;
        // Insurance for the one read that could ever queue: this session asks for a metadata lock
        // only of `_lazyview_state`, never of the view table, but a session that could wait a year
        // (the server's default) for one is a test that hangs instead of one that reports.
        exec(&mut poller, "SET SESSION lock_wait_timeout = 5").await?;
        let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let samples: Arc<std::sync::Mutex<Vec<RprSample>>> =
            Arc::new(std::sync::Mutex::new(vec![]));
        let h = {
            let (stop, samples) = (stop.clone(), samples.clone());
            tokio::spawn(async move {
                let t0 = std::time::Instant::now();
                let sql = rpr_poll_sql("item_totals", "source");
                while !stop.load(std::sync::atomic::Ordering::Relaxed) {
                    match rows(&mut poller, &sql).await {
                        Ok(r) => match r.into_iter().next() {
                            Some(cols) => samples.lock().unwrap().push(RprSample {
                                at_ms: t0.elapsed().as_millis(),
                                state: cols.first().and_then(|v| v.clone()).unwrap_or_default(),
                                pending: cols.get(1).and_then(|v| v.clone()),
                                alter_in_flight: cols
                                    .get(2)
                                    .and_then(|v| v.clone())
                                    .and_then(|v| v.parse::<i64>().ok())
                                    .unwrap_or(0)
                                    > 0,
                                read_err: None,
                            }),
                            None => samples.lock().unwrap().push(RprSample {
                                at_ms: t0.elapsed().as_millis(),
                                state: String::new(),
                                pending: None,
                                alter_in_flight: false,
                                read_err: Some("no state row".into()),
                            }),
                        },
                        Err(e) => samples.lock().unwrap().push(RprSample {
                            at_ms: t0.elapsed().as_millis(),
                            state: String::new(),
                            pending: None,
                            alter_in_flight: false,
                            read_err: Some(format!("{e:#}")),
                        }),
                    }
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            })
        };
        let mut p = engineproc::EngineProc::start_with(
            &ctx,
            &db,
            &[
                ("LAZYVIEW_POSITION_PERSIST_MS", "200"),
                ("LAZYVIEW_TEST_LOCK_WAIT_S", LOCK_WAIT_S),
            ],
            &[],
        )
        .await?;

        // (c) the guard the ruling asks for, measured while the lock is held: a service whose view
        // merely lacks an index comes up and answers, whatever its index pass has to wait for.
        // `full_rebuilds == 0` (leg f) is the other half of the same promise: a missing
        // key is not a reason to rebuild, and it is not a reason to be unreachable either.
        let served = p.wait_ready(SERVE_BUDGET).await.with_context(|| {
            format!(
                "RPR (c): the service did not come up within {SERVE_BUDGET:?} while an idle \
                 transaction held the view table's metadata lock with the declared `i_total` still \
                 owed. A view whose table lacks a declared index serves its rows: the index is the \
                 live pass's business, not the service's startup."
            )
        })?;
        engineproc::measured(format!(
            "RPR (c): serving {} ms after the spawn, `i_total` owed and the table's metadata lock \
             held (general session wait {LOCK_WAIT_S} s)",
            served.as_millis()
        ));

        // (d) the record half, on the samples taken across the whole window, once one of them saw
        // the live pass's statement on the server (the blocker keeps it there).
        wait_until(
            "RPR (d): a sample with the pass's own DDL for `item_totals` in flight",
            t_ready(),
            || async { Ok(samples.lock().unwrap().iter().any(|s| s.alter_in_flight)) },
        )
        .await
        .with_context(|| {
            let got = samples.lock().unwrap();
            let errs: Vec<&str> = got.iter().filter_map(|s| s.read_err.as_deref()).collect();
            format!(
                "{} samples, {} read error(s), last: {:?}; log tail:\n{}",
                got.len(),
                errs.len(),
                errs.last(),
                p.log_tail(20),
            )
        })?;
        ensure!(
            engineproc::pid_alive(p.pid()),
            "RPR (d): the engine died on its index pass's metadata-lock wait; log tail:\n{}",
            p.log_tail(20),
        );
        let got = samples.lock().unwrap().clone();
        let pending_seen = got.iter().any(|s| {
            s.alter_in_flight
                && s.state == "ready"
                && s.pending.as_deref().unwrap_or("").contains("i_total")
        });
        ensure!(
            pending_seen,
            "RPR (d): while the `ALTER` for `i_total` was in flight, no sample paired the view's \
             `ready` row with a `pending_indexes` record naming `i_total` — an index pass must say \
             what the view runs without in the record (the persisted `_lazyview_state.\\\
             pending_indexes`, `/stats`, the gauge), which it can only do by asking the table \
             before it sends the statement; samples: {:?}; log tail:\n{}",
            got.iter().take(12).collect::<Vec<_>>(),
            p.log_tail(20),
        );
        // The state half of the same rule, in the direction a poller can always observe: nothing
        // that owes an index may move the row. (The row's value before the engine writes anything
        // is the previous run's `ready`, so the promise can only be broken in this direction.)
        if let Some(bad) = got.iter().find(|s| s.alter_in_flight && s.state != "ready") {
            bail!(
                "RPR (d): the row said `{}` at {} ms while the `ALTER` was in flight — an index \
                 pass never changes the view's state: the table serves its rows without the \
                 declared index, so the view is `ready` and the owed index is the record \
                 (lv-super ruling 2026-12-02); samples: {:?}; log tail:\n{}",
                bad.state,
                bad.at_ms,
                got.iter().take(12).collect::<Vec<_>>(),
                p.log_tail(20),
            );
        }

        // (e) release the lock: the pass converges, and the record goes empty with it. The record
        // first — reading it needs no lock on the view table, while reading the table's index set
        // queues behind the `ALTER`'s pending exclusive one, which is why the index itself is
        // waited for afterwards and with a poll that asks again rather than failing when the read
        // has to wait.
        exec(&mut blocker, "COMMIT").await?;
        drop(blocker);
        // Shared by the two waits below, whose conditions are polled from one connection: `wait_
        // until` asks for an `FnMut`, so the connection has to live behind a lock rather than be
        // borrowed out of the enclosing scope.
        let c = Arc::new(tokio::sync::Mutex::new(db.conn().await?));
        {
            let mut s = c.lock().await;
            exec(&mut s, "SET SESSION lock_wait_timeout = 5").await?;
        }
        let cleared = {
            let c = c.clone();
            move || {
                let c = c.clone();
                async move {
                    let mut s = c.lock().await;
                    let rec = pending_record(&mut s, "item_totals", "source").await?;
                    Ok(rec.flatten().is_none())
                }
            }
        };
        wait_until(
            "RPR (e): the pending record cleared, the pass having converged the declared set",
            Duration::from_secs(120),
            cleared,
        )
        .await?;
        let rec = {
            let mut s = c.lock().await;
            pending_record(&mut s, "item_totals", "source").await?
        }
        .context(
            "RPR (e): `_lazyview_state` has no `pending_indexes` column, so an index pass has \
             no way to say what the view runs without",
        )?;
        ensure!(
            rec.as_deref().unwrap_or("").is_empty(),
            "RPR (e): the pass reported the set converged and the record still says {:?}",
            rec,
        );
        let carries = {
            let c = c.clone();
            move || {
                let c = c.clone();
                async move {
                    let mut s = c.lock().await;
                    match myf_idx(&mut s, "item_totals").await {
                        Ok(got) => Ok(got.iter().any(|i| i.0 == "i_total")),
                        // The read itself queued behind a metadata lock: the observable has not
                        // settled, ask again rather than calling it a failure.
                        Err(_) => Ok(false),
                    }
                }
            }
        };
        wait_until(
            "RPR (e): the declared i_total on the resumed table",
            Duration::from_secs(120),
            carries,
        )
        .await?;
        let state = {
            let mut s = c.lock().await;
            view_state(&mut s, "item_totals").await?
        };
        ensure!(
            state.iter().any(|s| s.state == "ready"),
            "RPR (e): the resumed view is not `ready`: {state:?}",
        );
        // (f) and none of this rebuilt the view: an index is an optimisation, so a missing one is
        // never a reason to hand the table to a whole-view build (E5's promise, here with a
        // declaration the table has never carried).
        let scraped = p.scrape().await?;
        ensure!(
            scraped.counter("full_rebuilds") == 0,
            "RPR (f): the restart with a declared index missing rebuilt the view \
             (full_rebuilds {}); log tail:\n{}",
            scraped.counter("full_rebuilds"),
            p.log_tail(20),
        );
        stop.store(true, std::sync::atomic::Ordering::Relaxed);
        drop(h.await);
        p.stop()?;
        Ok(())
    });
}

// ---------------------------------------------------------------------------------------------
// The LIVE pass's pending record, on all three of its readouts (#278 PR-4 evidence gap)
// ---------------------------------------------------------------------------------------------

/// One instant of the three readouts the live index pass writes what the view runs without, plus the
/// two premises the case needs from the server itself: the idle reader really has the `ALTER` parked,
/// and the view's row is still `ready`. Read together on one poll so they describe one instant.
struct LprRead {
    /// `/stats` `views[<key>].pending_index_count`, or `None` when the key/field is not there yet.
    count: Option<u64>,
    /// The `index` names of `/stats` `views[<key>].pending_indexes`.
    names: Vec<String>,
    /// The `lazyview_view_pending_indexes{view=<key>}` Prometheus gauge, or `None` when the series is
    /// not published (the shape `tests/health.rs`'s `per_view_max` reads: the value is the last field).
    gauge: Option<f64>,
    /// The persisted `_lazyview_state.pending_indexes` (the same `Option<Option<String>>` shape as
    /// the RPR case's `pending_record`: outer `None` = no column, inner `None` = SQL NULL = empty).
    rec: Option<Option<String>>,
    /// `information_schema.PROCESSLIST`: the pass's own DDL for the view's table is on the server
    /// right now, as [`DECL_DDL_LIKE`] spells it (the pass adds with `CREATE INDEX`, so not an
    /// `ALTER` unless MariaDB's clause-bearing drop is the one in flight).
    alter_in_flight: bool,
    /// Some state row for the view says `ready`.
    ready: bool,
    /// Some state row for the view says `error`, with the engine's message.
    err: Option<String>,
}

impl LprRead {
    /// The `/stats` pending list names `name`.
    fn listed(&self, name: &str) -> bool {
        self.names.iter().any(|n| n == name)
    }
    /// The persisted record names `name`.
    fn records(&self, name: &str) -> bool {
        matches!(&self.rec, Some(Some(s)) if s.contains(name))
    }
    /// The persisted record is empty: SQL NULL, or a value with nothing in it. A missing column is
    /// NOT empty (the caller asserts the column exists at the baseline, so this is a clear, not a
    /// feature absence).
    fn cleared(&self) -> bool {
        match &self.rec {
            Some(None) => true,
            Some(Some(s)) => s.trim().is_empty(),
            None => false,
        }
    }
}

/// The value of `lazyview_view_pending_indexes{{view="<key>"}}` in a `/metrics` body, or `None` when
/// the series is absent. The `view` label is `schema.view`, so no quoting hides a space in what is
/// parsed (the closing quote and the separating space end the match), and the value is the line's
/// last field.
fn lpr_gauge(body: &str, key: &str) -> Option<f64> {
    let prefix = format!("lazyview_view_pending_indexes{{view=\"{key}\"}} ");
    body.lines()
        .find(|l| l.starts_with(&prefix))
        .and_then(|l| l.rsplit_once(' ')?.1.trim().parse::<f64>().ok())
}

/// One view's persisted pending record (`_lazyview_state.pending_indexes`), or `None` when the column
/// is not there at all — the whole feature is absent, which the caller says so about. The same read
/// `pending_record` makes for the resume case, kept here so this case stands on its own against the
/// pre-feature tree.
async fn lpr_pending_record(
    c: &mut Conn,
    view: &str,
    target: &str,
) -> Result<Option<Option<String>>> {
    let has = scalar_i64(
        c,
        "SELECT COUNT(*) FROM information_schema.COLUMNS WHERE `TABLE_SCHEMA` = DATABASE() \
             AND `TABLE_NAME` = '_lazyview_state' AND `COLUMN_NAME` = 'pending_indexes'",
    )
    .await?;
    if has == 0 {
        return Ok(None);
    }
    let r = rows(
        c,
        &format!(
            "SELECT CAST(`pending_indexes` AS CHAR) FROM `_lazyview_state` \
                 WHERE `name` = {} AND `target` = {}",
            q(view),
            q(target)
        ),
    )
    .await?;
    let mut rec: Option<String> = None;
    if let Some(mut cols) = r.into_iter().next() {
        if let Some(v) = cols.pop() {
            rec = v;
        }
    }
    Ok(Some(rec))
}

/// Reads all three readouts plus the two server premises in one pass: the `/stats` document and the
/// `/metrics` scrape (the real health endpoints of an engine started with
/// [`start_engine_with_health`]), the persisted record and the state row on `poll`, and whether the
/// pass's `ALTER` is parked on the server right now.
async fn lpr_read(
    addr: &str,
    key: &str,
    view: &str,
    poll: &tokio::sync::Mutex<Conn>,
) -> Result<LprRead> {
    let st = fetch_stats(addr).await?;
    let listed_view = st.get("views").and_then(|v| v.get(key));
    let count = listed_view
        .and_then(|v| v.get("pending_index_count"))
        .and_then(|x| x.as_u64());
    let names: Vec<String> = listed_view
        .and_then(|v| v.get("pending_indexes"))
        .and_then(|a| a.as_array())
        .map(|a| {
            a.iter()
                .filter_map(|p| p.get("index").and_then(|s| s.as_str()).map(String::from))
                .collect()
        })
        .unwrap_or_default();
    let (_, body) = http_get(addr, "/metrics").await?;
    let gauge = lpr_gauge(&body, key);
    let mut s = poll.lock().await;
    let rec = lpr_pending_record(&mut s, view, "source").await?;
    let inflight = scalar_i64(
        &mut s,
        &format!(
            "SELECT COUNT(*) FROM information_schema.`PROCESSLIST` p \
                 WHERE p.`COMMAND` = 'Query' AND {DECL_DDL_LIKE} \
                   AND p.`INFO` LIKE {} AND p.`DB` = DATABASE()",
            q(&format!("%{view}%")),
        ),
    )
    .await?;
    let states = view_state(&mut s, view).await?;
    drop(s);
    Ok(LprRead {
        count,
        names,
        gauge,
        rec,
        alter_in_flight: inflight > 0,
        ready: states.iter().any(|r| r.state == "ready"),
        err: states
            .iter()
            .find(|r| r.state == "error")
            .and_then(|r| r.last_error.clone()),
    })
}

/// #278 (PR-4) — the LIVE index pass (`src/engine/reconcile.rs`) records what the view runs without in
/// all three of its readouts at once: the persisted `_lazyview_state.pending_indexes`, the `GET /stats`
/// document (`pending_indexes` / `pending_index_count`), and the per-view Prometheus series
/// `lazyview_view_pending_indexes`. `edge · MYF` (mysql, percona, mariadb).
///
/// The guard's note on this PR (`tmp/out/generic-guard/pr484-verdict.md`, the one gap it recorded
/// without making a finding) found the RESUME pass's record pinned (`idx_resume_pending_record_keeps_ready`)
/// but the LIVE pass's record — and the `/stats` and gauge surfaces — asserted nowhere. This case
/// closes that gap on the engine's own HTTP surfaces: the engine runs in-process with
/// [`start_engine_with_health`], so `/stats` and `/metrics` are the real endpoints, not the in-process
/// registry.
///
/// The device is the MDL/RPR one (an idle transaction on the view table). It is the right device here
/// for a reason the write path shows: a plain `SELECT` holds only a SHARED metadata lock, which the
/// flush loop's own writes to the view table (SHARED too) sail past — so the flush, the
/// `_lazyview_state` write and `/stats` keep running — while the index pass's `ALTER` (EXCLUSIVE) is
/// provably parked behind it. Nothing here waits on a fixed pause: the window is the pass's own numbers
/// (`MDL_WAIT_S` 2 s, `MDL_PARK` 2 s) on the engine's `LAZYVIEW_POSITION_PERSIST_MS` cadence, every
/// wait ends on an observable, and the pollers ask at most every 50 ms.
///
/// The three legs are one rule ("an index is an optimisation: the view stays `ready`, what it lacks is
/// a record", lv-super ruling 2026-12-02) seen from each direction it can be broken:
///
/// * **(c)** while the `ALTER` is parked, all three readouts name `i_total` and the row is `ready`.
///   On the pre-feature tree the column is absent and neither field/series is published, so the case
///   is RED at the `/stats`/gauge/record it asks for — the discriminator is the record, not the row.
/// * **(d)** releasing the lock lets the pass converge, the index lands on the table, and all three
///   readouts go empty/`0` with it (the pass's `Outcome::Changed` clears the record).
/// * **(e)** the discriminating half: re-declare a second never-built index so its `ALTER` parks and
///   the pass records it owed, then change the declaration to drop it. The reload forgets the record
///   (`forget_decl_owed`, written by the flush's `save_owed_records`), and the next round, which owes
///   the emptied set nothing, writes the same empty answer; the idle reader is still parked, so a
///   stale entry could not have converged away. The clear proves no index is kept owed once its
///   declaration is gone.
///
/// **No PostgreSQL leg, on purpose (pg-parity row 2, 2026-12-13):** the case's subject is what the
/// ENGINE publishes about a parked pass — `_lazyview_state.pending_indexes` (`set_pending_indexes`,
/// `set_pending_indexes`, src/engine/indexes.rs), the `/stats` document and the per-view series
/// are all the engine's own
/// bookkeeping in the one pass that asks the target (`Slot::decl_owed`, src/engine/mod.rs), and
/// the same path
/// serves both drivers — while its device is the MySQL-family's: an idle
/// transaction holding a metadata lock until `lock_wait_timeout` (MySQL/Percona/MariaDB), a
/// variable PostgreSQL has no equivalent of (`prepare_session`'s `Conn::Postgres` arm,
/// src/target/decls.rs). A park IS buildable on that family — the row 2 case of 2026-12-14 holds
/// a `CREATE INDEX CONCURRENTLY` inside its own wait with `pg_park_gate_held`, which is why it can
/// measure it — but there the wait is bounded by `session_setup`'s `lock_timeout` and that case
/// pins it; this case's subject is the engine's three readouts of a parked pass.
/// It is the same hazard `idx_mdl_wait_does_not_stall_writes`
/// documents for the same reason. What a PostgreSQL target DOES change about a parked pass — that
/// the
/// live pass converges on the relation's real OID after an autovacuum rewrite, and that a build is
/// still tracked while the target answers slowly — is this row's (c) PG of
/// `idx_drift_reconverges_without_report_only` and of `idx_declared_during_inflight_build`.
#[test]
fn idx_live_pending_record_in_state_stats_and_gauge() {
    scenario(
        "idx_live_pending_record_in_state_stats_and_gauge",
        |ctx| async move {
            const VIEW: &str = "item_totals";
            // The engine's own idle cadence, so a parked `ALTER` is retried and `/stats` republished on
            // the engine's clock rather than only on a source event (the RPR case uses the same value).
            const PERSIST_MS: &str = "200";
            let spec = ViewSpec::new(VIEW, Kind::Incremental, SEL_TOTALS);
            let db = ctx.new_db("idx_lpr").await?;
            let mut sc = db.conn().await?;
            exec_all(&mut sc, B).await?;
            ensure_lazyview_table(&mut sc).await?;
            add_views(&mut sc, std::slice::from_ref(&spec)).await?;
            let (mut eng, addr) = start_engine_with_health(
                &ctx,
                &db,
                &[("LAZYVIEW_POSITION_PERSIST_MS", PERSIST_MS)],
            )
            .await?;
            // The `/stats` and Prometheus key of the view is its `<schema>.<view>` (the fold key of
            // `Engine::publish_stats`, `format!("{schema}.{}", s.name)`; schema is the engine's DSN
            // schema, `db.name`).
            let key = format!("{}.{}", db.name, VIEW);

            // (a) ready with no declaration: the table carries only the engine's own keys, the `/stats`
            // key for the view is already published (a pending count of 0 is a read, not a missing entry),
            // and the record's persisted home exists at all — its absence is the whole feature missing.
            settle(&mut eng, &mut sc, "LPR", VIEW, "source", "ready", t_ready()).await?;
            expect_idx("LPR (a)", VIEW, &myf_idx(&mut sc, VIEW).await?, &[])?;
            let poll = Arc::new(tokio::sync::Mutex::new(db.conn().await?));
            {
                // A read that could queue behind the parked `ALTER`'s pending exclusive lock must report,
                // not eat the case's budget (`SET lock_wait_timeout` bounds every read on this session).
                let mut s = poll.lock().await;
                exec(&mut s, "SET SESSION lock_wait_timeout = 5").await?;
            }
            {
                let mut s = poll.lock().await;
                ensure!(
                lpr_pending_record(&mut s, VIEW, "source").await?.is_some(),
                "LPR (a): `_lazyview_state` has no `pending_indexes` column, so the live index pass \
                 has no way to say what the view runs without (the feature this case pins is absent)"
            );
            }

            // (b) the device, then the declaration behind it: no online `ALTER` can get the table's
            // exclusive metadata lock while the idle transaction holds a shared one.
            let mut blocker = db.conn().await?;
            exec(&mut blocker, "START TRANSACTION").await?;
            exec(&mut blocker, "SELECT COUNT(*) FROM item_totals").await?;
            append_statement(&mut sc, VIEW, "CREATE INDEX i_total ON item_totals (total)").await?;

            // (c) while the `ALTER` is parked, all three readouts name `i_total`, the pass really is on
            // the server, and the row stays `ready`. An `error` row answers at once: an index pass never
            // moves the view out of `ready`, so this is a real regression, not a transient.
            let pending = {
                let (addr, key, poll) = (addr.clone(), key.clone(), poll.clone());
                move || {
                    let (addr, key, poll) = (addr.clone(), key.clone(), poll.clone());
                    async move {
                        let r = lpr_read(&addr, &key, VIEW, &poll).await?;
                        if let Some(e) = &r.err {
                            bail!("LPR (c): the view's row went to `error` while i_total was owed: {e}");
                        }
                        Ok(r.alter_in_flight
                            && r.ready
                            && r.count == Some(1)
                            && r.listed("i_total")
                            && r.gauge == Some(1.0)
                            && r.records("i_total"))
                    }
                }
            };
            wait_until(
            "LPR (c): the live pass records i_total in the row, /stats (list and count) and the \
             Prometheus gauge together, with its `ALTER` parked on the server and the row still `ready`",
            Duration::from_secs(90),
            pending,
        )
        .await?;
            ensure!(
                eng.exited().is_none(),
                "LPR (c): the engine died on the metadata-lock wait"
            );

            // (d) release the lock: the parked `ALTER` completes on the engine's clock, the index lands,
            // and the record clears with the pass's `Outcome::Changed`. The index is waited for on the
            // table (the read queues behind the lock, so the poll asks again rather than failing); the
            // three readouts are waited for empty/0 from their own surfaces.
            exec(&mut blocker, "COMMIT").await?;
            drop(blocker);
            let carries = {
                let poll = poll.clone();
                move || {
                    let poll = poll.clone();
                    async move {
                        let mut s = poll.lock().await;
                        match myf_idx(&mut s, VIEW).await {
                            Ok(got) => Ok(got.iter().any(|i| i.0 == "i_total")),
                            // The read itself queued behind a metadata lock: ask again, not a failure.
                            Err(_) => Ok(false),
                        }
                    }
                }
            };
            wait_until(
                "LPR (d): the declared i_total on the view table after the lock was released",
                Duration::from_secs(120),
                carries,
            )
            .await?;
            let cleared = {
                let (addr, key, poll) = (addr.clone(), key.clone(), poll.clone());
                move || {
                    let (addr, key, poll) = (addr.clone(), key.clone(), poll.clone());
                    async move {
                        let r = lpr_read(&addr, &key, VIEW, &poll).await?;
                        if let Some(e) = &r.err {
                            bail!("LPR (d): the view's row went to `error` after i_total converged: {e}");
                        }
                        Ok(r.count == Some(0)
                            && r.names.is_empty()
                            && r.gauge == Some(0.0)
                            && r.cleared())
                    }
                }
            };
            wait_until(
            "LPR (d): the record, the /stats list and count, and the gauge all empty/0 once the pass \
             converged the declared set",
            Duration::from_secs(120),
            cleared,
        )
        .await?;

            // (e) the discriminating half. Re-open the device and declare a second index the table never
            // carried, so its `ALTER` parks and the pass records it owed...
            let mut blocker = db.conn().await?;
            exec(&mut blocker, "START TRANSACTION").await?;
            exec(&mut blocker, "SELECT COUNT(*) FROM item_totals").await?;
            append_statement(&mut sc, VIEW, "CREATE INDEX i_amt ON item_totals (n)").await?;
            let owed = {
                let (addr, key, poll) = (addr.clone(), key.clone(), poll.clone());
                move || {
                    let (addr, key, poll) = (addr.clone(), key.clone(), poll.clone());
                    async move {
                        let r = lpr_read(&addr, &key, VIEW, &poll).await?;
                        if let Some(e) = &r.err {
                            bail!(
                                "LPR (e): the view's row went to `error` while i_amt was owed: {e}"
                            );
                        }
                        Ok(r.alter_in_flight
                            && r.ready
                            && r.count == Some(1)
                            && r.listed("i_amt")
                            && r.gauge == Some(1.0)
                            && r.records("i_amt"))
                    }
                }
            };
            wait_until(
                "LPR (e): the pass records the never-built i_amt owed while its `ALTER` is parked",
                Duration::from_secs(90),
                owed,
            )
            .await?;
            // ...then change the declaration so i_amt is no longer declared, by rewriting the row back to
            // the bare `CREATE VIEW` (the view's own statement, so a reconcile, never a rebuild). The
            // reload forgets the record (`forget_decl_owed`, written by the flush's `save_owed_records`)
            // and the next round owes the emptied set nothing — and the idle reader is still parked, so a
            // stale i_amt could not have converged away. A record still naming i_amt is the failure.
            let id = def_id(&mut sc, VIEW).await?;
            exec(
                &mut sc,
                &format!(
                    "UPDATE _lazyview SET definition = {} WHERE id = {id}",
                    q(&format!("CREATE VIEW {VIEW} AS {SEL_TOTALS}")),
                ),
            )
            .await?;
            let forgotten = {
                let (addr, key, poll) = (addr.clone(), key.clone(), poll.clone());
                move || {
                    let (addr, key, poll) = (addr.clone(), key.clone(), poll.clone());
                    async move {
                        let r = lpr_read(&addr, &key, VIEW, &poll).await?;
                        if let Some(e) = &r.err {
                            bail!("LPR (e): the view's row went to `error` on the declaration change: {e}");
                        }
                        Ok(r.ready
                            && r.count == Some(0)
                            && r.names.is_empty()
                            && r.gauge == Some(0.0)
                            && r.cleared())
                    }
                }
            };
            wait_until(
            "LPR (e): the stale record for i_amt is FORGOTTEN (row, /stats and gauge empty/0) with the \
             build still parked — only forget_decl_owed and the flush's save can do this, not a pass",
            Duration::from_secs(90),
            forgotten,
        )
        .await?;
            exec(&mut blocker, "COMMIT").await?;
            drop(blocker);
            eng.stop().await
        },
    );
}

// ---------------------------------------------------------------------------------------------
// The per-flavor Kind split (#332) — E9's unit half, promoted into this integration suite so it is
// declared through the known-red gate. The lib suite is never red (owner rule 4e; lv-super
// msg_abbfab83f74c ruling 1: no lib reds, and no pub-ify of private items to move tests), so a
// by-design-red capability assertion belongs here, where the gate reads `tests/indexes-known-red.txt`.
// ---------------------------------------------------------------------------------------------

/// #332 — `index_kind_supported_per_flavor`: a per-flavor index-kind capability gate needs the
/// target to name its PRODUCT, not just its family. Asserted against the public
/// `lazyview::target::Product::from_dsn` (the seam lv-super named in the ruling of 2026-12-02,
/// §5 ruling 3 of `tmp/out/lvsuper/idx-rungs-plan.md`), which the target layer also gates with: the
/// product is its own answer, carried by a connection as `lazyview::target::ServerInfo`, because
/// `Kind` is `crate::dialect::Family` — the SQL family, whose two MySQL variants the tokenizer and
/// parser branch on (`src/dialect/mod.rs:36-61`), and which `src/dialect/**`'s copy set pins.
///
/// The two assertions are the ones lv-super filed the case with, unchanged: `mysql://` and
/// `mariadb://` name DIFFERENT products, and `clickhouse://` stays refused while no target module
/// exists for it (D2). E9's FULLTEXT-per-flavor behaviour is the end-to-end half
/// (`idx_fulltext_refused_on_pg` / `idx_fulltext_where_supported` /
/// `idx_declared_second_index_online_on_mariadb` in this file).
///
/// INTENTIONALLY RED on `origin/main` (owner ruling D8; closes with #332): there the type does not
/// exist at all, because `target::Kind` answers `Mysql` for both schemes (`src/target/mod.rs:26`,
/// `:38-40`) and no seam can tell the two products apart — they answer FULLTEXT and `LOCK=NONE`
/// differently (online-ddl-research.md items 1, 2 and 6), so the kind gate cannot be decided per
/// product. Never weaken or skip this case: #332 turns it green.
#[test]
fn index_kind_supported_per_flavor() {
    use lazyview::target::Product;
    let mysql = Product::from_dsn("mysql://u@h/db").expect("mysql:// is a target");
    let maria =
        Product::from_dsn("mariadb://u@h/db").expect("mariadb:// is a target (D5: MariaDB IN)");
    assert_ne!(
        mysql, maria,
        "E9/#332 (c): a per-flavor capability gate needs the target to name its product: \
         `mariadb://` and `mysql://` both answered `Kind::Mysql` on origin/main \
         (src/target/mod.rs:26, :38-40), so FULLTEXT and LOCK=NONE (which the two products answer \
         differently) could not be decided per product"
    );
    // D2 + the D5 flag: ClickHouse is last on the roadmap and no target exists for it
    // (src/target/mod.rs:18-19) — nothing here is written for it, so it must stay refused.
    assert!(
        Product::from_dsn("clickhouse://u@h/db").is_err(),
        "D2 (c): a clickhouse:// target must not answer as a flavor while no target module exists"
    );
}

// ---------------------------------------------------------------------------------------------
// The user-declared PRIMARY KEY (owner ruling of 2026-12-03)
//
// One spelling — `ALTER TABLE <view> ADD [CONSTRAINT n] PRIMARY KEY (cols)` — and one outcome per
// shape of it, all four of the owner's rules asserted here at the server:
//
//   (a) the column LIST is the derived unit key  → nothing: no rebuild, no index, the declared name
//       recorded against the key the table already is (`pk_declared_as_the_derived_key_needs_nothing`);
//   (b) the same SET in another ORDER             → exactly ONE rebuild, through the shadow path, and
//       the table's key ends written in the order the operator wrote
//       (`pk_declared_in_another_order_is_the_one_rebuild`, `pg_reordered_key_writes_on_the_key_it_has`);
//   (c) another SET of columns                    → refused at validation: one ERROR, one failed
//       record, the view untouched and still maintained (`pk_declared_over_another_set_is_refused`);
//   (d) any declared index over exactly the key   → the key serves it: never created, reported
//       satisfied in `/stats` (`covered_keys`), while a prefix UNIQUE is still built.
//
// What the rules are made of is asserted where each one is decided: the grammar at `src/ddl/tests.rs`,
// the rule and the coverage at `src/target/decls.rs` (`plan_pk` / `pk_state` / `covered_by_pk`), the
// rendering of the order at `src/target/{mysql,postgres}.rs`. These four are the seam none of them
// can see: that a real server ends up with one key in the declared order and keeps taking writes.
// ---------------------------------------------------------------------------------------------

/// Corpus `B` for the declared-`PRIMARY KEY` cases: the same two tables, but every `items` row has an
/// `owner_id` of its own. Those cases declare a `UNIQUE` over the PREFIX of the key (`u_pre
/// (owner_id)`) to prove rule (d) is about the exact column list and nothing else: the key does not
/// cover a prefix. Since the proof gate (owner 2026-12-29) the prefix is also REFUSED — a strict
/// part of the `GROUP BY` cover the SELECT proves, whatever the rows hold — so the cases assert it as
/// a recorded refusal, never covered and never built.
/// `owner_id` is an ordinary column of `items` with no constraint on it, so the plan still derives the
/// unit from the `GROUP BY` and minimizes nothing.
const BP: &[&str] = &[
    "CREATE TABLE entities (id INT PRIMARY KEY, name VARCHAR(64) NOT NULL)",
    "CREATE TABLE items (id INT PRIMARY KEY, owner_id INT NOT NULL, amount DECIMAL(10,2) NOT NULL)",
    "INSERT INTO entities VALUES (1,'alpha'),(2,'beta'),(3,'gamma')",
    "INSERT INTO items VALUES (1,1,10.50),(2,2,20.25),(3,3,5.00),(4,4,7.75),(5,5,0.00)",
];

/// A view whose derived unit is TWO columns: `GROUP BY owner_id, amount` is one row per pair, so the
/// table's key is `PRIMARY KEY (owner_id, amount)` and a declaration can state the same SET of columns
/// in the other ORDER — the only shape the ruling of 2026-12-03 makes the engine rebuild for.
///
/// Neither column may be a key of its own: the plan minimizes a GROUP BY by the source's functional
/// dependencies, so `GROUP BY owner_id, id` over corpus `B`'s `items (id, owner_id, amount)` is the
/// unit `(id)` alone (`id` is that table's PRIMARY KEY and so decides the group), which is one column
/// and no reorder to test. `owner_id` and `amount` are two ordinary `NOT NULL` columns — integers a
/// PRIMARY KEY can hold, and no proper subset of them is unique, which is what makes the unit a pair.
const SEL_PAIR: &str =
    "SELECT owner_id, amount, COUNT(*) AS total FROM items GROUP BY owner_id, amount";

/// The columns of `t`'s own key, in key order; empty when the table carries no PRIMARY KEY at all.
/// The PHYSICAL order is what a declared key is about — the same SET in the derived order costs
/// nothing, another order is the one rebuild — so (c) reads it off the server instead of trusting the
/// DDL the engine planned.
async fn myf_pk(c: &mut Conn, t: &str) -> Result<Vec<String>> {
    let rows = rows(
        c,
        &format!(
            "SELECT COLUMN_NAME FROM information_schema.STATISTICS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = {} AND INDEX_NAME = 'PRIMARY' \
             ORDER BY SEQ_IN_INDEX",
            q(t),
        ),
    )
    .await?;
    Ok(rows
        .into_iter()
        .filter_map(|r| r.into_iter().next().flatten())
        .collect())
}

/// [`myf_pk`]'s PostgreSQL twin, read the way `PostgresConn::index_set` reads it: by
/// `pg_index.indisprimary`. This family has no index called `PRIMARY` to look up — the key is
/// `{table}_pkey`, and after a swap it carries the renamed engine name, which no name test could tell
/// from a user's index (which is why the engine never asks a PostgreSQL key by its name).
async fn pg_pk(client: &Client, schema: &str, table: &str) -> Result<Vec<String>> {
    let rows = client
        .query(
            "SELECT a.attname::text \
             FROM pg_index i \
             JOIN pg_class t ON t.oid = i.indrelid \
             JOIN pg_namespace n ON n.oid = t.relnamespace \
             JOIN unnest(i.indkey) WITH ORDINALITY x(attnum, ord) ON true \
             JOIN pg_attribute a ON a.attrelid = t.oid AND a.attnum = x.attnum \
             WHERE n.nspname = $1 AND t.relname = $2 AND i.indisprimary \
             ORDER BY x.ord",
            &[&schema.to_string(), &table.to_string()],
        )
        .await
        .with_context(|| format!("reading the key of {schema}.{table}"))?;
    Ok(rows.iter().map(|r| r.get::<_, String>(0)).collect())
}

/// Polls until `t`'s key is exactly `want` (or the budget runs out): the reordered key arrives with
/// the one rebuild the declaration costs — shadow table, swap — so the order moves at its own pace.
/// No fixed sleep: the call returns the moment the server says so.
async fn wait_myf_pk(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    t: &str,
    want: &[&str],
) -> Result<()> {
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        let got = myf_pk(c, t).await?;
        if got == want {
            return Ok(());
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{case} (c): `{t}` must carry the key ({}) the declaration wrote; it carries {got:?}",
            want.join(", "),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// [`touch_definition`]'s claim, made reliable for a repeat: the same script saved again has to be a
/// write the server logs, and `SET updated_at = CURRENT_TIMESTAMP` is not one while the column
/// already holds that instant — a row that does not change earns no binlog event, so the engine sees
/// no write to `_lazyview` and never reloads, and a "the engine looked again" claim would wait for an
/// event that never comes. Each round asks for a value of its own.
async fn touch_definition_again(c: &mut Conn, view: &str, round: u32) -> Result<()> {
    let id = def_id(c, view).await?;
    exec(
        c,
        &format!(
            "UPDATE _lazyview SET updated_at = CURRENT_TIMESTAMP - INTERVAL {round} MINUTE \
             WHERE id = {id}"
        ),
    )
    .await
}

/// Edits a view's definition row in place. This is the operator's own action when they change a
/// declared key: one key per view, so the new statement REPLACES the old one (appending a second key
/// is the refusal `check_pk` records, not a redefinition — asserted at `src/ddl/tests.rs`,
/// `a_view_declares_one_primary_key`).
async fn replace_definition(c: &mut Conn, view: &str, text: &str) -> Result<()> {
    let id = def_id(c, view).await?;
    exec(
        c,
        &format!(
            "UPDATE _lazyview SET definition = {} WHERE id = {id}",
            q(text)
        ),
    )
    .await
}

/// PK-a — the declared key IS the key the view derives, and two declared indexes sit over exactly
/// its columns. `happy · MYF (mysql, percona, mariadb) · PG: the same rule, leg of PK-pg`
///
/// (a) `CREATE VIEW v_pair AS SELECT owner_id, amount, COUNT(*) AS total FROM items GROUP BY owner_id,
/// amount` + `ALTER TABLE v_pair ADD CONSTRAINT pk_pair PRIMARY KEY (owner_id, amount)` + a `UNIQUE` and
/// a plain index over `(owner_id, amount)` + a `UNIQUE` over the prefix `(owner_id)`; (b) the view is
/// built and fed; (c) the table ends with the ONE key it already had, in the order the operator wrote,
/// and nothing else: rules (a) and (d) together say the key declares no structure and covers every
/// declaration over exactly itself, while the prefix `u_pre` is not covered and the proof gate
/// refuses it (a strict part of the `GROUP BY` cover: recorded failed with the gate's reason, never
/// built). `/stats` reports the three as satisfied (`covered_keys`), none pending, `u_pre` alone
/// failed; and driving the reconciler over the same declarations again builds nothing (the table's
/// CREATE TIME is the witness that no rebuild ran). RED before the gate: `u_pre` was built.
#[test]
fn pk_declared_as_the_derived_key_needs_nothing() {
    scenario(
        "pk_declared_as_the_derived_key_needs_nothing",
        |ctx| async move {
            let case = Case {
                id: "PK-a",
                tag: "lvt_pk_a",
                ddl: BP,
                view: "v_pair",
                select: SEL_PAIR,
                decls: &[
                    "ALTER TABLE v_pair ADD CONSTRAINT pk_pair PRIMARY KEY (owner_id, amount)",
                    "ALTER TABLE v_pair ADD UNIQUE KEY u_key (owner_id, amount)",
                    "ALTER TABLE v_pair ADD INDEX i_key (owner_id, amount)",
                    "ALTER TABLE v_pair ADD UNIQUE KEY u_pre (owner_id)",
                ],
                // Nothing beyond the key is built: `u_pre` is refused by the proof gate.
                declared: &[],
                err: &[],
                pg: false,
            };
            let spec = spec_of(&case, None);
            let (db, mut eng, mut sc) = open(&ctx, case.tag, case.ddl, &spec, &[]).await?;
            check_myf(&mut eng, &mut sc, &case, "source").await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                std::slice::from_ref(&spec),
                "PK-a (b): the rows of the built view",
            )
            .await?;
            // (c) the table's key is the derived one, in the order the operator wrote it: here the two
            // orders agree, which is what makes this case cost nothing at all.
            let pk = myf_pk(&mut sc, "v_pair").await?;
            ensure!(
            pk == ["owner_id", "amount"],
            "PK-a (a): the key must be the unit key the view derives, as the declaration wrote it \
             (owner_id, amount); the server reports {pk:?}"
        );
            // (c)/(d) the declarations over exactly the key built nothing — and are not there under the
            // name the operator gave them either: the key serves them, a second structure does not.
            let got = myf_idx(&mut sc, "v_pair").await?;
            for absent in ["pk_pair", "u_key", "i_key"] {
                ensure!(
                !got.iter().any(|(n, ..)| n == absent),
                "PK-a (d): `{absent}` exists on `v_pair` while the table's own PRIMARY KEY covers \
                 exactly its columns: the declaration is satisfied, never built ({got:?})"
            );
            }
            ensure!(
                !got.iter().any(|(n, ..)| n == "u_pre"),
                "PK-a (d): a UNIQUE over a PREFIX of the `GROUP BY` cover is no set the SELECT \
                 proves, so the gate refuses it and it is never built: {got:?}"
            );
            let rec = expect_recorded(
                &mut eng,
                &mut sc,
                "PK-a",
                "v_pair",
                "source",
                &["u_pre"],
                &["does not prove"],
            )
            .await?;
            ensure!(
                rec.len() == 1,
                "PK-a (d): the prefix is the one refusal: {rec:?}"
            );
            // (c) `/stats`: satisfied, never pending, nothing failed. The record is derived from the
            // table by the reconcile pass and never persisted (so it cannot drift from the server),
            // which also means it arrives on that pass's own schedule: wait for the pass to have
            // spoken, with no fixed sleep, then assert what it said.
            let deadline = std::time::Instant::now() + t_ready();
            let st = loop {
                eng.check_alive()?;
                let st = eng.stats_of(&db, "v_pair")?;
                if !st.covered_keys.is_empty()
                    && st.pending_indexes.is_empty()
                    && st.failed_indexes.len() == 1
                {
                    break st;
                }
                ensure!(
                    std::time::Instant::now() < deadline,
                    "PK-a (c): /stats never came to say the key is satisfied, nothing is owed and \
                     the prefix alone is refused: covered {:?}, pending {:?}, failed {:?}",
                    st.covered_keys,
                    st.pending_indexes,
                    st.failed_indexes
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            let covered: Vec<(String, Vec<String>, bool)> = st
                .covered_keys
                .iter()
                .map(|k| (k.name.clone(), k.columns.clone(), k.primary))
                .collect();
            ensure!(
                covered.iter().any(|(n, c, p)| n == "pk_pair"
                    && c == &vec!["owner_id".to_string(), "amount".to_string()]
                    && *p),
                "PK-a (a): the declared key is reported as the key the table is, under the name \
             `ADD CONSTRAINT` gave it: {covered:?}"
            );
            for name in ["u_key", "i_key"] {
                ensure!(
                covered.iter().any(|(n, _, p)| n == name && !*p),
                "PK-a (d): `{name}` is reported as covered by the key, not left out ({covered:?})"
            );
            }
            ensure!(
                st.covered_keys.len() == 3,
                "PK-a: exactly the key and the two declarations it covers: {covered:?}"
            );
            ensure!(
                !st.covered_keys.iter().any(|k| k.name == "u_pre"),
                "PK-a (d): a prefix of the key is not covered by it: {covered:?}"
            );
            ensure!(
            st.pending_indexes.is_empty(),
            "PK-a (a)/(d): nothing is owed for a key the table already is, or for what that key \
             serves: {:?}",
            st.pending_indexes
        );
            ensure!(
                st.failed_indexes.len() == 1 && st.failed_indexes[0].index == "u_pre",
                "PK-a: the prefix is the one refusal (the proof gate's): {:?}",
                st.failed_indexes
            );
            // (c) the pass is idempotent, and silent: three more reconciles of the same declarations
            // build nothing (CREATE TIME is the witness that no rebuild replaced the table) and log no
            // second line about a key that is already satisfied.
            let built = myf_create_time(&mut sc, "v_pair").await?;
            let snap = eng.snapshot();
            // Three drives at the reconciler, each one an event the engine must answer rather than a
            // pause: the operator saving the same script again is a write to `_lazyview`, and the
            // reload that follows it is what makes the view's declarations due again. One write per
            // reload — a burst of three would be one reload and one look — so each round waits for
            // its own, with a bound and no fixed sleep. Nothing of the test's own touches the table:
            // CREATE_TIME must still be the one the build gave it.
            for n in 1..=3u32 {
                touch_definition_again(&mut sc, "v_pair", n).await?;
                let deadline = std::time::Instant::now() + t_ready();
                loop {
                    eng.check_alive()?;
                    if eng.snapshot().since(&snap).definition_reloads >= n as u64 {
                        break;
                    }
                    ensure!(
                        std::time::Instant::now() < deadline,
                        "PK-a (c): the engine never re-read `_lazyview` after touch {n} of 3, so \
                         this save of the same declarations was never looked at"
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
            }
            // And the drift pass (`RECHECK`, engine/indexes.rs) has certainly run inside this window:
            // the claim is checked continuously, so a rebuild fails here at once instead of at the
            // end of a pause.
            let until = std::time::Instant::now() + Duration::from_secs(9);
            while std::time::Instant::now() < until {
                eng.check_alive()?;
                ensure!(
                    eng.snapshot().since(&snap).full_rebuilds == 0,
                    "PK-a (a): the reconciler rebuilt a view whose declared key the table already \
                     is: a satisfied key must cost no DDL at all"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            ensure!(
                myf_create_time(&mut sc, "v_pair").await? == built,
                "PK-a (c): a repeated reconcile replaced the table"
            );
            expect_idx(
                "PK-a",
                "v_pair",
                &myf_idx(&mut sc, "v_pair").await?,
                case.declared,
            )?;
            let log = std::fs::read_to_string(&eng.log_path)?;
            let key_lines: Vec<&str> = log
                .lines()
                .filter(|l| {
                    l.contains("v_pair") && (l.contains("PRIMARY KEY") || l.contains("primary key"))
                })
                .collect();
            let level = |l: &str, w: &str| {
                soakcheck::word(l.split_once(": ").map(|(h, _)| h).unwrap_or(l), w)
            };
            ensure!(
                key_lines.iter().all(|l| !level(l, "ERROR")),
                "PK-a (a): a key the table already is must not be an error: {key_lines:?}"
            );
            let said = key_lines.iter().filter(|l| level(l, "INFO")).count();
            ensure!(
            said <= 3,
            "PK-a (c): the satisfied key is said once per change, not once per pass over the view \
             ({said} INFO lines name it after three more touches: {key_lines:?})"
        );
            eng.stop().await
        },
    );
}

/// PK-b — the same column SET, another ORDER: the ONE rebuild the ruling allows, and the key ends
/// written as the operator wrote it. `happy · MYF (mysql, percona, mariadb) · PG: n/a (own case)`
///
/// (a) PK-a's view with the key declared in the derived order, so the first build costs nothing; (b)
/// the view is fed; (c) the operator edits the declaration in place to `(amount, owner_id)`: exactly
/// `full_rebuilds == 1` happens — the whole-table replacement through the shadow path, because a key
/// is the clustering of the table and no online clause changes it — the server's key becomes
/// `(amount, owner_id)`, no second key or `_lv_unit` appears beside it, and the rows the source took
/// during the rebuild are in the view after it (the oracle comparison, which is also what the
/// `ON DUPLICATE KEY`/`ON CONFLICT` writers must keep satisfying on a reordered key).
#[test]
fn pk_declared_in_another_order_is_the_one_rebuild() {
    scenario(
        "pk_declared_in_another_order_is_the_one_rebuild",
        |ctx| async move {
            let case = Case {
                id: "PK-b",
                tag: "lvt_pk_b",
                ddl: BP,
                view: "v_pair",
                select: SEL_PAIR,
                decls: &[
                    "ALTER TABLE v_pair ADD CONSTRAINT pk_pair PRIMARY KEY (owner_id, amount)",
                ],
                declared: &[],
                err: &[],
                pg: false,
            };
            let spec = spec_of(&case, None);
            let (db, mut eng, mut sc) = open(&ctx, case.tag, case.ddl, &spec, &[]).await?;
            check_myf(&mut eng, &mut sc, &case, "source").await?;
            ensure!(
                myf_pk(&mut sc, "v_pair").await? == ["owner_id", "amount"],
                "PK-b (a): the first build keeps the derived order"
            );
            let snap = eng.snapshot();
            // (c) the operator edits the declaration: the same SET, the other order.
            replace_definition(
                &mut sc,
                "v_pair",
                &script(
                    "v_pair",
                    SEL_PAIR,
                    &["ALTER TABLE v_pair ADD CONSTRAINT pk_pair PRIMARY KEY (amount, owner_id)"],
                ),
            )
            .await?;
            // The rows the rebuild must carry, written while it runs: the swap never blocks the writers.
            exec(&mut sc, "UPDATE items SET amount = amount + 5 WHERE id = 2").await?;
            wait_myf_pk(&mut eng, &mut sc, "PK-b", "v_pair", &["amount", "owner_id"]).await?;
            let d = eng.snapshot().since(&snap);
            ensure!(
            d.full_rebuilds == 1,
            "PK-b (b): a declared key that is the unit key in another order is exactly ONE rebuild \
             (full_rebuilds {}): not zero — the order is the whole point of the declaration — and \
             never the two of a rebuild plus a separate index change",
            d.full_rebuilds
        );
            // (c) one key, the declared order, and nothing beside it: never an
            // `ALTER … ADD PRIMARY KEY` and never a second structure (`_lv_unit` would be the plain
            // index the table gets when its rows are not the key).
            let got = myf_idx(&mut sc, "v_pair").await?;
            ensure!(
                got.iter().filter(|(_, _, u, _)| *u).count() == 1,
                "PK-b (b): the reordered key is the table's only unique structure: {got:?}"
            );
            ensure!(
                !got.iter().any(|(n, ..)| n == "pk_pair" || n == "_lv_unit"),
                "PK-b (b): the declaration built a structure of its own: {got:?}"
            );
            // `/stats` is the reconcile pass's answer, read off the table, never persisted: the pass
            // that PLANS this rebuild cannot call the key satisfied (the table does not carry it until
            // the swap), so the record of it arrives on the next drift pass. Wait for that pass, with
            // no fixed sleep — and never a stale record either: the loop only accepts the key in the
            // order the operator wrote it.
            let deadline = std::time::Instant::now() + t_ready();
            let st = loop {
                eng.check_alive()?;
                let st = eng.stats_of(&db, "v_pair")?;
                if st.covered_keys.iter().any(|k| {
                    k.primary
                        && k.name == "pk_pair"
                        && k.columns == vec!["amount".to_string(), "owner_id".to_string()]
                }) && st.pending_indexes.is_empty()
                    && st.failed_indexes.is_empty()
                {
                    break st;
                }
                ensure!(
                    std::time::Instant::now() < deadline,
                    "PK-b (b): /stats never reported the key as the operator wrote it (name, order, \
                     nothing pending, nothing refused): covered {:?}, pending {:?}, failed {:?}",
                    st.covered_keys,
                    st.pending_indexes,
                    st.failed_indexes
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            };
            ensure!(
                st.pending_indexes.is_empty() && st.failed_indexes.is_empty(),
                "PK-b: a reordered key is neither pending nor refused: {:?} / {:?}",
                st.pending_indexes,
                st.failed_indexes
            );
            // (c) the rows survived the swap and the delta still applies on the new key.
            verify(
                &ctx,
                &mut eng,
                &db,
                std::slice::from_ref(&spec),
                "PK-b (c): after the rebuild on the reordered key",
            )
            .await?;
            exec(&mut sc, "INSERT INTO items VALUES (6, 6, 1.25)").await?;
            exec(&mut sc, "DELETE FROM items WHERE id = 5").await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                std::slice::from_ref(&spec),
                "PK-b (c): inserts and deletes after the rebuild",
            )
            .await?;
            let row = settle(
                &mut eng,
                &mut sc,
                "PK-b",
                "v_pair",
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            ensure!(
                row.last_error.is_none(),
                "PK-b (c): the view reports {:?} while staying `ready` on its reordered key",
                row.last_error
            );
            // (c) and the order is stable: another look at the same declaration rebuilds nothing.
            // The touch is the operator saving the same script again — one `_lazyview` write, so the
            // engine re-reads its definitions, and that event is what the first loop waits for. The
            // second window is the live view's drift period (`RECHECK`, engine/indexes.rs): a
            // reconcile pass has certainly run inside it, and the claim is checked continuously, so a
            // rebuild that did happen fails here at once instead of at the end of a pause.
            let again = eng.snapshot();
            // The rebuild itself wrote this view's row, so `updated_at` already holds "now" and a
            // plain `SET updated_at = CURRENT_TIMESTAMP` would change nothing — no row event, no
            // reload, and a wait for a pass that never comes. See [`touch_definition_again`].
            touch_definition_again(&mut sc, "v_pair", 1).await?;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().since(&again).definition_reloads >= 1 {
                    break;
                }
                ensure!(
                    std::time::Instant::now() < deadline,
                    "PK-b (c): the engine never re-read `_lazyview` after the touch, so no pass has \
                     looked at this declaration since the rebuild"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let until = std::time::Instant::now() + Duration::from_secs(9);
            while std::time::Instant::now() < until {
                eng.check_alive()?;
                ensure!(
                    eng.snapshot().since(&again).full_rebuilds == 0,
                    "PK-b (b): a satisfied reordered key rebuilt again — the engine must read the \
                     table's key as it is, not as its unit"
                );
                tokio::time::sleep(Duration::from_millis(100)).await;
            }
            eng.stop().await
        },
    );
}

/// PK-c — a declared key over another SET than the view's unit: refused at validation, the view
/// untouched. `edge · MYF · PG: the same rule, no PG leg (the rule is target-independent)`
///
/// (a) PK-a's view with `ALTER TABLE v_pair ADD CONSTRAINT pk_bad PRIMARY KEY (total)` — `total` is a
/// column of the view, so the grammar accepts it and the ENGINE is the one that must refuse: the
/// table's rows are unique per `(owner_id, amount)`, and lazyview will not invent a key that is not the
/// one its deletes, upserts and resume check are built on; (c) one ERROR and one failed record naming
/// the constraint and the key the view really has, no rebuild (`full_rebuilds == 1`: the first build
/// and nothing more), the key still the derived one, `/stats` reporting neither a covered key nor a
/// pending one, and the view still `ready` and still maintained (owner 2026-12-01: a refused
/// declaration never takes its view down).
#[test]
fn pk_declared_over_another_set_is_refused() {
    scenario(
        "pk_declared_over_another_set_is_refused",
        |ctx| async move {
            let case = Case {
                id: "PK-c",
                tag: "lvt_pk_c",
                ddl: BP,
                view: "v_pair",
                select: SEL_PAIR,
                decls: &["ALTER TABLE v_pair ADD CONSTRAINT pk_bad PRIMARY KEY (total)"],
                declared: &[],
                err: &["unit key"],
                pg: false,
            };
            let spec = spec_of(&case, None);
            let (db, mut eng, mut sc) = open(&ctx, case.tag, case.ddl, &spec, &[]).await?;
            let snap = eng.snapshot();
            check_myf(&mut eng, &mut sc, &case, "source").await?;
            // The record is the constraint the operator wrote, not some internal name: `_lazyview_state`
            // is what they read, and one ERROR line belongs to it (both asserted by `expect_recorded`,
            // which `check_myf` ran for `case.err`).
            let rec = failed_record(&mut sc, "v_pair", "source").await?;
            ensure!(
            rec.iter().any(|f| f.index == "pk_bad"),
            "PK-c (c): the failed record must name the constraint as it was written (`pk_bad`); it \
             holds {rec:?}"
        );
            let d = eng.snapshot().since(&snap);
            ensure!(
                d.full_rebuilds <= 1,
                "PK-c (c): a refused key must not rebuild the view at all (full_rebuilds {}): the \
             statement was refused at validation, before any DDL",
                d.full_rebuilds
            );
            // (c) the view is the view it was: the derived key, no extra structure, rows maintained.
            let pk = myf_pk(&mut sc, "v_pair").await?;
            ensure!(
                pk == ["owner_id", "amount"],
                "PK-c (c): the refused declaration left the table's key alone; it reads {pk:?}"
            );
            expect_idx(
                "PK-c",
                "v_pair",
                &myf_idx(&mut sc, "v_pair").await?,
                case.declared,
            )?;
            let st = eng.stats_of(&db, "v_pair")?;
            ensure!(
                st.covered_keys.is_empty(),
                "PK-c (c): a refused key covers nothing: {:?}",
                st.covered_keys
            );
            ensure!(
                st.pending_indexes.is_empty(),
                "PK-c (c): a refused key is recorded, not owed: {:?}",
                st.pending_indexes
            );
            verify(
                &ctx,
                &mut eng,
                &db,
                std::slice::from_ref(&spec),
                "PK-c (c): the view of a refused key is still maintained",
            )
            .await?;
            exec(&mut sc, "UPDATE items SET amount = amount + 1 WHERE id = 1").await?;
            verify(
                &ctx,
                &mut eng,
                &db,
                std::slice::from_ref(&spec),
                "PK-c (c): and it still takes writes",
            )
            .await?;
            eng.stop().await
        },
    );
}

/// The same column SET in the other ORDER, on a PostgreSQL target — the plan's one claim no unit test
/// can make: that the writers' `ON CONFLICT (cols)` still finds the constraint once the key is
/// reordered. PostgreSQL matches a conflict target against an index column by column, so a target
/// left in the unit order would name no index at all on this table and every upsert of the view would
/// die with `there is no unique or exclusion constraint matching the ON CONFLICT specification`;
/// `Layout::row_key_for` answers the key's own order for that reason, and this is where the server
/// says whether that reasoning holds (`insert_sql`, src/target/postgres.rs).
///
/// (a) PK-a's view, key declared `(amount, owner_id)` from the start, plus a `UNIQUE` over the prefix
/// `(owner_id)` and one over exactly the key (rule (d) on this family too); (c) the table's
/// `indisprimary` reads `(amount, owner_id)`, the prefix is refused by the proof gate (a strict part
/// of the `GROUP BY` cover: recorded, never built; RED before the gate, which built it); then an
/// UPDATE of an existing group (the upsert path), an
/// INSERT of a new group and a DELETE, each of which the view must reach with the oracle.
const CASE_PK_PG: Case = Case {
    id: "PK-pg",
    tag: "lvt_pk_pg",
    ddl: BP,
    view: "v_pair",
    select: SEL_PAIR,
    decls: &[
        "ALTER TABLE v_pair ADD CONSTRAINT pk_pair PRIMARY KEY (amount, owner_id)",
        "ALTER TABLE v_pair ADD UNIQUE KEY u_key (amount, owner_id)",
        "ALTER TABLE v_pair ADD UNIQUE KEY u_pre (owner_id)",
    ],
    declared: &[],
    err: &[],
    pg: true,
};

#[test]
fn pg_reordered_key_writes_on_the_key_it_has() {
    scenario(
        "pg_reordered_key_writes_on_the_key_it_has",
        |ctx| async move {
            // `with_pg` borrows the context to build the leg and the closure it runs must own
            // everything it touches, so the leg logs through its own handle.
            let reporter = ctx.clone();
            with_pg(&ctx, &CASE_PK_PG, Some("pg"), &[], |client, schema, mut eng, mut sc| async move {
            let row = settle(&mut eng, &mut sc, "PK-pg", "v_pair", "pg", "ready", t_ready()).await?;
            ensure!(
                row.last_error.is_none(),
                "PK-pg (c): the build of a view whose key is declared in another order reports {:?}",
                row.last_error
            );
            // (c) the key of the table is the declaration: the SET the engine derived, the ORDER the
            // operator wrote, read by `indisprimary` (this family names it `{table}_pkey`, and after
            // the swap by the renamed engine name).
            let pk = pg_pk(&client, &schema, "v_pair").await?;
            ensure!(
                pk == ["amount", "owner_id"],
                "PK-pg (b): the table's key must be the declared (amount, owner_id); pg_index says \
                 {pk:?}"
            );
            let got = pg_idx(&client, &schema, "v_pair").await?;
            ensure!(
                !got.iter().any(|(n, ..)| n.ends_with("u_pre")),
                "PK-pg (d): the prefix UNIQUE is no set the SELECT proves, so it is never built: \
                 {got:?}"
            );
            expect_recorded(
                &mut eng,
                &mut sc,
                "PK-pg",
                "v_pair",
                "pg",
                &["u_pre"],
                &["does not prove"],
            )
            .await?;
            ensure!(
                !got.iter().any(|(n, ..)| n.ends_with("u_key")),
                "PK-pg (d): the table's own key covers `u_key`, so it must not exist: {got:?}"
            );
            ensure!(
                got.iter()
                    .filter(|(n, _, u, _)| *u && !n.ends_with("_pkey"))
                    .count()
                    == 0,
                "PK-pg (b): the key is the only unique structure: {got:?}"
            );
            // (c) the writes: an UPDATE of an existing group is the upsert, and it must conflict on
            // the key the table has. Then a new group and a delete, and the whole row set as the
            // oracle computes it — an `ON CONFLICT` that named no constraint would leave the engine
            // stuck on this statement instead.
            exec(&mut sc, "UPDATE items SET amount = amount + 5 WHERE id = 2").await?;
            exec(&mut sc, "INSERT INTO items VALUES (6, 6, 1.25)").await?;
            exec(&mut sc, "DELETE FROM items WHERE id = 5").await?;
            let want: Vec<(i32, String, i64)> = vec![
                (1, "10.50".to_string(), 1),
                (2, "25.25".to_string(), 1),
                (3, "5.00".to_string(), 1),
                (4, "7.75".to_string(), 1),
                (6, "1.25".to_string(), 1),
            ];
            let sql = format!(
                "SELECT owner_id, amount::text, total FROM \"{}\".\"v_pair\" \
                 ORDER BY owner_id, amount",
                schema
            );
            let deadline = std::time::Instant::now() + t_ready();
            let got = loop {
                eng.check_alive()?;
                let rows = client
                    .query(sql.as_str(), &[])
                    .await
                    .with_context(|| format!("reading the view's rows from {schema}.v_pair"))?;
                let got: Vec<(i32, String, i64)> = rows
                    .iter()
                    .map(|r| (r.get(0), r.get(1), r.get(2)))
                    .collect();
                if got == want {
                    break got;
                }
                ensure!(
                    std::time::Instant::now() < deadline,
                    "PK-pg (c): the reordered key never took the writes: the view holds {got:?}, \
                     the oracle says {want:?} — an `ON CONFLICT` over the wrong column order names no \
                     constraint at all, and the engine's own error is in its log"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            let row = settle(&mut eng, &mut sc, "PK-pg", "v_pair", "pg", "ready", t_ready()).await?;
            ensure!(
                row.last_error.is_none(),
                "PK-pg (c): the view reports {:?} after writing to its reordered key",
                row.last_error
            );
            reporter.log(format!("PK-pg (c): {got:?} on the key (amount, owner_id)"));
            Ok(())
        })
        .await
        },
    );
}

// ---------------------------------------------------------------------------------------------
// THE INDEX MODEL (owner, 2026-12-04): a view table carries three kinds of index — the engine's
// own keys, the indexes the definition declares, and the indexes a person made by hand. lazyview
// reconciles the first two and leaves the third alone: it never drops a hand-made index, never
// logs one, and carries one across a rebuild, because the swap puts a NEW table where the
// operator's index stood. "Zero declarations" is not a case of its own: an empty declared set is a
// state like any other, and the pass that is silent for it is the same pass that brings back an
// index the operator dropped and drops one the definition stopped declaring. All of it is ONE
// routine (`src/engine/reconcile.rs`), and its periodic form asks a TARGET once per period — one
// catalog read covering every view routed at it.
// ---------------------------------------------------------------------------------------------

/// The lines of the engine log that REPORT `needle`: an ERROR or a WARN naming it, read off the
/// line's head the way [`failed_error_lines`] reads a level (an INFO line quoting a statement, or a
/// DEBUG line of the DDL the pass sent, is the engine doing its work, not saying anything about the
/// index). This is the silence oracle of the index model's third kind: a hand-made index is normal,
/// the operator's own, and the engine never reports it.
fn reported_lines(log: &std::path::Path, needle: &str) -> Result<Vec<String>> {
    Ok(std::fs::read_to_string(log)?
        .lines()
        .filter(|l| l.contains(needle))
        .filter(|l| {
            let (head, _) = l.split_once(": ").unwrap_or((l, ""));
            soakcheck::word(head, "ERROR") || soakcheck::word(head, "WARN")
        })
        .map(str::to_string)
        .collect())
}

/// The ERROR lines of the engine log that say a carried hand-made index the target refused — the
/// count #627's cases hold at ONE (owner 2026-12-04: a hand-made index the new table cannot take is
/// one `ERROR`, said once and then forgotten). Counted the way [`failed_error_lines`] counts the
/// ERROR of a refused declaration, and NOT with [`reported_lines`]: the write path has its own line
/// about the same values (the operator's own duplicate row cannot be applied to the target while the
/// operator's own `UNIQUE` is on it), which is one `WARN` of a different subject and not a second
/// refusal of the carry.
fn carried_error_lines(log: &std::path::Path, index: &str) -> Result<Vec<String>> {
    let needle = format!("hand-made index `{index}`");
    Ok(std::fs::read_to_string(log)?
        .lines()
        .filter(|l| l.contains(&needle))
        .filter(|l| {
            let (head, _) = l.split_once(": ").unwrap_or((l, ""));
            soakcheck::word(head, "ERROR")
        })
        .map(str::to_string)
        .collect())
}

/// Every line of the engine's log that names `needle`, at ANY level — for the cases whose contract is
/// "exactly one line, and it is this one", where the ERROR/WARN filter of [`reported_lines`] would
/// read as silence and call it a pass.
fn said_lines(log: &std::path::Path, needle: &str) -> Result<Vec<String>> {
    Ok(std::fs::read_to_string(log)?
        .lines()
        .filter(|l| l.contains(needle))
        .map(str::to_string)
        .collect())
}

/// How many tables the engine has swapped under `view`'s name so far — its own statement of the
/// fact (`info!(view, targets, "live")`, `src/engine/build.rs` at the end of `finish_next`, which
/// the rename precedes). A rebuild test waits on THIS, not on a counter or a clock:
/// `Metrics::full_rebuilds` counts a build when it **starts** (`Engine::start_next`,
/// src/engine/build.rs), so it is
/// true while the OLD table is still the one being served, and
/// `information_schema.TABLES.CREATE_TIME` resolves only to a second, so a swap that lands in the
/// same second as the table it replaced reads as "no rebuild happened" (a rebuild of this fixture
/// fills and indexes the shadow in ~0.3 s). A line the engine wrote after the rename is wrong about
/// neither.
fn myf_swaps(log: &std::path::Path, view: &str) -> Result<usize> {
    let needle = format!("lazyview::engine::build: live view={view} targets=");
    Ok(std::fs::read_to_string(log)?
        .lines()
        .filter(|l| l.contains(needle.as_str()))
        .count())
}

/// Waits (bounded, 50 ms polls) until the MySQL-family table `table` carries NONE of `gone` — the
/// witness of the drop a declaration the definition removed owes its table. A set that never
/// shrinks fails at `budget` with what the table still holds, so this is the convergence condition
/// itself and not a window of time.
async fn myf_wait_no_idx(
    eng: &mut Engine,
    c: &mut Conn,
    case: &str,
    table: &str,
    gone: &[&str],
    budget: Duration,
) -> Result<Vec<Idx>> {
    let deadline = std::time::Instant::now() + budget;
    loop {
        eng.check_alive()?;
        let got = myf_idx(c, table).await?;
        if gone.iter().all(|g| !got.iter().any(|(n, ..)| n == g)) {
            return Ok(got);
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{case} (c): `{table}` still carries {} after {budget:?} — the definition stopped \
             declaring them, lazyview built them, and the pass that owes this table its drop has \
             not delivered it; the table carries {got:?}",
            gone.iter()
                .map(|g| format!("`{g}`"))
                .collect::<Vec<_>>()
                .join(", "),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

/// H1's view, for the cases below that change the table by hand rather than by definition. The
/// name is the one the (a) scripts use, so the corpus, the oracle and the engine's record all agree.
const IM_VIEW: &str = "item_totals";
const IM_DECL: &str = "CREATE INDEX i_total ON item_totals (total)";

/// The (a) script of the index-model cases: H1's view with `i_total` declared.
fn im_case(tag: &'static str, decls: &'static [&'static str]) -> &'static Case {
    Box::leak(Box::new(Case {
        id: tag,
        tag,
        ddl: B,
        view: IM_VIEW,
        select: SEL_TOTALS,
        decls,
        declared: if decls.is_empty() {
            &[]
        } else {
            own_decls(vec![decl("i_total", &["total"])])
        },
        err: &[],
        pg: false,
    }))
}

/// The index model, kind 3: an index the operator made by hand survives everything the engine does
/// — the live recheck, a start, and a rebuild that swaps in a new table — and is never mentioned in
/// the log. `edge · MYF`
/// **No second PostgreSQL leg here (pg-parity row 2, 2026-12-13): this script is already run on
/// that
/// target, by the two cases that own its halves.** The survival of an operator's index across the
/// live
/// pass and across a rebuild — with the catalog's own name for the declaration dropped by hand,
/// since a
/// PG name depends on the other views of the schema — is
/// `idx_hand_made_survives_recheck_start_and_rebuild_pg_target`, which waits on the swap by the
/// live
/// relation's OID and then reads the carried index back. The survival across **a start** — the
/// half this
/// case adds over that one — is now the (c) PG of
/// `idx_dropped_declared_index_returns_during_the_recheck_and_at_a_start`, which holds a hand-made
/// `hm_n` on the target through the live pass, the hand drop of the declared index, and a restarted
/// engine, and asserts the log never names it. Writing a third copy of the same script here would
/// add
/// lines to the `PG-LEG` count and nothing to what is proven.
/// (a) H1's script; then by hand on the view table `CREATE INDEX hm_n ON item_totals (n)`, and (to
/// pin that the pass really ran and completed) `DROP INDEX i_total` by hand too; (b) corpus `B`;
/// (c) the declared index comes back, `hm_n` is still there with its own columns, the view's rows
/// are the oracle's across all of it, and no line of the log names `hm_n` — before or after a
/// restart, before or after a rebuild.
#[test]
fn idx_hand_made_survives_recheck_start_and_rebuild() {
    scenario(
        "idx_hand_made_survives_recheck_start_and_rebuild",
        |ctx| async move {
            let case = im_case("lvt_im_hm", &[IM_DECL]);
            let (db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            check_myf(&mut eng, &mut sc, case, "source").await?;
            // (a) the operator's own index, and a hand drop of the declared one — the pair is what
            // proves the recheck ran: the declared index returning is its doing.
            exec(&mut sc, "CREATE INDEX hm_n ON item_totals (n)").await?;
            exec(&mut sc, "DROP INDEX i_total ON item_totals").await?;
            let got = myf_wait_idx(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                &["i_total", "hm_n"],
                t_ready(),
            )
            .await?;
            expect_idx(case.id, IM_VIEW, &got, case.declared)?;
            let said = reported_lines(&eng.log_path, "hm_n")?;
            ensure!(
                said.is_empty(),
                "{} (c): a hand-made index is kind 3 — normal, the operator's, never reported. The \
                 engine said: {said:?}",
                case.id,
            );
            // (c) a start: the same index is still there, and the resume still says nothing about it
            // (the resume is one of the four triggers, and the one that used to rebuild the view to
            // erase an index it had not made).
            eng.stop().await?;
            let mut eng = ctx.start_engine(&db, &[])?;
            let got = myf_wait_idx(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                &["i_total", "hm_n"],
                t_ready(),
            )
            .await?;
            expect_idx(case.id, IM_VIEW, &got, case.declared)?;
            let said = reported_lines(&eng.log_path, "hm_n")?;
            ensure!(
                said.is_empty(),
                "{} (c): the start reported the operator's index: {said:?}",
                case.id,
            );
            // (c) a rebuild: the swap puts a NEW table in place, so carrying `hm_n` onto it is the
            // engine's job ("automagically", owner). The trigger is a source column the view reads
            // changing type — the same one `tests/regressions/availability.rs:496-510` pins as a
            // rebuild — so the definition, and with it the operator's index, is untouched.
            //
            // What is waited for is the SWAP, not a build: the witness is the line the engine writes
            // after it renamed the new table under the view's name ([`myf_swaps`]).
            // `Metrics::full_rebuilds` counts a build when it STARTS (`Engine::start_next`, src/engine/build.rs) and
            // would let this loop break on a rebuild whose old table is still the one being served
            // (measured: the rows were then read from the table before the carried indexes and the new
            // columns were on it), and `CREATE_TIME` resolves to a second, so a swap that lands in the
            // same second as the table it replaced would read as no swap at all; it is reported here
            // only so a failure says what the live table is.
            let swapped = myf_swaps(&eng.log_path, IM_VIEW)?;
            let created = myf_create_time(&mut sc, IM_VIEW).await?;
            exec(&mut sc, "ALTER TABLE items MODIFY amount DOUBLE NOT NULL").await?;
            exec(&mut sc, "INSERT INTO items VALUES (9, 4, 3.25)").await?;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                let got = myf_idx(&mut sc, IM_VIEW).await?;
                if myf_swaps(&eng.log_path, IM_VIEW)? > swapped
                    && got.iter().any(|(n, ..)| n == "hm_n")
                    && got.iter().any(|(n, ..)| n == "i_total")
                {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): the rebuild did not carry the operator's index onto the table it \
                     swapped in (the engine has said it swapped {} table(s) under this name, it had \
                     said {swapped}; the live table was created at {created:?} and it carries \
                     {got:?})",
                    case.id,
                    myf_swaps(&eng.log_path, IM_VIEW)?,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            println!(
                "MEASURED {} (c): the swap put a NEW table under {IM_VIEW} (the one it replaced was \
                 created {created:?}) and it carries {:?}",
                case.id,
                myf_idx(&mut sc, IM_VIEW).await?,
            );
            let said = reported_lines(&eng.log_path, "hm_n")?;
            ensure!(
                said.is_empty(),
                "{} (c): the rebuild reported the index it carried: {said:?}",
                case.id,
            );
            // (c) the rows are the oracle's whatever path the indexes rode.
            let got = rows(
                &mut sc,
                &format!("SELECT owner_id, total, n FROM {IM_VIEW} ORDER BY owner_id"),
            )
            .await?;
            let want = rows(
                &mut sc,
                "SELECT owner_id, SUM(amount), COUNT(*) FROM items GROUP BY owner_id ORDER BY owner_id",
            )
            .await?;
            ensure!(
                got == want,
                "{} (c): the view does not match its oracle: {got:?} vs {want:?}",
                case.id,
            );
            eng.stop().await
        },
    );
}

/// The same case on a PostgreSQL TARGET (owner: the model is one model, and the PostgreSQL swap is
/// the one place a hand-made index cannot ride the shadow table — its index names are schema-wide
/// while the live table is still there, so the pass after the swap creates it). `edge · PG target`
/// (a) H1's script, materialized on `pg`; then by hand: `DROP INDEX <schema>.i_total` (the physical
/// name of the declaration) and `CREATE INDEX hm_n ON <schema>.item_totals (n)`; (c) the declared
/// index returns, `hm_n` survives the live pass, a start and a rebuild, and nothing says a word
/// about it.
#[test]
fn idx_hand_made_survives_recheck_start_and_rebuild_pg_target() {
    scenario(
        "idx_hand_made_survives_recheck_start_and_rebuild_pg_target",
        |ctx| async move {
            let case = im_case("lvt_im_hm_pg", &[IM_DECL]);
            let id = case.id;
            let declared = case.declared;
            with_pg(&ctx, case, Some("pg"), &[], move |client, schema, mut eng, mut sc| async move {
                settle(&mut eng, &mut sc, id, IM_VIEW, "pg", "ready", t_ready()).await?;
                // The name a declaration physically carries on PostgreSQL depends on the other
                // views of its schema (E7: `{view}_{name}` only when the name is shared), so this
                // leg asks the catalog which name the index really has instead of guessing one. Its
                // `have` is written in terms of columns and of what the engine owns, never of a
                // name this leg cannot know in advance.
                let over = |n: &str, cols: &[String], want: &[&str]| -> bool {
                    cols.iter().map(|c| c.as_str()).eq(want.iter().copied()) && !engine_key(n)
                };
                let got = pg_wait_idx_where(&mut eng, &client, id, &schema, IM_VIEW, t_ready(),
                    |got| got.iter().any(|(n, c, ..)| over(n, c, &["total"])))
                    .await?;
                expect_idx(id, IM_VIEW, &got, declared)?;
                let owed_name = got
                    .iter()
                    .find(|(n, c, ..)| over(n, c, &["total"]))
                    .map(|(n, ..)| n.clone())
                    .context("no index over `total` for the operator to drop")?;
                // (a) by hand, in the target's own schema.
                client
                    .batch_execute(&format!(
                        "DROP INDEX \"{schema}\".\"{owed_name}\"; CREATE INDEX hm_n ON \"{schema}\".\
                         \"{IM_VIEW}\" (n)"
                    ))
                    .await
                    .with_context(|| format!("the hand edits on {schema}.{IM_VIEW}"))?;
                // (c) the declared one comes back and the operator's own is still there.
                pg_wait_idx_where(&mut eng, &client, id, &schema, IM_VIEW, t_ready(),
                    |got| {
                        got.iter().any(|(n, c, ..)| over(n, c, &["total"]))
                            && got
                                .iter()
                                .any(|(n, c, ..)| n == "hm_n" && over(n, c, &["n"]))
                    })
                    .await?;
                let said = reported_lines(&eng.log_path, "hm_n")?;
                ensure!(
                    said.is_empty(),
                    "{id} (c): the PostgreSQL pass reported the operator's index: {said:?}",
                );
                // (c) and a rebuild: on PostgreSQL the shadow table cannot hold the operator's index
                // while the live one still owns its name (names are schema-wide), so the pass that
                // runs after the swap must create it. The trigger is a source column the view reads
                // changing type, which leaves the definition — and the index — alone.
                //
                // The wait is on the swap itself (`pg_table_oid`: the rename at
                // src/target/postgres.rs:400-404 gives the live name a new relation), not on
                // `Metrics::full_rebuilds`, which counts a build when it STARTS
                // (`Engine::start_next`, src/engine/build.rs) and so moves while the old table is still served.
                let swapped = pg_table_oid(&client, &schema, IM_VIEW).await?;
                exec(&mut sc, "ALTER TABLE items MODIFY amount DOUBLE NOT NULL").await?;
                exec(&mut sc, "INSERT INTO items VALUES (9, 4, 3.25)").await?;
                let deadline = std::time::Instant::now() + t_ready();
                loop {
                    eng.check_alive()?;
                    let now = pg_table_oid(&client, &schema, IM_VIEW).await?;
                    let got = pg_idx(&client, &schema, IM_VIEW).await?;
                    if now != swapped
                        && got.iter().any(|(n, c, ..)| over(n, c, &["n"]))
                        && got.iter().any(|(n, c, ..)| over(n, c, &["total"]))
                    {
                        break;
                    }
                    ensure!(
                        std::time::Instant::now() <= deadline,
                        "{id} (c): the rebuild did not carry the operator's index onto the table it \
                         swapped in (the live name points at {now}, it pointed at {swapped}, and it \
                         carries {got:?})",
                    );
                    tokio::time::sleep(Duration::from_millis(50)).await;
                }
                println!(
                    "MEASURED {id} (c): the swap gave the live name a new relation ({swapped} → \
                     {}) and it carries {:?}",
                    pg_table_oid(&client, &schema, IM_VIEW).await?,
                    pg_idx(&client, &schema, IM_VIEW).await?,
                );
                let said = reported_lines(&eng.log_path, "hm_n")?;
                ensure!(
                    said.is_empty(),
                    "{id} (c): the rebuild reported the index it carried: {said:?}",
                );
                eng.stop().await
            })
            .await
        },
    );
}

/// The carry is a RECORD, not a memory, and this is the case that says so. A PostgreSQL rebuild
/// cannot name the operator's index while the live table still owns the name (names are schema-wide),
/// so it defers creating them to the online pass that runs AFTER the swap — which leaves a window in
/// which the only copy of an operator's key is in this process's RAM. Kill the engine there and the
/// index left with the old table: the table that named its columns is dropped by the swap, no
/// declaration mentions it, and kind 3 is by design invisible, so nothing would ever have said so.
/// `edge · PG target`
/// (a) H1's script materialized on `pg`, ready; the engine is stopped and the state row carries what
/// a swap leaves behind when the process dies before the pass — `carry_indexes`, in the form
/// [`crate::meta::render_carry_indexes`] writes it; (c) a start reads the record back, says ONE line
/// naming what the last run owed, the online pass creates the index over the columns the record says,
/// and the record is cleared behind it — so the operator dropping that index by hand afterwards is not
/// overruled by the next start.
#[test]
fn idx_a_carry_the_dead_engine_owed_is_created_by_the_next_start() {
    scenario(
        "idx_a_carry_the_dead_engine_owed_is_created_by_the_next_start",
        |ctx| async move {
            let case = im_case("lvt_im_carryrow", &[IM_DECL]);
            let id = case.id;
            let Some(server) = pg::pg_target_or_note(&ctx, case.id, "indexes (postgres target)")
            else {
                return Ok(());
            };
            pg::leg_ran(&ctx.test, case.id, &server);
            let pgdb = pg::new_pg_db(&server, case.tag).await?;
            let spec = spec_of(case, Some("pg"));
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let ov: Vec<(&str, &str)> = ov_refs(&env).iter().map(|(a, b)| (*a, *b)).collect();
            let (db, mut eng, mut sc) = open(&ctx, case.tag, case.ddl, &spec, &ov).await?;
            let client = pg::connect(&pgdb.dsn).await?;
            let schema = pgdb.schema.clone();
            settle(&mut eng, &mut sc, id, IM_VIEW, "pg", "ready", t_ready()).await?;
            // (a) The engine dies in the window. Stopping it here is not a stand-in for the crash:
            // everything the record has to survive is in the state row at this point, and the new
            // engine starts with no memory of any rebuild.
            eng.stop().await?;
            exec(
                &mut sc,
                "UPDATE `_lazyview_state` SET `carry_indexes` = \
                 '[{\"index\":\"hm_carry\",\"columns\":[\"n\"],\"parts\":[null],\"unique\":false,\
                 \"fulltext\":false}]' \
                 WHERE `name` = 'item_totals' AND `target` = 'pg'",
            )
            .await?;
            // `COALESCE(…, '')`, the way this file reads the other nullable JSON columns: a NULL is
            // the record's cleared state and `typed_first` must not choke on it, while NO ROW at all is
            // a different failure — no state row to hold the record — and stays `None`.
            let read_record = || {
                "SELECT COALESCE(CAST(`carry_indexes` AS CHAR), '') FROM `_lazyview_state` \
                 WHERE `name` = 'item_totals' AND `target` = 'pg'"
                    .to_string()
            };
            let wrote: Option<String> = typed_first(&mut sc, read_record()).await?;
            ensure!(
                wrote.as_deref().is_some_and(|w| !w.is_empty()),
                "{id} (a): the UPDATE hit no state row or wrote nothing ({wrote:?}), so the case \
                 would prove nothing (no `ready` row for `item_totals`/`pg` to carry the record)"
            );
            // (c) The next start is a different process with no idea what the last one planned.
            let mut eng = ctx.start_engine(&db, &ov)?;
            let got =
                pg_wait_idx_where(&mut eng, &client, id, &schema, IM_VIEW, t_ready(), |got| {
                    got.iter().any(|(n, c, _, _)| {
                        n == "hm_carry" && c.iter().map(String::as_str).eq(["n"]) && !engine_key(n)
                    })
                })
                .await?;
            println!(
                "MEASURED {id} (c): a start armed by _lazyview_state.carry_indexes put {:?} on \
                 {schema}.{IM_VIEW}",
                got.iter()
                    .map(|(n, c, u, k)| (n.clone(), c.clone(), *u, k.clone()))
                    .collect::<Vec<_>>(),
            );
            // (c) the record is spent behind it, which is what keeps kind 3 ordinary: an operator who
            // drops this index by hand must not have it back at the next start. Read on a wait, not
            // once: the witness above is the PostgreSQL catalog and this row is a MySQL write, and the
            // pass puts the index on the table BEFORE it rewrites the row, so a single read here can
            // land in between and call a pass a failure.
            let mut left: Option<String>;
            let until = std::time::Instant::now() + t_ready();
            loop {
                left = typed_first(&mut sc, read_record()).await?;
                if left.as_deref() == Some("") {
                    break;
                }
                if std::time::Instant::now() > until {
                    bail!(
                        "{id} (c): the pass created the carried index but left the record \
                         ({left:?}), so every later start would owe the operator's index again"
                    );
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            println!(
                "MEASURED {id} (c): the online pass created the carried index the dead run owed and \
                 cleared `_lazyview_state.carry_indexes` behind it"
            );
            // (c) ONE line said about it at the start, and not one ERROR or WARN: an index the
            // operator owns is never a failure of the view.
            let said = said_lines(&eng.log_path, "carry_indexes")?;
            ensure!(
                said.len() == 1 && said[0].contains("hm_carry"),
                "{id} (c): a carry the last run left is ONE line at the start, it is {said:?}"
            );
            let said = reported_lines(&eng.log_path, "hm_carry")?;
            ensure!(
                said.is_empty(),
                "{id} (c): the engine reported the operator's own index as a problem: {said:?}"
            );
            // (c) and the view itself is ordinary: ready, serving its oracle's rows.
            settle(&mut eng, &mut sc, id, IM_VIEW, "pg", "ready", t_ready()).await?;
            eng.stop().await?;
            let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
            Ok(())
        },
    );
}

/// The second view of the #624 case: a view of its own table on the same PostgreSQL target, whose
/// declared index is the statement the case's gate holds, so that the pass's turn stays open while
/// the first view rebuilds.
const GATE_VIEW: &str = "ent_names";

/// Whether the index set `got` holds a valid index `name` whose key is exactly `cols`.
fn has_valid(got: &[Idx], name: &str, cols: &[&str]) -> bool {
    got.iter().any(|(n, c, _, k)| {
        n == name && k != "INVALID" && c.iter().map(String::as_str).eq(cols.iter().copied())
    })
}

/// `_lazyview_state.carry_indexes` of `view` on `target` as text: `Some("")` is the cleared record,
/// `None` no state row at all.
async fn carry_record(c: &mut Conn, view: &str, target: &str) -> Result<Option<String>> {
    typed_first(
        c,
        format!(
            "SELECT COALESCE(CAST(`carry_indexes` AS CHAR), '') FROM `_lazyview_state` \
             WHERE `name` = {} AND `target` = {}",
            q(view),
            q(target)
        ),
    )
    .await
}

/// The lock requests on `schema`.`table` the server has not granted: the witness that a statement
/// is held by a case's gate, rather than merely not having run yet.
async fn pg_lock_waiters(client: &Client, schema: &str, table: &str) -> Result<i64> {
    let row = client
        .query_one(
            "SELECT count(*) FROM pg_locks l JOIN pg_class c ON c.oid = l.relation \
             JOIN pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relname = $2 AND NOT l.granted",
            &[&schema, &table],
        )
        .await
        .with_context(|| format!("the lock waiters of {schema}.{table} (pg_locks)"))?;
    Ok(row.get(0))
}

/// What the engine's record says it built on `pg` for `view` (`/stats` `built_indexes`).
fn built_on_pg(eng: &Engine, schema: &str, view: &str) -> Vec<String> {
    stats_in(eng, schema, view)
        .map(|s| {
            s.built_indexes
                .iter()
                .filter(|b| b.target == "pg")
                .map(|b| b.index.clone())
                .collect()
        })
        .unwrap_or_default()
}

/// #624, the interleaving itself — held open by a gate, not hoped for. The record of a declared
/// index lazyview built is written when the pass that built it is FOLDED, and a rebuild reads the
/// old table's hand-made indexes against the record as it was when the rebuild STARTED: a rebuild
/// that starts between the two carried the view's own declared index as the operator's. On
/// PostgreSQL the pass after the swap then asked for the same name twice (once declared, once
/// carried), the server refused the second `CREATE INDEX CONCURRENTLY` with 42P07, the refusal's
/// cleanup dropped the index the first had just built, and the refused carry stayed armed — so every
/// recheck repeated it and the declared index never stayed (CI run 47748802351: "converged the
/// declared indexes online" every 8 s for 180 s, the table never carrying `i_total`).
/// `edge · PG target`
/// (a) H1's script and a second view `ent_names` on `pg`, both ready; the gate: a transaction that
/// holds `SHARE UPDATE EXCLUSIVE` on `ent_names`; ONE definition change gives `item_totals` a new
/// declaration `i_cnt` and `ent_names` one of its own, so one turn of the pass serves both —
/// `item_totals` first (definition order) builds `i_cnt`, then `ent_names`' statement waits behind
/// the gate and the turn's report, the fold that records `i_cnt` as built, waits with it; then a
/// source column type change rebuilds `item_totals`, and the gate opens once the swap is done;
/// (c) the swapped-in table carries `i_total` and `i_cnt`, the carry record is spent, the built
/// record names both, and two more rechecks leave it so.
#[test]
fn idx_a_rebuild_during_a_pass_keeps_the_declared_index_pg_target() {
    scenario(
        "idx_a_rebuild_during_a_pass_keeps_the_declared_index_pg_target",
        |ctx| async move {
            let case = im_case("lvt_im_midpass_pg", &[IM_DECL]);
            let Some(server) = pg::pg_target_or_note(&ctx, case.id, "indexes (postgres target)")
            else {
                return Ok(());
            };
            pg::leg_ran(&ctx.test, case.id, &server);
            let pgdb = pg::new_pg_db(&server, case.tag).await?;
            let r = rebuild_during_a_pass(&ctx, case, &pgdb).await;
            let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
            r
        },
    );
}

async fn rebuild_during_a_pass(ctx: &Arc<Ctx>, case: &'static Case, pgdb: &pg::PgDb) -> Result<()> {
    let id = case.id;
    let env = target_env(&[("pg", &pgdb.dsn)]);
    let mut ov: Vec<(&str, &str)> = ov_refs(&env).iter().map(|(a, b)| (*a, *b)).collect();
    // The gated statement waits for its table lock up to the session's `lock_timeout`, which is this
    // hook: the case opens the gate itself, and the hook only bounds a case that dies holding it.
    ov.push(("LAZYVIEW_TEST_LOCK_WAIT_S", "600"));
    let db = ctx.new_db(case.tag).await?;
    let mut sc = db.conn().await?;
    exec_all(&mut sc, case.ddl).await?;
    ensure_lazyview_table(&mut sc).await?;
    let mut gate_view = ViewSpec::new(GATE_VIEW, Kind::Incremental, SEL_NAMES);
    gate_view.definition = script(GATE_VIEW, SEL_NAMES, &[]);
    // `item_totals` first: a target's jobs are queued in definition order, so its statement runs
    // before the gated one in the turn they share.
    let ids = add_views(
        &mut sc,
        &[spec_of(case, Some("pg")), gate_view.with_targets("pg")],
    )
    .await?;
    let (view_id, gate_id) = (ids[IM_VIEW], ids[GATE_VIEW]);
    let mut eng = ctx.start_engine(&db, &ov)?;
    let client = pg::connect(&pgdb.dsn).await?;
    let schema = pgdb.schema.clone();
    let my = scalar(&mut sc, "SELECT DATABASE()")
        .await?
        .unwrap_or_default();
    settle(&mut eng, &mut sc, id, IM_VIEW, "pg", "ready", t_ready()).await?;
    settle(&mut eng, &mut sc, id, GATE_VIEW, "pg", "ready", t_ready()).await?;
    // The starting point: the table carries the declaration and the record says lazyview built it.
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        let got = pg_idx(&client, &schema, IM_VIEW).await?;
        let rec = built_on_pg(&eng, &my, IM_VIEW);
        if has_valid(&got, "i_total", &["total"]) && rec == ["i_total"] {
            break;
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{id} (a): `{IM_VIEW}` never settled on its declared index: it carries {got:?}, the \
             built record is {rec:?}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // (a) the gate: nothing the engine does to `ent_names` waits on it except the pass's own
    // `CREATE INDEX CONCURRENTLY` (writers take ROW EXCLUSIVE, readers ACCESS SHARE; neither
    // conflicts with SHARE UPDATE EXCLUSIVE, which conflicts with itself).
    let gate = pg::connect(&pgdb.dsn).await?;
    gate.batch_execute(&format!(
        "BEGIN; LOCK TABLE \"{schema}\".\"{GATE_VIEW}\" IN SHARE UPDATE EXCLUSIVE MODE"
    ))
    .await
    .context("taking the gate on ent_names")?;
    // (a) ONE definition change for both views: one reload arms both passes at once, so one turn of
    // the target serves both jobs.
    exec(&mut sc, "START TRANSACTION").await?;
    for (def, stmt) in [
        (view_id, "CREATE INDEX i_cnt ON item_totals (n)"),
        (gate_id, "CREATE INDEX i_name ON ent_names (name)"),
    ] {
        exec(
            &mut sc,
            &format!(
                "UPDATE _lazyview SET definition = CONCAT(definition, '; ', {}) WHERE id = {def}",
                q(stmt)
            ),
        )
        .await?;
    }
    exec(&mut sc, "COMMIT").await?;
    // The shape #624 needs, witnessed: `i_cnt` is on the table, and the turn that built it is still
    // out — its next statement waits behind the gate, so its report (the fold that records `i_cnt`
    // as built) cannot have been taken.
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        let got = pg_idx(&client, &schema, IM_VIEW).await?;
        let waiting = pg_lock_waiters(&client, &schema, GATE_VIEW).await?;
        if has_valid(&got, "i_cnt", &["n"]) && waiting > 0 {
            break;
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{id} (a): the pass never reached the shape the case needs — `{IM_VIEW}` carrying \
             `i_cnt` ({got:?}) while the turn that built it waits behind the gate on \
             `{GATE_VIEW}` ({waiting} lock request(s) waiting)"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let rec = built_on_pg(&eng, &my, IM_VIEW);
    ensure!(
        !rec.iter().any(|b| b == "i_cnt"),
        "{id} (a): the record names `i_cnt` while the turn that built it is still out ({rec:?}): \
         the case would not reproduce the interleaving"
    );
    // (a) the rebuild, started and swapped while the record lags the table.
    let swapped = pg_table_oid(&client, &schema, IM_VIEW).await?;
    exec(&mut sc, "ALTER TABLE items MODIFY amount DOUBLE NOT NULL").await?;
    exec(&mut sc, "INSERT INTO items VALUES (9, 4, 3.25)").await?;
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        if pg_table_oid(&client, &schema, IM_VIEW).await? != swapped {
            break;
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{id} (a): the rebuild of `{IM_VIEW}` never swapped (the live name still points at \
             {swapped})"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    ensure!(
        pg_lock_waiters(&client, &schema, GATE_VIEW).await? > 0,
        "{id} (a): the gated statement stopped waiting before the swap: the turn was not held \
         across it"
    );
    gate.batch_execute("COMMIT")
        .await
        .context("opening the gate")?;
    // (c) the swapped-in table converges: every declared index on it, nothing owed, the record whole.
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        let got = pg_idx(&client, &schema, IM_VIEW).await?;
        let carry = carry_record(&mut sc, IM_VIEW, "pg").await?;
        let rec = built_on_pg(&eng, &my, IM_VIEW);
        if has_valid(&got, "i_total", &["total"])
            && has_valid(&got, "i_cnt", &["n"])
            && carry.as_deref() == Some("")
            && rec == ["i_cnt", "i_total"]
        {
            break;
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{id} (c): a rebuild that started while the pass that built `i_cnt` was still out \
             must leave every declared index on the table it swaps in and owe nothing: the table \
             carries {got:?}, `carry_indexes` is {carry:?}, the built record is {rec:?} (a \
             declared index carried as the operator's is the #624 loop: the pass creates it, asks \
             for the same name again as a carry, PostgreSQL refuses that with 42P07, the refusal's \
             cleanup drops the first, and the refused carry keeps the loop armed)"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // (c) and it stays so: two more rechecks of the target, witnessed by their catalog reads.
    let base = eng.snapshot().index_catalog_reads;
    let deadline = std::time::Instant::now() + t_ready();
    loop {
        eng.check_alive()?;
        if eng.snapshot().index_catalog_reads >= base + 2 {
            break;
        }
        ensure!(
            std::time::Instant::now() <= deadline,
            "{id} (c): the periodic pass did not run twice more to be measured against"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    let got = pg_idx(&client, &schema, IM_VIEW).await?;
    let carry = carry_record(&mut sc, IM_VIEW, "pg").await?;
    ensure!(
        has_valid(&got, "i_total", &["total"])
            && has_valid(&got, "i_cnt", &["n"])
            && carry.as_deref() == Some(""),
        "{id} (c): two rechecks later the table carries {got:?} and `carry_indexes` is {carry:?}"
    );
    let theirs = pg_idx(&client, &schema, GATE_VIEW).await?;
    ensure!(
        has_valid(&theirs, "i_name", &["name"]),
        "{id} (c): the gated view's own declaration never landed once the gate opened: {theirs:?}"
    );
    let said = reported_lines(&eng.log_path, "i_cnt")?;
    ensure!(
        said.is_empty(),
        "{id} (c): a declared index the pass built is no failure of anything: {said:?}"
    );
    eng.stop().await
}

/// #624's record, as a deployment that hit it holds it: the swap wrote the declared index into
/// `_lazyview_state.carry_indexes` as the operator's, and the next start arms its pass from that row.
/// The pass after a restart must give the name to the declaration — one index, built once, and the
/// carry spent — instead of the create / create-again / 42P07 / drop loop that kept the view
/// without it. `edge · PG target`
/// (a) H1's script on `pg`, ready; the engine stopped; `i_total` dropped by hand and the state row's
/// `carry_indexes` set to the record the #624 swap wrote (`i_total` over `total`); (b) corpus `B`;
/// (c) the start puts `i_total` back, the carry record is cleared, nothing is recorded failed, and
/// two more rechecks leave it so.
#[test]
fn idx_a_carry_naming_a_declared_index_never_costs_the_view_it_pg_target() {
    scenario(
        "idx_a_carry_naming_a_declared_index_never_costs_the_view_it_pg_target",
        |ctx| async move {
            let case = im_case("lvt_im_carrydecl_pg", &[IM_DECL]);
            let id = case.id;
            let Some(server) = pg::pg_target_or_note(&ctx, case.id, "indexes (postgres target)")
            else {
                return Ok(());
            };
            pg::leg_ran(&ctx.test, id, &server);
            let pgdb = pg::new_pg_db(&server, case.tag).await?;
            let spec = spec_of(case, Some("pg"));
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let ov: Vec<(&str, &str)> = ov_refs(&env).iter().map(|(a, b)| (*a, *b)).collect();
            let (db, mut eng, mut sc) = open(&ctx, case.tag, case.ddl, &spec, &ov).await?;
            let client = pg::connect(&pgdb.dsn).await?;
            let schema = pgdb.schema.clone();
            settle(&mut eng, &mut sc, id, IM_VIEW, "pg", "ready", t_ready()).await?;
            pg_wait_idx(
                &mut eng,
                &client,
                id,
                &schema,
                IM_VIEW,
                &["i_total"],
                t_ready(),
            )
            .await?;
            eng.stop().await?;
            // (a) what #624 leaves behind.
            client
                .batch_execute(&format!("DROP INDEX \"{schema}\".\"i_total\""))
                .await
                .context("dropping i_total by hand")?;
            exec(
                &mut sc,
                "UPDATE `_lazyview_state` SET `carry_indexes` = \
                 '[{\"index\":\"i_total\",\"columns\":[\"total\"],\"parts\":[null],\"unique\":false,\
                 \"fulltext\":false}]' \
                 WHERE `name` = 'item_totals' AND `target` = 'pg'",
            )
            .await?;
            let wrote = carry_record(&mut sc, IM_VIEW, "pg").await?;
            ensure!(
                wrote.as_deref().is_some_and(|w| w.contains("i_total")),
                "{id} (a): the UPDATE hit no state row or wrote nothing ({wrote:?})"
            );
            // (c) the next start.
            let mut eng = ctx.start_engine(&db, &ov)?;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                let got = pg_idx(&client, &schema, IM_VIEW).await?;
                let carry = carry_record(&mut sc, IM_VIEW, "pg").await?;
                if has_valid(&got, "i_total", &["total"]) && carry.as_deref() == Some("") {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{id} (c): a carry record naming the declared index must not cost the view \
                     that index: the table carries {got:?} and `carry_indexes` is {carry:?}"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads >= base + 2 {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{id} (c): the periodic pass did not run twice more to be measured against"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let got = pg_idx(&client, &schema, IM_VIEW).await?;
            ensure!(
                has_valid(&got, "i_total", &["total"]),
                "{id} (c): two rechecks later the table carries {got:?}"
            );
            let rec = failed_record(&mut sc, IM_VIEW, "pg").await?;
            ensure!(
                rec.is_empty(),
                "{id} (c): the declaration was never refused, nothing is failed: {rec:?}"
            );
            eng.stop().await?;
            let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
            Ok(())
        },
    );
}

// ---------------------------------------------------------------------------------------------
// #627 — the hand-made index a rebuild carried onto the new table, which that table REFUSES
//
// The owner's rule (2026-12-04): an index of the operator's that the new table cannot take is
// logged ONCE as an ERROR and forgotten. It is never retried, never repaired, and it never stalls
// the view or anything else on the target. Before #627 the engine did the opposite in silence: a
// carried index has no statement of lazyview's, so the failure record of #469 had no fingerprint
// to key it by (no ERROR, nothing in `failed_indexes`), while `fold_converged` kept the whole carry
// armed — so every recheck of the target sent the statement the server had already refused again,
// for as long as the view lived.
//
// The shape is one the OLD table took and the NEW one cannot: a UNIQUE index over a column whose
// values stop being distinct. The rebuild is a type change of another column the view reads, so
// neither the definition nor the index line moves — only the table the carry is applied to.
// ---------------------------------------------------------------------------------------------

/// Corpus `BT`: `A`'s shape with the text column whose type the case changes (the rebuild trigger)
/// and with `n`, the column the operator's UNIQUE index is made over — distinct in the seed, and
/// duplicated by the row the case inserts before the rebuild.
const BT: &[&str] = &[
    "CREATE TABLE items (id INT PRIMARY KEY, owner_id INT NOT NULL, n INT NOT NULL, \
     body VARCHAR(64) NOT NULL DEFAULT '')",
    "INSERT INTO items VALUES (1,1,7,'alpha'),(2,1,8,'beta'),(3,2,9,'gamma')",
];

/// A plain projection, so every view column keeps the source column's own declared type: the type
/// the rebuild renders the new table from is the one the source column carries (an aggregate of
/// `body` would not be the VARCHAR the operator's key was made over).
const SEL_BODY: &str = "SELECT id, owner_id, n, body FROM items";

/// What #627's view declares: one plain index, which the rebuild and the refused carry must both
/// leave alone. (`&'static`, because a `Case` is read by name long after the case opened.)
const BODY_DECLS: &[&str] = &["CREATE INDEX i_owner ON item_body (owner_id)"];
const BODY_DECLARED: &[Decl] = &[decl("i_owner", &["owner_id"])];

/// The view of #627's case, on its own so its schema and its engine log name it.
const BODY_VIEW: &str = "item_body";

/// The two indexes the operator makes by hand on the MySQL-family table, both of them one the
/// table takes today: the UNIQUE over `n` the rebuild will refuse, and a plain one that must
/// survive it untouched. (The PostgreSQL leg writes the same two in its own dialect, on the target's
/// own schema.)
const HM_UNIQUE: &str = "CREATE UNIQUE INDEX hm_n ON item_body (n)";
const HM_PLAIN: &str = "CREATE INDEX hm_ok ON item_body (owner_id)";

/// #627 on the MySQL family, where the carried index is attempted twice per rebuild — on the
/// shadow table before the swap, and online after it — and the online refusal used to be the silent
/// endless one.
/// `edge · MYF`
/// (a) `CREATE VIEW item_body AS SELECT id, owner_id, n, body FROM items;` + `CREATE INDEX i_owner
/// ON item_body (owner_id)`; by hand `CREATE UNIQUE INDEX hm_n ON item_body (n)` and `CREATE INDEX
/// hm_ok ON item_body (owner_id)`; (b) corpus `BT`; (c) after the rebuild: the view is `ready` and
/// its data is right, `i_owner` and `hm_ok` are on the table and `hm_n` is not, the refusal is ONE
/// ERROR line naming the index, the view, the target and the server's own reason, the persisted
/// carry is cleared, and neither two more rechecks nor a restart sends the refused statement again
/// (the binlog counts the statements, `carry_indexes` is the record of the forgetting).
#[test]
fn idx_a_carried_hand_made_index_the_target_refuses_is_said_once_and_forgotten() {
    scenario(
        "idx_a_carried_hand_made_index_the_target_refuses_is_said_once_and_forgotten",
        |ctx| async move {
            let id = "idx_627_carried";
            let case = Case {
                id,
                tag: "idx_627",
                ddl: BT,
                view: BODY_VIEW,
                select: SEL_BODY,
                decls: BODY_DECLS,
                declared: BODY_DECLARED,
                err: &[],
                pg: false,
            };
            let spec = spec_of(&case, None);
            let (db, mut eng, mut sc) = open(&ctx, case.tag, case.ddl, &spec, &[]).await?;
            settle(
                &mut eng,
                &mut sc,
                id,
                BODY_VIEW,
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            myf_wait_idx(&mut eng, &mut sc, id, BODY_VIEW, &["i_owner"], t_ready()).await?;
            // (a) the operator's own indexes, made while the table takes both.
            exec(&mut sc, HM_UNIQUE).await?;
            exec(&mut sc, HM_PLAIN).await?;
            let schema = scalar(&mut sc, "SELECT DATABASE()")
                .await?
                .unwrap_or_default();
            // The binlog marker: everything after it that names `hm_n` on the LIVE table is a
            // statement of the engine's, which is what counts the re-sends #627 is about.
            let since = myf_binlog_pos(&mut sc).await?;
            let swaps = myf_swaps(&eng.log_path, BODY_VIEW)?;
            // (a) the rebuild: a column the view reads changes type, and the row that makes the
            // operator's UNIQUE impossible comes in with it.
            exec(&mut sc, "INSERT INTO items VALUES (4,1,7,'delta')").await?;
            exec(&mut sc, "ALTER TABLE items MODIFY body TEXT NOT NULL").await?;
            // (c) the whole of what the engine owes after the swap, waited for as one state: the
            // table swapped, the refusal SAID, and the carry FORGOTTEN on disk. Bounded, 50 ms polls.
            // The timeout path is where this case says what #627 looks like from the outside: the
            // record still holding the entry (every pass from here owes the statement the server
            // refused) and the log saying nothing about it.
            let deadline = std::time::Instant::now() + t_ready();
            let mut said = carried_error_lines(&eng.log_path, "hm_n")?;
            let mut carry = carry_record(&mut sc, BODY_VIEW, "source").await?;
            loop {
                eng.check_alive()?;
                if myf_swaps(&eng.log_path, BODY_VIEW)? > swaps
                    && said.iter().any(|l| l.contains("hm_n"))
                    && carry.as_deref() == Some("")
                {
                    break;
                }
                if std::time::Instant::now() > deadline {
                    let sent = myf_binlog_statements(&mut sc, &since, &schema)
                        .await?
                        .into_iter()
                        .filter(|s| {
                            let s = s.to_ascii_lowercase();
                            s.contains("hm_n") && !s.contains("__lv_new")
                        })
                        .collect::<Vec<_>>();
                    bail!(
                        "{id} (c): a rebuild whose carried hand-made index the target refused must \
                         say it ONCE and forget it. It did not: the table swapped {} time(s), the \
                         lines naming `hm_n` are {said:?}, `_lazyview_state.carry_indexes` is \
                         {carry:?} (an armed entry is the refused statement going out again at \
                         every recheck), and the LIVE table was asked for `hm_n` {} time(s): \
                         {sent:?}",
                        myf_swaps(&eng.log_path, BODY_VIEW)? - swaps,
                        sent.len(),
                    );
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                said = carried_error_lines(&eng.log_path, "hm_n")?;
                carry = carry_record(&mut sc, BODY_VIEW, "source").await?;
            }
            // (c) ONE line, and it is an ERROR that names everything an operator needs.
            let said = carried_error_lines(&eng.log_path, "hm_n")?;
            ensure!(
                said.len() == 1,
                "{id} (c): a carried index the target refuses is ONE error: {said:?}",
            );
            let line = said[0].to_ascii_lowercase();
            ensure!(
                line.contains("hm_n")
                    && line.contains(BODY_VIEW)
                    && line.contains("source")
                    && line.contains("duplicate"),
                "{id} (c): the one line must be the ERROR that names the index, the view, the \
                 target and the server's own reason: {}",
                said[0]
            );
            // (c) the table: what the operator kept, kept; what the target refused, not there; the
            // declaration intact.
            let got = myf_idx(&mut sc, BODY_VIEW).await?;
            ensure!(
                got.iter()
                    .any(|(n, c, _, _)| n == "hm_ok"
                        && c.iter().map(String::as_str).eq(["owner_id"]))
                    && got.iter().any(|(n, ..)| n == "i_owner")
                    && !got.iter().any(|(n, ..)| n == "hm_n"),
                "{id} (c): the refused index must be the only one of them missing (the view keeps \
                 its declaration and the operator keeps the index the table takes): {got:?}",
            );
            // (c) a carried index is not a declaration: nothing of it goes into the failed record,
            // which is keyed by a statement lazyview never had.
            let rec = failed_record(&mut sc, BODY_VIEW, "source").await?;
            ensure!(
                rec.is_empty(),
                "{id} (c): a hand-made index is not a declared one, so nothing of it is recorded \
                 failed: {rec:?}",
            );
            // (c) and the view itself went on working through all of it.
            verify(
                &ctx,
                &mut eng,
                &db,
                std::slice::from_ref(&spec),
                "after #627's rebuild",
            )
            .await?;
            // (c) two more rechecks of the target: the refused statement is not sent again, and no
            // line is said again.
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads >= base + 2 {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{id} (c): the periodic pass did not run twice more to be measured against"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let said = carried_error_lines(&eng.log_path, "hm_n")?;
            let carry = carry_record(&mut sc, BODY_VIEW, "source").await?;
            let evs = myf_binlog_statements(&mut sc, &since, &schema).await?;
            // What the binlog can say here, and what it cannot. The engine's own carried creates of
            // this rebuild went to the shadow the swap then renamed, so they are in the window under
            // `<view>__lv_new` — `hm_ok` among them is the witness that the reader and the window
            // work. For the LIVE table a `CREATE INDEX` the server REFUSES is an atomic DDL that
            // failed, and a failed DDL leaves no event at all: so the count of an accepted `hm_n` is
            // what this says (zero: the refused key never became part of the table), and whether the
            // statement can go out again is what the RECORD answers — an entry still in
            // `carry_indexes` is a statement the next pass owes.
            ensure!(
                evs.iter().any(|s| {
                    let s = s.to_ascii_lowercase();
                    s.contains("hm_ok") && s.contains("__lv_new")
                }),
                "{id} (c): the binlog window holds no create of the carried `hm_ok` on the shadow \
                 either, so it cannot witness anything about `hm_n` (the reader or the window is \
                 wrong): {evs:?}"
            );
            let sent = evs
                .iter()
                .filter(|s| {
                    let s = s.to_ascii_lowercase();
                    s.contains("hm_n") && !s.contains("__lv_new")
                })
                .cloned()
                .collect::<Vec<_>>();
            ensure!(
                said.len() == 1 && carry.as_deref() == Some("") && sent.len() <= 1,
                "{id} (c): two rechecks later the record is {carry:?} (an entry still in it is a \
                 statement the next pass owes), the lines naming `hm_n` are {said:?} (one is the \
                 most the rule allows), and the live table accepted `hm_n` {} time(s): {sent:?}",
                sent.len(),
            );
            // (c) a restart: the carry is a record, and the record says nothing.
            eng.stop().await?;
            let mut eng = ctx.start_engine(&db, &[])?;
            settle(
                &mut eng,
                &mut sc,
                id,
                BODY_VIEW,
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads > base {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{id} (c): the start did not ask this target for its index set"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let said = carried_error_lines(&eng.log_path, "hm_n")?;
            let got = myf_idx(&mut sc, BODY_VIEW).await?;
            let carry = carry_record(&mut sc, BODY_VIEW, "source").await?;
            ensure!(
                said.is_empty() && !got.iter().any(|(n, ..)| n == "hm_n"),
                "{id} (c): a start re-created (or re-refused) an index the target had refused: \
                 the new engine says {said:?} and the table carries {got:?}",
            );
            ensure!(
                carry.as_deref() == Some(""),
                "{id} (c): a start re-armed the carry the last pass forgot: {carry:?}"
            );
            let sent = myf_binlog_statements(&mut sc, &since, &schema)
                .await?
                .into_iter()
                .filter(|s| {
                    let s = s.to_ascii_lowercase();
                    s.contains("hm_n") && !s.contains("__lv_new")
                })
                .count();
            ensure!(
                sent <= 1,
                "{id} (c): across the rechecks and a restart the live table ACCEPTED `hm_n` \
                 {sent} time(s), where one is the most a rebuild can owe; the record above is \
                 empty, so the engine has nothing left to send at all",
            );
            eng.stop().await
        },
    );
}

/// #627 with PostgreSQL as the target, which is where the deferred carry was made for: a PG rebuild
/// cannot name the operator's index while the live table still owns the name (names are
/// schema-wide), so every carried index is created by the online pass AFTER the swap — the pass
/// that refused it in silence and stayed armed. The same case, the same rule, PostgreSQL's own
/// duplicate-key answer, and `CREATE INDEX CONCURRENTLY`'s aftermath: the INVALID leftover goes
/// with the refusal (#626's cleanup is the one that may drop it, and only it).
/// `edge · PG target`
/// (a) #627's script materialized on `pg`; by hand the operator's two indexes on the target's own
/// schema; (b) corpus `BT`; (c) as the MySQL-family case: one ERROR, the carry cleared, the view
/// and the other indexes unaffected, nothing re-sent after two rechecks or a restart.
#[test]
fn idx_a_carried_hand_made_index_the_target_refuses_is_said_once_and_forgotten_pg_target() {
    scenario(
        "idx_a_carried_hand_made_index_the_target_refuses_is_said_once_and_forgotten_pg_target",
        |ctx| async move {
            let id = "idx_627_carried_pg";
            let case = Case {
                id,
                tag: "idx_627pg",
                ddl: BT,
                view: BODY_VIEW,
                select: SEL_BODY,
                decls: BODY_DECLS,
                declared: BODY_DECLARED,
                err: &[],
                pg: true,
            };
            let Some(server) = pg::pg_servers().and_then(|v| v.into_iter().next()) else {
                ctx.log(format!(
                    "{id}: PostgreSQL leg skipped (LAZYVIEW_TEST_PG_DSNS unset; CI runs it in the \
                     integration-pg job, step `indexes (postgres target)`)"
                ));
                return Ok(());
            };
            pg::leg_ran(&ctx.test, id, &server);
            let pgdb = pg::new_pg_db(&server, case.tag).await?;
            let spec = spec_of(&case, Some("pg"));
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let ov: Vec<(&str, &str)> = ov_refs(&env).iter().map(|(a, b)| (*a, *b)).collect();
            let (db, mut eng, mut sc) = open(&ctx, case.tag, case.ddl, &spec, &ov).await?;
            let client = pg::connect(&pgdb.dsn).await?;
            let schema = pgdb.schema.clone();
            settle(&mut eng, &mut sc, id, BODY_VIEW, "pg", "ready", t_ready()).await?;
            // The declaration, under whichever physical name this schema gives it (E7).
            let over = |n: &str, cols: &[String], want: &[&str]| -> bool {
                cols.iter().map(|c| c.as_str()).eq(want.iter().copied()) && !engine_key(n)
            };
            pg_wait_idx_where(
                &mut eng,
                &client,
                id,
                &schema,
                BODY_VIEW,
                t_ready(),
                |got| got.iter().any(|(n, c, ..)| over(n, c, &["owner_id"])),
            )
            .await?;
            // (a) the operator's own indexes, on the target, while the table takes both.
            client
                .batch_execute(&format!(
                    "CREATE UNIQUE INDEX hm_n ON \"{schema}\".\"{BODY_VIEW}\" (n); \
                     CREATE INDEX hm_ok ON \"{schema}\".\"{BODY_VIEW}\" (owner_id)"
                ))
                .await
                .context("the operator's hand-made indexes on the PostgreSQL target")?;
            // (a) the rebuild.
            let swapped = pg_table_oid(&client, &schema, BODY_VIEW).await?;
            exec(&mut sc, "INSERT INTO items VALUES (4,1,7,'delta')").await?;
            exec(&mut sc, "ALTER TABLE items MODIFY body TEXT NOT NULL").await?;
            // (c) swapped, said once, forgotten on disk. Bounded, 50 ms polls; the timeout path says
            // how many target passes ran with the carry still armed, which on main is the re-send of
            // #627 counted in the only place a PostgreSQL re-send leaves a trace.
            let passes = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            let mut said = carried_error_lines(&eng.log_path, "hm_n")?;
            let mut carry = carry_record(&mut sc, BODY_VIEW, "pg").await?;
            loop {
                eng.check_alive()?;
                if pg_table_oid(&client, &schema, BODY_VIEW).await? != swapped
                    && said.iter().any(|l| l.contains("hm_n"))
                    && carry.as_deref() == Some("")
                {
                    break;
                }
                if std::time::Instant::now() > deadline {
                    bail!(
                        "{id} (c): a PostgreSQL rebuild whose carried hand-made index the target \
                         refused must say it ONCE and forget it — the carry is the only place its \
                         shape is kept, so an armed record is the refused statement going out at \
                         every recheck, which is #627. The live name still points at {swapped} or \
                         the refusal was never said or the record is still armed: {} target pass(es) \
                         ran since the rebuild, the lines naming `hm_n` are {said:?}, the record is \
                         {carry:?}",
                        eng.snapshot().index_catalog_reads - passes,
                    );
                }
                tokio::time::sleep(Duration::from_millis(50)).await;
                said = carried_error_lines(&eng.log_path, "hm_n")?;
                carry = carry_record(&mut sc, BODY_VIEW, "pg").await?;
            }
            let said = carried_error_lines(&eng.log_path, "hm_n")?;
            ensure!(
                said.len() == 1,
                "{id} (c): the refusal of a carried index is ONE error: {said:?}",
            );
            let line = said[0].to_ascii_lowercase();
            ensure!(
                line.contains("hm_n")
                    && line.contains(BODY_VIEW)
                    && line.contains("pg")
                    && (line.contains("duplicate") || line.contains("unique")),
                "{id} (c): the one line must name the index, the view, the target and the \
                 server's own reason: {}",
                said[0]
            );
            let got = pg_idx(&client, &schema, BODY_VIEW).await?;
            // The declaration and the operator's plain index are both over `owner_id`: two indexes
            // the engine does not own must still be there (the physical name of the declared one
            // depends on the other views of the schema, E7, so the count is what this leg can ask).
            let over_owner = got
                .iter()
                .filter(|(n, c, ..)| over(n, c, &["owner_id"]))
                .count();
            ensure!(
                got.iter().any(|(n, c, ..)| n == "hm_ok" && over(n, c, &["owner_id"]))
                    && over_owner >= 2
                    && !got.iter().any(|(n, ..)| n == "hm_n"),
                "{id} (c): the operator's refused index must be gone (with the INVALID leftover of \
                 the refused CONCURRENTLY build), the declaration and the operator's other index \
                 untouched: {got:?}",
            );
            let rec = failed_record(&mut sc, BODY_VIEW, "pg").await?;
            ensure!(
                rec.is_empty(),
                "{id} (c): nothing of a hand-made index belongs in the failed record of \
                 declarations: {rec:?}",
            );
            // (c) two more rechecks, and no second sending of the refused statement.
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads >= base + 2 {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{id} (c): the periodic pass did not run twice more to be measured against"
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let said = carried_error_lines(&eng.log_path, "hm_n")?;
            let carry = carry_record(&mut sc, BODY_VIEW, "pg").await?;
            let got = pg_idx(&client, &schema, BODY_VIEW).await?;
            ensure!(
                said.len() == 1
                    && carry.as_deref() == Some("")
                    && !got.iter().any(|(n, ..)| n == "hm_n"),
                "{id} (c): two rechecks later the record is {carry:?}, the table carries {got:?} \
                 and the lines naming `hm_n` are {said:?}",
            );
            // (c) a start cannot undo a record that says nothing.
            eng.stop().await?;
            let mut eng = ctx.start_engine(&db, &ov)?;
            settle(&mut eng, &mut sc, id, BODY_VIEW, "pg", "ready", t_ready()).await?;
            let said = carried_error_lines(&eng.log_path, "hm_n")?;
            let got = pg_idx(&client, &schema, BODY_VIEW).await?;
            let carry = carry_record(&mut sc, BODY_VIEW, "pg").await?;
            ensure!(
                said.is_empty() && !got.iter().any(|(n, ..)| n == "hm_n"),
                "{id} (c): the start brought back (or re-refused) the index the target refused: \
                 {said:?} / {got:?}",
            );
            ensure!(
                carry.as_deref() == Some(""),
                "{id} (c): the start re-armed the forgotten carry: {carry:?}"
            );
            eng.stop().await?;
            let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
            Ok(())
        },
    );
}

/// A refused `CREATE INDEX CONCURRENTLY` leaves an INVALID index behind only when the build got as
/// far as the catalog, and the cleanup that drops it may drop only THAT index. A refusal raised
/// before (the name is taken, 42P07) created nothing, and on PostgreSQL index names are schema-wide:
/// a drop by name alone took whatever held the name — in #624 the index the same pass had just
/// built, and here an operator's index on a table lazyview has nothing to do with.
/// `edge · PG target`
/// (a) before the engine starts, the target schema holds an operator's table `op_ledger (k)` with an
/// index named `i_total`; then H1's script on `pg`, which declares `i_total`; (b) corpus `B`; (c) the
/// declaration is refused and recorded (the name is taken), the view is `ready`, and the
/// operator's `i_total` on `op_ledger` is still there.
#[test]
fn idx_a_refused_taken_name_never_drops_another_tables_index_pg_target() {
    scenario(
        "idx_a_refused_taken_name_never_drops_another_tables_index_pg_target",
        |ctx| async move {
            let case = im_case("lvt_im_taken_pg", &[IM_DECL]);
            let id = case.id;
            let Some(server) = pg::pg_target_or_note(&ctx, case.id, "indexes (postgres target)")
            else {
                return Ok(());
            };
            pg::leg_ran(&ctx.test, id, &server);
            let pgdb = pg::new_pg_db(&server, case.tag).await?;
            let client = pg::connect(&pgdb.dsn).await?;
            let schema = pgdb.schema.clone();
            client
                .batch_execute(&format!(
                    "CREATE TABLE \"{schema}\".\"op_ledger\" (k int); \
                     CREATE INDEX i_total ON \"{schema}\".\"op_ledger\" (k)"
                ))
                .await
                .context("the operator's table and index")?;
            let spec = spec_of(case, Some("pg"));
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let ov: Vec<(&str, &str)> = ov_refs(&env).iter().map(|(a, b)| (*a, *b)).collect();
            let (_db, mut eng, mut sc) = open(&ctx, case.tag, case.ddl, &spec, &ov).await?;
            expect_recorded(
                &mut eng,
                &mut sc,
                id,
                IM_VIEW,
                "pg",
                &["i_total"],
                &["already exists"],
            )
            .await?;
            let theirs = pg_idx(&client, &schema, "op_ledger").await?;
            ensure!(
                has_valid(&theirs, "i_total", &["k"]),
                "{id} (c): the refusal of the declaration took the operator's own index on \
                 another table with it: `op_ledger` carries {theirs:?}"
            );
            eng.stop().await?;
            let _ = pg::drop_dbs(std::slice::from_ref(&pgdb)).await;
            Ok(())
        },
    );
}

/// The other half of kind 3's contract: what the ENGINE owns comes back on its own. An index the
/// operator drops by hand is not a failure, not an error and not a state — it is the pass's job, on
/// the period, while the engine runs; and a start is the same routine, not a second one. `edge ·
/// MYF · PG`
/// (a) H1's script; by hand `CREATE INDEX hm_n ON item_totals (n)` (the witness that nothing else
/// moved) and `DROP INDEX i_total ON item_totals`; (b) corpus `B`; (c) the declared index returns
/// while the engine runs, with no definition change and no restart, and again after a start; the
/// view stays `ready` with no `last_error` and no failed record, and the operator's index is
/// untouched throughout.
#[test]
fn idx_dropped_declared_index_returns_during_the_recheck_and_at_a_start() {
    scenario(
        "idx_dropped_declared_index_returns_during_the_recheck_and_at_a_start",
        |ctx| async move {
            let case = im_case("lvt_im_back", &[IM_DECL]);
            let (db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            check_myf(&mut eng, &mut sc, case, "source").await?;
            exec(&mut sc, "CREATE INDEX hm_n ON item_totals (n)").await?;
            // (a) the operator drops what the definition declares.
            exec(&mut sc, "DROP INDEX i_total ON item_totals").await?;
            // (c) it comes back on the engine's own clock: nothing was edited, nothing restarted.
            let got = myf_wait_idx(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                &["i_total", "hm_n"],
                t_ready(),
            )
            .await?;
            expect_idx(case.id, IM_VIEW, &got, case.declared)?;
            // (a) again, and (c) a start answers it too — the same routine armed by the resume.
            exec(&mut sc, "DROP INDEX i_total ON item_totals").await?;
            eng.stop().await?;
            let mut eng = ctx.start_engine(&db, &[])?;
            let got = myf_wait_idx(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                &["i_total", "hm_n"],
                t_ready(),
            )
            .await?;
            expect_idx(case.id, IM_VIEW, &got, case.declared)?;
            // (c) none of this was ever a failure of the view: ready, no error, nothing recorded.
            let row = settle(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            ensure!(
                row.last_error.is_none(),
                "{} (c): an index the operator dropped by hand put its view in error: {:?}",
                case.id,
                row.last_error,
            );
            let rec = failed_record(&mut sc, IM_VIEW, "source").await?;
            ensure!(
                rec.is_empty(),
                "{} (c): a hand-dropped declared index is not a failed declaration: {rec:?}",
                case.id,
            );
            eng.stop().await?;
            // (c) the same on a PostgreSQL target, where "the operator dropped it" has to be said in
            // the target's own terms: the drop is of the index's PHYSICAL name, which this leg must
            // read out of `pg_index` rather than assume (E7's naming rule), and the pass that answers
            // runs `DROP INDEX CONCURRENTLY` + `CREATE INDEX CONCURRENTLY`, so an interrupted-looking
            // state is visible here as an `INVALID` row that must not be left behind. The two answers
            // the case names — the live pass, and a start, the same routine armed by the resume — are
            // taken in that order: the first drop is made while the engine runs, the second with the
            // engine stopped so it is provably the START that owes it. `hm_n`, the operator's own, is
            // the witness that nothing else moved and that the pass said nothing about kind 3.
            let Some(server) = pg::pg_target_or_note(&ctx, "IM-back", "indexes (postgres target)")
            else {
                return Ok(());
            };
            let pgdb = pg::new_pg_db(&server, "lvt_im_back_pg").await?;
            pg::leg_ran(&ctx.test, "IM-back", &server);
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let (src, mut eng, mut sc) = open(
                &ctx,
                "lvt_im_back_pg",
                case.ddl,
                &spec_of(case, Some("pg")),
                &ov_refs(&env),
            )
            .await?;
            let cl = pg::connect(&pgdb.dsn).await?;
            let sch = pgdb.schema.clone();
            settle(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                "pg",
                "ready",
                t_ready(),
            )
            .await?;
            // (a) the operator's own index first: the witness that nothing else on the table moved.
            pg_exec(
                &cl,
                "IM-back (a): the operator's own index",
                &format!("CREATE INDEX hm_n ON \"{sch}\".\"{IM_VIEW}\" (n)"),
            )
            .await?;
            let both = |g: &[Idx]| {
                pg_has(g, &["total"], false).is_some() && g.iter().any(|(n, ..)| n == "hm_n")
            };
            let got =
                pg_wait_idx_where(&mut eng, &cl, case.id, &sch, IM_VIEW, t_ready(), both).await?;
            expect_idx(case.id, IM_VIEW, &got, case.declared)?;
            let owed = pg_has(&got, &["total"], false)
                .map(|(n, ..)| n.clone())
                .context("IM-back (a) PG: no index over `total` for the operator to drop")?;
            // (a) the operator drops what the definition declares, while the engine runs.
            pg_exec(
                &cl,
                "IM-back (a): the hand drop of the declared index",
                &format!("DROP INDEX CONCURRENTLY \"{sch}\".\"{owed}\""),
            )
            .await?;
            // (c) it comes back on the engine's own clock: nothing was edited, nothing restarted.
            let got =
                pg_wait_idx_where(&mut eng, &cl, case.id, &sch, IM_VIEW, t_ready(), both).await?;
            expect_idx(case.id, IM_VIEW, &got, case.declared)?;
            let owed = pg_has(&got, &["total"], false)
                .map(|(n, ..)| n.clone())
                .context("IM-back (c) PG: the live pass never re-created the declared index")?;
            // (a) again, with the engine stopped, so what can answer it now is the start.
            eng.stop().await?;
            pg_exec(
                &cl,
                "IM-back (a): the second hand drop",
                &format!("DROP INDEX CONCURRENTLY \"{sch}\".\"{owed}\""),
            )
            .await?;
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            // (c) a start answers it too — the same routine, armed by the resume.
            let got =
                pg_wait_idx_where(&mut eng, &cl, case.id, &sch, IM_VIEW, t_ready(), both).await?;
            expect_idx(case.id, IM_VIEW, &got, case.declared)?;
            // (c) no aftermath of either build, and the operator's index is as it was left.
            ensure!(
                pg_invalid(&cl, &sch, IM_VIEW).await?.is_empty(),
                "{} (c) PG: re-creating the dropped index left an INVALID index behind: {:?}",
                case.id,
                pg_invalid(&cl, &sch, IM_VIEW).await?
            );
            ensure!(
                got.iter().any(|(n, cols, uniq, kind)| n == "hm_n"
                    && cols.iter().map(String::as_str).eq(["n"])
                    && !uniq
                    && kind.eq_ignore_ascii_case("BTREE")),
                "{} (c) PG: the pass changed the operator's own index while answering the drop: \
                 {got:?}",
                case.id,
            );
            // (c) none of this was ever a failure of the view: ready, no error, nothing recorded, and
            // not one line of the log about an index the engine does not own.
            let row = settle(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                "pg",
                "ready",
                t_ready(),
            )
            .await?;
            ensure!(
                row.last_error.is_none(),
                "{} (c) PG: an index the operator dropped by hand put its view in error: {:?}",
                case.id,
                row.last_error,
            );
            let rec = failed_record(&mut sc, IM_VIEW, "pg").await?;
            ensure!(
                rec.is_empty(),
                "{} (c) PG: a hand-dropped declared index is not a failed declaration: {rec:?}",
                case.id,
            );
            let said = reported_lines(&eng.log_path, "hm_n")?;
            ensure!(
                said.is_empty(),
                "{} (c) PG: the pass spoke of the operator's index: {said:?}",
                case.id,
            );
            drop(cl);
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
            Ok(())
        },
    );
}

/// Kind 2 is the engine's own kind: what it built from a declaration is its business, and a
/// definition that stops declaring it owes its table the DROP — live, and again after a start. The
/// line between what it drops and what it leaves is its OWN record
/// (`_lazyview_state.built_indexes`),
/// never a shape: an index over the same columns under another name is kind 3 and stays. `edge ·
/// MYF · PG`
/// (a) H1's script; by hand `CREATE INDEX hm_total ON item_totals (total)` — the same column the
/// declaration covers, a different name; then the definition's index line is removed; (b) corpus
/// `B`; (c) `i_total` disappears and `hm_total` does not, in the live pass and again after a start,
/// and `/stats` `built_indexes` follows the record on both sides of it.
#[test]
fn idx_a_removed_declaration_drops_what_lazyview_built_and_nothing_else() {
    scenario(
        "idx_a_removed_declaration_drops_what_lazyview_built_and_nothing_else",
        |ctx| async move {
            let case = im_case("lvt_im_undecl", &[IM_DECL]);
            let (db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            check_myf(&mut eng, &mut sc, case, "source").await?;
            exec(&mut sc, "CREATE INDEX hm_total ON item_totals (total)").await?;
            let schema = scalar(&mut sc, "SELECT DATABASE()")
                .await?
                .unwrap_or_default();
            // (c) the engine knows its own index by then: `/stats` lists it and only it.
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                let built: Vec<String> = stats_in(&eng, &schema, IM_VIEW)
                    .map(|s| s.built_indexes.iter().map(|b| b.index.clone()).collect())
                    .unwrap_or_default();
                if built == ["i_total"] {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): `/stats` `built_indexes` for `{IM_VIEW}` never said the engine built \
                     `i_total` — it says {built:?}",
                    case.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // (a) the definition stops declaring it.
            replace_definition(
                &mut sc,
                IM_VIEW,
                &format!("CREATE VIEW {IM_VIEW} AS {SEL_TOTALS}"),
            )
            .await?;
            // (c) live: what lazyview built goes, what the operator made stays.
            let got = myf_wait_no_idx(&mut eng, &mut sc, case.id, IM_VIEW, &["i_total"], t_ready())
                .await?;
            ensure!(
                got.iter().any(|(n, ..)| n == "hm_total"),
                "{} (c): removing a declaration took the operator's own index with it (an index \
                 over the same columns is kind 3 until lazyview's record says otherwise): {got:?}",
                case.id,
            );
            // (c) the record follows the table.
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                let built: Vec<String> = stats_in(&eng, &schema, IM_VIEW)
                    .map(|s| s.built_indexes.iter().map(|b| b.index.clone()).collect())
                    .unwrap_or_default();
                if built.is_empty() {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): `/stats` `built_indexes` still names {:?} after the definition \
                     dropped it",
                    case.id,
                    built,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // (c) a start must not resurrect it: the record says the engine built nothing, so the
            // pass has nothing to drop and nothing to create.
            eng.stop().await?;
            let mut eng = ctx.start_engine(&db, &[])?;
            let got = myf_wait_idx(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                &["hm_total"],
                t_ready(),
            )
            .await?;
            ensure!(
                !got.iter().any(|(n, ..)| n == "i_total"),
                "{} (c): the start re-created an index no definition declares: {got:?}",
                case.id,
            );
            let said = reported_lines(&eng.log_path, "hm_total")?;
            ensure!(
                said.is_empty(),
                "{} (c): the start spoke of the operator's index: {said:?}",
                case.id,
            );
            eng.stop().await?;
            // (c) the same line between the two kinds on a PostgreSQL target, where the line is drawn
            // thinner still: the table's own `pg_index` rows do not say which index lazyview built, and
            // the ONLY thing that does is lazyview's record (`built_indexes`, read back at the start),
            // so an index over the same columns under the operator's name must survive a pass that is
            // dropping its own twin — and a start must not resurrect what the record no longer claims.
            let Some(server) =
                pg::pg_target_or_note(&ctx, "IM-undecl", "indexes (postgres target)")
            else {
                return Ok(());
            };
            let pgcase = im_case("lvt_im_undecl_pg", &[IM_DECL]);
            let pgdb = pg::new_pg_db(&server, "lvt_im_undecl_pg").await?;
            pg::leg_ran(&ctx.test, "IM-undecl", &server);
            let env = target_env(&[("pg", &pgdb.dsn)]);
            let (src, mut eng, mut sc) = open(
                &ctx,
                "lvt_im_undecl_pg",
                pgcase.ddl,
                &spec_of(pgcase, Some("pg")),
                &ov_refs(&env),
            )
            .await?;
            let cl = pg::connect(&pgdb.dsn).await?;
            let sch = pgdb.schema.clone();
            settle(
                &mut eng,
                &mut sc,
                pgcase.id,
                IM_VIEW,
                "pg",
                "ready",
                t_ready(),
            )
            .await?;
            // (a) the operator's own index over the very column the declaration covers.
            pg_exec(
                &cl,
                "IM-undecl (a): the operator's index over the declared column",
                &format!("CREATE INDEX hm_total ON \"{sch}\".\"{IM_VIEW}\" (total)"),
            )
            .await?;
            let got = pg_wait_idx_where(&mut eng, &cl, pgcase.id, &sch, IM_VIEW, t_ready(), |g| {
                g.iter().any(|(n, ..)| n == "hm_total") && g.iter().any(|(n, ..)| n == "i_total")
            })
            .await?;
            let mine = got
                .iter()
                .find(|(n, ..)| n == "i_total")
                .map(|(n, ..)| n.clone())
                .context("IM-undecl (a) PG: the engine never built its own `i_total`")?;
            // (c) the engine knows its own index by then: `/stats` lists it and only it. (The name is
            // read with `ends_with`, because what the record holds is the name the naming rule gave the
            // declaration in this schema — E7 — and the case is about which index the engine CLAIMS.)
            let schema = scalar(&mut sc, "SELECT DATABASE()")
                .await?
                .unwrap_or_default();
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                let built: Vec<String> = stats_in(&eng, &schema, IM_VIEW)
                    .map(|s| s.built_indexes.iter().map(|b| b.index.clone()).collect())
                    .unwrap_or_default();
                if built.len() == 1 && built[0].ends_with("i_total") {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c) PG: `/stats` `built_indexes` for `{IM_VIEW}` never said the engine built \
                     its own declared index on the target — it says {built:?}",
                    pgcase.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // (a) the definition stops declaring it.
            replace_definition(
                &mut sc,
                IM_VIEW,
                &format!("CREATE VIEW {IM_VIEW} AS {SEL_TOTALS}"),
            )
            .await?;
            // (c) live: what lazyview built goes, what the operator made stays.
            let got = pg_wait_no_idx(
                &mut eng,
                &cl,
                pgcase.id,
                &sch,
                IM_VIEW,
                &[mine.as_str()],
                t_ready(),
            )
            .await?;
            ensure!(
                got.iter().any(|(n, cols, uniq, kind)| n == "hm_total"
                    && cols.iter().map(String::as_str).eq(["total"])
                    && !uniq
                    && kind.eq_ignore_ascii_case("BTREE")),
                "{} (c) PG: removing a declaration took the operator's own index with it (an index \
                 over the same columns is kind 3 until lazyview's record says otherwise): {got:?}",
                pgcase.id,
            );
            // (c) the record follows the table.
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                let built: Vec<String> = stats_in(&eng, &schema, IM_VIEW)
                    .map(|s| s.built_indexes.iter().map(|b| b.index.clone()).collect())
                    .unwrap_or_default();
                if built.is_empty() {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c) PG: `/stats` `built_indexes` still names {:?} after the definition \
                     dropped it",
                    pgcase.id,
                    built,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // (c) a start must not resurrect it: the record says the engine built nothing, so the pass
            // has nothing to drop and nothing to create, and the operator's index is none of its
            // business. The pass is waited for (its read of the target), never given time.
            eng.stop().await?;
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads > base {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c) PG: the start never asked the target, so its pass judged nothing",
                    pgcase.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let got = pg_idx(&cl, &sch, IM_VIEW).await?;
            ensure!(
                !got.iter()
                    .any(|(n, ..)| n.ends_with("i_total") && n != "hm_total"),
                "{} (c) PG: the start re-created an index no definition declares: {got:?}",
                pgcase.id,
            );
            ensure!(
                got.iter().any(|(n, ..)| n == "hm_total"),
                "{} (c) PG: the start removed the operator's index instead of the engine's: {got:?}",
                pgcase.id,
            );
            let said = reported_lines(&eng.log_path, "hm_total")?;
            ensure!(
                said.is_empty(),
                "{} (c) PG: the start spoke of the operator's index: {said:?}",
                pgcase.id,
            );
            drop(cl);
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
            Ok(())
        },
    );
}

/// A view that declares no indexes at all is NOT a case of its own (owner, 2026-12-04). An empty
/// declared set is a state like any other: the pass comes, finds the table where the definition
/// says it belongs, and says nothing. Silence — not a skipped pass — is what it produces, and the
/// same pass is what keeps a hand-made index and brings back a hand-dropped one for every other
/// view. `edge · MYF · PG`
/// (a) H1's view with no follow-up statement; by hand `CREATE INDEX hm_n ON item_totals (n)`;
/// (b) corpus `B`; (c) the table holds the engine's keys (the row key among them) and the
/// operator's index, `/stats` says the engine built and owes and failed nothing, the periodic pass
/// provably runs for it (it asks the target: the read counter is the witness), and neither at start
/// nor at rebuild does a line of the log speak about its indexes.
#[test]
fn idx_a_view_that_declares_nothing_is_silent_and_keeps_everything() {
    scenario(
        "idx_a_view_that_declares_nothing_is_silent_and_keeps_everything",
        |ctx| async move {
            let case = im_case("lvt_im_none", &[]);
            let (_db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            settle(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            let got = myf_idx(&mut sc, IM_VIEW).await?;
            expect_idx_exact(case.id, IM_VIEW, &got, &[])?;
            ensure!(
                got.iter().any(|(n, ..)| engine_key(n)),
                "{} (c): a zero-declaration view lost an engine key: {got:?}",
                case.id,
            );
            // (a) the operator adds one of their own.
            exec(&mut sc, "CREATE INDEX hm_n ON item_totals (n)").await?;
            // (c) the pass RUNS for a view that declares nothing — the periodic read of its target
            // is the witness, so "silent" cannot be bought by skipping the work.
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads > base {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): the periodic pass never asked this target for a view that declares \
                     nothing — the old zero-declaration skip, which is what let a hand-dropped \
                     index stay dropped until the definition changed",
                    case.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            // (c) silent: nothing is said about this view's indexes, and nothing is recorded.
            let said = reported_lines(&eng.log_path, "declared index")?;
            ensure!(
                said.is_empty(),
                "{} (c): a view that declares nothing reported an index: {said:?}",
                case.id,
            );
            ensure!(
                warn_lines(&eng.log_path, "index")? == 0,
                "{} (c): a view that declares nothing warned about an index",
                case.id,
            );
            let rec = failed_record(&mut sc, IM_VIEW, "source").await?;
            ensure!(
                rec.is_empty(),
                "{} (c): a zero-declaration view holds a failed index: {rec:?}",
                case.id,
            );
            let schema = scalar(&mut sc, "SELECT DATABASE()")
                .await?
                .unwrap_or_default();
            let st = stats_in(&eng, &schema, IM_VIEW)
                .with_context(|| format!("{}: /stats has no entry for {IM_VIEW}", case.id))?;
            ensure!(
                st.built_index_count == 0 && st.pending_index_count == 0 && st.failed_index_count == 0,
                "{} (c): the empty declared set is not the empty record the model says: built {:?} \
                 pending {:?} failed {:?}",
                case.id,
                st.built_indexes,
                st.pending_indexes,
                st.failed_indexes,
            );
            // (c) and the operator's index rides a rebuild, still unsaid. The wait is the swap the
            // engine itself announced ([`myf_swaps`]), not `full_rebuilds` and not `CREATE_TIME`:
            // that counter moves when a build starts (`Engine::start_next`, src/engine/build.rs), so a loop gated on it
            // breaks on a rebuild whose old table — which already carried `hm_n` — is still served,
            // and the carry would never be judged; and `CREATE_TIME` resolves to a second, which a
            // ~0.3 s rebuild can land inside. The time the live table was made is reported on a
            // failure only, to say which table the answer came from.
            let swapped = myf_swaps(&eng.log_path, IM_VIEW)?;
            let created = myf_create_time(&mut sc, IM_VIEW).await?;
            exec(&mut sc, "ALTER TABLE items MODIFY amount DOUBLE NOT NULL").await?;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                let got = myf_idx(&mut sc, IM_VIEW).await?;
                if myf_swaps(&eng.log_path, IM_VIEW)? > swapped
                    && got.iter().any(|(n, ..)| n == "hm_n")
                    && got.iter().any(|(n, ..)| engine_key(n))
                {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): after the rebuild (the engine has announced {} swap(s) under this name, \
                     it had {swapped}) the table created at {created:?} carries {got:?}",
                    case.id,
                    myf_swaps(&eng.log_path, IM_VIEW)?,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let said = reported_lines(&eng.log_path, "hm_n")?;
            ensure!(
                said.is_empty(),
                "{} (c): the rebuild spoke about the operator's index: {said:?}",
                case.id,
            );
            eng.stop().await?;
            // (c) the same on a PostgreSQL target, where the two old hazards of an empty declared set
            // were both real: a pass that SKIPS a view with nothing to declare (which on this family is
            // what would let a hand-dropped index stay dropped forever, and the periodic read of the
            // target is the only witness that the pass came), and a rebuild that carries the operator's
            // index by re-reading `pg_index` — a read whose `indkey`/`indpred`/`indisvalid` arms decide
            // whether an index comes back at all. Silence is what the case owes either way.
            let pgcase = im_case("lvt_im_none_pg", &[]);
            with_pg(
                &ctx,
                pgcase,
                Some("pg"),
                &[],
                move |client, schema, mut eng, mut sc| async move {
                    settle(&mut eng, &mut sc, pgcase.id, IM_VIEW, "pg", "ready", t_ready()).await?;
                    let got = pg_idx(&client, &schema, IM_VIEW).await?;
                    expect_idx_exact(pgcase.id, IM_VIEW, &got, &[])?;
                    ensure!(
                        got.iter().any(|(n, ..)| engine_key(n)),
                        "{} (c) PG: a zero-declaration view lost an engine key: {got:?}",
                        pgcase.id,
                    );
                    // (a) the operator adds one of their own, on the target.
                    pg_exec(
                        &client,
                        "IM-none (a): the operator's own index",
                        &format!("CREATE INDEX hm_n ON \"{schema}\".\"{IM_VIEW}\" (n)"),
                    )
                    .await?;
                    // (c) the pass RUNS for a view that declares nothing: its read of the target is the
                    // witness, so "silent" cannot be bought by skipping the work.
                    let base = eng.snapshot().index_catalog_reads;
                    let deadline = std::time::Instant::now() + t_ready();
                    loop {
                        eng.check_alive()?;
                        if eng.snapshot().index_catalog_reads > base {
                            break;
                        }
                        ensure!(
                            std::time::Instant::now() <= deadline,
                            "{} (c) PG: the periodic pass never asked this target for a view that \
                             declares nothing — the old zero-declaration skip, which on PostgreSQL is \
                             what would let a hand-dropped index stay dropped for the life of the view",
                            pgcase.id,
                        );
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    // (c) silent: nothing said, nothing recorded, and the record empty on all three
                    // kinds of the model.
                    let said = reported_lines(&eng.log_path, "declared index")?;
                    ensure!(
                        said.is_empty(),
                        "{} (c) PG: a view that declares nothing reported an index: {said:?}",
                        pgcase.id,
                    );
                    ensure!(
                        warn_lines(&eng.log_path, "index")? == 0,
                        "{} (c) PG: a view that declares nothing warned about an index",
                        pgcase.id,
                    );
                    let rec = failed_record(&mut sc, IM_VIEW, "pg").await?;
                    ensure!(
                        rec.is_empty(),
                        "{} (c) PG: a zero-declaration view holds a failed index: {rec:?}",
                        pgcase.id,
                    );
                    let src_schema = scalar(&mut sc, "SELECT DATABASE()")
                        .await?
                        .unwrap_or_default();
                    let st = stats_in(&eng, &src_schema, IM_VIEW)
                        .with_context(|| format!("{}: /stats has no entry for {IM_VIEW}", pgcase.id))?;
                    ensure!(
                        st.built_index_count == 0
                            && st.pending_index_count == 0
                            && st.failed_index_count == 0,
                        "{} (c) PG: the empty declared set is not the empty record the model says: \
                         built {:?} pending {:?} failed {:?}",
                        pgcase.id,
                        st.built_indexes,
                        st.pending_indexes,
                        st.failed_indexes,
                    );
                    // (c) and the operator's index rides a rebuild, still unsaid. The trigger is a
                    // source column the view reads changing type, which leaves the definition alone; the
                    // wait is the swap itself (the live name coming to point at a new relation,
                    // `pg_table_oid`) and the index on it — never `full_rebuilds`, which moves when a
                    // build STARTS (`Engine::start_next`, src/engine/build.rs) while the old table is still served.
                    let swapped = pg_table_oid(&client, &schema, IM_VIEW).await?;
                    exec(&mut sc, "ALTER TABLE items MODIFY amount DOUBLE NOT NULL").await?;
                    let deadline = std::time::Instant::now() + t_ready();
                    loop {
                        eng.check_alive()?;
                        let now = pg_table_oid(&client, &schema, IM_VIEW).await?;
                        let got = pg_idx(&client, &schema, IM_VIEW).await?;
                        if now != swapped
                            && got.iter().any(|(n, ..)| n == "hm_n")
                            && got.iter().any(|(n, ..)| engine_key(n))
                        {
                            break;
                        }
                        ensure!(
                            std::time::Instant::now() <= deadline,
                            "{} (c) PG: after the rebuild (the live name moved off relation \
                             {swapped}) the table carries {:?}",
                            pgcase.id,
                            pg_idx(&client, &schema, IM_VIEW).await?,
                        );
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    }
                    let said = reported_lines(&eng.log_path, "hm_n")?;
                    ensure!(
                        said.is_empty(),
                        "{} (c) PG: the rebuild spoke about the operator's index: {said:?}",
                        pgcase.id,
                    );
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// A rebuild swaps in a NEW table, so a hand-made index that cannot be re-created is lost with the
/// old one — and the owner's rule for that is ONE ERROR line naming the index and why, while the
/// swap goes on (2026-12-04). Not a retry, not a state, not a stall: the line is the whole of what
/// the engine says. `edge · MYF · PG`
/// (a) H1's script; by hand `CREATE INDEX hm_total ON item_totals (total)` (carriable) and
/// `CREATE INDEX hm_n ON item_totals (n)`; then the definition drops the column `n`; (b) corpus
/// `B`; (c) the view rebuilds and serves the oracle's rows, `i_total` and `hm_total` are on the new
/// table, `hm_n` is not and is named by exactly one ERROR line that also names the column it lost.
#[test]
fn idx_a_rebuild_names_the_hand_made_index_it_cannot_carry_once() {
    scenario(
        "idx_a_rebuild_names_the_hand_made_index_it_cannot_carry_once",
        |ctx| async move {
            let case = im_case("lvt_im_carry", &[IM_DECL]);
            let (_db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            check_myf(&mut eng, &mut sc, case, "source").await?;
            exec(&mut sc, "CREATE INDEX hm_total ON item_totals (total)").await?;
            exec(&mut sc, "CREATE INDEX hm_n ON item_totals (n)").await?;
            // (a) the definition loses the column the second index stands on.
            let swapped = myf_swaps(&eng.log_path, IM_VIEW)?;
            let created = myf_create_time(&mut sc, IM_VIEW).await?;
            replace_definition(
                &mut sc,
                IM_VIEW,
                &format!(
                    "CREATE VIEW {IM_VIEW} AS SELECT owner_id, SUM(amount) AS total FROM items \
                     GROUP BY owner_id; {IM_DECL}"
                ),
            )
            .await?;
            // (c) the swap goes on: the view is `ready` and the carriable set is on the new table.
            // `ready` alone is not the witness — it was ready before the edit too — so the loop
            // waits for the swap the engine announced after it renamed the new table under the live
            // name ([`myf_swaps`]) and for what has to be on it. `Metrics::full_rebuilds` cannot be
            // the witness: it counts a build when it STARTS (`Engine::start_next`, src/engine/build.rs), so it moves
            // before anything is swapped; and `CREATE_TIME` of the live name resolves to a second.
            settle(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                let got = myf_idx(&mut sc, IM_VIEW).await?;
                if myf_swaps(&eng.log_path, IM_VIEW)? > swapped
                    && got.iter().any(|(n, ..)| n == "i_total")
                    && got.iter().any(|(n, ..)| n == "hm_total")
                {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): the rebuild left the table it swapped in (the engine has announced {} \
                     swap(s) under this name, it had {swapped}; the live table was created at \
                     {created:?}) without what it could carry: {got:?}",
                    case.id,
                    myf_swaps(&eng.log_path, IM_VIEW)?,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let got = myf_idx(&mut sc, IM_VIEW).await?;
            ensure!(
                !got.iter().any(|(n, ..)| n == "hm_n"),
                "{} (c): an index over a column the new definition does not have came back: \
                 {got:?}",
                case.id,
            );
            // (c) ONE ERROR, naming the index and the column it lost — no more, no less.
            let said = reported_lines(&eng.log_path, "hm_n")?;
            ensure!(
                said.len() == 1,
                "{} (c): an index a rebuild cannot carry is ONE ERROR line, it is {said:?}",
                case.id,
            );
            ensure!(
                said[0].contains("ERROR") && said[0].contains("`n`"),
                "{} (c): the line must be an ERROR naming the missing column: {:?}",
                case.id,
                said[0],
            );
            // (c) the rows are the new definition's oracle: the swap completed, degradation aside.
            let got = rows(
                &mut sc,
                &format!("SELECT owner_id, total FROM {IM_VIEW} ORDER BY owner_id"),
            )
            .await?;
            let want = rows(
                &mut sc,
                "SELECT owner_id, SUM(amount) FROM items GROUP BY owner_id ORDER BY owner_id",
            )
            .await?;
            ensure!(
                got == want,
                "{} (c): the view does not match its oracle after the swap: {got:?} vs {want:?}",
                case.id,
            );
            eng.stop().await?;
            // (c) the same on a PostgreSQL target, where the carry is a RECORD and not a memory and the
            // order is inverted: the shadow table cannot be given the operator's name while the live
            // table still owns it (names are schema-wide), so the engine reads the old table's
            // `pg_index` rows at the build, defers creating what it can to the online pass AFTER the
            // swap, and says its one ERROR at the build for what it cannot render at all — the ERROR
            // line is the shared `fold_hand_made` verdict ("column `n` does not exist"), which is the
            // point: the two families refuse the same index for the same reason. What the leg therefore
            // waits for is the swap (the live name coming to point at a new relation) and then the
            // deferred carry landing on it; `hm_n` must be absent from it, and named exactly once.
            let pgcase = im_case("lvt_im_carry_pg", &[IM_DECL]);
            with_pg(
                &ctx,
                pgcase,
                Some("pg"),
                &[],
                move |client, schema, mut eng, mut sc| async move {
                    settle(&mut eng, &mut sc, pgcase.id, IM_VIEW, "pg", "ready", t_ready()).await?;
                    // (a) the operator's two indexes: one the new definition can still render, one it
                    // cannot, because the definition is about to lose the column it stands on.
                    pg_exec(
                        &client,
                        "IM-carry (a): the operator's two indexes",
                        &format!(
                            "CREATE INDEX hm_total ON \"{schema}\".\"{IM_VIEW}\" (total); \
                             CREATE INDEX hm_n ON \"{schema}\".\"{IM_VIEW}\" (n)"
                        ),
                    )
                    .await?;
                    pg_wait_idx_where(
                        &mut eng,
                        &client,
                        pgcase.id,
                        &schema,
                        IM_VIEW,
                        t_ready(),
                        |g| g.iter().any(|(n, ..)| n == "hm_total")
                            && g.iter().any(|(n, ..)| n == "hm_n"),
                    )
                    .await?;
                    let swapped = pg_table_oid(&client, &schema, IM_VIEW).await?;
                    // (a) the definition loses the column the second index stands on.
                    replace_definition(
                        &mut sc,
                        IM_VIEW,
                        &format!(
                            "CREATE VIEW {IM_VIEW} AS SELECT owner_id, SUM(amount) AS total FROM \
                             items GROUP BY owner_id; {IM_DECL}"
                        ),
                    )
                    .await?;
                    // (c) the swap goes on and the carriable set arrives on the table it swapped in.
                    let deadline = std::time::Instant::now() + t_ready();
                    let got = loop {
                        eng.check_alive()?;
                        let now = pg_table_oid(&client, &schema, IM_VIEW).await?;
                        let got = pg_idx(&client, &schema, IM_VIEW).await?;
                        if now != swapped
                            && got.iter().any(|(n, ..)| n == "i_total")
                            && got.iter().any(|(n, ..)| n == "hm_total")
                        {
                            break got;
                        }
                        ensure!(
                            std::time::Instant::now() <= deadline,
                            "{} (c) PG: the rebuild left the table it swapped in (the live name moved \
                             off relation {swapped}) without what it could carry: {got:?}",
                            pgcase.id,
                        );
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    };
                    ensure!(
                        !got.iter().any(|(n, ..)| n == "hm_n"),
                        "{} (c) PG: an index over a column the new definition does not have came \
                         back onto the table the rebuild swapped in: {got:?}",
                        pgcase.id,
                    );
                    expect_idx(pgcase.id, IM_VIEW, &got, pgcase.declared)?;
                    // (c) ONE ERROR, naming the index and the column it lost — no more, no less. The
                    // line is the family-shared verdict of `src/target/decls.rs`'s `fold_hand_made`.
                    let said = reported_lines(&eng.log_path, "hm_n")?;
                    ensure!(
                        said.len() == 1,
                        "{} (c) PG: an index a rebuild cannot carry is ONE ERROR line, it is \
                         {said:?}",
                        pgcase.id,
                    );
                    ensure!(
                        said[0].contains("ERROR") && said[0].contains("`n`"),
                        "{} (c) PG: the line must be an ERROR naming the missing column: {:?}",
                        pgcase.id,
                        said[0],
                    );
                    // (c) the swap completed for the view too: it serves one row per group of the
                    // source, the columns the NEW definition projects.
                    let want = rows(
                        &mut sc,
                        "SELECT owner_id FROM items GROUP BY owner_id ORDER BY owner_id",
                    )
                    .await?
                    .into_iter()
                    .map(|r| vec![r.first().and_then(|v| v.clone()).unwrap_or_default()])
                    .collect::<Vec<Vec<String>>>();
                    pg_wait_rows(
                        &mut eng,
                        &client,
                        pgcase.id,
                        &schema,
                        IM_VIEW,
                        &["owner_id"],
                        &want,)
                .await?;
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// The other shape a rebuild cannot carry, and the quieter one: MySQL 8.0.13+ stores
/// `CREATE INDEX hm_mix ON item_totals ((n * 2), total)`, an EXPRESSION part beside a column part.
/// Folding only the `STATISTICS` rows that have a column would re-create the operator's index as
/// `(total)` — its name kept, its key narrowed, nothing said. `fold_hand_made` refuses a mixed index
/// as it refuses a pure expression one (which is also what PostgreSQL's `indkey` read already did, so
/// the families agree), and the rebuild's whole report is then one ERROR line.
/// `edge · MYF (mysql, percona) · PG · MariaDB: n/a, no functional key parts (its server answers
/// 1064)`
/// (a) H1's script, then by hand `CREATE INDEX hm_mix ON item_totals ((n * 2), total)`; (b) corpus
/// `B`; (c) a rebuild — a source column's type changes, so the definition and the operator's index
/// are untouched — swaps in a table that carries `i_total` and NOT `hm_mix`, under any key.
#[test]
fn idx_a_rebuild_refuses_to_carry_a_mixed_expression_index_narrower() {
    scenario(
        "idx_a_rebuild_refuses_to_carry_a_mixed_expression_index_narrower",
        |ctx| async move {
            let case = im_case("lvt_im_mixexpr", &[IM_DECL]);
            let (_db, mut eng, mut sc) =
                open(&ctx, case.tag, case.ddl, &spec_of(case, None), &[]).await?;
            check_myf(&mut eng, &mut sc, case, "source").await?;
            // The product gate (#480's rule: a kind is decided per product, by the server): MariaDB
            // has no functional key parts, so the operator's index this case carries cannot exist
            // there — its server refuses the statement with 1064. Decided from that answer and the
            // server's own VERSION(), so a MariaDB that learns functional key parts runs the case
            // for real, and any other refusal is still this case's failure.
            const HM_MIX: &str = "CREATE INDEX hm_mix ON item_totals ((n * 2), total)";
            if let Err(e) = exec(&mut sc, HM_MIX).await {
                if server_code(&e) == Some(1064) && myf_is_mariadb(&mut sc).await? {
                    ctx.log(
                        "the mixed expression index does not apply here: MariaDB has no \
                         functional key parts (`CREATE INDEX hm_mix ON item_totals ((n * 2), \
                         total)` is ERROR 1064), so no operator can hand-make the index this case \
                         carries; it runs for real on MySQL and Percona",
                    );
                    return eng.stop().await;
                }
                return Err(e);
            }
            // The witness is the swap the engine announced after it renamed the new table under the
            // live name ([`myf_swaps`]), never `Metrics::full_rebuilds`, which moves when a build
            // STARTS (`Engine::start_next`, src/engine/build.rs) while the old table is still the one being served.
            let swapped = myf_swaps(&eng.log_path, IM_VIEW)?;
            let created = myf_create_time(&mut sc, IM_VIEW).await?;
            exec(&mut sc, "ALTER TABLE items MODIFY amount DOUBLE NOT NULL").await?;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                let got = myf_idx(&mut sc, IM_VIEW).await?;
                if myf_swaps(&eng.log_path, IM_VIEW)? > swapped
                    && got.iter().any(|(n, ..)| n == "i_total")
                {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): the rebuild did not swap in a table carrying its declared index (the \
                     engine has announced {} swap(s) under this name, it had {swapped}; the live \
                     table was created at {created:?} and carries {got:?})",
                    case.id,
                    myf_swaps(&eng.log_path, IM_VIEW)?,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            let got = myf_idx(&mut sc, IM_VIEW).await?;
            ensure!(
                !got.iter().any(|(n, ..)| n == "hm_mix"),
                "{} (c): a mixed expression index came back across the rebuild — a key of the \
                 columns alone is a DIFFERENT index wearing the operator's name: {got:?}",
                case.id,
            );
            let said = reported_lines(&eng.log_path, "hm_mix")?;
            ensure!(
                said.len() == 1,
                "{} (c): an index a rebuild cannot carry is ONE ERROR line, it is {said:?}",
                case.id,
            );
            ensure!(
                said[0].contains("ERROR") && said[0].contains("expression"),
                "{} (c): the line must be an ERROR saying what cannot be re-created: {:?}",
                case.id,
                said[0],
            );
            println!(
                "MEASURED {} (c): the table the rebuild swapped in (previous one created \
                 {created:?}) carries {got:?}, and the engine's whole report on the mixed index is \
                 {said:?}",
                case.id,
            );
            eng.stop().await?;
            // (c) the same on a PostgreSQL target, where this is the quieter hazard in its sharpest
            // form: `pg_index.indkey` marks an expression part with a `0` and the engine's column read
            // (`unnest(indkey)` joined to `pg_attribute`) simply does not see that part, so a carry that
            // trusted the column array alone would re-create `hm_mix` on the new table as `(total)` —
            // the operator's name wearing a NARROWER key. What refuses it is the same `0` the catalog
            // reported: `hand_made` sets `why` and `fold_hand_made` keeps the whole index out, which is
            // why the ERROR line here is the MySQL case's line, word for word.
            let pgcase = im_case("lvt_im_mixexpr_pg", &[IM_DECL]);
            with_pg(
                &ctx,
                pgcase,
                Some("pg"),
                &[],
                move |client, schema, mut eng, mut sc| async move {
                    settle(&mut eng, &mut sc, pgcase.id, IM_VIEW, "pg", "ready", t_ready()).await?;
                    // (a) the operator's mixed index: an expression part beside a column part.
                    pg_exec(
                        &client,
                        "IM-mixexpr (a): the operator's mixed expression index",
                        &format!(
                            "CREATE INDEX hm_mix ON \"{schema}\".\"{IM_VIEW}\" ((n * 2), total)"
                        ),
                    )
                    .await?;
                    let swapped = pg_table_oid(&client, &schema, IM_VIEW).await?;
                    // (b) a rebuild that touches neither the definition nor the operator's index.
                    exec(&mut sc, "ALTER TABLE items MODIFY amount DOUBLE NOT NULL").await?;
                    // (c) the swap goes on and brings the declared index; the witness is the live name
                    // pointing at a new relation, never `full_rebuilds` (`Engine::start_next`, src/engine/build.rs).
                    let deadline = std::time::Instant::now() + t_ready();
                    let got = loop {
                        eng.check_alive()?;
                        let now = pg_table_oid(&client, &schema, IM_VIEW).await?;
                        let got = pg_idx(&client, &schema, IM_VIEW).await?;
                        if now != swapped && got.iter().any(|(n, ..)| n == "i_total") {
                            break got;
                        }
                        ensure!(
                            std::time::Instant::now() <= deadline,
                            "{} (c) PG: the rebuild did not swap in a table carrying its declared \
                             index (the live name moved off relation {swapped}): {got:?}",
                            pgcase.id,
                        );
                        tokio::time::sleep(Duration::from_millis(50)).await;
                    };
                    ensure!(
                        !got.iter().any(|(n, ..)| n.starts_with("hm_mix")),
                        "{} (c) PG: a mixed expression index came back across the rebuild — a key of \
                         the columns alone is a DIFFERENT index wearing the operator's name: {got:?}",
                        pgcase.id,
                    );
                    let said = reported_lines(&eng.log_path, "hm_mix")?;
                    ensure!(
                        said.len() == 1,
                        "{} (c) PG: an index a rebuild cannot carry is ONE ERROR line, it is {said:?}",
                        pgcase.id,
                    );
                    ensure!(
                        said[0].contains("ERROR") && said[0].contains("expression"),
                        "{} (c) PG: the line must be an ERROR saying what cannot be re-created: {:?}",
                        pgcase.id,
                        said[0],
                    );
                    eng.stop().await
                },
            )
            .await
        },
    );
}

/// A definition may carry a broken index line: the view is accepted, it runs, and the RECONCILER —
/// not the parser — writes the ERROR, once when the declaration first appears and once again at
/// EVERY start, and never on the periodic recheck (owner, 2026-12-04). The good declarations of the
/// same definition are built all the same. `edge · MYF · PG`
/// (a) H1's script, then the definition gains a broken line (`i_ghost` over a column the view does
/// not have) beside a good one (`i_late` over `n`); (b) corpus `B`; (c) the view is `ready` and
/// serves its rows, `i_late` is built, `i_ghost` never reaches the table and is recorded with the
/// column it misses, its ERROR is exactly one line, and the periodic pass that runs twice more adds
/// none; after a start it is exactly one line again in the new log.
#[test]
fn idx_a_broken_declaration_says_once_then_again_at_every_start() {
    scenario(
        "idx_a_broken_declaration_says_once_then_again_at_every_start",
        |ctx| async move {
            let case = im_case("lvt_im_broken", &[IM_DECL]);
            let (db, mut eng, mut sc) = open(
                &ctx,
                case.tag,
                case.ddl,
                &spec_of(case, None),
                &[("LAZYVIEW_TEST_INDEX_RECHECK_MS", "400")],
            )
            .await?;
            check_myf(&mut eng, &mut sc, case, "source").await?;
            let before = eng.snapshot();
            // (a) the operator's edit: one good line and one broken one, in the same definition.
            append_statement(
                &mut sc,
                IM_VIEW,
                "CREATE INDEX i_ghost ON item_totals (ghost)",
            )
            .await?;
            append_statement(&mut sc, IM_VIEW, "CREATE INDEX i_late ON item_totals (n)").await?;
            // (c) the good half is built; the view keeps running.
            let got = myf_wait_idx(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                &["i_total", "i_late"],
                t_ready(),
            )
            .await?;
            ensure!(
                !got.iter().any(|(n, ..)| n == "i_ghost"),
                "{} (c): the broken declaration reached the table: {got:?}",
                case.id,
            );
            settle(
                &mut eng,
                &mut sc,
                case.id,
                IM_VIEW,
                "source",
                "ready",
                t_ready(),
            )
            .await?;
            // (c) the record names it and the column it misses.
            let deadline = std::time::Instant::now() + t_ready();
            let rec = loop {
                eng.check_alive()?;
                let rec = failed_record(&mut sc, IM_VIEW, "source").await?;
                if rec.iter().any(|f| f.index == "i_ghost") {
                    break rec;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): the broken declaration was never recorded in \
                     `_lazyview_state.failed_indexes`: {rec:?}",
                    case.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            let ghost = rec.iter().find(|f| f.index == "i_ghost").unwrap();
            ensure!(
                ghost.reason.contains("ghost"),
                "{} (c): the record of `i_ghost` must name the column it misses: {:?}",
                case.id,
                ghost,
            );
            // (c) ONE ERROR for it, and the periodic pass adds none: it is witnessed as having run
            // (two more reads of the target), not as having had time.
            ensure!(
                failed_error_lines(&eng.log_path, "i_ghost")? == 1,
                "{} (c): the broken declaration is ONE ERROR when it appears: {:?}",
                case.id,
                reported_lines(&eng.log_path, "i_ghost")?,
            );
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads >= base + 2 {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): the periodic pass did not run twice more to be measured against",
                    case.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ensure!(
                failed_error_lines(&eng.log_path, "i_ghost")? == 1,
                "{} (c): the periodic recheck re-logged the broken declaration: {:?}",
                case.id,
                reported_lines(&eng.log_path, "i_ghost")?,
            );
            // (c) the rebuild the good declaration never needed: still no rebuild of this view.
            ensure!(
                eng.snapshot().since(&before).full_rebuilds == 0,
                "{} (c): a broken index line rebuilt its view",
                case.id,
            );
            // (c) every start says it again — once. What is waited for first is the start having
            // done its own work: the first reconcile pass reading this target's indexes can only
            // happen after startup read `_lazyview_state` back, which is the read that produces the
            // line. `start_engine` returns while the engine is still connecting, and counting the
            // lines before that counts an empty file (measured: engine-1.log held 0 lines).
            eng.stop().await?;
            let mut eng = ctx.start_engine(
                &db,
                &[("LAZYVIEW_TEST_INDEX_RECHECK_MS", "400")],
            )?;
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads > base {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): after the start the reconcile never asked this target, so the record \
                     the start read back was never judged",
                    case.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ensure!(
                failed_error_lines(&eng.log_path, "i_ghost")? == 1,
                "{} (c): the start said the broken declaration {} times: {:?}",
                case.id,
                failed_error_lines(&eng.log_path, "i_ghost")?,
                reported_lines(&eng.log_path, "i_ghost")?,
            );
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads >= base + 2 {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c): the periodic pass after the start did not run",
                    case.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ensure!(
                failed_error_lines(&eng.log_path, "i_ghost")? == 1,
                "{} (c): the recheck after the start added to the broken declaration's ERROR: {:?}",
                case.id,
                reported_lines(&eng.log_path, "i_ghost")?,
            );
            eng.stop().await?;
            // (c) the same cadence on a PostgreSQL target, where the line is written by neither the
            // parser nor twice: the reconciler asks the target, the target answers 42703 for a column the
            // view never projected, and the engine's ONE line — `Engine::load_idx_records` (src/engine/indexes.rs), shared by the
            // two families — is what carries it. The cadence IS the case, and the family must not change
            // it: once when the declaration appears, once again at every start, never on the periodic
            // pass. So every count here is taken after a pass witnessed as having run (the target's own
            // catalog reads), never after a pause. And the refusal leaves the target clean: a
            // `CREATE INDEX CONCURRENTLY` the server rejects at analysis leaves no relation at all, so an
            // `i_ghost` of ANY validity on the table is this leg's red.
            let Some(server) =
                pg::pg_target_or_note(&ctx, "IM-broken", "indexes (postgres target)")
            else {
                return Ok(());
            };
            let pgcase = im_case("lvt_im_broken_pg", &[IM_DECL]);
            let pgdb = pg::new_pg_db(&server, "lvt_im_broken_pg").await?;
            pg::leg_ran(&ctx.test, "IM-broken", &server);
            let mut env = target_env(&[("pg", &pgdb.dsn)]);
            env.push((
                "LAZYVIEW_TEST_INDEX_RECHECK_MS".to_string(),
                "400".to_string(),
            ));
            let (src, mut eng, mut sc) = open(
                &ctx,
                pgcase.tag,
                pgcase.ddl,
                &spec_of(pgcase, Some("pg")),
                &ov_refs(&env),
            )
            .await?;
            let cl = pg::connect(&pgdb.dsn).await?;
            let sch = pgdb.schema.clone();
            settle(
                &mut eng,
                &mut sc,
                pgcase.id,
                IM_VIEW,
                "pg",
                "ready",
                t_ready(),
            )
            .await?;
            let before = eng.snapshot();
            // (a) the operator's edit: one good line and one broken one, in the same definition.
            append_statement(
                &mut sc,
                IM_VIEW,
                "CREATE INDEX i_ghost ON item_totals (ghost)",
            )
            .await?;
            append_statement(&mut sc, IM_VIEW, "CREATE INDEX i_late ON item_totals (n)").await?;
            // (c) the good half is built on the target while the view keeps serving its rows.
            pg_wait_idx_where(&mut eng, &cl, pgcase.id, &sch, IM_VIEW, t_ready(), |g| {
                pg_has(g, &["n"], false).is_some() && pg_has(g, &["total"], false).is_some()
            })
            .await?;
            settle(
                &mut eng,
                &mut sc,
                pgcase.id,
                IM_VIEW,
                "pg",
                "ready",
                t_ready(),
            )
            .await?;
            // (c) the broken half never reaches the table, in any state.
            let got = pg_idx(&cl, &sch, IM_VIEW).await?;
            ensure!(
                !got.iter().any(|(n, ..)| n.contains("i_ghost")),
                "{} (c) PG: the broken declaration reached the target: {got:?}",
                pgcase.id,
            );
            // (c) the record names it, and names the column it misses.
            let deadline = std::time::Instant::now() + t_ready();
            let rec = loop {
                eng.check_alive()?;
                let rec = failed_record(&mut sc, IM_VIEW, "pg").await?;
                if rec.iter().any(|f| f.index == "i_ghost") {
                    break rec;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c) PG: the broken declaration never appeared in \
                     `_lazyview_state.failed_indexes` for the target: {rec:?}",
                    pgcase.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            };
            let ghost = rec
                .iter()
                .find(|f| f.index == "i_ghost")
                .expect("the loop above waits for it");
            ensure!(
                ghost.reason.contains("ghost"),
                "{} (c) PG: the record of `i_ghost` must name the column it misses: {ghost:?}",
                pgcase.id,
            );
            // (c) ONE ERROR for it, and the periodic pass that runs twice more adds none.
            ensure!(
                failed_error_lines(&eng.log_path, "i_ghost")? == 1,
                "{} (c) PG: a broken declaration is ONE ERROR when it appears: {:?}",
                pgcase.id,
                reported_lines(&eng.log_path, "i_ghost")?,
            );
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads >= base + 2 {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c) PG: the periodic pass never ran the twice this case measures against",
                    pgcase.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ensure!(
                failed_error_lines(&eng.log_path, "i_ghost")? == 1,
                "{} (c) PG: the periodic recheck re-logged the broken declaration: {:?}",
                pgcase.id,
                reported_lines(&eng.log_path, "i_ghost")?,
            );
            // (c) and a declaration the target cannot build rebuilt nothing.
            ensure!(
                eng.snapshot().since(&before).full_rebuilds == 0,
                "{} (c) PG: a broken index line rebuilt its view on the target",
                pgcase.id,
            );
            // (c) every start says it again — once, in the new log. The wait is the start having asked the
            // target (the read that judges the record the start loaded), never a pause: `start_engine`
            // returns while the engine is still connecting, and lines counted before that read are an
            // empty file, which would make this assertion pass for the wrong reason.
            eng.stop().await?;
            let mut eng = ctx.start_engine(&src, &ov_refs(&env))?;
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads > base {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c) PG: after the start the reconcile never asked this target, so the record the \
                     start read back was never judged",
                    pgcase.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ensure!(
                failed_error_lines(&eng.log_path, "i_ghost")? == 1,
                "{} (c) PG: the start said the broken declaration {} times: {:?}",
                pgcase.id,
                failed_error_lines(&eng.log_path, "i_ghost")?,
                reported_lines(&eng.log_path, "i_ghost")?,
            );
            let base = eng.snapshot().index_catalog_reads;
            let deadline = std::time::Instant::now() + t_ready();
            loop {
                eng.check_alive()?;
                if eng.snapshot().index_catalog_reads >= base + 2 {
                    break;
                }
                ensure!(
                    std::time::Instant::now() <= deadline,
                    "{} (c) PG: the periodic pass after the start never ran",
                    pgcase.id,
                );
                tokio::time::sleep(Duration::from_millis(50)).await;
            }
            ensure!(
                failed_error_lines(&eng.log_path, "i_ghost")? == 1,
                "{} (c): the recheck after the start added to the broken declaration's ERROR: {:?}",
                pgcase.id,
                reported_lines(&eng.log_path, "i_ghost")?,
            );
            drop(cl);
            eng.stop().await?;
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
            Ok(())
        },
    );
}

/// The recheck pass judged in the engine's OWN unit: watch a whole number of the periods the pass
/// itself runs on, and bound what it read period by period.
///
/// A rate has no witness until the window is measured in the unit the measured thing runs on. This
/// leg used to count wall-clock seconds, allow `rounds + 1` reads over `rounds` *estimated* periods
/// (`secs / RECHECK + 1`), and leave the loop at the first poll that saw two reads answer. A pass that
/// asked per view — three reads of one target in a period, the thing the owner forbade on 2026-12-04
/// — passed that shape whenever its burst happened to land after the eighth second of the window, and
/// both servers were green on it. Here the window is a sequence of complete recheck periods recorded
/// by the engine: a period is closed once every expected view has either finished its round for that
/// period or started a later one, which proves that it cannot still owe the earlier period. Reads
/// carry the period of the round that produced them, so reads are counted by engine events rather
/// than by the wall-clock time of a test poll. What it bounds:
///
/// * **Every complete period holds at most `targets` reads** — one per target, the owner's bound —
///   plus the one a round straddling the boundary can carry. Three views of one target are `targets =
///   1` against a per-view pass's `3`, in every recorded period.
/// * **The window as a whole holds at most `periods × targets + views`**: the cadence, plus the read
///   each of the rounds the setup still owed may answer (a round that has something to do — the
///   confirm of an index the setup's `CREATE INDEX` just made, a refusal just recorded, a parked
///   metadata lock — "is never held to the grid", [`idx_next_due`]'s own words, so a tail of those
///   can reach into the window; there is at most one of them per view the setup converged). A burst
///   escapes the per-period bound only by failing this one, and a per-view pass fails both.
/// * **No fewer than `periods × targets`, less one**: a pass that stopped asking is not the same
///   achievement as a pass that asks once, and a round re-arms from its own finish, so it can slip a
///   boundary and leave one period empty while the next carries two.
/// * **And no two reads of ONE target nearer together than the pass's read window**
///   (the engine's effective half-period read window), timed on the monotonic clock of the poll
///   loop: a round re-arms only after it has ended, so nothing the engine does legitimately puts two
///   reads of a target nearer than half a period, while reads that arrive within one round trip's
///   width — what asking per view looks like — cannot be anything else. That is the witness no total
///   gives, and it is free here: the loop that waits for the grid to advance watches the counter
///   anyway.
///
/// The first complete period is the lead-in, so what the window measures is the pass AT REST: the
/// caller has just watched every view converge. The following complete periods are counted by the
/// engine's own round boundaries, never by the wall-clock time of a test poll.
///
/// It returns nothing but a verdict, and measures what it saw into the run's log — the reads per
/// period, the closest spacing, the polls — so a red says what the pass did rather than only that the
/// leg disagreed with it.
type RecheckRoundCounts = BTreeMap<(String, u64), (u64, u64)>;

fn closed_recheck_periods(
    events: &[lazyview::config::IndexRecheckEvent],
    views: u64,
) -> BTreeSet<(String, u64)> {
    let mut rounds: BTreeMap<(String, u64), RecheckRoundCounts> = BTreeMap::new();
    let mut active: BTreeMap<String, BTreeSet<String>> = BTreeMap::new();
    let mut started_periods: BTreeMap<(String, String), BTreeSet<u64>> = BTreeMap::new();
    for event in events {
        use lazyview::config::IndexRecheckEvent::{RoundFinished, RoundStarted};
        let (view, target, period, round, started) = match event {
            RoundStarted {
                view,
                target,
                period,
                round,
            } => (view, target, period, round, true),
            RoundFinished {
                view,
                target,
                period,
                round,
            } => (view, target, period, round, false),
            _ => continue,
        };
        active
            .entry(target.clone())
            .or_default()
            .insert(view.clone());
        if started {
            started_periods
                .entry((target.clone(), view.clone()))
                .or_default()
                .insert(*period);
        }
        let counts = rounds
            .entry((target.clone(), *period))
            .or_default()
            .entry((view.clone(), *round))
            .or_insert((0, 0));
        if started {
            counts.0 += 1;
        } else {
            counts.1 += 1;
        }
    }
    rounds
        .into_iter()
        .filter_map(|(key, rounds)| {
            let (target, period) = key;
            let expected = active.get(&target)?;
            if expected.len() as u64 != views || rounds.is_empty() {
                return None;
            }
            if rounds
                .values()
                .any(|(started, finished)| *started > 1 || *finished > 1 || *finished > *started)
            {
                return None;
            }
            let complete = expected.iter().all(|view| {
                let finished = rounds.iter().any(|((other, _), (started, finished))| {
                    other == view && *started == 1 && *finished == 1
                });
                finished
                    || started_periods
                        .get(&(target.clone(), view.clone()))
                        .is_some_and(|periods| periods.iter().any(|later| *later > period))
            });
            complete.then_some((target, period))
        })
        .collect()
}

#[test]
fn recheck_periods_close_after_each_started_round_finishes() {
    use lazyview::config::IndexRecheckEvent::{RoundFinished, RoundStarted};
    let start = |view: &str, period: u64, round: u64| RoundStarted {
        view: view.to_string(),
        target: "pg".to_string(),
        period,
        round,
    };
    let finish = |view: &str, period: u64, round: u64| RoundFinished {
        view: view.to_string(),
        target: "pg".to_string(),
        period,
        round,
    };
    let staggered = [
        start("a", 1, 1),
        finish("a", 1, 1),
        start("b", 2, 2),
        finish("b", 2, 2),
        start("a", 3, 3),
        start("b", 4, 4),
    ];
    let closed = closed_recheck_periods(&staggered, 2);
    assert!(closed.contains(&("pg".to_string(), 1)));
    assert!(closed.contains(&("pg".to_string(), 2)));
    assert!(!closed.contains(&("pg".to_string(), 3)));
    assert!(closed_recheck_periods(&staggered[..2], 2).is_empty());
    let duplicate = [
        start("a", 1, 1),
        finish("a", 1, 1),
        finish("a", 1, 1),
        start("a", 2, 2),
    ];
    assert!(!closed_recheck_periods(&duplicate, 2).contains(&("pg".to_string(), 1)));
}

async fn idx_bound_reads_per_period(
    eng: &mut Engine,
    what: &str,
    targets: u64,
    views: u64,
    periods: u64,
) {
    assert!(
        periods >= 2,
        "{what}: this leg bounds a CADENCE, so the window needs at least two periods (asked for \
         {periods})"
    );
    assert_eq!(
        targets, 1,
        "{what}: the recheck event witness is for one target per engine"
    );
    let period = eng.cfg.index_recheck;
    let ttl = period / 2;
    assert!(period > Duration::ZERO && ttl < period);
    let events = eng
        .cfg
        .test_index_recheck_events
        .as_ref()
        .cloned()
        .unwrap_or_else(|| panic!("{what}: the accelerated recheck hook did not arm its events"));
    let start = events.lock().unwrap().len();
    let deadline = std::time::Instant::now() + t_ready();
    let mut polls = 0u32;
    let (target, window, snapshot) = loop {
        eng.check_alive().unwrap();
        let snapshot = events.lock().unwrap().clone();
        let closed = closed_recheck_periods(&snapshot[start..], views);
        let mut by_target: BTreeMap<String, Vec<u64>> = BTreeMap::new();
        for (target, period) in closed {
            by_target.entry(target).or_default().push(period);
        }
        let mut found = None;
        for (target, mut observed) in by_target {
            observed.sort_unstable();
            let width = periods as usize + 1;
            if observed.len() < width {
                continue;
            }
            found = Some((target, observed[..width].to_vec()));
            break;
        }
        if let Some((target, window)) = found {
            break (target, window, snapshot);
        }
        let tail = snapshot.iter().rev().take(40).collect::<Vec<_>>();
        assert!(
            std::time::Instant::now() <= deadline,
            "{what}: no complete recheck window of {periods} periods was recorded after {polls} \
             polls; events: {tail:?}"
        );
        tokio::time::sleep(HARNESS_POLL).await;
        polls += 1;
    };
    let read_events: Vec<(Option<u64>, u64, u64)> = snapshot[start..]
        .iter()
        .filter_map(|event| match event {
            lazyview::config::IndexRecheckEvent::Read {
                target: other,
                period,
                at_ms,
                reads,
            } if other == &target => Some((*period, *at_ms, *reads)),
            _ => None,
        })
        .collect();
    let cadence = periods * targets;
    let buckets: Vec<u64> = window
        .windows(2)
        .map(|pair| {
            read_events
                .iter()
                .filter(|(p, _, _)| *p == Some(pair[1]))
                .map(|(_, _, r)| *r)
                .collect::<BTreeSet<_>>()
                .len() as u64
        })
        .collect();
    let reads = buckets.iter().sum::<u64>();
    let measured = &window[1..];
    let mut times: Vec<(u64, u64)> = read_events
        .iter()
        .filter(|(p, _, _)| p.is_some_and(|p| measured.contains(&p)))
        .map(|(_, at, r)| (*r, *at))
        .collect();
    times.sort_unstable();
    times.dedup_by_key(|(reads, _)| *reads);
    let gaps: Vec<Duration> = times
        .windows(2)
        .map(|pair| Duration::from_millis(pair[1].1.saturating_sub(pair[0].1)))
        .collect();
    let closest = gaps.iter().min().copied();
    for (i, held) in buckets.iter().enumerate() {
        let n = i + 1;
        assert!(
            *held <= targets + 1,
            "{what}: recheck period {n} of {periods} held {held} catalog reads of {targets} \
             target(s) carrying {views} view(s) ({period:#?} each, {polls} polls, the window held \
             {buckets:?}): one read per target per period is the owner's bound of 2026-12-04, plus \
             the one a round straddling the boundary can carry. {views} reads in a period is a pass \
             that asks per view."
        );
    }
    assert!(
        reads <= cadence + views,
        "{what}: {reads} catalog reads of {targets} target(s) carrying {views} view(s) over \
         {periods} complete recheck periods ({buckets:?}, {polls} polls): the cadence is {cadence}, \
         with only the {views} setup rounds allowed as an allowance"
    );
    assert!(
        reads + 1 >= cadence,
        "{what}: only {reads} catalog reads of {targets} target(s) over {periods} complete recheck \
         periods ({buckets:?}, {polls} polls): the periodic pass must ASK again on each period — its \
         read window is half of it ({ttl:?}), so an answer that is young is not an answer that was \
         never needed"
    );
    for (i, gap) in gaps.iter().enumerate() {
        let (a, b) = (i + 1, i + 2);
        assert!(
            *gap >= ttl.saturating_sub(2 * HARNESS_POLL),
            "{what}: reads {a} and {b} of the window were {gap:?} apart, nearer than the pass's own \
             read window ({ttl:?}): a round re-arms only after it ends, so reads inside one round \
             trip are what asking per view looks like"
        );
    }
    engineproc::measured(format!(
        "{what}: {reads} catalog reads of {targets} target(s) / {views} view(s) over {periods} \
         complete recheck periods ({period:#?}, {polls} polls, {} events) = {buckets:?}, bounded at \
         {} per period and {cadence}+{views} in the window; closest two reads {} apart against the \
         {ttl:?} the pass re-arms on",
        snapshot.len() - start,
        targets + 1,
        closest
            .map(|d| format!("{d:?}"))
            .unwrap_or_else(|| "n/a (fewer than two reads)".to_string()),
    ));
}

/// The bound the owner put on the periodic pass (2026-12-04): ONE catalog read per TARGET per
/// recheck period, covering every view routed at it — "once per index set per table per cycle" is
/// the promise, and a view added to a target adds work to that one read and no read of its own. The
/// counter is the engine's own (`index_catalog_reads`), counted per round trip: `performance_schema`
/// is off on these servers, so the engine is the only witness. `edge · MYF`
/// (a) three views, each with one declaration, all on the same target; (b) corpus `B`; (c) once the
/// three are converged, four whole periods of the engine's own grid, bounded period by period by
/// [`idx_bound_reads_per_period`] — which is the whole point of (c): a window counted in seconds
/// cannot say what a rate is, and this leg passed while a per-view pass answered three reads a
/// period. `edge · MYF · PG`
#[test]
fn idx_the_recheck_asks_a_target_once_per_period_not_once_per_view() {
    scenario(
        "idx_the_recheck_asks_a_target_once_per_period_not_once_per_view",
        |ctx| async move {
            let src = ctx.new_db("lvt_im_reads").await?;
            let mut c = src.conn().await?;
            exec_all(&mut c, B).await?;
            ensure_lazyview_table(&mut c).await?;
            let views: [(&str, &str, &str, &str); 3] = [
                ("item_totals", SEL_TOTALS, IM_DECL, "i_total"),
                (
                    "entity_names",
                    SEL_NAMES,
                    "CREATE INDEX i_name ON entity_names (name)",
                    "i_name",
                ),
                (
                    "item_lines",
                    SEL_LINKS,
                    "CREATE INDEX i_amount ON item_lines (amount)",
                    "i_amount",
                ),
            ];
            let mut specs = Vec::new();
            for &(name, select, decl, _) in views.iter() {
                let mut s = ViewSpec::new(name, Kind::Incremental, select);
                s.definition = script(name, select, &[decl]);
                specs.push(s);
            }
            add_views(&mut c, &specs).await?;
            let mut eng = ctx.start_engine(&src, &[("LAZYVIEW_TEST_INDEX_RECHECK_MS", "400")])?;
            for &(name, _, _, idx) in views.iter() {
                settle(
                    &mut eng,
                    &mut c,
                    "IM-reads",
                    name,
                    "source",
                    "ready",
                    t_ready(),
                )
                .await?;
                myf_wait_idx(&mut eng, &mut c, "IM-reads", name, &[idx], t_ready()).await?;
            }
            // Steady state: all three are converged, so the only thing left for the pass to do is the
            // periodic read of the target they share. Four complete recheck periods, bounded one by
            // one after a lead-in: one target carrying three views, so a pass that asked per view
            // would read three times a period here.
            idx_bound_reads_per_period(&mut eng, "IM-reads (c)", 1, 3, 4).await;
            eng.stop().await?;
            // (c) the same bound on a PostgreSQL target, where it is the more expensive promise to
            // keep: the read that judges the pass is the target's own catalog — `pg_index` joined to
            // `pg_attribute`, one query per round trip, not one per view — and this family has no
            // `information_schema.STATISTICS` for the pass to lean on. Three views routed at ONE
            // PostgreSQL target, each declaring one index, so a pass that asked per view would pay
            // about three reads a period here too. The counter is the engine's own
            // (`index_catalog_reads`) and the engine's recheck events, never a wall-clock window.
            let Some(server) = pg::pg_target_or_note(&ctx, "IM-reads", "indexes (postgres target)")
            else {
                return Ok(());
            };
            let pgdb = pg::new_pg_db(&server, "lvt_im_reads_pg").await?;
            pg::leg_ran(&ctx.test, "IM-reads", &server);
            let src2 = ctx.new_db("lvt_im_reads_pg").await?;
            let mut c2 = src2.conn().await?;
            exec_all(&mut c2, B).await?;
            ensure_lazyview_table(&mut c2).await?;
            /// The column each view's one declaration covers, in the order of `views`.
            const COLS: [&str; 3] = ["total", "name", "amount"];
            let mut specs = Vec::new();
            for &(name, select, decl, _) in views.iter() {
                let mut s = ViewSpec::new(name, Kind::Incremental, select).with_targets("pg");
                s.definition = script(name, select, &[decl]);
                specs.push(s);
            }
            add_views(&mut c2, &specs).await?;
            let mut env = target_env(&[("pg", &pgdb.dsn)]);
            env.push((
                "LAZYVIEW_TEST_INDEX_RECHECK_MS".to_string(),
                "400".to_string(),
            ));
            let mut eng = ctx.start_engine(&src2, &ov_refs(&env))?;
            let cl = pg::connect(&pgdb.dsn).await?;
            let sch = pgdb.schema.clone();
            for (i, &(name, _, _, _)) in views.iter().enumerate() {
                settle(
                    &mut eng,
                    &mut c2,
                    "IM-reads",
                    name,
                    "pg",
                    "ready",
                    t_ready(),
                )
                .await?;
                let col = COLS[i];
                pg_wait_idx_where(&mut eng, &cl, "IM-reads", &sch, name, t_ready(), |g| {
                    pg_has(g, &[col], false).is_some()
                })
                .await?;
            }
            // Steady state: all three converged, so the only work left is the periodic read of the
            // one target they share. Same proof as the MySQL leg, on the engine's own grid: four
            // whole periods bounded one by one, and the same witness that a PostgreSQL target's
            // catalog is asked once a period and not once a view.
            idx_bound_reads_per_period(&mut eng, "IM-reads (c) PG", 1, 3, 4).await;
            // and the three keys the definitions declare are all still on their tables: the bound is
            // a bound on how often the pass asks, not on what it keeps.
            for (i, &(name, _, _, _)) in views.iter().enumerate() {
                let got = pg_idx(&cl, &sch, name).await?;
                ensure!(
                    pg_has(&got, &[COLS[i]], false).is_some(),
                    "IM-reads (c) PG: {name} lost its declared index over `{}` while the periodic                      pass was counting its reads: {got:?}",
                    COLS[i],
                );
            }
            drop(cl);
            pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
            eng.stop().await
        },
    );
}

// ---------------------------------------------------------------------------------------------
// #661: a unique value the write order cannot see — the target, not the client, is the authority
// ---------------------------------------------------------------------------------------------
//
// Three legs, one per answer the write layer gives when the target refuses a value:
//
// * [`idx_unique_accent_insensitive_handover_keeps_the_index`] — a collation whose NAME says the
//   accents do not matter: the plan compares values that way too, orders the hand-over, and the
//   target refuses nothing (`mv_writes_deferred` stays 0).
// * [`idx_unique_accent_insensitive_handover_waits_for_the_value`] — the same traffic under an
//   accent-insensitive collation whose name says nothing of the kind, which no client comparison can
//   know: the take is refused and WAITS, the chunk's other statements free the value, and the index
//   is kept (`mv_writes_deferred` at least 1). This is the leg #661 is about.
// * [`idx_unique_accent_insensitive_refused_no_frees`] — a value nothing in the chunk frees: the
//   wait ends with nothing more written, and the target's own refusal is the answer, with the index
//   dropped and recorded once as before #661.
//
// All three run over both write shapes (keyed rows upserted in place, keyless rows written as a
// multiset) and on the MySQL family only: a table lazyview creates on a PostgreSQL target carries
// the database's default collation, so `'cafe'` and `'café'` are two values there and no engine-level
// leg over a PostgreSQL target can meet the refusal. The same hand-over on a hand-made
// nondeterministic ICU collation — `'café'`, `'cafe'` and `'CAFE'` one value, verified on the pinned
// pg17 server — is `live::write_tx_defers_a_23505_and_keeps_the_chunk`, in the target's own module,
// where the statements are counted.

/// The corpus of the three #661 legs: a table whose `code` column is compared under an
/// accent-insensitive collation the leg probed ([`ai_collation`]) — `keyed` decides whether the
/// source has a primary key, which is what decides whether the view's rows have a row key at all
/// (docs/internals.md: one without a primary key is written as a multiset, #399). The keyed source
/// also carries `code` as its own NOT NULL UNIQUE key, so the view's `SELECT id, code, w` proves the
/// declared `u_code` (R3, owner 2026-12-29); the keyless one has no key at all, so the proof gate
/// refuses the declaration there. The equality a UNIQUE compares by is the server's own under that
/// collation, never one the write layer computes.
fn aic_corpus(coll: &str, keyed: bool) -> Vec<String> {
    vec![
        format!(
            "CREATE TABLE notes (id INT{}, code VARCHAR(16) CHARACTER SET utf8mb4 COLLATE {coll} \
             NOT NULL, w INT NOT NULL{}) ENGINE=InnoDB",
            if keyed { " PRIMARY KEY" } else { "" },
            if keyed {
                ", UNIQUE KEY u_src_code (code)"
            } else {
                ""
            },
        ),
        "INSERT INTO notes VALUES (1,'x',5),(2,'café',5)".to_string(),
    ]
}

/// Whether the leg wants a collation the plan's own comparison knows ([`Ai::Folded`]) or one it
/// cannot know ([`Ai::Blind`]) — the two halves of the answer to a refused value (see the banner of
/// this section, and `crate::mv::is_accent_insensitive` for what lazyview vouches for).
#[derive(Clone, Copy, PartialEq, Debug)]
enum Ai {
    /// The name says the accents do not matter (`utf8mb4_0900_ai_ci`, `uca1400_ai_ci`, …) and lazyview
    /// reads that name: the plan compares `'café'` and `'cafe'` as one value and orders the chunk.
    Folded,
    /// The server deems the two spellings one value while the name says nothing about accents
    /// (`utf8mb4_unicode_520_ci`, `utf8mb4_polish_ci`, …): no client comparison can know it, so the
    /// write layer must learn it from the refusal ([`crate::mv::defer`]).
    Blind,
}

/// Whether this server compares `a` and `b` as ONE value under `name` — asked of the server itself,
/// never read from the name's shape (`'café'` vs `'cafe'` for accents, `'cafe'` vs `'CAFE'` for case).
async fn ai_eq(c: &mut Conn, name: &str, a: &str, b: &str) -> bool {
    rows(
        c,
        &format!("SELECT _utf8mb4'{a}' COLLATE {name} = _utf8mb4'{b}' COLLATE {name}"),
    )
    .await
    .unwrap_or_default()
    .first()
    .and_then(|r| r.first())
    .and_then(|x| x.as_deref())
        == Some("1")
}

/// An accent-insensitive, case-insensitive utf8mb4 collation of this server of the kind `want`
/// asks for, probed rather than named per flavor: the names differ across the family and across
/// versions (`uca1400_ai_ci` is MariaDB 11.4+), and a corpus that silently got a collation which
/// does NOT deem the two spellings equal would leave the leg passing on nothing. Two things are
/// asked of the server itself, never assumed from the name: that it compares `'café'` with `'cafe'`
/// and `'cafe'` with `'CAFE'` as one value. `None` is a server with no such collation of the wanted
/// kind, which the leg reports instead of pretending to prove.
///
/// A name lazyview's folding rule claims ([`lazyview::mv::is_accent_insensitive`], the `Folded` list)
/// is held to that claim on every server that has it: a server that does not fold accents the way the
/// rule says fails here, where the reason is named, rather than letting the plan order a chunk against
/// an equality the target does not make. A `Blind` name the rule has come to claim is passed over —
/// the rule widening is not this leg's business, it only loses that one candidate.
async fn ai_collation(c: &mut Conn, want: Ai) -> Result<Option<String>> {
    // Names whose meaning lazyview states in `is_accent_insensitive`, and names whose accent folding
    // only the server can confirm. The two lists must not overlap.
    let names: &[&str] = match want {
        Ai::Folded => &[
            "utf8mb4_0900_ai_ci",
            "uca1400_ai_ci",
            "utf8mb4_unicode_ci",
            "utf8mb4_general_ci",
        ],
        Ai::Blind => &[
            "utf8mb4_unicode_520_ci",
            "utf8mb4_polish_ci",
            "utf8mb4_roman_ci",
            "utf8mb4_spanish_ci",
            "utf8mb4_czech_ci",
            "utf8mb4_estonian_ci",
            "utf8mb4_latvian_ci",
            "utf8mb4_slovenian_ci",
        ],
    };
    let mut found: Option<String> = None;
    for name in names {
        let has = rows(
            c,
            &format!(
                "SELECT COUNT(*) FROM information_schema.COLLATIONS WHERE COLLATION_NAME = {}",
                q(name),
            ),
        )
        .await?
        .first()
        .and_then(|r| r.first())
        .and_then(|x| x.as_deref())
            == Some("1");
        if !has {
            continue; // a name this family or version does not have: not a contradiction, no proof
        }
        let folded = ai_eq(c, name, "café", "cafe").await && ai_eq(c, name, "cafe", "CAFE").await;
        let claimed = lazyview::mv::is_accent_insensitive(Some(*name));
        if want == Ai::Folded {
            ensure!(
                claimed && folded,
                "`{name}` is on the folded list of `ai_collation` because \
                 `lazyview::mv::is_accent_insensitive` (src/mv.rs) reads its name as accent- and \
                 case-insensitive, and this server says otherwise (accents folded: {folded}): the \
                 plan would order a chunk against an equality the target does not make"
            );
        } else if claimed {
            continue; // the rule has come to claim this name: it is no longer one the plan cannot see
        }
        // Past the two checks above, this name is of the kind the leg wants and the server folds
        // accents and case under it: it is the corpus's collation.
        if folded && found.is_none() {
            found = Some((*name).to_string());
        }
    }
    Ok(found)
}

/// The keyless shape over corpus `AIC` ([`aic_corpus`], whose collation is the server's own): the
/// source has no primary key and the view projects no key either, so a unit is the multiset of its
/// rows and a changed unit's new values are written before its old ones go (#399) — with `u_code`
/// declared on the view, which the proof gate refuses (no key proves it, owner 2026-12-29).
const CASE_AIC_GRID: Case = Case {
    id: "E12-aic",
    tag: "idx_e12_aic",
    // The corpus is what [`aic_corpus`] builds from the server's own accent-insensitive collation
    // (the name differs across the family and across versions), so nothing here pins a name the
    // server may not have.
    ddl: &[],
    view: "note_codes",
    select: "SELECT code, w FROM notes",
    decls: &["CREATE UNIQUE INDEX u_code ON note_codes (code)"],
    declared: &[unique("u_code", &["code"])],
    err: &[],
    pg: false,
};

/// The keyed shape over the same corpus (with its primary key) and declaration: the view projects
/// the source's primary key, so each unit is one row, upserted in place by its row key, and the
/// chunk writes its rows in row key order — the taker (id 1) before the row that still holds the
/// value (id 2). `ddl` is empty in both cases: each shape is opened over the corpus [`aic_corpus`]
/// builds for the server's collation and the shape.
const CASE_AIC_KEYED: Case = Case {
    id: "E12-aic-keyed",
    tag: "idx_e12_aic_k",
    // The corpus is what [`aic_corpus`] builds from the server's own accent-insensitive collation
    // (the name differs across the family and across versions), so nothing here pins a name the
    // server may not have.
    ddl: &[],
    view: "note_rows",
    select: "SELECT id, code, w FROM notes",
    decls: &["CREATE UNIQUE INDEX u_code ON note_rows (code)"],
    declared: &[unique("u_code", &["code"])],
    err: &[],
    pg: false,
};

/// What a #661 hand-over leg costs the target, which is what the leg is really about: the plan's
/// comparison saw the equality (`Ai::Folded`) or it did not and the target had to say so
/// ([`Deferred::Waited`]).
#[derive(Clone, Copy, PartialEq)]
enum Deferred {
    /// No statement was refused: the plan ordered the chunk.
    Never,
    /// At least the take was refused, waited for, and written again.
    Waited,
}

/// #661, the case the plan can see: the target's collation says in its NAME that accents do not
/// matter, so lazyview compares values that way too ([`crate::mv::is_accent_insensitive`]) and the
/// order of #650 puts the free before the take. `edge · MYF`
/// (a) the keyed shape ([`CASE_AIC_KEYED`]) over corpus `AIC` with `u_code (code)` declared, proven
///     by the source's own key on `code` and built, the table's `code` column asserted to carry the
///     probed collation (a leg that quietly got a byte comparison would prove nothing); the keyless
///     shape ([`CASE_AIC_GRID`]) has no key to prove it, so there the declaration is refused and the
///     same traffic runs past the refusal contract ([`aic_refused`]);
/// (b) ONE source transaction that hands the accent-equal value across: row 2 gives `'café'` up for
///     `'tea'` and row 1 takes `'cafe'` — the source's key wants that statement order, but the flush
///     writes only the final rows, and writing row 1 first takes a value row 2 still holds, so the
///     chunk is the one that has to order it;
/// (c) the view reaches the source's rows (`'cafe'` and `'tea'` both there), the index is STILL on
///     the table, nothing is recorded, no ERROR line names it, nothing is rebuilt — and the chunk
///     paid NOTHING for the hand-over: `mv_writes_deferred` does not move, because the plan ordered
///     it. That zero is not the leg passing vacuously: the sibling leg
///     [`idx_unique_accent_insensitive_handover_waits_for_the_value`] runs the same traffic under a
///     collation whose name says nothing, and there the same assertion is `>= 1`.
#[test]
fn idx_unique_accent_insensitive_handover_keeps_the_index() {
    scenario(
        "idx_unique_accent_insensitive_handover_keeps_the_index",
        |ctx| async move { aic_handover(&ctx, Ai::Folded, Deferred::Never).await },
    );
}

/// #661, the case no client comparison can see, and the leg the issue is about: an
/// accent-insensitive collation whose name says nothing of the kind (`utf8mb4_unicode_520_ci`,
/// `utf8mb4_polish_ci`, … — the server itself confirms `'café' = 'cafe'` under it, lazyview's folding
/// rule refuses to claim it). Nothing in the write layer can know the equality before the target
/// speaks, so the chunk writes the take first and the target refuses it; the refusal is a question
/// back to the schedule, not the end of the index. `edge · MYF`
/// (a), (b) and (c) as [`idx_unique_accent_insensitive_handover_keeps_the_index`], with (c) answered
/// differently: the value moved and the index stayed, and the chunk paid the one wait that answers a
/// refusal (`mv_writes_deferred >= 1`, `src/mv/defer.rs`) — the refused write ran again after the
/// statements that free its value, which is what a plan that cannot see the equality must do.
///
/// RED before #661: the take is the first statement of the chunk and the server refuses it —
/// `Duplicate entry 'cafe' for key '<view>.u_code'` (measured on mysql84 and mariadb118, for both
/// the batch upsert and the plain INSERT) — the chunk fails, the declared UNIQUE is dropped and
/// recorded, and the failure is the case's ONE ERROR line, exactly the shape
/// [`idx_unique_swap_within_flush_is_named_and_drops_the_index`] expects of a UNIQUE no order keeps.
#[test]
fn idx_unique_accent_insensitive_handover_waits_for_the_value() {
    scenario(
        "idx_unique_accent_insensitive_handover_waits_for_the_value",
        |ctx| async move { aic_handover(&ctx, Ai::Blind, Deferred::Waited).await },
    );
}

/// [`idx_unique_accent_insensitive_handover_keeps_the_index`] and
/// [`idx_unique_accent_insensitive_handover_waits_for_the_value`] on one server: probe the collation
/// of the kind the leg wants, then run both write shapes over it.
async fn aic_handover(ctx: &Ctx, want: Ai, paid: Deferred) -> Result<()> {
    let mut probe = connect(&ctx.server().base_dsn).await?;
    let coll = ai_collation(&mut probe, want)
        .await
        .with_context(|| "probing the accent-insensitive collations")?;
    drop(probe);
    let Some(coll) = coll else {
        skip_scenario(
            &ctx.test,
            &format!(
                "{} has no accent-insensitive utf8mb4 collation lazyview {}claims, so no UNIQUE \
                 there can refuse a value on an accent-only difference this leg answers",
                ctx.label(),
                if want == Ai::Folded { "" } else { "cannot" },
            ),
        );
        return Ok(());
    };
    for (case, keyed) in [(&CASE_AIC_GRID, false), (&CASE_AIC_KEYED, true)] {
        // The two shapes differ in the corpus as much as in the view: projecting a source table that
        // has a primary key gives the view a PRIMARY KEY of its own, whose rows are upserted in place,
        // and one without it leaves the view's rows keyed by nothing but their own values, so a changed
        // unit is written as a multiset (docs/internals.md, #399).
        let corpus = aic_corpus(&coll, keyed);
        let ddl: Vec<&str> = corpus.iter().map(String::as_str).collect();
        let (db, mut eng, mut sc, since) =
            open_marked(ctx, case.tag, &ddl, &spec_of(case, None), &[]).await?;
        let eng = if keyed {
            aic_kept(&mut eng, &mut sc, case, keyed, &coll, paid).await?;
            eng
        } else {
            let writes = [
                "START TRANSACTION",
                "UPDATE notes SET code = 'cafe' WHERE id = 1",
                "UPDATE notes SET code = 'tea' WHERE id = 2",
                "COMMIT",
            ];
            aic_refused(ctx, &db, eng, &mut sc, case, &since, &writes).await?
        };
        eng.stop().await?;
    }
    Ok(())
}

/// The keyless #661 shape under the proof gate: a source without any key gives the SELECT nothing
/// to prove, so `u_code` is refused ([`unproven_refused`]: recorded with the gate's reason, ONE ERROR
/// line, no `CREATE` in the binlog, never on the table), the case's own `writes` converge past it,
/// a recheck period adds nothing, nothing is rebuilt, and a restart says it once more. Returns the
/// engine the restart started.
async fn aic_refused(
    ctx: &Ctx,
    db: &Db,
    mut eng: Engine,
    sc: &mut Conn,
    case: &Case,
    since: &(String, u64),
    writes: &[&str],
) -> Result<Engine> {
    settle(
        &mut eng,
        sc,
        case.id,
        case.view,
        "source",
        "ready",
        t_ready(),
    )
    .await?;
    unproven_refused(&mut eng, sc, case, "source", None, Some(since)).await?;
    aic_converged(&mut eng, sc, case, None).await?;
    let snap = eng.snapshot();
    for sql in writes {
        exec(sc, sql).await?;
    }
    aic_converged(&mut eng, sc, case, None).await?;
    unproven_absent(&mut eng, sc, case, None, "the case's writes").await?;
    unproven_quiet(&mut eng, sc, case, "source", None, &snap).await?;
    unproven_restart(ctx, db, eng, sc, case).await
}

/// One shape of the #661 hand-over, on the source target, `coll` the collation the corpus was built
/// with (named in every failure message: a leg that fails on one collation and passes on another is
/// the collation's answer, not the engine's) and `paid` what the chunk owed the target for it.
async fn aic_kept(
    eng: &mut Engine,
    sc: &mut Conn,
    case: &Case,
    keyed: bool,
    coll: &str,
    paid: Deferred,
) -> Result<()> {
    let (id, view) = (case.id, case.view);
    settle(eng, sc, id, view, "source", "ready", t_ready()).await?;
    idx_built(eng, sc, id, None, view, "u_code").await?;
    // The two shapes, asserted where they are visible. Projecting the source's primary key gives the
    // view table its OWN PRIMARY KEY (`PRIMARY`), which is the shape whose rows are upserted in place
    // and whose vanished keys go last; a source with no primary key leaves the view's rows keyed by
    // nothing but their own values, so a changed unit is written as a multiset (#399). `_lv_row` is
    // neither of the two: it is the row key lazyview adds when it needs an identity it cannot derive
    // (through a JOIN, a GROUP BY), and this corpus needs it in neither shape.
    let names: Vec<String> = myf_idx(sc, view)
        .await?
        .into_iter()
        .map(|(n, ..)| n)
        .collect();
    ensure!(
        names.iter().any(|n| n == "PRIMARY") == keyed
            && !names.iter().any(|n| n.ends_with("lv_row")),
        "{id} (a): the view was meant to be {} and its table carries {names:?}",
        if keyed {
            "keyed, by a PRIMARY KEY of its own"
        } else {
            "keyless, with no row key at all"
        },
    );
    // The precondition the whole leg stands on, asserted where it can be seen: the target's own
    // column compares under the accent-insensitive collation (lazyview renders the source column's
    // charset and collation onto its table, `crate::target::mysql::create_sql_marked`), so the declared
    // UNIQUE is one the server enforces on the server's equality, not on bytes.
    let got = rows(
        sc,
        &format!(
            "SELECT CHARACTER_SET_NAME, COLLATION_NAME FROM information_schema.COLUMNS \
             WHERE TABLE_SCHEMA = DATABASE() AND TABLE_NAME = {} AND COLUMN_NAME = 'code'",
            q(view),
        ),
    )
    .await?;
    let row = got.first();
    let (got_cs, got_coll) = (
        row.and_then(|r| r.first()).and_then(|x| x.as_deref()),
        row.and_then(|r| r.get(1)).and_then(|x| x.as_deref()),
    );
    // Compare the COLLATION, not its spelling. MariaDB 10.10/10.11 list a collation under its short
    // name in `information_schema.COLLATIONS` (what [`ai_collation`] probes and the corpus is built
    // with, `uca1400_ai_ci`) yet report that same column under the full, charset-prefixed name in
    // `information_schema.COLUMNS` (`utf8mb4_uca1400_ai_ci`); 11.4+ and MySQL use the short name in
    // both. One collation, two spellings: a bare string equality would fail a leg the server DOES
    // compare accent-insensitively. Accept either spelling of the corpus's collation for the column's
    // OWN charset (never a different collation, never a mismatched charset) — the same rule the product
    // reads, whose `is_accent_insensitive` and `collate::rule` answer the same for both (pinned in
    // `src/mv/collate.rs`'s tests).
    let same_collation = match (got_cs, got_coll) {
        (Some(cs), Some(got_coll)) => {
            got_coll == coll
                || got_coll == format!("{cs}_{coll}")
                || coll == format!("{cs}_{got_coll}")
        }
        _ => false,
    };
    ensure!(
        same_collation,
        "{id} (a): `{view}`.code is compared under {got_coll:?} (charset {got_cs:?}), not under the \
         corpus's `{coll}`: the declared UNIQUE would then compare bytes and this leg would prove \
         nothing",
    );
    aic_converged(eng, sc, case, None).await?;
    let snap = eng.snapshot();
    // (b) the hand-over, in one source transaction (in the order the source's own key allows).
    for sql in [
        "START TRANSACTION",
        "UPDATE notes SET code = 'tea' WHERE id = 2",
        "UPDATE notes SET code = 'cafe' WHERE id = 1",
        "COMMIT",
    ] {
        exec(sc, sql).await?;
    }
    // (c) the value moved, the index stayed, and the engine never said a word about it.
    aic_converged(eng, sc, case, None)
        .await
        .with_context(|| format!("{id} (c): the accent-equal hand-over never converged"))?;
    idx_kept(
        sc,
        id,
        None,
        view,
        "source",
        "u_code",
        "the accent-equal hand-over",
    )
    .await?;
    idx_kept_quietly(eng, sc, id, view, "source", "u_code", &snap).await?;
    // (c) and the price, which is the half that says which of the two answers the write layer gave.
    let d = eng.snapshot().since(&snap);
    match paid {
        Deferred::Never => ensure!(
            d.mv_writes_deferred == 0,
            "{id} (c): `{coll}` is a collation whose name lazyview reads, so the plan was meant to \
             order this hand-over itself and refuse nothing; the chunk deferred {} write(s) instead: \
             {d:?}",
            d.mv_writes_deferred,
        ),
        Deferred::Waited => ensure!(
            d.mv_writes_deferred >= 1,
            "{id} (c): the hand-over of `{coll}`-equal value converged without the write layer ever \
             being refused ({}), so the deferral of #661 is not what made this case pass and the leg \
             proves nothing: {d:?}",
            d.mv_writes_deferred,
        ),
    }
    Ok(())
}

/// #661's other half: a refusal that waiting cannot answer, because nothing in the chunk frees the
/// value. The source's key on `code` keeps its own rows to one spelling of a value, so the second
/// spelling is a row written into the view's table by hand — `'thé'`, an operator writing where
/// lazyview writes, the one way a declaration the SELECT proves meets a duplicate — and the source
/// then takes `'the'` for a new row. The chunk's INSERT is refused, no statement of the chunk gives
/// the value up, so the wait writes nothing more and ends; the target's own refusal is the answer,
/// exactly as before #661, one round later. `edge · MYF`
/// (a) the keyed shape over corpus `AIC` with `u_code (code)` declared, proven by the source's key
///     and built; (b) the hand-written row, then `INSERT INTO notes VALUES (3,'the',5)`;
/// (c) the UNIQUE is dropped and recorded ONCE, the ONE ERROR line names the index, nothing is
///     rebuilt, and the view still reaches the source's rows beside the hand-written one — the chunk
///     writing them once the index that could not hold them is gone — and, that row deleted, the
///     source's rows exactly. This is the answer #661 did NOT change (docs/views.md: a UNIQUE the
///     rows do not satisfy is recorded and forgotten); it is a guard against a wait that never ends,
///     and against a wait that retires an index a chunk could have written. The keyless shape has
///     no key to prove `u_code`: it runs the source-side INSERT of a second spelling past the
///     refusal contract ([`aic_refused`]).
#[test]
fn idx_unique_accent_insensitive_refused_no_frees() {
    scenario(
        "idx_unique_accent_insensitive_refused_no_frees",
        |ctx| async move {
            let mut probe = connect(&ctx.server().base_dsn).await?;
            let coll = ai_collation(&mut probe, Ai::Folded)
                .await
                .with_context(|| "probing the accent-insensitive collations")?;
            drop(probe);
            let Some(coll) = coll else {
                skip_scenario(
                    &ctx.test,
                    &format!(
                        "{} has no accent-insensitive utf8mb4 collation lazyview claims, so the \
                         view's rows cannot disagree on an accent alone",
                        ctx.label(),
                    ),
                );
                return Ok(());
            };
            for (case, keyed) in [(&CASE_AIC_GRID, false), (&CASE_AIC_KEYED, true)] {
                let corpus = aic_corpus(&coll, keyed);
                let ddl: Vec<&str> = corpus.iter().map(String::as_str).collect();
                let (db, mut eng, mut sc, since) =
                    open_marked(&ctx, case.tag, &ddl, &spec_of(case, None), &[]).await?;
                let eng = if keyed {
                    aic_no_frees(&mut eng, &mut sc, case, keyed).await?;
                    eng
                } else {
                    let writes = ["INSERT INTO notes VALUES (3,'cafe',5)"];
                    aic_refused(&ctx, &db, eng, &mut sc, case, &since, &writes).await?
                };
                eng.stop().await?;
            }
            Ok(())
        },
    );
}

/// [`idx_unique_accent_insensitive_refused_no_frees`] on one shape of one server.
async fn aic_no_frees(eng: &mut Engine, sc: &mut Conn, case: &Case, keyed: bool) -> Result<()> {
    let (id, view) = (case.id, case.view);
    settle(eng, sc, id, view, "source", "ready", t_ready()).await?;
    idx_built(eng, sc, id, None, view, "u_code").await?;
    // The two shapes, asserted where they are visible. Projecting the source's primary key gives the
    // view table its OWN PRIMARY KEY (`PRIMARY`), which is the shape whose rows are upserted in place
    // and whose vanished keys go last; a source with no primary key leaves the view's rows keyed by
    // nothing but their own values, so a changed unit is written as a multiset (#399). `_lv_row` is
    // neither of the two: it is the row key lazyview adds when it needs an identity it cannot derive
    // (through a JOIN, a GROUP BY), and this corpus needs it in neither shape.
    let names: Vec<String> = myf_idx(sc, view)
        .await?
        .into_iter()
        .map(|(n, ..)| n)
        .collect();
    ensure!(
        names.iter().any(|n| n == "PRIMARY") == keyed
            && !names.iter().any(|n| n.ends_with("lv_row")),
        "{id} (a): the view was meant to be {} and its table carries {names:?}",
        if keyed {
            "keyed, by a PRIMARY KEY of its own"
        } else {
            "keyless, with no row key at all"
        },
    );
    aic_converged(eng, sc, case, None).await?;
    let snap = eng.snapshot();
    // (b) the view's table holds a second spelling by hand, which the source's own key would never
    // allow: the chunk's INSERT of `'the'` is the one that meets the refusal, and no other statement
    // of the chunk gives `'thé'` up.
    hand_row(sc, None, case.view, "id, code, w", "99, 'thé', 9").await?;
    exec(sc, "INSERT INTO notes VALUES (3,'the',5)").await?;
    // (c) the index that cannot hold the view's rows is dropped and recorded once, with ONE ERROR
    // line naming it, and nothing is rebuilt.
    let until = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        eng.check_alive()?;
        let gone = myf_idx(sc, view)
            .await?
            .into_iter()
            .filter(|(n, ..)| n.ends_with("u_code"))
            .count();
        if gone == 0 {
            break;
        }
        ensure!(
            std::time::Instant::now() < until,
            "{id} (c): the UNIQUE the view's own rows do not satisfy must be dropped, `u_code` is \
             still on `{view}`; the wait either never ended or never answered. Record: {:?}, state: \
             {:?}",
            failed_record(sc, view, "source").await.unwrap_or_default(),
            view_state(sc, view).await.unwrap_or_default(),
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    expect_recorded(eng, sc, id, view, "source", &["u_code"], &[])
        .await
        .with_context(|| format!("{id} (c): the refusal must be recorded once"))?;
    let needle = "declared index `u_code`".to_string();
    let lines: Vec<String> = std::fs::read_to_string(&eng.log_path)?
        .lines()
        .filter(|l| {
            let (head, _) = l.split_once(": ").unwrap_or((l, ""));
            soakcheck::word(head, "ERROR") && l.contains(&needle)
        })
        .map(str::to_string)
        .collect();
    ensure!(
        lines.len() == 1,
        "{id} (c): the failure of the value nothing frees must be ONE ERROR line naming the index; \
         it is {lines:?}"
    );
    // (c) and the rows are all there: the chunk that could not finish its INSERT wrote every one of
    // them once the index that could not hold them was gone, beside the hand-written row.
    aic_converged(eng, sc, case, Some(("thé", "9")))
        .await
        .with_context(|| format!("{id} (c): the view never reached the source's three rows"))?;
    let some = |a: &str, b: &str| vec![Some(a.to_string()), Some(b.to_string())];
    let want = rows(sc, "SELECT code, w FROM notes ORDER BY w, code").await?;
    ensure!(
        want == vec![some("café", "5"), some("the", "5"), some("x", "5")],
        "{id} (c): the source must hold its three rows, one spelling each, it holds {want:?}"
    );
    drop_hand_row(sc, None, case.view, "id = 99").await?;
    aic_converged(eng, sc, case, None).await?;
    let d = eng.snapshot().since(&snap);
    ensure!(
        d.full_rebuilds == 0,
        "{id} (c): the refused value rebuilt the view ({})",
        d.full_rebuilds
    );
    Ok(())
}

/// Waits (bounded, 50 ms polls) until the view holds exactly the source's `(code, w)` rows, and
/// `extra` beside them (a row written into the view's table by hand). Every caller writes the source
/// and then asks, so the comparison happens only at convergence.
async fn aic_converged(
    eng: &mut Engine,
    c: &mut Conn,
    case: &Case,
    extra: Option<(&str, &str)>,
) -> Result<()> {
    let view = case.view;
    let deadline = std::time::Instant::now() + Duration::from_secs(60);
    loop {
        eng.check_alive()?;
        let mut want = rows(c, "SELECT code, w FROM notes").await?;
        if let Some((code, w)) = extra {
            want.push(vec![Some(code.to_string()), Some(w.to_string())]);
        }
        want.sort();
        let mut got = rows(c, &format!("SELECT code, w FROM {view}")).await?;
        got.sort();
        if got == want {
            return Ok(());
        }
        ensure!(
            std::time::Instant::now() < deadline,
            "{} (c): the view never reached the source's rows: view {got:?}, source {want:?}",
            case.id,
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
}

// =============================================================================================
// #809 — an index the killed engine's own build finished LATE is not a verdict on the declaration
//
// The shape (measured in `tmp/out/lv-worker-mysql-restart-index/finding-1061.md`): an engine is
// stopped while its `CREATE INDEX` is still on the server (a parked metadata lock keeps it there);
// the statement FINISHES after the process is gone. The next engine plans from a read that cannot
// see the finished build in time and its own `CREATE INDEX` meets the server's 1061 (`Duplicate
// key name` — 42P07 on PostgreSQL) — and #469's seam records that as a PERMANENT refusal while the
// table carries the index. The duplicate is the server remembering the DEAD engine's statement, not
// a verdict on this one: the pass must forget its read, read the table again, and decide once.
// The same rule the periodic pass already answers from (`Actual::matches`: present → owed nothing).
//
// Both statements standing on the server at once is a GATE here (the `decl_ddl_count` processlist
// poll of #480/#484), never a pause: the premise of the bug is reproduced exactly, not raced.
// =============================================================================================

/// The view of the #809 device: corpus `B`'s totals view, its `i_total` declaration arriving only
/// after the first engine stopped (the follow-up statement the user appends).
const LATE_DUP_VIEW: &str = "item_totals";
const LATE_DUP_DECL: &str = "CREATE INDEX i_total ON item_totals (total)";
/// The same statement as the engine renders it for the table (`add_sql`): the shape the build a
/// killed engine left on the server is played by hand.
const LATE_DUP_BUILD: &str =
    "CREATE INDEX `i_total` ON `item_totals` (`total`) ALGORITHM=INPLACE LOCK=NONE";

/// Drives the #809 device to the moment both builds have left the server:
///
/// 1. the view is ready WITHOUT the declaration, and the engine that served it is stopped;
/// 2. the user appends `CREATE INDEX i_total …` to the definition (the engine that must build it
///    has not started yet — the reload and the pass belong to the NEXT engine);
/// 3. an idle transaction on the view table holds its metadata lock, and the build the killed
///    engine owed is played by hand on the test's own connection: it goes to the server NOW and
///    STAYS there parked, outliving any engine;
/// 4. a fresh engine (`EngineProc`) starts: its own pass reads the table (the parked build is
///    invisible to it — uncommitted) and sends its own `CREATE INDEX`, which queues behind the
///    first. The gate is BOTH statements being on the server at once — the bug's premise.
///
/// Releases the lock, waits for both statements to leave the server, and returns the running
/// engine plus the shared management connection. The caller judges what the engine made of the
/// 1061 its own statement met (the finished build answers it) — nothing here judges it.
async fn late_dup_device(
    ctx: &Arc<Ctx>,
    tag: &str,
) -> Result<(Db, engineproc::EngineProc, tokio::sync::Mutex<Conn>)> {
    let spec = ViewSpec::new(LATE_DUP_VIEW, Kind::Incremental, SEL_TOTALS);
    let (db, mut eng, mut sc) = open(ctx, tag, B, &spec, &[]).await?;
    settle(
        &mut eng,
        &mut sc,
        "809",
        LATE_DUP_VIEW,
        "source",
        "ready",
        t_ready(),
    )
    .await?;
    eng.stop().await?;
    // (2) the user's follow-up statement, while no engine is up to obey it.
    append_statement(&mut sc, LATE_DUP_VIEW, LATE_DUP_DECL).await?;
    // (3) the reader that parks the killed engine's build, and the build itself: the test's own
    // connection keeps the statement alive on the server exactly as the killed engine left it.
    let mut blocker = db.conn().await?;
    exec(&mut blocker, "START TRANSACTION").await?;
    exec(&mut blocker, "SELECT COUNT(*) FROM item_totals").await?;
    let mut old = db.conn().await?;
    let h = tokio::spawn(async move { exec(&mut old, LATE_DUP_BUILD).await });
    let sc = tokio::sync::Mutex::new(sc);
    let on_server = || async {
        scalar_i64(
            &mut *sc.lock().await,
            &format!("SELECT {}", decl_ddl_count(LATE_DUP_VIEW)),
        )
        .await
    };
    wait_until(
        "the killed build's statement is on the server",
        t_ready(),
        || async { Ok(on_server().await? == 1) },
    )
    .await?;
    // (4) the new engine: its own `CREATE INDEX` queues behind the statement it cannot see.
    let p = engineproc::EngineProc::start_with(ctx, &db, &[], &[]).await?;
    wait_until(
        "the new engine's own build queued behind it",
        t_ready(),
        || async { Ok(on_server().await? == 2) },
    )
    .await
    .with_context(|| format!("engine log:\n{}", p.log_tail(40)))?;
    // Release: the killed build finishes, the new engine's own statement then meets a table that
    // already carries what it is about to create — the server answers it 1061.
    exec(&mut blocker, "COMMIT").await?;
    h.await??;
    wait_until("both builds left the server", t_ready(), || async {
        Ok(on_server().await? == 0)
    })
    .await?;
    p.wait_ready(Duration::from_secs(120)).await?;
    Ok((db, p, sc))
}

/// #809 (1) — the late duplicate is not a verdict: after the device above the table CARRIES
/// `i_total`, so the view runs with nothing failed and nothing owed: no `failed_indexes` entry, no
/// `pending_indexes` entry, and no ERROR line naming the index. Today it is red: the pass plans
/// from the read taken while the killed build was invisible, its own statement answers 1061, and
/// #469's seam records the declaration as failed FOR GOOD while the index sits on the table.
///
/// `edge · MYF` — the device is the MySQL family's metadata lock (an idle transaction parked
/// until `lock_wait_timeout`), the same one #480's pending-record case and probe806_orphan used.
#[test]
fn idx_late_dup_killed_build_is_not_a_failure() {
    scenario(
        "idx_late_dup_killed_build_is_not_a_failure",
        |ctx| async move {
            let (_db, mut p, sc) = late_dup_device(&ctx, "idx_late_dup").await?;
            let sc = sc;
            // The premise, from the engine's own answer: its statement met the duplicate. The engine
            // must SHOW that answer in its log one way (the ERROR of a recorded refusal, red today) or
            // the other (the INFO of the re-read that forgets it, green after the fix) — a run where
            // the duplicate never happened proves nothing and must not pass.
            {
                let log = p.log_path.clone();
                wait_until(
                    "the server answered the duplicate to the engine",
                    t_ready(),
                    || {
                        let log = log.clone();
                        async move {
                            let t = std::fs::read_to_string(&log).unwrap_or_default();
                            Ok(t.contains("1061") && t.contains("i_total"))
                        }
                    },
                )
                .await?;
            }
            // (c) the view ends WITHOUT a verdict on the declaration: the index on the table, nothing
            // failed, nothing owed, no ERROR naming it. Every wait ends on an observable at ≤50 ms polls.
            let judged = async {
                // The wait stops at the round trip that PUBLISHES the answer — either verdict ends it —
                // and the `ensure!`s below say which side did the work. A wait whose condition only the
                // fixed product can satisfy makes the red a timeout and the green a pass: two different
                // observations, and a pair that proves nothing (lv-super, on proof5).
                wait_until(
                    "the engine has written its answer to the duplicate",
                    t_ready(),
                    || async {
                        let mut c = sc.lock().await;
                        let there = myf_idx(&mut c, LATE_DUP_VIEW)
                            .await?
                            .iter()
                            .any(|i| i.0 == "i_total");
                        let failed = failed_record(&mut c, LATE_DUP_VIEW, "source").await?;
                        let pending = pending_record(&mut c, LATE_DUP_VIEW, "source").await?;
                        Ok(!failed.is_empty() || (there && matches!(pending, None | Some(None))))
                    },
                )
                .await?;
                let mut c = sc.lock().await;
                let there = myf_idx(&mut c, LATE_DUP_VIEW)
                    .await?
                    .iter()
                    .any(|i| i.0 == "i_total");
                ensure!(
                    there,
                    "the index the killed build finished never got onto the table"
                );
                let failed = failed_record(&mut c, LATE_DUP_VIEW, "source").await?;
                ensure!(
                failed.is_empty(),
                "#809: the late duplicate was recorded as a failed declaration while the table \
                 carries the index: {failed:?}"
            );
                let pending = pending_record(&mut c, LATE_DUP_VIEW, "source").await?;
                ensure!(
                    matches!(pending, None | Some(None)),
                    "#809: an index the table carries stayed owed: {pending:?}"
                );
                let n = failed_error_lines(&p.log_path, "i_total")?;
                ensure!(
                    n == 0,
                    "#809: {n} ERROR line(s) named `i_total` failed on a table that carries it"
                );
                let rows = view_state(&mut c, LATE_DUP_VIEW).await?;
                ensure!(
                    rows.iter().any(|r| r.state == "ready"),
                    "#809: the view is not `ready`: {rows:?}"
                );
                Ok::<_, anyhow::Error>(())
            };
            let r = judged.await;
            p.stop()?;
            r
        },
    );
}

/// #809 (2) — a START forgets a failed record the table contradicts. The upgrade shape: the record
/// was written by the pre-fix engine (the device of case (1) produces exactly that record, with the
/// declaration's real fingerprint), the table carries the index, and the record must not survive a
/// start that reads the table and sees it. Today it does survive: the load re-announces
/// "not tried again until its declaration changes — said again at this start" for an index that is
/// there, and no rule ever re-checks a failed entry against the table.
///
/// `edge · MYF` (the same device as case (1)).
#[test]
fn idx_late_dup_start_clears_record_the_table_carries() {
    scenario(
        "idx_late_dup_start_clears_record_the_table_carries",
        |ctx| async move {
            let (db, mut p, sc) = late_dup_device(&ctx, "idx_late_dup_restart").await?;
            let sc = sc;
            // The premise again: the engine's own statement was answered 1061. Whatever that engine
            // decided about it (today: a permanent failure record), the next start has to answer the
            // same question from the table it reads.
            {
                let log = p.log_path.clone();
                wait_until(
                    "the server answered the duplicate to the engine",
                    t_ready(),
                    || {
                        let log = log.clone();
                        async move {
                            let t = std::fs::read_to_string(&log).unwrap_or_default();
                            Ok(t.contains("1061") && t.contains("i_total"))
                        }
                    },
                )
                .await?;
            }
            // A SECOND start of the same view (the state row, and with it any record the pre-fix
            // engine wrote, carries over): the start reads the table — and the table contradicts the
            // record. A start that reads the table must forget a failed entry it can see is there.
            p.stop()?;
            let mut p = engineproc::EngineProc::start_with(&ctx, &db, &[], &[]).await?;
            p.wait_ready(Duration::from_secs(120)).await?;
            let r = async {
                // Either verdict ends this wait — the record gone (what a start that reads the table
                // does), or this start having said the record again in its own ERROR line (what a
                // start that does not does). The `ensure!` below is the judge, so the red over main
                // fails on a named assertion instead of on a timeout, and both sides of the pair are
                // measured at the same moment.
                let log = p.log_path.clone();
                wait_until(
                    "the start has said what it makes of the record",
                    t_ready(),
                    || async {
                        let mut c = sc.lock().await;
                        let failed = failed_record(&mut c, LATE_DUP_VIEW, "source").await?;
                        let pending = pending_record(&mut c, LATE_DUP_VIEW, "source").await?;
                        let said = std::fs::read_to_string(&log)
                            .unwrap_or_default()
                            .contains("said again at this start");
                        Ok((failed.is_empty() && matches!(pending, None | Some(None))) || said)
                    },
                )
                .await?;
                let mut c = sc.lock().await;
                let there = myf_idx(&mut c, LATE_DUP_VIEW)
                    .await?
                    .iter()
                    .any(|i| i.0 == "i_total");
                ensure!(
                    there,
                    "the index is not on the table: the case lost its premise"
                );
                let failed = failed_record(&mut c, LATE_DUP_VIEW, "source").await?;
                ensure!(
                    failed.is_empty(),
                    "#809: a start kept a failed record for an index the table carries: {failed:?}"
                );
                let pending = pending_record(&mut c, LATE_DUP_VIEW, "source").await?;
                ensure!(
                    matches!(pending, None | Some(None)),
                    "#809: a start left an index the table carries owed: {pending:?}"
                );
                let rows = view_state(&mut c, LATE_DUP_VIEW).await?;
                ensure!(
                    rows.iter().any(|r| r.state == "ready"),
                    "#809: the restarted view is not `ready`: {rows:?}"
                );
                Ok::<_, anyhow::Error>(())
            }
            .await;
            p.stop()?;
            r
        },
    );
}

#[test]
fn idx_pg_late_dup_killed_build_is_not_a_failure() {
    const FN: &str = "idx_pg_late_dup_killed_build_is_not_a_failure";
    const CASE: &str = "PG-late-dup";
    const V: &str = "item_totals";
    const IDX: &str = "i_total";
    const KILLED_APP: &str = "lv_killed_build";
    scenario(FN, |ctx| async move {
        let Some(server) = pg::pg_servers().and_then(|v| v.into_iter().next()) else {
            skip_scenario(
                FN,
                "no PostgreSQL target (LAZYVIEW_TEST_PG_DSNS unset; LAZYVIEW_TEST_REQUIRE_PG=1 fails instead)",
            );
            return Ok(());
        };
        let pgdb = pg::new_pg_db(&server, "idx_pg_ldup").await?;
        pg::leg_ran(&ctx.test, CASE, &server);
        // The label a failure line carries names the SOURCE server the scenario bound; this case's
        // verdict is about its PostgreSQL TARGET, so say which server that was on the note line too.
        pg::note_target(&ctx, &server);
        let spec = ViewSpec::new(V, Kind::Incremental, SEL_TOTALS).with_targets("pg");
        let env = target_env(&[("pg", &pgdb.dsn)]);
        let (src, mut eng, mut sc) = open(&ctx, "idx_pg_ldup", B, &spec, &ov_refs(&env)).await?;
        settle(&mut eng, &mut sc, CASE, V, "pg", "ready", t_ready()).await?;
        // (2) the user's follow-up statement, while no engine is up to obey it: the declaration the
        // engine that comes next must serve, and serve without a verdict on its name.
        eng.stop().await?;
        append_statement(&mut sc, V, &format!("CREATE INDEX {IDX} ON {V} (total)")).await?;
        // (3) the gate, then the build the killed engine left on the server: a session of its own,
        // with no timeout that could end it before the case releases it.
        let gate = pg::connect(&pgdb.dsn).await?;
        pg_park_gate_held(&gate, &pgdb.schema, V).await?;
        let old = pg::connect(&pgdb.dsn).await?;
        old.batch_execute(&format!(
            "SET application_name = '{KILLED_APP}'; SET statement_timeout = 0; \
             SET idle_in_transaction_session_timeout = 0; SET lock_timeout = 0"
        ))
        .await
        .context("PG-late-dup: the killed build's own session settings")?;
        let stale = format!(
            "CREATE INDEX \"{IDX}\" ON \"{}\".\"{V}\" (\"total\")",
            pgdb.schema
        );
        let h =
            tokio::spawn(
                async move { old.batch_execute(&stale).await.map_err(anyhow::Error::from) },
            );
        let cl = pg::connect(&pgdb.dsn).await?;
        let (wit, schema) = (&cl, pgdb.schema.clone());
        // Borrowed, not moved: `wait_until` needs an `FnMut`, and a closure that moves its own
        // `Vec` out of the environment is `FnOnce`. The array outlives the wait either way.
        let owed = &[IDX.to_string()];
        let parked = move || {
            let schema = schema.clone();
            async move {
                let engine_ddl = pg::pg_index_ddl_any(wit, &schema, V, owed).await?;
                let gate_held = pg_gate_parked(wit).await?;
                let build = pg_build_waiting(wit, KILLED_APP).await?;
                // The live engine's own build has to be IN the server and WAITING before the gate
                // opens. Released too early, the build the dead session left finishes first, the
                // pass then reads the table, finds the index present and never sends — and the
                // duplicate the case exists to judge is never answered. `pg_build_waiting` counts
                // the plain `CREATE INDEX` of the killed session and `pg_index_ddl_any` only the
                // `CONCURRENTLY` forms, so these rows are the live engine's and nothing else's;
                // `pg_build_is_waiting` is the difference between queued behind the parked build
                // and doing its own work (a build mid-scan must not be released into a race).
                let engine_waiting = engine_ddl
                    .iter()
                    .any(|(_, _, _, wt, we)| pg::pg_build_is_waiting(wt, we));
                Ok(build && gate_held && engine_waiting)
            }
        };
        // (4) the live engine: its own `CONCURRENTLY` build queued behind the one it cannot see.
        let mut p = engineproc::EngineProc::start_with(&ctx, &src, &ov_refs(&env), &[]).await?;
        wait_until(
            "PG-late-dup: both builds are on the server, the gate still holding them",
            t_ready(),
            parked,
        )
        .await
        .with_context(|| format!("engine log:\n{}", p.log_tail(40)))?;
        // Release: the build the dead session left finishes, and the live engine's own statement
        // then meets a table that carries what it is about to create.
        gate.batch_execute("COMMIT")
            .await
            .context("PG-late-dup: releasing the gate")?;
        h.await
            .context("PG-late-dup: the killed build's session")?
            .with_context(|| {
                "PG-late-dup: the build the killed engine left did not finish; the order the two \
                 statements took on the server is this case's premise"
            })?;
        p.wait_ready(Duration::from_secs(180)).await?;
        // The premise, read from the engine's own answer: red today it rides the ERROR of the
        // recorded refusal, green the INFO of the re-read that forgets it. A run in which the server
        // never said the duplicate proved nothing and must not pass.
        {
            let log = p.log_path.clone();
            wait_until(
                "PG-late-dup: the server answered the duplicate to the engine",
                t_ready(),
                || {
                    let log = log.clone();
                    async move {
                        let t = std::fs::read_to_string(&log).unwrap_or_default();
                        Ok(t.contains("already exists") && t.contains(IDX))
                    }
                },
            )
            .await
            .with_context(|| format!("engine log:\n{}", p.log_tail(60)))?;
        }
        // (5) and the end of it. The premise above proves the engine was ANSWERED the duplicate, so
        // what is judged here is what it wrote down: the wait stops at the round trip that publishes
        // the answer — EITHER verdict ends it — and the `ensure!`s below are what says which side did
        // the work. A wait of the full budget whose condition only the fixed product can satisfy
        // makes the red a timeout and the green a pass: two different observations, and a pair that
        // proves nothing (lv-super, on proof5).
        let sc = tokio::sync::Mutex::new(sc);
        wait_until(
            "PG-late-dup: the engine has written its answer to the duplicate",
            Duration::from_secs(20),
            || async {
                let got = pg_idx(&cl, &pgdb.schema, V).await?;
                let mut c = sc.lock().await;
                let failed = failed_record(&mut c, V, "pg").await?;
                let pending = pending_record(&mut c, V, "pg").await?;
                Ok(!failed.is_empty()
                    || (matches!(pending, None | Some(None))
                        && got.iter().any(|(n, _, _, _)| n == IDX)))
            },
        )
        .await?;
        let got = pg_idx(&cl, &pgdb.schema, V).await?;
        ensure!(
            got.iter().any(|(n, cols, uniq, kind)| n == IDX
                && kind == "BTREE"
                && !uniq
                && eq_strs(cols, &["total"])),
            "PG-late-dup: the index the killed build finished never became the declared one: {got:?}"
        );
        let invalid = pg_invalid(&cl, &pgdb.schema, V).await?;
        ensure!(
            invalid.is_empty(),
            "PG-late-dup: an INVALID index was left behind: {invalid:?}"
        );
        let mut c = sc.lock().await;
        let failed = failed_record(&mut c, V, "pg").await?;
        ensure!(
            failed.is_empty(),
            "#809: the late duplicate was recorded as a failed declaration while the table carries \
             the index: {failed:?}"
        );
        let pending = pending_record(&mut c, V, "pg").await?;
        ensure!(
            matches!(pending, None | Some(None)),
            "#809: an index the table carries stayed owed: {pending:?}"
        );
        let n = failed_error_lines(&p.log_path, IDX)?;
        ensure!(
            n == 0,
            "#809: {n} ERROR line(s) named `{IDX}` failed on a table that carries it"
        );
        let rows = view_state(&mut c, V).await?;
        ensure!(
            rows.iter()
                .any(|r| r.state == "ready" && r.target.as_deref() == Some("pg")),
            "#809: the view is not `ready` on the PostgreSQL target: {rows:?}"
        );
        p.stop()?;
        drop(cl);
        drop(gate);
        pg::drop_dbs(std::slice::from_ref(&pgdb)).await.ok();
        Ok(())
    });
}

/// Whether the session `app` is a build the server is holding rather than one it is working on: its
/// own `pg_stat_activity` row, judged by the shared [`pg::pg_build_is_waiting`] rule (a `Lock` wait
/// of any kind, or the virtual/real transaction id of a locker). The witness of the build a killed
/// engine left on the server — presence and state, never a counter and never a pause.
async fn pg_build_waiting(client: &Client, app: &str) -> Result<bool> {
    let rows = client
        .query(
            "SELECT coalesce(wait_event_type, '-'), coalesce(wait_event, '-') \
             FROM pg_stat_activity WHERE datname = current_database() \
               AND pid <> pg_backend_pid() AND application_name = $1 AND state = 'active' \
               AND query ~* 'CREATE[[:space:]]+INDEX'",
            &[&app.to_string()],
        )
        .await
        .context("PG-late-dup: the process list for the build a killed engine left")?;
    Ok(rows
        .iter()
        .any(|r| pg::pg_build_is_waiting(r.get(0), r.get(1))))
}
