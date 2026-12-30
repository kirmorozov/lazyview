//! Soak workload (PR S1 of the soak harness): the **neutral** schema, the neutral view set, the
//! seeded statement mix and the paced writers. Everything here is neutral on purpose —
//! `entities`, `items`, `links`, `tags`, `events`, `groups`, `sets`, `sets_items`, `sets_parts`,
//! `sets_notes`, `entity_refs` — no application vocabulary, because the soak's exactness checks
//! are written against this set (`tmp/out/lvs-soak/breakdown.md` §2), while `workload.rs` stays
//! the application-shaped e-commerce set other suites use.
//!
//! Reused from `workload.rs` by import, not copy: [`Gen`], [`Sizes`], [`Txn`], [`run_txn`].
//! The shapes it mirrors are named in the comment above each item.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use mysql_async::Conn;
use tokio::sync::watch;

use super::oracle::{Kind, ViewSpec};
use super::workload::{run_txn, sweep_prepared_xa_branches, Gen, Sizes, Txn, XaSweep};
use super::{exec, q, txn, Db};

/// `NULL` with probability `p`, else the (lazily evaluated) value (the `workload.rs:21` shape).
macro_rules! opt {
    ($g:expr, $p:expr, $v:expr) => {
        if $g.chance($p) {
            "NULL".to_string()
        } else {
            $v
        }
    };
}

// ---------------------------------------------------------------------------------------------
// Schema
// ---------------------------------------------------------------------------------------------

/// Source tables. Only `sets_items`, `sets_parts`, `sets_notes` and `entity_refs` have foreign
/// keys (the `sets → sets_items → sets_parts` two-level `ON DELETE/UPDATE CASCADE` chain,
/// `sets_notes` with `ON DELETE SET NULL`, `entity_refs` cascading from `entities`); everything
/// else has none, because FK cascades are not row-logged in the binlog except on MySQL 9.x/26.x
/// with `innodb_native_foreign_keys=OFF` — see `common::cascades_logged` (`mod.rs:338`).
/// `entities.note`, `entities.spare_at`, `items.label` and `groups.region` are read by no view
/// ([`SOAK_UNREFERENCED`]): updating them must cost nothing.
pub const SOAK_DDL: &[&str] = &[
    // The parent of items / links / entity_refs.
    "CREATE TABLE entities (
       id INT NOT NULL PRIMARY KEY,
       grp INT NOT NULL,
       kind VARCHAR(16) NULL,
       amount DECIMAL(10,2) NULL,
       state VARCHAR(12) NULL,
       weight DOUBLE NULL,
       created_at DATETIME(6) NOT NULL,
       note VARCHAR(255) NULL,
       meta JSON NULL,
       spare_at TIMESTAMP(3) NULL DEFAULT NULL,
       KEY k_grp (grp)
     )",
    "CREATE TABLE items (
       id BIGINT NOT NULL PRIMARY KEY,
       entity_id INT NULL,
       grp INT NOT NULL,
       qty INT NOT NULL,
       price DECIMAL(10,2) NOT NULL,
       label VARCHAR(24) NULL,
       KEY k_entity (entity_id)
     )",
    // The edge table every hop view walks (entities → links → entities).
    "CREATE TABLE links (
       src_id INT NOT NULL,
       dst_id INT NOT NULL,
       seq INT NOT NULL,
       kind VARCHAR(16) NOT NULL,
       PRIMARY KEY (src_id, dst_id, seq),
       KEY k_dst (dst_id)
     )",
    // Composite primary key, no FK.
    "CREATE TABLE tags (
       item_id INT NOT NULL,
       tag VARCHAR(24) NOT NULL,
       n INT NOT NULL,
       PRIMARY KEY (item_id, tag)
     )",
    // No primary key, no index.
    "CREATE TABLE events (
       entity_id INT NULL,
       kind VARCHAR(20) NOT NULL,
       amount DECIMAL(10,2) NULL,
       happened_at DATETIME NOT NULL
     )",
    "CREATE TABLE `groups` (
       id INT NOT NULL PRIMARY KEY,
       region VARCHAR(8) NOT NULL,
       rate DECIMAL(5,3) NOT NULL
     )",
    // The FK chain (all InnoDB). `sets` and `sets_items` primary keys are never moved: the child
    // FKs only declare `ON DELETE`, so a parent key update would be restricted (ERROR 1451).
    "CREATE TABLE sets (
       id INT NOT NULL PRIMARY KEY,
       name VARCHAR(30) NOT NULL
     ) ENGINE=InnoDB",
    "CREATE TABLE sets_items (
       id BIGINT NOT NULL PRIMARY KEY,
       set_id INT NULL,
       label VARCHAR(30) NOT NULL,
       KEY k_set (set_id),
       CONSTRAINT fk_sets_items_set FOREIGN KEY (set_id) REFERENCES sets (id) ON DELETE CASCADE ON UPDATE CASCADE
     ) ENGINE=InnoDB",
    "CREATE TABLE sets_parts (
       item_id BIGINT NOT NULL,
       seq INT NOT NULL,
       qty INT NOT NULL,
       PRIMARY KEY (item_id, seq),
       CONSTRAINT fk_sets_parts_item FOREIGN KEY (item_id) REFERENCES sets_items (id) ON DELETE CASCADE
     ) ENGINE=InnoDB",
    "CREATE TABLE sets_notes (
       id INT NOT NULL PRIMARY KEY,
       set_id INT NULL,
       body VARCHAR(40) NOT NULL,
       KEY k_note_set (set_id),
       CONSTRAINT fk_sets_notes_set FOREIGN KEY (set_id) REFERENCES sets (id) ON DELETE SET NULL
     ) ENGINE=InnoDB",
    "CREATE TABLE entity_refs (
       entity_id INT NOT NULL,
       seq INT NOT NULL,
       city VARCHAR(30) NOT NULL,
       PRIMARY KEY (entity_id, seq),
       CONSTRAINT fk_entity_refs_entity FOREIGN KEY (entity_id) REFERENCES entities (id) ON DELETE CASCADE
     ) ENGINE=InnoDB",
];

/// Every source table, in the order the DDL creates them (the fingerprint loop of
/// `tests/soak.rs` walks this list).
pub const SOAK_TABLES: &[&str] = &[
    "entities",
    "items",
    "links",
    "tags",
    "events",
    "groups",
    "sets",
    "sets_items",
    "sets_parts",
    "sets_notes",
    "entity_refs",
];

/// Columns no view reads (updates of these must cost nothing). Mirrors `workload.rs:152`.
pub const SOAK_UNREFERENCED: &[(&str, &str)] = &[
    ("entities", "note"),
    ("entities", "spare_at"),
    ("items", "label"),
    ("groups", "region"),
];

// ---------------------------------------------------------------------------------------------
// Views
// ---------------------------------------------------------------------------------------------

/// The soak's view set, minus `LAZYVIEW_TEST_SKIP_VIEWS` (the `workload.rs:160` shape).
pub fn soak_views() -> Vec<ViewSpec> {
    super::skip_views(all_soak_views())
}

/// [`soak_views`] with every view also maintained on the peer target (`source,<peer>`, the
/// `oracle.rs:66` builder; the shape of `supervisor.rs:57`). `scenario` gives one server per run,
/// so a peer only exists in a `scenario_multi` run — the caller passes its name when it has one.
pub fn soak_views_with_peer(peer: Option<&str>) -> Vec<ViewSpec> {
    match peer {
        Some(p) => soak_views()
            .into_iter()
            .map(|s| s.with_targets(&format!("source,{p}")))
            .collect(),
        None => soak_views(),
    }
}

/// The `wc_*` names: the views that read a child table of a cascading foreign key. The soak's own
/// cascade predicate (F8): `workload.rs:367 reads_fk_child` is prefix-based on `vf_` and is
/// called by `is_cadence_rebuilt` (`engine.rs:304`), so the neutral set must not rely on it.
pub fn soak_cascade_views() -> Vec<&'static str> {
    vec![
        "wc_child_parent",
        "wc_child_by_parent",
        "wc_child_only",
        "wc_notes",
        "wc_notes_by_set",
        "wc_refs_by_city",
        "wc_parts_by_item",
    ]
}

/// All specs of §2 of the breakdown, grouped by access path with one comment per group, so a
/// reviewer can check the coverage at a glance. Every column named here exists in
/// [`SOAK_DDL`]; the two `noisy` definitions carry the MySQL noise of `oracle.rs:54`.
fn all_soak_views() -> Vec<ViewSpec> {
    use Kind::*;
    vec![
        // --- direct: single-table filter and projection with expressions over DECIMAL / DOUBLE /
        //     JSON / DATETIME(6), one of them with the full noise of a hand-written view.
        ViewSpec::new(
            "w_entities_active",
            Incremental,
            "SELECT id, grp, kind, amount, state, weight, created_at FROM entities WHERE state IN ('new','open')",
        )
        .noisy(
            "ALGORITHM=UNDEFINED DEFINER=CURRENT_USER SQL SECURITY DEFINER",
            Some("entity_id, e_grp, e_kind, e_amount, e_state, e_weight, e_created"),
            "WITH LOCAL CHECK OPTION",
        ),
        ViewSpec::new(
            "w_entity_exprs",
            Incremental,
            "SELECT id, UPPER(kind) AS ukind, CONCAT(kind, '-', COALESCE(state, '-')) AS slug,
                    COALESCE(amount, 0) * 2 AS dbl_amount, ROUND(weight, 2) AS w2,
                    JSON_UNQUOTE(JSON_EXTRACT(meta, '$.lang')) AS lang,
                    YEAR(created_at) AS yr, DATE(created_at) AS day
             FROM entities WHERE grp >= 0",
        ),
        ViewSpec::new(
            "w_items_direct",
            Incremental,
            "SELECT id, entity_id, grp, qty, price FROM items WHERE qty > 0",
        )
        .noisy(
            // ALGORITHM=MERGE: a plain projection with column references only.
            "OR REPLACE ALGORITHM=MERGE DEFINER=CURRENT_USER SQL SECURITY INVOKER",
            Some("item_id, i_entity, i_grp, i_qty, i_price"),
            "WITH CHECK OPTION",
        ),
        // --- partial: 2/3/4-way joins on items / tags and LEFT JOIN chains (rows flip
        //     NULL <-> matched, so a partial derivation has to be repaired).
        ViewSpec::new(
            "w_item_tags",
            Incremental,
            "SELECT t.item_id, t.tag, t.n, i.qty, i.price
             FROM tags t JOIN items i ON i.id = t.item_id",
        ),
        ViewSpec::new(
            "w_item_entity_grp",
            Incremental,
            "SELECT i.id, i.qty, e.kind AS e_kind, g.rate
             FROM items i JOIN entities e ON e.id = i.entity_id JOIN `groups` g ON g.id = e.grp
             WHERE i.qty > 0",
        ),
        ViewSpec::new(
            "w_items_4way",
            Incremental,
            "SELECT i.id AS item, t.tag, e.kind AS e_kind, g.rate, i.qty * i.price AS amount
             FROM items i
             JOIN tags t ON t.item_id = i.id
             JOIN entities e ON e.id = i.entity_id
             JOIN `groups` g ON g.id = e.grp",
        ),
        ViewSpec::new(
            "w_items_left",
            Incremental,
            "SELECT i.id, i.qty, e.kind AS e_kind, e.state AS e_state, g.rate
             FROM items i
             LEFT JOIN entities e ON e.id = i.entity_id
             LEFT JOIN `groups` g ON g.id = e.grp",
        ),
        ViewSpec::new(
            "w_items_tags_left",
            Incremental,
            "SELECT i.id, i.price, t.tag, t.n FROM items i LEFT JOIN tags t ON t.item_id = i.id",
        ),
        // --- hop: through the edge table (self-join over entities, plus a two-hop variant) and
        //     the cascade chain reached by hop.
        ViewSpec::new(
            "w_hop_partners",
            Incremental,
            "SELECT a.id AS src, b.id AS dst, a.grp AS src_grp, b.state AS dst_state,
                    a.weight AS src_weight
             FROM entities a JOIN links l ON l.src_id = a.id JOIN entities b ON b.id = l.dst_id",
        ),
        ViewSpec::new(
            "w_hop_two",
            Incremental,
            "SELECT a.id AS a_id, b.id AS b_id, c.id AS c_id, a.kind AS a_kind, c.state AS c_state
             FROM entities a
             JOIN links l1 ON l1.src_id = a.id
             JOIN entities b ON b.id = l1.dst_id
             JOIN links l2 ON l2.src_id = b.id
             JOIN entities c ON c.id = l2.dst_id
             WHERE a.id <> c.id",
        ),
        ViewSpec::new(
            "w_hop_parts",
            Incremental,
            "SELECT p.item_id, p.seq, p.qty, si.set_id, s.name AS set_name
             FROM sets_parts p JOIN sets_items si ON si.id = p.item_id JOIN sets s ON s.id = si.set_id",
        ),
        // --- cascade: over the FK-cascading children ([`soak_cascade_views`]); the child rows of
        //     a cascade are usually not row-logged, so only the cascade cache can keep these exact.
        ViewSpec::new(
            "wc_child_parent",
            Incremental,
            "SELECT si.id, si.set_id, si.label, s.name AS set_name
             FROM sets_items si JOIN sets s ON s.id = si.set_id",
        ),
        ViewSpec::new(
            "wc_child_by_parent",
            Incremental,
            "SELECT set_id, COUNT(*) AS n FROM sets_items GROUP BY set_id",
        ),
        ViewSpec::new(
            "wc_child_only",
            Incremental,
            "SELECT id, set_id, label FROM sets_items WHERE id > 0",
        ),
        ViewSpec::new(
            "wc_notes",
            Incremental,
            "SELECT id, set_id, body FROM sets_notes",
        ),
        ViewSpec::new(
            "wc_notes_by_set",
            Incremental,
            "SELECT set_id, COUNT(*) AS n FROM sets_notes GROUP BY set_id",
        ),
        ViewSpec::new(
            "wc_refs_by_city",
            Incremental,
            "SELECT city, COUNT(*) AS n FROM entity_refs GROUP BY city",
        ),
        ViewSpec::new(
            "wc_parts_by_item",
            Incremental,
            "SELECT item_id, seq, qty FROM sets_parts WHERE qty >= 0",
        ),
        // --- aggregate: GROUP BY over joins (NULL group keys through the LEFT JOINs), the
        //     PK-less table, DISTINCT, ORDER BY … LIMIT, IN (subselect), UNION, global aggregate.
        ViewSpec::new(
            "w_groups_by_region",
            Incremental,
            "SELECT i.entity_id, e.grp, COUNT(*) AS n, SUM(i.qty * i.price) AS revenue,
                    MIN(g.rate) AS min_rate, MAX(g.rate) AS max_rate, AVG(i.qty) AS avg_qty
             FROM items i
             LEFT JOIN entities e ON e.id = i.entity_id
             LEFT JOIN `groups` g ON g.id = e.grp
             GROUP BY i.entity_id, e.grp
             HAVING COUNT(*) > 1",
        ),
        ViewSpec::new(
            "w_events_by_kind",
            Incremental,
            "SELECT kind, entity_id, COUNT(*) AS n, SUM(amount) AS total
             FROM events GROUP BY kind, entity_id",
        ),
        ViewSpec::new("w_links_distinct", Incremental, "SELECT DISTINCT src_id, kind FROM links"),
        ViewSpec::new(
            "w_top_items",
            Incremental,
            "SELECT id, qty, price FROM items WHERE qty > 0 ORDER BY price DESC, id LIMIT 5",
        ),
        ViewSpec::new(
            "w_big_entities",
            Incremental,
            "SELECT e.id, e.kind FROM entities e
             WHERE e.id IN (SELECT i.entity_id FROM items i JOIN tags t ON t.item_id = i.id WHERE i.qty > 3)",
        ),
        ViewSpec::new(
            "w_union_kinds",
            Full,
            "SELECT 'e' AS src, id, kind AS val FROM entities WHERE grp > 0
             UNION SELECT 's', id, name FROM sets",
        ),
        // the global aggregate (no GROUP BY): the `Route::Recompute` shape.
        ViewSpec::new(
            "w_global_entities",
            Incremental,
            "SELECT COUNT(*) AS n, SUM(amount) AS total, MIN(grp) AS min_grp, MAX(weight) AS max_weight
             FROM entities",
        ),
        ViewSpec::new(
            "w_total_amount",
            Incremental,
            "SELECT COUNT(*) AS n, SUM(i.qty * i.price) AS gross, MAX(e.weight) AS max_weight
             FROM items i JOIN entities e ON e.id = i.entity_id",
        ),
        // --- chained: an MV over an MV, so a check needs the extra catch-up rounds of
        //     `engine.rs:205`.
        ViewSpec::new(
            "w_chain_a",
            Chained,
            "SELECT entity_id, revenue, n FROM w_groups_by_region WHERE revenue > 500",
        ),
        ViewSpec::new(
            "w_chain_b",
            Chained,
            "SELECT e.state, COUNT(*) AS n_entities, SUM(c.revenue) AS revenue
             FROM w_groups_by_region c JOIN entities e ON e.id = c.entity_id GROUP BY e.state",
        ),
    ]
}

// ---------------------------------------------------------------------------------------------
// Ids and values
// ---------------------------------------------------------------------------------------------

/// The id range a scenario's **bulk block** writes into (`chaos.rs`'s `items_txn`): above anything
/// the paced writers reach. Their pickers only ever range over the allocators below (`entity`,
/// `item`: `1..=SoakIds::max`), which count up from the seed data and stay orders of magnitude
/// below `i64::from(i32::MAX)` for the whole 72 h the soak may run (§5) — so a bulk id is one no
/// writer can name. Same convention and same reason as `soakchaos.rs`'s `BLOCK_ID_BASE`: an id a
/// writer *can* name is an id it can lock a gap around while the transaction that inserts it is
/// still open, which is the deadlock of issue #640.
pub const BULK_BASE: i64 = 2_000_000_000;

/// How many `entities` rows a schema gives its bulk blocks ([`bulk_entities`]): a block's items
/// cycle over these, so it sits on a handful of `items.k_entity` ranges of its own instead of the
/// seeded entities' the paced writers fight over (issue #640).
pub const BLOCK_ENTITIES: i64 = 21;

/// The `entities` rows a schema's bulk blocks hang their items on, written **with the schema** and
/// never again ([`SoakIds::bulk_entity`] is `0` until this runs).
///
/// Fixture time is the whole point (issue #640). The block used to insert them itself, in the same
/// transaction as its `items` rows, and in the scenarios that park one target while watching a
/// healthy one that is what killed the case: `entities` is what `w_global_entities` aggregates
/// (`COUNT(*)`, `SUM(amount)`, `MIN(grp)`, `MAX(weight)`, no `GROUP BY`), so a write to it makes the
/// engine recompute that one row from the source and write it to EVERY target — including the one
/// parked on a test lock or black-holed — and the flush waits there past
/// `LAZYVIEW_TARGET_TIMEOUT_MS`, so the healthy target took the change only after the dead one's
/// fence had run out (`chaos_tgt_lost_write_holds_no_healthy_target`: 8 runs out of 8). Rows that
/// already exist when the fault is armed cost the engine nothing extra.
///
/// [`setup_soak`] is the only caller: every schema has these rows before a scenario starts, and a
/// fixture built some other way and then run through `chaos.rs`'s `items_txn` panics there rather
/// than quietly writing items no inner-join view can see.
async fn bulk_entities(c: &mut Conn, ids: &SoakIds) -> Result<()> {
    if ids.bulk_entity.load(Ordering::SeqCst) != 0 {
        return Ok(()); // the schema already has them
    }
    // Deterministic values, the way the seed rows are: a literal `created_at`, not `NOW(6)`, so two
    // schemas from one seed stay identical (`soak_workload_is_deterministic`). `state` is one of the
    // writers' own values and `weight` non-NULL, because `w_total_amount` takes `MAX(e.weight)` and
    // the chained `w_chain_a` groups by `e.state`; `grp` is a seeded group, because
    // `w_item_entity_grp` inner-joins `groups` on it.
    let rows: Vec<String> = (0..BLOCK_ENTITIES)
        .map(|k| {
            format!(
                "({e}, {grp}, 'blk', {amount:.2}, 'open', {weight:.1}, '2026-01-01 00:00:00.000000')",
                e = BULK_BASE + 1 + k,
                grp = (k % ids.groups.max(1)) + 1,
                amount = (k * 700 % 50_000) as f64 / 100.0,
                weight = (k % 5) as f64 + 0.5,
            )
        })
        .collect();
    let mut stmts = Vec::new();
    chunked_insert(
        &mut stmts,
        "INSERT INTO entities (id, grp, kind, amount, state, weight, created_at)",
        rows,
    );
    txn(c, &stmts, false).await?;
    // Only once the rows are in: a schema that failed here stays at `0`, and `items_txn` refuses it
    // instead of writing items that join to nothing.
    ids.bulk_entity.store(BULK_BASE + 1, Ordering::SeqCst);
    Ok(())
}

/// Fresh-id allocators shared by concurrent writers (the `workload.rs:422` shape): an id from an
/// allocator never collides with another writer's, so only *seed* ids are ever re-created by key
/// (`seed_entities` / `seed_items` / `seed_sets`).
#[derive(Debug)]
pub struct SoakIds {
    /// Highest seeded id handed out by the seed data (never handed out by an allocator).
    pub seed_entities: i64,
    pub seed_items: i64,
    pub seed_sets: i64,
    pub seed_sets_items: i64,
    /// Highest seeded `groups` id (the group set is fixed).
    pub groups: i64,
    pub entity: AtomicI64,
    pub item: AtomicI64,
    /// `entities` ids of a scenario's bulk block, from [`BULK_BASE`]: the block's items join to
    /// these, and the writers' `entity` picker never reaches them. `0` until [`bulk_entities`]
    /// creates the rows with the schema — `chaos.rs`'s `items_txn` asserts on that.
    pub bulk_entity: AtomicI64,
    /// `items.id` of the same block, from [`BULK_BASE`]: the rows a writer's `item` picker cannot
    /// name, which is the half of the island that keeps `items.PRIMARY` out of the crossing.
    pub bulk_item: AtomicI64,
    pub link_seq: AtomicI64,
    pub tag_seq: AtomicI64,
    pub group: AtomicI64,
    pub set: AtomicI64,
    pub set_item: AtomicI64,
    pub part_seq: AtomicI64,
    pub set_note: AtomicI64,
    pub ref_seq: AtomicI64,
    /// The prefix every XA branch id of this run carries (#575): `soak-<pid>-<nonce>-`, the
    /// id drawn as `xa_prefix` + [`SoakIds::xid`]. XA ids are server-global while the soak
    /// binary runs its tests side by side on one server, so an id must be unique across every
    /// scenario of every test binary that will ever meet that server — two scenarios drawing
    /// the same bare `soak-<n>` is how a paced writer met `XA START … XAER_DUPID` on #575 (the
    /// same collision `binlog_stream.rs:92` `xa_nonce`, #272, solved for that harness). The
    /// prefix also scopes the crash sweep of
    /// [`super::workload::sweep_prepared_xa_branches`] to the branches this run itself left.
    pub xa_prefix: String,
    /// The one start sweep for this id set. `run_paced` is called once per writer by some
    /// callers, so the cell makes every caller wait for the same sweep: a later writer can
    /// never `XA RECOVER`/`XA ROLLBACK` a branch an earlier writer has just prepared. MySQL
    /// 8.0's `xa_detach_on_prepare=1` makes that live branch visible to the sweep (#1079).
    pub xa_sweep: tokio::sync::OnceCell<XaSweep>,
    /// XA branch ids; the id is [`SoakIds::xa_prefix`] + this counter's value, so a branch id
    /// is unique per run.
    pub xid: AtomicI64,
    /// Whether the tables have a steady size ([`SoakIds::keep_the_newest`]).
    pub steady: AtomicBool,
}

/// How many of the newest ids of each table a steady workload keeps. The mix inserts more than it
/// deletes: at 40 transactions a second the source grows by 78 000 rows an hour and the views by twice
/// that, and a check reads every view whole. Two days of it are gigabytes in the harness and checks
/// longer than the time between them, which is no statement about the engine. These are the sizes the
/// tables have after some ten minutes.
const KEEP_ENTITIES: i64 = 5_000;
const KEEP_ITEMS: i64 = 5_000;
const KEEP_SETS: i64 = 500;
const KEEP_SET_ITEMS: i64 = 1_000;
const KEEP_SET_NOTES: i64 = 500;

impl SoakIds {
    /// The `entities` base of the schema's bulk block, or `None` until [`bulk_entities`] has run —
    /// `chaos.rs`'s `items_txn` refuses a schema that has none.
    pub fn bulk_ent0(&self) -> Option<i64> {
        match self.bulk_entity.load(Ordering::SeqCst) {
            0 => None,
            e => Some(e),
        }
    }

    /// One fresh id. The counter always holds the **next free value**, and `fetch_add` answers with
    /// the value it *had*, so the value it returns is the one to write: adding a `+ 1` of your own
    /// leaves the block's last id in the range the next caller is still handed (#229 for `items`,
    /// #493 for `links` — both ERROR 1062 on a `PRIMARY` a paced writer reached first).
    fn fresh(c: &AtomicI64) -> i64 {
        c.fetch_add(1, Ordering::SeqCst)
    }
    /// `n` fresh ids as one block, answering with the **first** of them: the rows are
    /// `first .. first + n` (`first..first + n`), and the counter, which always holds the **next
    /// free value**, moves to `first + n` — the value the next `fresh` or `reserve` hands out.
    /// The one block form of [`SoakIds::fresh`] (which is `reserve(c, 1)`), so a fan-out and the
    /// paced writers sharing a counter can never be handed the same id (issue #493).
    pub fn reserve(c: &AtomicI64, n: i64) -> i64 {
        c.fetch_add(n, Ordering::SeqCst)
    }
    /// Highest id handed out so far.
    fn max(c: &AtomicI64) -> i64 {
        (c.load(Ordering::SeqCst) - 1).max(1)
    }

    /// From here on the tables have a steady size: the writers work on the newest ids of each table and
    /// delete the rows behind them ([`SoakWorkload::retire`]). For a run of hours; a scenario that
    /// reserves blocks of ids would lose its own rows to it.
    pub fn keep_the_newest(&self) {
        self.steady.store(true, Ordering::SeqCst);
    }

    /// The highest id behind the `keep` newest of `c`, 0 when every id is kept.
    fn retired(&self, c: &AtomicI64, keep: i64) -> i64 {
        if self.steady.load(Ordering::SeqCst) {
            (SoakIds::max(c) - keep).max(0)
        } else {
            0
        }
    }
}

/// The per-run part of the XA id prefix (#575). The pid separates the test binaries that
/// share a server; this counter (seeded by the clock, mixed by an odd multiplier — a bijection
/// on the low 32 bits) separates the scenarios *within* one binary, whose tests run side by
/// side against the same server and each build their own `SoakIds`.
fn xa_nonce() -> u64 {
    static N: AtomicI64 = AtomicI64::new(0);
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    (nanos
        ^ (u64::from(std::process::id()) << 32)
        ^ (N.fetch_add(1, Ordering::SeqCst) as u64).wrapping_mul(0x9E37_79B9_7F4A_7C15))
        & 0xffff_ffff
}

const KINDS: &[&str] = &["alpha", "beta", "gamma", "delta", "epsilon", "zeta"];
const STATES: &[&str] = &["new", "open", "held", "done", "void"];
const EVKINDS: &[&str] = &["open", "close", "sync", "note", "ping"];
const TAGPOOL: &[&str] = &[
    "red", "blue", "tall", "fast", "heavy", "old", "new", "x1", "y2", "zz",
];
const CITIES: &[&str] = &["Berlin", "Paris", "Tokyo", "Lima", "Oslo", "Cairo"];
const LINK_KINDS: &[&str] = &["uses", "owns", "pairs", "refs", "copies"];
const LANGS: &[&str] = &["en", "de", "fr", "ja"];

/// TIMESTAMP(3) literal, avoiding 01:00–03:59 local time (the DST gap on non-UTC servers), like
/// `workload.rs:552 ts6`.
fn ts3(g: &mut Gen) -> String {
    format!(
        "'{:04}-{:02}-{:02} {:02}:{:02}:{:02}.{:03}'",
        g.range(2020, 2025),
        g.range(1, 12),
        g.range(1, 28),
        g.range(4, 23),
        g.range(0, 59),
        g.range(0, 59),
        g.range(0, 999)
    )
}

/// A JSON document literal for `entities.meta` (the `workload.rs:593 meta` shape).
fn meta(g: &mut Gen) -> String {
    if g.chance(0.2) {
        return "NULL".into();
    }
    let lang = *g.pick(LANGS);
    q(&format!(
        "{{\"lang\": \"{lang}\", \"score\": {}}}",
        g.range(0, 10)
    ))
}

// ---------------------------------------------------------------------------------------------
// Setup: schema + seed data
// ---------------------------------------------------------------------------------------------

/// Creates the neutral tables and seeds deterministic data; returns the id allocators (the
/// `workload.rs:610 setup_ecommerce` shape).
pub async fn setup_soak(db: &Db, seed: u64, s: Sizes) -> Result<Arc<SoakIds>> {
    let mut c = db.conn().await?;
    for ddl in SOAK_DDL {
        exec(&mut c, ddl).await?;
    }
    let (stmts, ids) = soak_seed_statements(seed, &s);
    for st in &stmts {
        exec(&mut c, st).await?;
    }
    // The `entities` rows a bulk block hangs its items on, written here rather than by the block
    // itself (issue #640): `entities` feeds the global aggregate `w_global_entities`, and the engine
    // recomputes and rewrites that row on EVERY target when it changes — which a scenario that parks
    // one target mid-window cannot survive. See [`bulk_entities`].
    bulk_entities(&mut c, &ids).await?;
    c.disconnect().await.ok();
    Ok(Arc::new(ids))
}

fn chunked_insert(out: &mut Vec<String>, head: &str, rows: Vec<String>) {
    for chunk in rows.chunks(200) {
        out.push(format!("{head} VALUES {}", chunk.join(", ")));
    }
}

/// Deterministic seed data as multi-row INSERTs for every table (the `workload.rs:630` shape).
/// `Sizes` is read as: `regions` → `groups` and `sets`, `customers` → `entities` and
/// `entity_refs`, `products` → `items` and `sets_items`, `orders` → `links` and `sets_parts`,
/// `events` → `tags` and `events`. The same `(seed, sizes)` gives the same statements, which is
/// what `soak_workload_is_deterministic` asserts.
pub fn soak_seed_statements(seed: u64, s: &Sizes) -> (Vec<String>, SoakIds) {
    let mut g = Gen::new(seed ^ 0x50a9);
    let mut out = Vec::new();
    let (n_groups, n_entities, n_items, n_links, n_events) =
        (s.regions, s.customers, s.products, s.orders, s.events);
    let n_sets = s.regions;
    let n_set_items = s.products;
    let n_notes = s.regions;

    let groups: Vec<String> = (1..=n_groups)
        .map(|id| {
            format!(
                "({id}, {}, 0.{:03})",
                q(&format!("r{}", id % 10)),
                g.range(0, 250)
            )
        })
        .collect();
    chunked_insert(&mut out, "INSERT INTO `groups` (id, region, rate)", groups);

    let entities: Vec<String> = (1..=n_entities)
        .map(|id| {
            let kind = opt!(g, 0.15, q(g.pick(KINDS)));
            let amount = opt!(g, 0.2, g.decimal(-50_000, 500_000));
            let state = opt!(g, 0.15, q(g.pick(STATES)));
            let weight = opt!(g, 0.2, format!("{}.{}", g.range(0, 50), g.range(0, 9)));
            let note = opt!(g, 0.3, q(&format!("note {id}")));
            let spare = opt!(g, 0.4, ts3(&mut g));
            let grp = g.range(1, n_groups + 1);
            format!(
                "({id}, {grp}, {kind}, {amount}, {state}, {weight}, {}, {note}, {}, {spare})",
                g.dt6(),
                meta(&mut g)
            )
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO entities (id, grp, kind, amount, state, weight, created_at, note, meta, spare_at)",
        entities,
    );

    // Items share their entity in pairs, so a grouped view has groups with more than one row.
    let items: Vec<String> = (1..=n_items)
        .map(|id| {
            let entity = opt!(g, 0.15, (((id * 2) % n_entities) + 1).to_string());
            let label = opt!(g, 0.3, q(&format!("l{id}")));
            format!(
                "({id}, {entity}, {}, {}, {}, {label})",
                g.range(1, n_groups + 1),
                g.range(0, 9),
                g.decimal(50, 50_000)
            )
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO items (id, entity_id, grp, qty, price, label)",
        items,
    );

    // A chain over the consecutive entity ids plus random edges: the chain is what makes the
    // two-hop view non-empty on tiny sizes.
    let mut links = Vec::new();
    let mut seq = 1i64;
    for src in 1..n_entities {
        let kind = q(g.pick(LINK_KINDS));
        links.push(format!("({src}, {}, {seq}, {kind})", src + 1));
        seq += 1;
    }
    for _ in 0..n_links.max(1) {
        let (src, dst) = (g.range(1, n_entities + 1), g.range(1, n_entities + 1));
        let kind = q(g.pick(LINK_KINDS));
        links.push(format!("({src}, {dst}, {seq}, {kind})"));
        seq += 1;
    }
    chunked_insert(
        &mut out,
        "INSERT INTO links (src_id, dst_id, seq, kind)",
        links,
    );

    // tags: 0..3 distinct tags per item, so the composite primary key never collides.
    let mut tags = Vec::new();
    for item in 1..=n_items {
        for k in 0..g.range(0, 3) {
            let tag = q(TAGPOOL[((item + k) as usize) % TAGPOOL.len()]);
            tags.push(format!("({item}, {tag}, {})", g.range(0, 20)));
        }
    }
    if tags.is_empty() {
        tags.push("(1, 'red', 1)".into());
    }
    chunked_insert(&mut out, "INSERT INTO tags (item_id, tag, n)", tags);

    let events: Vec<String> = (0..n_events)
        .map(|_| {
            let entity = opt!(g, 0.1, g.range(1, n_entities).to_string());
            let amount = opt!(g, 0.2, g.decimal(0, 20_000));
            format!("({entity}, {}, {amount}, {})", q(g.pick(EVKINDS)), g.dt0())
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO events (entity_id, kind, amount, happened_at)",
        events,
    );

    let sets: Vec<String> = (1..=n_sets)
        .map(|id| format!("({id}, 'set {id}')"))
        .collect();
    chunked_insert(&mut out, "INSERT INTO sets (id, name)", sets);

    let set_items: Vec<String> = (1..=n_set_items)
        .map(|id| {
            // only existing `sets` ids: this FK has no ON UPDATE action and no INSERT IGNORE.
            let set_id = opt!(g, 0.15, g.range(1, n_sets).to_string());
            format!("({id}, {set_id}, 'item {id}')")
        })
        .collect();
    chunked_insert(
        &mut out,
        "INSERT INTO sets_items (id, set_id, label)",
        set_items,
    );

    // sets_parts over the existing sets_items ids (parents before children, an FK target exists).
    let mut parts = Vec::new();
    let mut part_seq = 1i64;
    for si in 1..=n_set_items {
        for _ in 0..g.range(0, 3) {
            parts.push(format!("({si}, {part_seq}, {})", g.range(-2, 20)));
            part_seq += 1;
        }
    }
    if !parts.is_empty() {
        chunked_insert(
            &mut out,
            "INSERT INTO sets_parts (item_id, seq, qty)",
            parts,
        );
    }

    let notes: Vec<String> = (1..=n_notes)
        .map(|id| {
            // only existing `sets` ids (the ON DELETE SET NULL FK has no ON UPDATE action).
            let set_id = opt!(g, 0.2, g.range(1, n_sets).to_string());
            format!("({id}, {set_id}, 'note {id}')")
        })
        .collect();
    chunked_insert(&mut out, "INSERT INTO sets_notes (id, set_id, body)", notes);

    let mut refs = Vec::new();
    let mut ref_seq = 1i64;
    for e in 1..=n_entities {
        for _ in 0..g.range(0, 3) {
            refs.push(format!("({e}, {ref_seq}, {})", q(g.pick(CITIES))));
            ref_seq += 1;
        }
    }
    if !refs.is_empty() {
        chunked_insert(
            &mut out,
            "INSERT INTO entity_refs (entity_id, seq, city)",
            refs,
        );
    }

    let ids = SoakIds {
        seed_entities: n_entities,
        seed_items: n_items,
        seed_sets: n_sets,
        seed_sets_items: n_set_items,
        groups: n_groups,
        entity: AtomicI64::new(n_entities + 1),
        item: AtomicI64::new(n_items + 1),
        bulk_entity: AtomicI64::new(0),
        bulk_item: AtomicI64::new(BULK_BASE + 1),
        link_seq: AtomicI64::new(seq),
        tag_seq: AtomicI64::new(1),
        group: AtomicI64::new(n_groups + 1),
        set: AtomicI64::new(n_sets + 1),
        set_item: AtomicI64::new(n_set_items + 1),
        part_seq: AtomicI64::new(part_seq),
        set_note: AtomicI64::new(n_notes + 1),
        ref_seq: AtomicI64::new(ref_seq),
        xa_prefix: format!("soak-{}-{:x}-", std::process::id(), xa_nonce()),
        xa_sweep: tokio::sync::OnceCell::new(),
        xid: AtomicI64::new(1),
        steady: AtomicBool::new(false),
    };
    (out, ids)
}

// ---------------------------------------------------------------------------------------------
// Transactions
// ---------------------------------------------------------------------------------------------

/// The seeded mix of §2: inserts, updates of referenced and unreferenced columns, deletes, key
/// moves, bulk statements, FK cascade deletes, transient insert-use-delete transactions,
/// rollbacks, the hammer op and XA (the `workload.rs:870 Workload` shape).
pub struct SoakWorkload {
    g: Gen,
    ids: Arc<SoakIds>,
    /// op label → count (the report prints this, §4).
    pub stats: BTreeMap<&'static str, u64>,
    /// Probability that a transaction is rolled back (`workload.rs:885`).
    p_rollback: f64,
    /// Probability that a batch is an XA branch instead of the usual mix.
    p_xa: f64,
}

impl SoakWorkload {
    pub fn new(seed: u64, ids: Arc<SoakIds>) -> SoakWorkload {
        SoakWorkload {
            g: Gen::new(seed),
            ids,
            stats: BTreeMap::new(),
            p_rollback: 0.07,
            p_xa: 0.05,
        }
    }

    fn entity(&mut self) -> i64 {
        let lo = self.ids.retired(&self.ids.entity, KEEP_ENTITIES);
        let hi = SoakIds::max(&self.ids.entity);
        self.g.range(lo + 1, hi + 1)
    }
    /// A seeded entity, and any kept one once the seeded ones have been retired.
    fn seed_entity(&mut self) -> i64 {
        if self.ids.retired(&self.ids.entity, KEEP_ENTITIES) >= self.ids.seed_entities {
            return self.entity();
        }
        self.g.range(1, self.ids.seed_entities.max(1))
    }
    fn entity_opt(&mut self) -> String {
        let e = self.entity();
        opt!(self.g, 0.05, e.to_string())
    }
    fn item(&mut self) -> i64 {
        let lo = self.ids.retired(&self.ids.item, KEEP_ITEMS);
        let hi = SoakIds::max(&self.ids.item);
        self.g.range(lo + 1, hi + 1)
    }
    fn grp(&mut self) -> i64 {
        self.g.range(1, SoakIds::max(&self.ids.group) + 1)
    }
    fn set(&mut self) -> i64 {
        let lo = self.ids.retired(&self.ids.set, KEEP_SETS);
        let hi = SoakIds::max(&self.ids.set);
        self.g.range(lo + 1, hi + 1)
    }
    fn set_item(&mut self) -> i64 {
        let lo = self.ids.retired(&self.ids.set_item, KEEP_SET_ITEMS);
        let hi = SoakIds::max(&self.ids.set_item);
        self.g.range(lo + 1, hi + 1)
    }

    /// Deletes up to 100 rows of one table that lie behind the ids it keeps; the FK children go with
    /// their parents. Transactions like the others, so the views follow them. The order makes `LIMIT`
    /// pick the same rows on every run, as elsewhere in the mix.
    fn retire(&mut self) -> Vec<Txn> {
        let entity = self.ids.retired(&self.ids.entity, KEEP_ENTITIES);
        let item = self.ids.retired(&self.ids.item, KEEP_ITEMS);
        let set = self.ids.retired(&self.ids.set, KEEP_SETS);
        let set_item = self.ids.retired(&self.ids.set_item, KEEP_SET_ITEMS);
        let note = self.ids.retired(&self.ids.set_note, KEEP_SET_NOTES);
        let (table, behind, order) = match self.g.range(0, 8) {
            0 => ("entities", format!("id <= {entity}"), "id"),
            1 => ("items", format!("id <= {item}"), "id"),
            2 => (
                "links",
                format!("src_id <= {entity}"),
                "src_id, dst_id, seq",
            ),
            3 => ("tags", format!("item_id <= {item}"), "item_id, tag"),
            4 => (
                "events",
                format!("entity_id <= {entity}"),
                "entity_id, kind, amount, happened_at",
            ),
            // No other statement finds these again: the mix moves 1 event in 20 to no entity.
            5 => (
                "events",
                "entity_id IS NULL".to_string(),
                "kind, amount, happened_at",
            ),
            6 => ("sets", format!("id <= {set}"), "id"),
            7 => ("sets_items", format!("id <= {set_item}"), "id"),
            _ => ("sets_notes", format!("id <= {note}"), "id"),
        };
        *self.stats.entry("retire").or_default() += 1;
        vec![Txn {
            label: format!("retire {table}"),
            stmts: vec![format!(
                "DELETE FROM {table} WHERE {behind} ORDER BY {order} LIMIT 100"
            )],
            rollback: false,
            retry_duplicate: false,
        }]
    }

    /// One fresh `items` row (its `entity_id` may point at a missing entity: no FK on purpose).
    fn item_row(&mut self, entity: String) -> String {
        let id = SoakIds::fresh(&self.ids.item);
        let grp = self.grp();
        let qty = self.g.range(0, 9);
        let price = self.g.decimal(50, 50_000);
        let label = opt!(self.g, 0.3, q(&format!("l{id}")));
        format!("({id}, {entity}, {grp}, {qty}, {price}, {label})")
    }

    /// Next unit of work: usually one transaction, several for the hammer and the XA ops (the
    /// `workload.rs:936 next_batch` shape).
    pub fn next_batch(&mut self) -> Vec<Txn> {
        if self.ids.steady.load(Ordering::SeqCst) && self.g.chance(0.05) {
            return self.retire();
        }
        if self.g.chance(self.p_xa) {
            return self.xa_batch();
        }
        if self.g.chance(0.025) {
            return self.hammer();
        }
        let n_ops = self.g.range(1, 4);
        let mut stmts = Vec::new();
        let mut labels = Vec::new();
        for _ in 0..n_ops {
            let (label, s) = self.op();
            *self.stats.entry(label).or_default() += 1;
            labels.push(label);
            stmts.extend(s);
        }
        let rollback = self.g.chance(self.p_rollback);
        if rollback {
            *self.stats.entry("(rollback)").or_default() += 1;
        }
        vec![Txn {
            // deletes a row and re-creates it by the same primary key (see `run_txn`).
            retry_duplicate: labels.contains(&"sets_recreate"),
            label: labels.join("+"),
            stmts,
            rollback,
        }]
    }

    /// The same entity id written ~30× across entities / items / links, as one big transaction, a
    /// few transactions or 30 single-statement transactions (`workload.rs:963` shape).
    pub fn hammer(&mut self) -> Vec<Txn> {
        *self.stats.entry("hammer").or_default() += 1;
        let id = self.entity();
        let mut stmts = Vec::new();
        for k in 0..30 {
            let s = match k % 6 {
                0 => format!(
                    "UPDATE entities SET state = {} WHERE id = {id}",
                    q(self.g.pick(STATES))
                ),
                1 => format!(
                    "UPDATE items SET qty = qty + {} WHERE entity_id = {id}",
                    self.g.range(-1, 2)
                ),
                2 => format!(
                    "UPDATE links SET kind = {} WHERE src_id = {id}",
                    q(self.g.pick(LINK_KINDS))
                ),
                3 => {
                    let row = self.item_row(id.to_string());
                    format!(
                        "INSERT INTO items (id, entity_id, grp, qty, price, label) VALUES {row}
                     ON DUPLICATE KEY UPDATE entity_id = VALUES(entity_id), grp = VALUES(grp), qty = VALUES(qty), price = VALUES(price), label = VALUES(label)"
                    )
                }
                4 => format!(
                    "UPDATE entities SET amount = {} WHERE id = {id}",
                    opt!(self.g, 0.2, self.g.decimal(-50_000, 500_000))
                ),
                _ => {
                    let dst = self.entity();
                    let seq = SoakIds::fresh(&self.ids.link_seq);
                    format!(
                        "INSERT INTO links (src_id, dst_id, seq, kind) VALUES ({id}, {dst}, {seq}, {})",
                        q(self.g.pick(LINK_KINDS))
                    )
                }
            };
            stmts.push(s);
        }
        let per = *self.g.pick(&[30usize, 10, 1]);
        stmts
            .chunks(per)
            .map(|c| Txn {
                label: format!("hammer({id})"),
                stmts: c.to_vec(),
                rollback: false,
                retry_duplicate: false,
            })
            .collect()
    }

    /// An XA branch: `XA START` … `XA END` … `XA PREPARE` then `XA COMMIT` / `XA ROLLBACK`, or
    /// `XA COMMIT … ONE PHASE`, the statement shapes of `tests/xa.rs:14`–`28`. The whole branch
    /// is **one** `Txn`, which [`run_txn`] recognizes and runs as one unit: when the server rolls
    /// the branch back under the session (deadlock, restart) the entire branch is retried
    /// (`workload.rs` `run_xa_txn`, Q1) — per-statement batches could not, they lost the smoke
    /// run of S3 at `XA COMMIT`. The branch is resolved inside the attempt: the retry inside
    /// [`run_txn`] drops what the failed attempt left, and — the
    /// #575 fix — every retry draws a **fresh** id, because a branch a crash left PREPARED (a
    /// chaos crash between `XA PREPARE` and its resolve outlives the session and the restart)
    /// would answer a re-run under the old id with `XAER_DUPID` on `XA START`; the id of a
    /// failed attempt is never drawn again, and a remnant it left is swept at the next writer
    /// start ([`super::workload::sweep_prepared_xa_branches`], scoped to
    /// [`SoakIds::xa_prefix`]).
    fn xa_batch(&mut self) -> Vec<Txn> {
        let n = SoakIds::fresh(&self.ids.xid);
        let xid = format!("{}{n}", self.ids.xa_prefix);
        let label = match self.g.range(0, 2) {
            0 => "xa_commit",
            1 => "xa_rollback",
            _ => "xa_one_phase",
        };
        *self.stats.entry(label).or_default() += 1;
        let item = SoakIds::fresh(&self.ids.item);
        let entity = self.entity();
        let touch = self.entity();
        let mut stmts = vec![
            format!("XA START '{xid}'"),
            format!(
                "INSERT INTO items (id, entity_id, grp, qty, price, label) VALUES ({item}, {entity}, {}, {}, {}, NULL)
                     ON DUPLICATE KEY UPDATE entity_id = VALUES(entity_id), grp = VALUES(grp), qty = VALUES(qty), price = VALUES(price), label = VALUES(label)",
                self.grp(),
                self.g.range(1, 9),
                self.g.decimal(100, 90_000)
            ),
            format!(
                "INSERT INTO tags (item_id, tag, n) VALUES ({item}, 'xa{n}', {})
                     ON DUPLICATE KEY UPDATE n = VALUES(n)",
                self.g.range(0, 9)
            ),
            format!(
                "UPDATE entities SET state = {} WHERE id = {touch}",
                q(self.g.pick(STATES))
            ),
            format!(
                "UPDATE items SET qty = qty + 100 WHERE id = {}",
                self.item()
            ),
            format!(
                "DELETE FROM events WHERE entity_id = {entity} ORDER BY entity_id, kind, amount, happened_at LIMIT 1"
            ),
            format!("XA END '{xid}'"),
        ];
        match label {
            "xa_commit" => {
                stmts.push(format!("XA PREPARE '{xid}'"));
                stmts.push(format!("XA COMMIT '{xid}'"));
            }
            "xa_rollback" => {
                stmts.push(format!("XA PREPARE '{xid}'"));
                stmts.push(format!("XA ROLLBACK '{xid}'"));
            }
            _ => stmts.push(format!("XA COMMIT '{xid}' ONE PHASE")),
        }
        vec![Txn {
            label: label.to_string(),
            stmts,
            rollback: false,
            retry_duplicate: false,
        }]
    }

    /// The cascade statements a chaos event runs **while the engine is down** (PR 8,
    /// `167-chaos-window`): the shape of `reg_cascade_window_parent_delete`, made a scheduled
    /// step. An `ON UPDATE CASCADE` key move, an `ON DELETE CASCADE` parent delete and the
    /// `entities` → `entity_refs` delete all sit between `stop()` and `start_engine`, so the
    /// resume replays them against the cache the seed read left behind (#167). The ids come from
    /// the event's own seeded slot high above the allocators' range, so the paced writers never
    /// touch these rows; the parent has no `sets_notes` child, so its key move is not restricted
    /// (the `sets_notes` FK declares no `ON UPDATE` action); each statement is its own
    /// transaction, the clean-stop shape of `regressions/catchup.rs:209`, so the seed read can
    /// land between any two of them.
    pub fn cascade_in_window(seed: u64, at_secs: u64) -> Vec<String> {
        let base = 1_000_000_000
            + (super::derive_seed(seed, &format!("cascade-win{at_secs}")) % 500_000_000) as i64;
        let (p, p2, c1, _c2, e, seq) = (
            base,
            base + 1,
            base + 1_000,
            base + 1_001,
            base + 2_000_000,
            1_i64,
        );
        vec![
            format!("INSERT INTO sets (id, name) VALUES ({p}, {})", q(&format!("win {p}"))),
            format!(
                "INSERT INTO sets_items (id, set_id, label) VALUES ({c1}, {p}, {})",
                q(&format!("item {c1}"))
            ),
            // ON UPDATE CASCADE: the children follow the key server side (their binlog images
            // are not row-logged — the reason the cascade cache exists).
            format!("UPDATE sets SET id = {p2} WHERE id = {p}"),
            // One child vanishes on its own: a cache seeded after this and before the parent
            // delete keeps the sibling and cannot name the unit this row left (the #167 shape).
            format!("DELETE FROM sets_items WHERE id = {c1}"),
            // ON DELETE CASCADE: the server deletes the sibling; neither delete is row-logged.
            format!("DELETE FROM sets WHERE id = {p2}"),
            // The `entities` parent and its cascading `entity_refs` child (the plan's arm).
            format!(
                "INSERT INTO entities (id, grp, kind, state, created_at) VALUES ({e}, 1, 'win', 'new', NOW(6)) \
                 ON DUPLICATE KEY UPDATE grp = VALUES(grp), kind = VALUES(kind), state = VALUES(state), created_at = VALUES(created_at)"
            ),
            format!(
                "INSERT INTO entity_refs (entity_id, seq, city) SELECT {e}, {seq}, {} FROM entities WHERE id = {e} \
                 ON DUPLICATE KEY UPDATE city = VALUES(city)",
                q("win")
            ),
            format!("DELETE FROM entities WHERE id = {e}"),
        ]
    }

    /// One random operation: (label, statements). Weights follow §2: the FK and cascade ops are a
    /// tenth of the mix, the plain DML the rest.
    pub fn op(&mut self) -> (&'static str, Vec<String>) {
        let w = self.g.range(0, 111);
        if w >= 100 {
            // (the two heaviest arms re-create a seeded `sets` row by its key.)
            // the last arm deletes a seeded `sets` row and re-creates it by id.
            let label = if w >= 111 { "sets_recreate" } else { "sets" };
            return (label, self.sets_op(w - 100));
        }
        match w {
            0..=6 => ("entity_insert", vec![self.entity_insert()]),
            7..=15 => ("entity_update", vec![self.entity_update()]),
            16 => (
                "entity_delete",
                vec![format!("DELETE FROM entities WHERE id = {}", self.entity())],
            ),
            17..=18 => ("entity_pk", self.entity_pk()),
            19..=24 => {
                let entity = self.entity_opt();
                (
                    "item_insert",
                    vec![format!(
                        "INSERT INTO items (id, entity_id, grp, qty, price, label) VALUES {}
                     ON DUPLICATE KEY UPDATE entity_id = VALUES(entity_id), grp = VALUES(grp), qty = VALUES(qty), price = VALUES(price), label = VALUES(label)",
                        self.item_row(entity)
                    )],
                )
            }
            25..=33 => ("item_update", vec![self.item_update()]),
            34..=36 => (
                "item_move",
                vec![format!(
                    "UPDATE items SET entity_id = {} WHERE id = {}",
                    self.entity_opt(),
                    self.item()
                )],
            ),
            37 => (
                "item_delete",
                vec![format!("DELETE FROM items WHERE id = {}", self.item())],
            ),
            38..=44 => ("tag", self.tag_op()),
            45..=51 => ("link", self.link_op()),
            52..=57 => ("events", self.events_op()),
            58..=60 => ("group", self.group_op()),
            61..=64 => ("refs", self.refs_op()),
            65..=69 => ("unreferenced", vec![self.unreferenced()]),
            70..=75 => ("bulk", self.bulk()),
            76..=79 => ("multi", self.multi()),
            80..=83 => ("set_items", self.sets_items_op()),
            84..=86 => ("parts", self.parts_op()),
            87..=89 => ("notes", self.notes_op()),
            90..=92 => ("set", self.set_op()),
            93..=96 => (
                "item_upsert",
                // re-insert a deleted item with ON DUPLICATE KEY UPDATE (NULL <-> matched); only
                // seed ids: fresh ids belong to the allocator (concurrent writers).
                vec![format!(
                    "INSERT INTO items (id, entity_id, grp, qty, price) VALUES ({}, {}, {}, {}, {})
                     ON DUPLICATE KEY UPDATE qty = VALUES(qty)",
                    self.g.range(1, self.ids.seed_items.max(1)),
                    self.entity_opt(),
                    self.grp(),
                    self.g.range(0, 9),
                    self.g.decimal(50, 50_000)
                )],
            ),
            _ => self.transient(),
        }
    }

    fn entity_insert(&mut self) -> String {
        let id = SoakIds::fresh(&self.ids.entity);
        let kind = opt!(self.g, 0.15, q(self.g.pick(KINDS)));
        let amount = opt!(self.g, 0.2, self.g.decimal(-50_000, 500_000));
        let state = opt!(self.g, 0.15, q(self.g.pick(STATES)));
        let weight = opt!(
            self.g,
            0.2,
            format!("{}.{}", self.g.range(0, 50), self.g.range(0, 9))
        );
        let spare = opt!(self.g, 0.4, ts3(&mut self.g));
        format!(
            "INSERT INTO entities (id, grp, kind, amount, state, weight, created_at, note, meta, spare_at)
             VALUES ({id}, {}, {kind}, {amount}, {state}, {weight}, {}, 'fresh', {}, {spare})
                     ON DUPLICATE KEY UPDATE grp = VALUES(grp), kind = VALUES(kind), amount = VALUES(amount), state = VALUES(state), weight = VALUES(weight), created_at = VALUES(created_at), note = VALUES(note), meta = VALUES(meta), spare_at = VALUES(spare_at)",
            self.grp(),
            self.g.dt6(),
            meta(&mut self.g)
        )
    }

    fn entity_update(&mut self) -> String {
        let e = self.entity();
        match self.g.range(0, 8) {
            0 => format!(
                "UPDATE entities SET grp = {} WHERE id = {e}",
                self.grp()
            ),
            1 => format!(
                "UPDATE entities SET kind = {} WHERE id = {e}",
                opt!(self.g, 0.2, q(self.g.pick(KINDS)))
            ),
            2 => format!(
                "UPDATE entities SET state = {} WHERE id = {e}",
                opt!(self.g, 0.2, q(self.g.pick(STATES)))
            ),
            3 => format!(
                "UPDATE entities SET amount = {} WHERE id = {e}",
                opt!(self.g, 0.2, self.g.decimal(-50_000, 500_000))
            ),
            4 => format!(
                "UPDATE entities SET weight = {} WHERE id = {e}",
                opt!(self.g, 0.2, format!("{}.{}", self.g.range(0, 50), self.g.range(0, 9)))
            ),
            5 => format!("UPDATE entities SET kind = UPPER(kind) WHERE id = {e}"),
            6 => format!(
                "UPDATE entities SET meta = JSON_SET(COALESCE(meta, '{{}}'), '$.lang', {}) WHERE id = {e}",
                q(self.g.pick(LANGS))
            ),
            7 => format!(
                "UPDATE entities SET created_at = {} WHERE id = {e}",
                self.g.dt6()
            ),
            _ => format!(
                "UPDATE entities SET state = {}, weight = COALESCE(weight, 0) + 1 WHERE id = {e}",
                q(self.g.pick(STATES))
            ),
        }
    }

    /// A key move of a seeded parent. The children of `entity_refs` are removed first: its FK
    /// declares `ON DELETE CASCADE` only, so a parent key update with children would be
    /// restricted (ERROR 1451). Statements that match no row are no-ops, so a stale id is harmless.
    fn entity_pk(&mut self) -> Vec<String> {
        let o = self.seed_entity();
        let n = SoakIds::fresh(&self.ids.entity);
        let seq = SoakIds::fresh(&self.ids.ref_seq);
        let city = q(self.g.pick(CITIES));
        vec![
            format!("DELETE FROM entity_refs WHERE entity_id = {o}"),
            format!("UPDATE entities SET id = {n} WHERE id = {o}"),
            format!(
                "INSERT INTO entity_refs (entity_id, seq, city) SELECT {n}, {seq}, {city} FROM entities WHERE id = {n}"
            ),
        ]
    }

    fn item_update(&mut self) -> String {
        let i = self.item();
        match self.g.range(0, 4) {
            0 => format!(
                "UPDATE items SET qty = qty + {} WHERE id = {i}",
                self.g.range(-3, 4)
            ),
            1 => format!(
                "UPDATE items SET price = {} WHERE id = {i}",
                self.g.decimal(50, 50_000)
            ),
            2 => format!(
                "UPDATE items SET qty = {}, price = {} WHERE id = {i}",
                self.g.range(0, 9),
                self.g.decimal(50, 50_000)
            ),
            3 => format!("UPDATE items SET grp = {} WHERE id = {i}", self.grp()),
            _ => format!("UPDATE items SET qty = 0 - qty WHERE id = {i}"),
        }
    }

    /// The composite-PK anchor: `tags(item_id, tag)`.
    fn tag_op(&mut self) -> Vec<String> {
        let i = self.item();
        match self.g.range(0, 3) {
            0 => {
                let tag = q(self.g.pick(TAGPOOL));
                vec![format!(
                    "INSERT INTO tags (item_id, tag, n) VALUES ({i}, {tag}, {})
                     ON DUPLICATE KEY UPDATE n = VALUES(n)",
                    self.g.range(0, 20)
                )]
            }
            1 => vec![format!(
                "UPDATE tags SET n = n + {} WHERE item_id = {i} ORDER BY tag LIMIT 1",
                self.g.range(-2, 3)
            )],
            2 => vec![format!(
                "DELETE FROM tags WHERE item_id = {i} ORDER BY tag LIMIT 1"
            )],
            _ => {
                let tag = format!("t{}", SoakIds::fresh(&self.ids.tag_seq));
                vec![format!(
                    "REPLACE INTO tags (item_id, tag, n) VALUES ({i}, {}, {})",
                    q(&tag),
                    self.g.range(0, 20)
                )]
            }
        }
    }

    /// The edge table: inserts, a key move of `src_id`, deletes.
    fn link_op(&mut self) -> Vec<String> {
        let (src, dst) = (self.entity(), self.entity());
        match self.g.range(0, 3) {
            0 => {
                let seq = SoakIds::fresh(&self.ids.link_seq);
                vec![format!(
                    "INSERT INTO links (src_id, dst_id, seq, kind) VALUES ({src}, {dst}, {seq}, {})
                     ON DUPLICATE KEY UPDATE kind = VALUES(kind)",
                    q(self.g.pick(LINK_KINDS))
                )]
            }
            1 => {
                let n = self.entity();
                vec![format!(
                    "UPDATE links SET src_id = {n} WHERE src_id = {src} ORDER BY dst_id, seq LIMIT 1"
                )]
            }
            2 => vec![format!(
                "UPDATE links SET kind = {} WHERE src_id = {src} ORDER BY dst_id, seq LIMIT 1",
                q(self.g.pick(LINK_KINDS))
            )],
            _ => vec![format!(
                "DELETE FROM links WHERE src_id = {src} ORDER BY dst_id, seq LIMIT 1"
            )],
        }
    }

    /// The table with no primary key and no index: `LIMIT` without a total `ORDER BY` would pick
    /// rows arbitrarily, which the determinism check could not tolerate.
    fn events_op(&mut self) -> Vec<String> {
        let e = self.entity();
        let order = "ORDER BY entity_id, kind, amount, happened_at";
        match self.g.range(0, 3) {
            0 => {
                // duplicates on purpose (no PK)
                let n = self.g.range(1, 4);
                let kind = q(self.g.pick(EVKINDS));
                let amount = opt!(self.g, 0.2, self.g.decimal(0, 20_000));
                let at = self.g.dt0();
                let row = format!("({e}, {kind}, {amount}, {at})");
                vec![format!(
                    "INSERT INTO events (entity_id, kind, amount, happened_at) VALUES {}",
                    vec![row; n as usize].join(", ")
                )]
            }
            1 => vec![format!(
                "UPDATE events SET amount = COALESCE(amount, 0) + {} WHERE entity_id = {e} {order} LIMIT 2",
                self.g.decimal(-1000, 9000)
            )],
            2 => vec![format!(
                "UPDATE events SET entity_id = {} WHERE entity_id = {e} {order} LIMIT 1",
                self.entity_opt()
            )],
            _ => vec![format!(
                "DELETE FROM events WHERE entity_id = {e} {order} LIMIT 1"
            )],
        }
    }

    fn group_op(&mut self) -> Vec<String> {
        let gid = self.g.range(1, SoakIds::max(&self.ids.group) + 1);
        match self.g.range(0, 2) {
            0 => vec![format!(
                "UPDATE `groups` SET rate = 0.{:03} WHERE id = {gid}",
                self.g.range(0, 250)
            )],
            1 => vec![format!(
                "REPLACE INTO `groups` (id, region, rate) VALUES ({gid}, {}, 0.{:03})",
                q(&format!("r{}", self.g.range(0, 9))),
                self.g.range(0, 250)
            )],
            _ => {
                let n = SoakIds::fresh(&self.ids.group);
                vec![
                    format!("DELETE FROM `groups` WHERE id = {gid}"),
                    format!(
                        "INSERT INTO `groups` (id, region, rate) VALUES ({n}, {}, 0.{:03})
                     ON DUPLICATE KEY UPDATE region = VALUES(region), rate = VALUES(rate)",
                        q(&format!("r{}", self.g.range(0, 9))),
                        self.g.range(0, 250)
                    ),
                ]
            }
        }
    }

    /// `entity_refs`: the child of `entities` (its FK is `ON DELETE CASCADE`), so a parent delete
    /// or key move takes these rows with it.
    fn refs_op(&mut self) -> Vec<String> {
        let e = self.entity();
        match self.g.range(0, 3) {
            0 => {
                let seq = SoakIds::fresh(&self.ids.ref_seq);
                vec![format!(
                    "INSERT INTO entity_refs (entity_id, seq, city) SELECT {e}, {seq}, {} FROM entities WHERE id = {e}
                     ON DUPLICATE KEY UPDATE city = VALUES(city)",
                    q(self.g.pick(CITIES))
                )]
            }
            1 => vec![format!(
                "UPDATE entity_refs SET city = {} WHERE entity_id = {e} ORDER BY seq LIMIT 1",
                q(self.g.pick(CITIES))
            )],
            2 => vec![format!(
                "DELETE FROM entity_refs WHERE entity_id = {e} ORDER BY seq LIMIT 1"
            )],
            _ => {
                // a key move of the FK column, guarded by the join: no row is set to a key the
                // parent table does not have (its FK has no ON UPDATE action).
                let n = self.entity();
                vec![format!(
                    "UPDATE entity_refs r JOIN entities e ON e.id = {n} SET r.entity_id = e.id WHERE r.entity_id = {e}"
                )]
            }
        }
    }

    /// An update touching only columns no view reads ([`SOAK_UNREFERENCED`], `workload.rs:1410`).
    pub fn unreferenced(&mut self) -> String {
        match self.g.range(0, 3) {
            0 => {
                let e = self.entity();
                format!(
                    "UPDATE entities SET note = {} WHERE id BETWEEN {e} AND {}",
                    q(&format!("note {}", self.g.range(0, 1_000_000))),
                    e + 5
                )
            }
            1 => {
                let e = self.entity();
                format!(
                    "UPDATE entities SET spare_at = {} WHERE id = {e}",
                    opt!(self.g, 0.3, ts3(&mut self.g))
                )
            }
            2 => {
                let i = self.item();
                format!(
                    "UPDATE items SET label = {} WHERE id = {i}",
                    opt!(self.g, 0.2, q(&format!("l{}", self.g.range(0, 99_999))))
                )
            }
            _ => {
                let gid = self.g.range(1, SoakIds::max(&self.ids.group) + 1);
                format!(
                    "UPDATE `groups` SET region = {} WHERE id = {gid}",
                    q(&format!("r{}", self.g.range(0, 9)))
                )
            }
        }
    }

    /// Bulk statements: `INSERT … SELECT`, `UPDATE … JOIN`, `REPLACE`, `INSERT … ODKU`.
    fn bulk(&mut self) -> Vec<String> {
        let i = self.item();
        match self.g.range(0, 4) {
            0 => vec![format!(
                "UPDATE items SET price = price + 0.01 WHERE id BETWEEN {i} AND {}",
                i + 15
            )],
            1 => {
                let e = self.entity();
                vec![format!(
                    "INSERT INTO items (id, entity_id, grp, qty, price) SELECT {}, {}, {}, {}, {} FROM entities WHERE id = {e}
                     ON DUPLICATE KEY UPDATE entity_id = VALUES(entity_id), grp = VALUES(grp), qty = VALUES(qty), price = VALUES(price)",
                    SoakIds::fresh(&self.ids.item),
                    self.g.range(1, SoakIds::max(&self.ids.entity) + 1),
                    self.grp(),
                    self.g.range(0, 9),
                    self.g.decimal(50, 50_000)
                )]
            }
            2 => vec![format!(
                "UPDATE items i JOIN entities e ON e.id = i.entity_id SET i.qty = i.qty + 1
                 WHERE i.id BETWEEN {i} AND {}",
                i + 3
            )],
            3 => {
                let item = self.item();
                vec![format!(
                    "REPLACE INTO tags (item_id, tag, n) VALUES ({item}, 'rp{}', {})",
                    self.g.range(0, 999),
                    self.g.range(0, 20)
                )]
            }
            _ => {
                let item = self.item();
                vec![format!(
                    "INSERT INTO tags (item_id, tag, n) SELECT {item}, 'bulk{}', {} FROM items WHERE id = {item}
                     ON DUPLICATE KEY UPDATE n = n + VALUES(n)",
                    self.g.range(0, 999),
                    self.g.range(1, 10)
                )]
            }
        }
    }

    /// Multi-table DELETE and a bulk update across two tables.
    ///
    /// No derived write may put a NULL into a NOT NULL column: `entities.amount` is nullable and
    /// the seed leaves it NULL about a fifth of the time, so the joined value is `COALESCE`d
    /// before it reaches `items.price` (NOT NULL) — under a strict `sql_mode` the bare product is
    /// ERROR 1048 (`Column 'price' cannot be null`), which is seed-dependent and therefore looks
    /// like a flaky CI run. The other derived writes are safe by schema: every
    /// `UPDATE … JOIN … SET` here reads only a primary key (`e.id`, `s.id`) or a NOT NULL column
    /// of the target row (`i.qty`), and every `INSERT … SELECT` list is literals plus a NOT NULL
    /// primary key.
    fn multi(&mut self) -> Vec<String> {
        let i = self.item();
        let e = self.entity();
        if self.g.chance(0.5) {
            vec![format!(
                "DELETE t, i FROM tags t RIGHT JOIN items i ON t.item_id = i.id WHERE i.id = {i} AND t.item_id IS NULL"
            )]
        } else {
            vec![format!(
                "UPDATE items i JOIN entities e ON e.id = i.entity_id
                 SET i.price = COALESCE(e.amount, 0) * 2 WHERE e.id = {e} AND i.id BETWEEN {i} AND {}",
                i + 2
            )]
        }
    }

    fn set_op(&mut self) -> Vec<String> {
        let sid = self.set();
        match self.g.range(0, 2) {
            0 => vec![format!(
                "UPDATE sets SET name = 'set {}' WHERE id = {sid}",
                self.g.range(0, 999)
            )],
            1 => vec![format!(
                "INSERT INTO sets (id, name) VALUES ({}, 'set {sid}') ON DUPLICATE KEY UPDATE name = VALUES(name)",
                SoakIds::fresh(&self.ids.set)
            )],
            _ => vec![format!("DELETE FROM sets WHERE id = {sid}")],
        }
    }

    fn sets_items_op(&mut self) -> Vec<String> {
        let si = self.set_item();
        let sid = self.set();
        match self.g.range(0, 3) {
            0 => (0..self.g.range(1, 3))
                .map(|_| {
                    let id = SoakIds::fresh(&self.ids.set_item);
                    // through the parent table, so the FK value always exists
                    format!(
                        "INSERT INTO sets_items (id, set_id, label) SELECT {id}, id, 'item {id}' FROM sets WHERE id = {sid}
                     ON DUPLICATE KEY UPDATE set_id = VALUES(set_id), label = VALUES(label)"
                    )
                })
                .collect(),
            1 => vec![format!(
                "UPDATE sets_items si JOIN sets s ON s.id = {sid} SET si.set_id = s.id WHERE si.id = {si}"
            )],
            2 => vec![format!(
                "UPDATE sets_items SET label = 'item {}' WHERE id = {si}",
                self.g.range(0, 999)
            )],
            _ => vec![format!("DELETE FROM sets_items WHERE id = {si}")],
        }
    }

    fn parts_op(&mut self) -> Vec<String> {
        let si = self.set_item();
        match self.g.range(0, 2) {
            0 => {
                let seq = SoakIds::fresh(&self.ids.part_seq);
                vec![format!(
                    "INSERT INTO sets_parts (item_id, seq, qty) SELECT {si}, {seq}, {} FROM sets_items WHERE id = {si}
                     ON DUPLICATE KEY UPDATE qty = VALUES(qty)",
                    self.g.range(-2, 20)
                )]
            }
            1 => vec![format!(
                "UPDATE sets_parts SET qty = qty + {} WHERE item_id = {si} ORDER BY seq LIMIT 1",
                self.g.range(-3, 3)
            )],
            _ => vec![format!(
                "DELETE FROM sets_parts WHERE item_id = {si} ORDER BY seq LIMIT 1"
            )],
        }
    }

    fn notes_op(&mut self) -> Vec<String> {
        let sid = self.set();
        match self.g.range(0, 2) {
            0 => {
                let id = SoakIds::fresh(&self.ids.set_note);
                vec![format!(
                    "INSERT INTO sets_notes (id, set_id, body) SELECT {id}, id, 'n{id}' FROM sets WHERE id = {sid}
                     ON DUPLICATE KEY UPDATE set_id = VALUES(set_id), body = VALUES(body)"
                )]
            }
            1 => {
                let other = self.set();
                vec![format!(
                    "UPDATE sets_notes n JOIN sets s ON s.id = {other} SET n.set_id = s.id WHERE n.set_id = {sid} OR n.set_id IS NULL"
                )]
            }
            _ => vec![format!("DELETE FROM sets_notes WHERE set_id = {sid}")],
        }
    }

    /// The FK-cascading chain: deletes of a parent cascade silently (`DELETE FROM sets` takes
    /// `sets_items` and, two levels down, `sets_parts` with it and sets `sets_notes.set_id`
    /// to NULL), a delete of `sets_items` takes its `sets_parts`.
    fn sets_op(&mut self, k: i64) -> Vec<String> {
        let sid = self.set();
        let seed_sid = self.g.range(1, self.ids.seed_sets.max(1));
        let si = self.set_item();
        match k {
            0 | 1 => vec![format!("DELETE FROM sets_items WHERE id = {si}")],
            2 => vec![format!("DELETE FROM sets WHERE id = {sid}")],
            // the parent key is never moved: sets_notes' FK has no ON UPDATE action.
            3 => vec![format!(
                "UPDATE sets SET name = 'renamed {}' WHERE id = {sid}",
                self.g.range(0, 999)
            )],
            4 => vec![format!(
                "UPDATE sets_items si JOIN sets s ON s.id = {sid} SET si.set_id = s.id WHERE si.set_id IS NULL OR si.set_id = {}",
                self.set()
            )],
            5 => {
                let n = SoakIds::fresh(&self.ids.set_item);
                vec![
                    format!("INSERT IGNORE INTO sets (id, name) VALUES ({seed_sid}, 'set {seed_sid}')"),
                    format!("INSERT INTO sets_items (id, set_id, label) SELECT {n}, id, 'item {n}' FROM sets WHERE id = {seed_sid}
                     ON DUPLICATE KEY UPDATE set_id = VALUES(set_id), label = VALUES(label)"),
                ]
            }
            6 => {
                let n = SoakIds::fresh(&self.ids.set_item);
                let seq = SoakIds::fresh(&self.ids.part_seq);
                vec![
                    format!("INSERT INTO sets_items (id, set_id, label) SELECT {n}, id, 'item {n}' FROM sets WHERE id = {sid}
                     ON DUPLICATE KEY UPDATE set_id = VALUES(set_id), label = VALUES(label)"),
                    format!("INSERT INTO sets_parts (item_id, seq, qty) SELECT {n}, {seq}, 1 FROM sets_items WHERE id = {n}
                     ON DUPLICATE KEY UPDATE qty = VALUES(qty)"),
                ]
            }
            7 => vec![format!(
                "DELETE FROM sets_parts WHERE item_id = {si}"
            )],
            8 => {
                let id = SoakIds::fresh(&self.ids.set_note);
                vec![format!(
                    "INSERT INTO sets_notes (id, set_id, body) SELECT {id}, id, 'n{id}' FROM sets WHERE id = {sid}
                     ON DUPLICATE KEY UPDATE set_id = VALUES(set_id), body = VALUES(body)"
                )]
            }
            9 => {
                let e = self.entity();
                let seq = SoakIds::fresh(&self.ids.ref_seq);
                vec![format!(
                    "INSERT INTO entity_refs (entity_id, seq, city) SELECT {e}, {seq}, {} FROM entities WHERE id = {e}
                     ON DUPLICATE KEY UPDATE city = VALUES(city)",
                    q(self.g.pick(CITIES))
                )]
            }
            10 => vec![format!("DELETE FROM sets_notes WHERE set_id = {sid}")],
            _ => {
                // the two-level cascade in one statement plus a re-creation by the same key.
                let n = SoakIds::fresh(&self.ids.set_item);
                let seq = SoakIds::fresh(&self.ids.part_seq);
                vec![
                    format!("DELETE FROM sets WHERE id = {seed_sid}"),
                    format!("INSERT INTO sets (id, name) VALUES ({seed_sid}, 'reborn {seed_sid}')"),
                    format!("INSERT INTO sets_items (id, set_id, label) VALUES ({n}, {seed_sid}, 'new {n}')
                     ON DUPLICATE KEY UPDATE set_id = VALUES(set_id), label = VALUES(label)"),
                    format!("INSERT INTO sets_parts (item_id, seq, qty) VALUES ({n}, {seq}, 1)
                     ON DUPLICATE KEY UPDATE qty = VALUES(qty)"),
                ]
            }
        }
    }

    /// Inserts a row, references it, then deletes it again in the same transaction (§2).
    fn transient(&mut self) -> (&'static str, Vec<String>) {
        let n = SoakIds::fresh(&self.ids.entity);
        let e = self.entity();
        (
            "transient",
            vec![
                format!(
                    "INSERT INTO entities (id, grp, kind, state, created_at) VALUES ({n}, 1, 'tmp', 'new', {})
                     ON DUPLICATE KEY UPDATE grp = VALUES(grp), kind = VALUES(kind), state = VALUES(state), created_at = VALUES(created_at)",
                    self.g.dt6()
                ),
                format!("UPDATE items SET entity_id = {n} WHERE entity_id = {e}"),
                format!("UPDATE items SET entity_id = {e} WHERE entity_id = {n}"),
                format!("DELETE FROM entities WHERE id = {n}"),
            ],
        )
    }

    pub fn stats_line(&self) -> String {
        self.stats
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(" ")
    }
}

// ---------------------------------------------------------------------------------------------
// Execution
// ---------------------------------------------------------------------------------------------

/// Runs `n` batches from `wl` on `conn`; returns the number of transactions executed (the
/// `workload.rs:1590 run_batches` shape, reusing [`run_txn`] for the retry rules).
pub async fn run_soak_batches(conn: &mut Conn, wl: &mut SoakWorkload, n: usize) -> Result<usize> {
    let mut txns = 0;
    for _ in 0..n {
        for t in wl.next_batch() {
            run_txn(conn, &t).await?;
            txns += 1;
        }
    }
    Ok(txns)
}

/// The one XA start sweep for an id set, shared by every caller of [`run_paced`].
///
/// `XA RECOVER` is server-global, not scoped to a session. On MySQL 8.0 a branch detached at
/// `XA PREPARE` is already listed while its preparing session is alive, so sweeping independently
/// in each writer task can roll back another writer's live branch and make its `XA COMMIT` fail
/// with `XAER_NOTA` (#1079). `OnceCell` makes the first caller perform the sweep and makes every
/// other caller wait for that same completion before any of them starts writing. The report is
/// copied so [`PacedWriters::start`] can still expose what its awaited start sweep did.
async fn sweep_once(db: &Db, ids: &SoakIds) -> Result<XaSweep> {
    let mut c = db.conn().await?;
    let swept = ids
        .xa_sweep
        .get_or_try_init(|| async { sweep_prepared_xa_branches(&mut c, &ids.xa_prefix).await })
        .await?;
    c.disconnect().await.ok();
    Ok(*swept)
}

/// `writers` concurrent paced writers (each on its own connection and derived seed) until `stop`
/// turns true; returns the total transactions executed. Like `workload.rs:1635 run_until_stopped`
/// but paced (F9): each writer owns `tps / writers` transactions per second, accumulating its debt
/// against `Instant::now()` and sleeping only when it is ahead of schedule — so a stalled server
/// lowers the achieved rate instead of building up a backlog.
pub async fn run_paced(
    db: &Db,
    ids: Arc<SoakIds>,
    seed: u64,
    writers: usize,
    tps: u32,
    stop: watch::Receiver<bool>,
) -> Result<usize> {
    let writers = writers.max(1);
    let per = Duration::from_secs_f64(writers as f64 / f64::from(tps.max(1)));
    let mut handles = Vec::new();
    for w in 0..writers {
        let db = db.clone();
        let ids = ids.clone();
        let stop = stop.clone();
        handles.push(tokio::spawn(async move {
            let mut c = db.conn().await?;
            // #575/#1079: clear old remnants once for the whole id set, never once per writer.
            // The shared cell also makes concurrent callers wait for that one sweep before any
            // of them can prepare a branch of their own.
            sweep_once(&db, &ids).await?;
            let mut wl = SoakWorkload::new(super::derive_seed(seed, &format!("soak{w}")), ids);
            let start = Instant::now();
            let mut n = 0usize;
            while !*stop.borrow() {
                n += run_soak_batches(&mut c, &mut wl, 1)
                    .await
                    .with_context(|| format!("paced writer {w}"))?;
                let due = start + per * n as u32;
                let mut left = due.saturating_duration_since(Instant::now());
                // short sleeps, so a stop request is seen quickly.
                while !left.is_zero() && !*stop.borrow() {
                    let step = left.min(Duration::from_millis(100));
                    tokio::time::sleep(step).await;
                    left = left.saturating_sub(step);
                }
            }
            c.disconnect().await.ok();
            Ok::<usize, anyhow::Error>(n)
        }));
    }
    let mut total = 0;
    for h in handles {
        match h.await {
            Ok(r) => total += r?,
            Err(e) => bail!("paced writer task panicked: {e}"),
        }
    }
    Ok(total)
}

/// The paced writers of a soak run (S1.6) as one handle: `n` tasks of [`run_paced`], each with
/// its own stop watch and its share of the TPS, seeds derived as `writer{w}` over the run seed.
///
/// [`Self::pause`] is the one way to stop them, and it returns once every task has *exited*:
/// the stop is a level the writers read between two batches, never a pulse. #478: the checks
/// raised the watches for the length of the check and lowered them again; a check shorter than a
/// writer's 100 ms pacing step (34-71 ms on mariadb1011) came and went between two reads, that
/// writer never stopped, and the join after the chaos event waited out the run's 60-minute cap
/// with the load still running. [`Self::resume`] starts a fresh set; [`Self::txns`] adds up
/// every set the handle has joined.
pub struct PacedWriters {
    db: Db,
    ids: Arc<SoakIds>,
    seed: u64,
    n: usize,
    per_writer: u32,
    stops: Vec<watch::Sender<bool>>,
    tasks: Vec<tokio::task::JoinHandle<Result<usize>>>,
    txns: u64,
    /// What the sweep [`Self::start`] awaited actually did (see
    /// [`super::workload::XaSweep`]).
    swept: crate::common::workload::XaSweep,
}

impl PacedWriters {
    /// Starts `n` writers of `per_writer` transactions per second each, **after** clearing the
    /// PREPARED branches this run's own earlier phases left on the server (#575).
    ///
    /// The sweep is awaited here, not inside a writer task, and that is the whole point of the
    /// signature: "the writer start swept the remnants" has to be a property of this call
    /// returning, not a race a test can win. It used to live in [`run_paced`]'s spawned body, and
    /// `soak_xa_writer_start_sweeps_prepared_remnants` then lost that race on mariadb1011 — it
    /// probed the id the sweep was about to free and read `1440/XAER_DUPID` (measured 3 pass / 1
    /// fail, consistently, not a flake). [`run_paced`] uses the same per-id-set sweep cell for
    /// the paths that spawn it directly: [`Self::resume`]'s fresh sets after a pause, and chaos's
    /// own writers. Those callers wait for this sweep rather than starting another one beside a
    /// live branch (#1079).
    pub async fn start(
        db: &Db,
        ids: &Arc<SoakIds>,
        seed: u64,
        n: usize,
        per_writer: u32,
    ) -> Result<Self> {
        // One sweep for the set, on a session that opens no branch: XA RECOVER lists the
        // server's branches globally, so this does not need a writer's own connection. The shared
        // cell makes the writers' own starts wait for this same sweep instead of sweeping again
        // beside a live branch. The report is kept, not dropped: the leg that pins this cleanup
        // asserts on what the sweep *saw* (`listed`/`cleared`), not on an id that happens to be free.
        let swept = sweep_once(db, ids).await?;
        let mut w = Self {
            db: db.clone(),
            ids: ids.clone(),
            seed,
            n,
            per_writer,
            stops: Vec::with_capacity(n),
            tasks: Vec::with_capacity(n),
            txns: 0,
            swept,
        };
        w.resume();
        Ok(w)
    }

    /// What the awaited sweep of [`Self::start`] did. A leg that needs to prove the start cleared
    /// something reads this rather than inferring it from server state.
    pub fn swept_at_start(&self) -> crate::common::workload::XaSweep {
        self.swept
    }

    /// Whether a set is running: started or resumed, and not paused since.
    pub fn running(&self) -> bool {
        !self.tasks.is_empty()
    }

    /// Starts a fresh set of writers; nothing while a set is running.
    pub fn resume(&mut self) {
        if self.running() {
            return;
        }
        for w in 0..self.n {
            let (tx, rx) = watch::channel(false);
            let db = self.db.clone();
            let ids = self.ids.clone();
            let seed = super::derive_seed(self.seed, &format!("writer{w}"));
            let per_writer = self.per_writer;
            self.tasks.push(tokio::spawn(async move {
                run_paced(&db, ids, seed, 1, per_writer, rx).await
            }));
            self.stops.push(tx);
        }
    }

    /// Stops every writer and returns once each one has exited, with the transactions this set
    /// wrote: from here nothing writes until [`Self::resume`]. A writer stops after the batch it
    /// is in, so the wait is bounded by the harness's source bound ([`super::t_catchup`]); a
    /// writer still inside a batch past it is aborted and named. A writer that failed is the
    /// error; the others are still joined first. Nothing to stop returns `Ok(0)`.
    pub async fn pause(&mut self) -> Result<u64> {
        for s in &self.stops {
            let _ = s.send(true);
        }
        let bound = super::t_catchup();
        let deadline = tokio::time::Instant::now() + bound;
        let mut joined = 0u64;
        let mut first: Option<anyhow::Error> = None;
        for (w, mut h) in self.tasks.drain(..).enumerate() {
            let err = match tokio::time::timeout_at(deadline, &mut h).await {
                Ok(Ok(Ok(n))) => {
                    joined += n as u64;
                    continue;
                }
                Ok(Ok(Err(e))) => e.context(format!("paced writer {w} failed")),
                Ok(Err(e)) => anyhow::anyhow!("paced writer {w} panicked or was cancelled: {e}"),
                Err(_) => {
                    h.abort();
                    anyhow::anyhow!("paced writer {w} did not stop within {bound:?} of its stop")
                }
            };
            if first.is_none() {
                first = Some(err);
            }
        }
        self.stops.clear();
        self.txns += joined;
        match first {
            Some(e) => Err(e),
            None => Ok(joined),
        }
    }

    /// The transactions of every set [`Self::pause`] has joined.
    pub fn txns(&self) -> u64 {
        self.txns
    }
}

impl Drop for PacedWriters {
    /// A handle dropped on an error path still stops its writers (a dropped sender alone leaves
    /// the last value, `false`, in the watch, and the writer running).
    fn drop(&mut self) {
        for s in &self.stops {
            let _ = s.send(true);
        }
    }
}

/// `LAZYVIEW_TEST_SOAK_TPS` (default 40), in the style of `mod.rs:89 scale()`.
pub fn soak_rate() -> u32 {
    std::env::var("LAZYVIEW_TEST_SOAK_TPS")
        .ok()
        .and_then(|v| v.trim().parse::<u32>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(40)
}

/// `LAZYVIEW_TEST_SOAK_WRITERS` (default 4), in the style of `mod.rs:89 scale()`.
pub fn soak_writers() -> usize {
    std::env::var("LAZYVIEW_TEST_SOAK_WRITERS")
        .ok()
        .and_then(|v| v.trim().parse::<usize>().ok())
        .filter(|v| *v > 0)
        .unwrap_or(4)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// #493's own line: the chaos fan-out reserved `fetch_add(n) + 1 ..= +n`, so the counter was
    /// left holding the block's LAST seq and the next `fresh` handed that same seq out again — the
    /// paced writer's `hammer(1)` link insert died on ERROR 1062 for `links.PRIMARY`. The rule the
    /// allocator is built on is that the counter holds the next free value, so one `reserve`, one
    /// `fresh`, one more `reserve` hand out every value exactly once and with no gap.
    #[test]
    fn reserve_and_fresh_hand_out_each_id_once() {
        let c = AtomicI64::new(1);
        let block = SoakIds::reserve(&c, 4); // 1, 2, 3, 4
        let one = SoakIds::fresh(&c); // 5 — the value #493 used to reissue
        let again = SoakIds::reserve(&c, 3); // 6, 7, 8
        assert_eq!((block, one, again), (1, 5, 6));
        // Disjoint and contiguous: the three hands cover `1..=8`, each value exactly once.
        let mut handed: Vec<i64> = (block..block + 4)
            .chain(std::iter::once(one))
            .chain(again..again + 3)
            .collect();
        handed.sort_unstable();
        assert_eq!(handed, (1..=8).collect::<Vec<i64>>());
        // The counter holds the next free value, so the hand that follows continues the run.
        assert_eq!(SoakIds::fresh(&c), 9);
        assert_eq!(SoakIds::max(&c), 9);
    }

    /// The steady tables of a long run, far into it: the writers work on the kept ids only, a batch of
    /// them deletes behind those and never one of them, and the same seed writes the same statements.
    /// Without the switch no batch retires anything, so every other user of the mix is as it was.
    #[test]
    fn steady_tables_lose_only_what_the_writers_have_left() {
        let late = |steady: bool| {
            let (_, ids) = soak_seed_statements(7, &Sizes::tiny());
            for c in [
                &ids.entity,
                &ids.item,
                &ids.set,
                &ids.set_item,
                &ids.set_note,
            ] {
                c.store(50_001, Ordering::SeqCst);
            }
            if steady {
                ids.keep_the_newest();
            }
            SoakWorkload::new(7, Arc::new(ids))
        };
        let mut w = late(true);
        for _ in 0..1_000 {
            assert!(
                w.entity() > 50_000 - KEEP_ENTITIES && w.seed_entity() > 50_000 - KEEP_ENTITIES
            );
            assert!(w.item() > 50_000 - KEEP_ITEMS);
            assert!(w.set() > 50_000 - KEEP_SETS && w.set_item() > 50_000 - KEEP_SET_ITEMS);
        }
        // Each statement that retires rows, with the newest ids at the time it was written.
        let retired = |w: &mut SoakWorkload| -> Vec<(String, [i64; 4])> {
            let mut out = Vec::new();
            for _ in 0..2_000 {
                for t in w.next_batch() {
                    if t.label.starts_with("retire ") {
                        let newest = [&w.ids.entity, &w.ids.item, &w.ids.set, &w.ids.set_item];
                        out.extend(t.stmts.into_iter().map(|s| (s, newest.map(SoakIds::max))));
                    }
                }
            }
            out
        };
        let (one, two) = (retired(&mut late(true)), retired(&mut late(true)));
        assert!(one.len() > 50 && one == two, "{} statements", one.len());
        for (s, [entity, item, set, set_item]) in &one {
            assert!(s.ends_with(" LIMIT 100"), "{s}");
            // Exactly up to the oldest kept id, so no row that a writer may still pick.
            let behind = match s.split_whitespace().nth(2).unwrap_or_default() {
                "entities" => format!(" WHERE id <= {} ", entity - KEEP_ENTITIES),
                "links" => format!(" WHERE src_id <= {} ", entity - KEEP_ENTITIES),
                "events" if s.contains("IS NULL") => " WHERE entity_id IS NULL ".to_string(),
                "events" => format!(" WHERE entity_id <= {} ", entity - KEEP_ENTITIES),
                "items" => format!(" WHERE id <= {} ", item - KEEP_ITEMS),
                "tags" => format!(" WHERE item_id <= {} ", item - KEEP_ITEMS),
                "sets" => format!(" WHERE id <= {} ", set - KEEP_SETS),
                "sets_items" => format!(" WHERE id <= {} ", set_item - KEEP_SET_ITEMS),
                // The mix never picks a note by its id.
                "sets_notes" => " WHERE id <= ".to_string(),
                other => panic!("{other} is retired by no rule: {s}"),
            };
            assert!(s.contains(&behind), "expected `{behind}` in `{s}`");
        }
        assert!(retired(&mut late(false)).is_empty());
    }

    /// #247's own line: `items_txn` got the block form right for #229, but the `links` fan-outs
    /// kept the `fetch_add(n) + 1` shape until #493's red (`chaos_refresh_failing_while_ready_is_visible`,
    /// run 46947233396: `hammer(1)` died on `ERROR 1062 Duplicate entry '1-36-8140' for key
    /// 'links.PRIMARY'`). This reproduces that duplicate key from the allocator outwards, at the
    /// sizes of the scenario that hit it (`FANOUT` 8 000, the top-up `FANOUT / 4`) and with the one
    /// detail that turns a reissued `seq` into a KEY violation rather than a repeated number: both
    /// sides write `src_id 1` — the fan rows are `(1, dst, seq, 'fan')`, `hammer(1)`'s link arm is
    /// `(1, dst, seq, …)` — so the writer collides whenever its `dst` is the dst of the row the
    /// reissued seq belongs to. In CI that draw (1 in `seed_entities`) was what made the flake
    /// rare; here the writer's first `dst` is fixed to exactly that row, so the boundary is crossed
    /// every run and the red never depends on a draw. Run this test on a tree whose
    /// `SoakIds::reserve` adds the `+ 1` back and its first assert fails (the red is quoted in the
    /// PR that carries it); on the verbatim `fetch_add` the hands are disjoint and the boundary
    /// hand is the block's last seq + 1, which is what the second assert pins.
    ///
    /// Audit (the second ask of #247): no block reservation outside `reserve` is left. Every
    /// `fetch_add` in `tests/` (`git grep -n 'fetch_add' tests/`) is `reserve` itself, a single-step
    /// id counter (`SoakIds::fresh`, `workload.rs`'s `Ids::fresh`, `mod.rs`'s `engine_seq`,
    /// `toxi.rs`'s port and toxic counters, `engineproc.rs`'s proc counter), or a counter that is
    /// not an id at all (`chaos.rs`'s `polls`, `workload.rs`'s XA-retry tally, `recovery.rs`,
    /// `regressions.rs`, `generated_facts.rs`, `binlog_stream.rs`, `public_surface.rs`,
    /// `supervisor.rs`). The one other block of ids is `chaos_recovery.rs`'s `burst`, which reserves
    /// `BURST_SEQ.fetch_add(n)` VERBATIM on a counter of its own and writes the rows `base..base + n`.
    #[test]
    fn link_seq_fan_block_and_hammer_never_share_a_primary_key() {
        // The sizes of `refresh_failing_while_ready` (tests/chaos.rs). `ENTITIES` is chosen so the
        // fan's LAST row is `(1, 36, …)` — the primary key of the CI red, `1-36-8140` — which is
        // the row the boundary hand must not be handed back: (8_000 - 1) % (ENTITIES - 1) + 2 = 36.
        const FANOUT: i64 = 8_000;
        const TOP_UP: i64 = FANOUT / 4;
        const ENTITIES: i64 = 46;
        // A `link_seq` past the seed's rows: the seed leaves the counter on the next free seq.
        let seq = AtomicI64::new(1_000_001);
        // Every `links` primary key the scenario writes, as the two sides write it.
        let mut keys: Vec<(i64, i64, i64)> = Vec::new();

        // 1. The fan-out: ONE reserved block of `FANOUT` rows, all with `src_id 1` and the dst
        //    the scenario gives them, `(k % (entities - 1)) + 2`.
        let from = SoakIds::reserve(&seq, FANOUT);
        let fan = |k: i64| (1i64, (k % (ENTITIES - 1)) + 2, from + k);
        keys.extend((0..FANOUT).map(fan));
        let last = fan(FANOUT - 1); // the seq the `+ 1` shape left the counter holding

        // 2. The paced writer, `hammer(1)`'s link arm. Its first hand is the boundary hand: the
        //    `+ 1` shape handed it `last`'s seq, and its dst is fixed to `last`'s dst, so that
        //    hand would repeat `last`'s primary key exactly as the CI red did.
        let mut hands = vec![(1i64, last.1, SoakIds::fresh(&seq))];
        hands.extend((0..TOP_UP).map(|k| (1, (k % (ENTITIES - 1)) + 2, SoakIds::fresh(&seq))));
        keys.extend(hands.iter().copied());

        // 3. The top-up block the scenario inserts while it waits for the failure streak.
        let top_up = SoakIds::reserve(&seq, TOP_UP);
        keys.extend((0..TOP_UP).map(|k| (1, (k % (ENTITIES - 1)) + 2, top_up + k)));

        let uniq: std::collections::HashSet<(i64, i64, i64)> = keys.iter().copied().collect();
        assert_eq!(
            uniq.len(),
            keys.len(),
            "a paced writer was handed a `links` primary key a fan-out row already used — \
             ERROR 1062 on links.PRIMARY (#247's shape: the block reserved `fetch_add(n) + 1`)"
        );
        // The same rule seen from the block's side: the hand that follows a reserved block starts
        // one past its last seq, so nothing between them can ever meet on a row.
        assert_eq!(
            hands[0].2,
            from + FANOUT,
            "the first paced hand is not the seq after the reserved block: the block's last seq \
             is back in the range `fresh` hands out (#247)"
        );
    }

    /// #575: XA ids are server-global while the test binaries share one server, so the
    /// branch-id prefix must separate every scenario of every binary: it carries the pid
    /// (two binaries) and a per-`SoakIds` nonce (two scenarios of one binary, whose tests
    /// run side by side), so two runs can never draw one `soak-<pid>-<nonce>-<n>`. The
    /// crash sweep of `sweep_prepared_xa_branches` is scoped to this prefix, so uniqueness
    /// is also what keeps it from ever naming a live branch of another scenario.
    #[test]
    fn xa_prefixes_are_unique_per_run() {
        let sizes = Sizes::tiny();
        let (_, a) = soak_seed_statements(7, &sizes);
        let (_, b) = soak_seed_statements(7, &sizes);
        let (_, c) = soak_seed_statements(8, &sizes);
        assert!(
            a.xa_prefix
                .starts_with(&format!("soak-{}-", std::process::id()))
                && a.xa_prefix.ends_with('-'),
            "the prefix must carry the pid: {}",
            a.xa_prefix
        );
        assert_ne!(a.xa_prefix, b.xa_prefix, "two runs share the XA id space");
        assert_ne!(a.xa_prefix, c.xa_prefix);
        // Within one run the ids are the prefix over the allocator's values, and the
        // writers sharing the allocator are handed each value once.
        let n1 = SoakIds::fresh(&a.xid);
        let n2 = SoakIds::fresh(&a.xid);
        assert_ne!(n1, n2);
        let id = format!("{}{n1}", a.xa_prefix);
        assert!(id.starts_with(&a.xa_prefix) && id.ends_with(&n1.to_string()));
    }
}
