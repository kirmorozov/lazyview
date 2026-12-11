//! PostgreSQL as a SOURCE, the DDL-detection leg (issue #57, PR S3d): the catalog re-check of the
//! flush, live.
//!
//! Why this suite and not only the lib tests: [`lazyview::pgsrc::ddl_check`] makes two promises the
//! crate cannot prove against itself.
//!
//! - **the statement is the one this file says it is.** One pass over `pg_catalog.pg_attribute` for
//!   every relation the stream described, in one round trip, answering `attrelid`, the count of live
//!   columns and the digest of all of them, dropped ones included. The lib tests pin its text; only
//!   a server says it parses and plans on each major — and above all that a `DROP COLUMN` really
//!   leaves the `pg_attribute` row behind with only `attisdropped` flipped, which is the fact the
//!   whole `ColumnDropped` verdict rests on and that no hand-written fixture can be trusted about.
//! - **the cost is what the module doc promises the owner**: one statement per flush, *zero* per
//!   event. Measured through `pg_stat_database.xact_commit` of a database this leg created and nobody
//!   else writes to, read from another database (reading a statistics view is itself a transaction in
//!   the measured one) — with every session of the measured window closed first, because a backend
//!   publishes what it did at its next transaction end or when it exits (five commits of a session
//!   that stayed open answered as one), and of each shape the cheapest of several windows, because a
//!   commit the leg did not make can only ever raise a sample. See [`settled_commits`].
//!
//! What a verdict then costs a view (the catalog entry, the re-plan, the error state) is the
//! engine's decision and is proven by `crate::engine::flush`'s tests, next to the code that makes
//! it. What is proven here is that the reader *notices*, in the kind-by-kind detail a fixture cannot
//! give (an added column and a retype are not the same thing as a dropped column, and a rename is not
//! a thing at all), and that noticing leaves the stream alone: the description the session was given
//! keeps answering rows, because with any replication lag the transactions committed before the DDL
//! are still arriving when the flush has already seen what came after them.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`, and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` turns a missing server into a failure rather than a printed SKIP.
//! Tables, the publication and the slot are named per run, everything is dropped before the asserts,
//! so a failure leaves no slot behind retaining WAL on the shared server.

mod common;

use std::time::{Duration, Instant};

use common::pg;
use lazyview::pgsrc::ddl_check::{Moved, Verdict};
use lazyview::pgsrc::slot::{slot_name, Slot};
use lazyview::pgsrc::stream::{Config, PgItem, PgOp, PgReader};
use tokio_postgres::GenericClient;

/// How long one `next_item` may take before the leg calls the session dead. The keepalives, at the
/// 1 s `wal_sender_timeout` the DSN asks for, keep the session alive well inside this.
const RECV_WAIT: Duration = Duration::from_secs(15);
/// How long a whole transaction may take to arrive, from the moment it was committed.
const STREAM_DEADLINE: Duration = Duration::from_secs(60);
/// How long the cost meter may take to see a window's sessions go away and its counter stop moving.
/// A bound on the server publishing what its backends held pending, not on the behaviour under test.
const STAT_DEADLINE: Duration = Duration::from_secs(30);
/// How often the cost meter reads the counter while it waits.
const STAT_POLL: Duration = Duration::from_millis(100);
/// How many flushes one measured window re-checks, to make "exactly one statement each" a number
/// rather than a difference of one.
const FLUSHES: usize = 5;
/// How many times each window is measured, of which the cheapest is the answer. See
/// [`settled_commits`]: a commit the leg did not make can only ever raise a sample, never lower it.
const SAMPLES: usize = 4;
/// The rows of the big transaction whose cost must equal the small one's.
const ROWS: usize = 200;
/// The next free id for a window's INSERT. The windows share one table, so their rows must not collide
/// with each other's: a duplicate key would fail a window over bookkeeping, not over a promise.
static NEXT_ID: std::sync::atomic::AtomicU32 = std::sync::atomic::AtomicU32::new(1_000);

/// One re-check's answer, copied out so the leg can go on streaming and tear everything down before
/// it fails: an assert in the middle of reading would leave this run's slot behind on the shared
/// server, retaining WAL for every other leg.
#[derive(Debug)]
struct Reported {
    /// What the flush found.
    verdict: Verdict,
    /// The column names the reader answers for `rel_id`, or the reason it answers nothing. A verdict
    /// must leave this alone until `pgoutput` itself re-describes the relation: the rows still coming
    /// were written with this description, and a re-check that took it away would break the slot's
    /// stream over rows that decode perfectly.
    described: Result<Vec<String>, String>,
    /// How many relations the re-check is watching after this flush.
    watched: usize,
}

impl Reported {
    /// Asserts the verdict is exactly one change of one kind, of one table, and nothing lost.
    fn one(&self, moved: Moved, table: &str, what: &str) {
        assert!(
            self.verdict.lost.is_empty(),
            "{what}: a loss was reported alongside: {self:?}"
        );
        assert_eq!(self.verdict.changed.len(), 1, "{what}: {self:?}");
        let c = &self.verdict.changed[0];
        assert_eq!(c.moved, moved, "{what}: {self:?}");
        assert_eq!(
            c.why,
            moved.why(),
            "{what}: the sentence is not the kind's: {self:?}"
        );
        assert_eq!(c.table.1, table, "{what}: named another table: {self:?}");
    }

    /// Asserts the verdict is exactly one loss of one kind, of one table, and nothing changed.
    fn one_loss(&self, moved: Moved, table: &str, what: &str) {
        assert!(
            self.verdict.changed.is_empty(),
            "{what}: a change was reported alongside a loss: {self:?}"
        );
        assert_eq!(self.verdict.lost.len(), 1, "{what}: {self:?}");
        let c = &self.verdict.lost[0];
        assert_eq!(c.moved, moved, "{what}: {self:?}");
        assert_eq!(
            c.why,
            moved.why(),
            "{what}: the sentence is not the kind's: {self:?}"
        );
        assert_eq!(c.table.1, table, "{what}: named another table: {self:?}");
    }

    /// The columns the reader answers for the relation, or the reason it answers nothing.
    fn columns(&self) -> Vec<String> {
        self.described
            .clone()
            .unwrap_or_else(|e| panic!("{self:?}: the reader refuses the relation: {e}"))
    }

    /// Asserts the reader still answers rows of the description it was given, unchanged by the
    /// verdict this flush just reported.
    ///
    /// This is the assertion the design rests on, and the one no lib test can make. A re-check that
    /// also took the cached description away would look *more* careful in a review and would be a
    /// bug: the transactions committed before the DDL are still arriving behind it, and they decode
    /// only under the layout they were written with. Nothing here may change that answer but
    /// `pgoutput`'s own next `Relation` message — which is asserted where it happens below, after a
    /// row of the new definition.
    fn still_answers(&self, columns: &[&str], what: &str) {
        assert_eq!(
            self.columns(),
            columns.iter().map(|c| c.to_string()).collect::<Vec<_>>(),
            "{what}: the verdict changed what this session decodes rows with: {self:?}"
        );
    }
}

/// Runs one re-check and copies everything the leg asserts on.
async fn recheck(reader: &mut PgReader, rel_id: u32) -> Reported {
    let verdict = reader
        .recheck_catalog()
        .await
        .expect("the fingerprint statement runs on the reader's own catalog session");
    let watched = reader.watched();
    let described = reader
        .table(rel_id)
        .map(|info| info.columns.iter().map(|c| c.name.clone()).collect())
        .map_err(|e| format!("{e:#}"));
    Reported {
        verdict,
        described,
        watched,
    }
}

/// Reads forward until a transaction carrying at least one row of `want` closes, or the bound runs
/// out. Returns the relation OIDs it carried and how many rows of `want`: all the leg needs from the
/// stream itself. Anything that is not the wanted row is skipped rather than panicked on, for the
/// same reason the other pgsrc legs do: a failure must come after the teardown, not in its middle.
async fn read_transaction(reader: &mut PgReader, want: PgOp) -> (Vec<u32>, usize) {
    let mut rel_ids: Vec<u32> = Vec::new();
    let mut rows = 0usize;
    let deadline = Instant::now() + STREAM_DEADLINE;
    while Instant::now() < deadline {
        let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
            .await
            .expect("an item within the recv bound (the keepalives keep the session alive)")
            .expect("the stream stays readable")
            .expect("the server does not end the stream mid-transaction");
        match item {
            PgItem::Row { rel_id, op, .. } if op == want => {
                rel_ids.push(rel_id);
                rows += 1;
            }
            PgItem::Commit { .. } if rows > 0 => return (rel_ids, rows),
            _ => {}
        }
    }
    panic!("no transaction carrying {want:?} arrived whole inside {STREAM_DEADLINE:?}")
}

/// `pg_stat_database.xact_commit` of `db`, once.
///
/// Read from a session on **another** database: reading a statistics view is itself a transaction,
/// and counting the leg's own reading among the commits the leg is being measured for is a meter that
/// measures itself. `db` is the leg's own database, whose table has autovacuum off.
///
/// Read as `Option<i64>`: since PostgreSQL 16 the statistics views answer `NULL` for a counter nothing
/// has touched, where `Row::get` would panic and `try_get` reports it (lv-super's rule for every row
/// this suite reads of a PostgreSQL server).
async fn commits_of(meter: &impl GenericClient, db: &str) -> i64 {
    let row = meter
        .query_opt(
            "SELECT xact_commit FROM pg_catalog.pg_stat_database WHERE datname = $1",
            &[&db.to_string()],
        )
        .await
        .expect("reading pg_stat_database")
        .unwrap_or_else(|| panic!("no pg_stat_database row for database {db}"));
    let seen: Option<i64> = row
        .try_get(0)
        .expect("pg_stat_database.xact_commit (bigint, NULL until something commits)");
    seen.unwrap_or(0)
}

/// How many backends are connected to `db` right now.
async fn backends_of(meter: &impl GenericClient, db: &str) -> i64 {
    let row = meter
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_stat_activity WHERE datname = $1",
            &[&db.to_string()],
        )
        .await
        .expect("reading pg_stat_activity");
    // `count(*)` is `bigint` and never NULL, so the exact type is the right one to ask for.
    row.try_get::<_, i64>(0)
        .expect("pg_stat_activity count (bigint, never NULL)")
}

/// `backend_type:state` of everyone connected to `db`, for the message that says a window never
/// finished: "30 s and it is still not quiet" is only actionable if it says who.
async fn who_is_connected(meter: &impl GenericClient, db: &str) -> String {
    let row = meter
        .query_one(
            "SELECT coalesce(string_agg(format('%s/%s app=%s born=%ss xact=%s q=%s', pid, \
             backend_type, coalesce(application_name, '-'), \
             extract(epoch FROM now() - backend_start)::int::text, \
             CASE WHEN xact_start IS NULL THEN '-' ELSE extract(epoch FROM now() - xact_start)::int::text END, \
             left(replace(regexp_replace(query, '\\s+', ' ', 'g'), ',', ';'), 48)), ' | '), '(none)') \
             FROM pg_catalog.pg_stat_activity WHERE datname = $1",
            &[&db.to_string()],
        )
        .await
        .expect("reading pg_stat_activity");
    // `coalesce` already answers `(none)` when no row matched, so this is `text` and never NULL; it is
    // still asked for as an `Option` because a statistics view answers NULL where a table would not.
    let names: Option<String> = row
        .try_get(0)
        .expect("pg_stat_activity per-backend description (text)");
    names.unwrap_or_else(|| "(none)".to_string())
}

/// Whether `slot` is still held open by a walsender.
async fn slot_held(meter: &impl GenericClient, slot: &str) -> bool {
    let row = meter
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_replication_slots WHERE slot_name = $1 AND active",
            &[&slot.to_string()],
        )
        .await
        .expect("reading pg_replication_slots");
    let held: i64 = row
        .try_get(0)
        .expect("pg_replication_slots count (bigint, never NULL)");
    held > 0
}

/// Whether nothing is connected to `db` any more — and, when `slot` names one, that the server has
/// released that slot too, which is what makes it droppable: a slot a walsender still holds answers
/// `replication slot "…" is active`, and [`PgReader::close`] returns when the stop was sent, not when
/// the backend exited.
async fn sessions_gone(meter: &impl GenericClient, db: &str, slot: Option<&str>) -> bool {
    if backends_of(meter, db).await != 0 {
        return false;
    }
    match slot {
        Some(name) => !slot_held(meter, name).await,
        None => true,
    }
}

/// The counter of `db`, read only once **no session is connected to that database at all** and the
/// counter has stopped moving.
///
/// The closed sessions are the measurement, not tidiness. A PostgreSQL backend keeps the statistics of
/// what it did in a local pending table and publishes it at its next transaction end or when it exits:
/// a session that ran five committed transactions answered `1` in `pg_stat_database.xact_commit` while
/// it stayed open and `6` after it closed (measured on pg17). A counter read over live sessions is
/// therefore a count of whatever happened to be published, and an equality drawn from it can pass
/// because both sides read `0`. So every session that can commit in the measured database — the
/// source's INSERT, the reader's two, the slot's own — is ended before the reading, and exiting is what
/// publishes each one's numbers.
///
/// The waiting is for the server to notice the sockets closed: `pg_stat_activity` going empty is the
/// exit condition, and two equal readings after that is the confirmation.
///
/// What remains outside the leg's control is an autovacuum of a relation it cannot fence — the table's
/// TOAST relation, which the `autovacuum_enabled` reloption does not reach, and the shared catalogs —
/// and the autovacuum GUCs are not settable per database. Such a commit can only ever *raise* a sample,
/// so the leg measures each window several times and keeps the cheapest ([`SAMPLES`]): the floor is the
/// cost of the work, a stray commit is noise above it.
async fn settled_commits(meter: &impl GenericClient, db: &str) -> i64 {
    let deadline = Instant::now() + STAT_DEADLINE;
    let mut last = (0i64, 0i64);
    loop {
        if sessions_gone(meter, db, None).await {
            let one = commits_of(meter, db).await;
            tokio::time::sleep(STAT_POLL).await;
            last = (one, commits_of(meter, db).await);
            if last.0 == last.1 {
                return last.1;
            }
        }
        if Instant::now() >= deadline {
            panic!(
                "the measured database {db} never went quiet after {STAT_DEADLINE:?}: {} backend(s) \
                 connected ({}), last readings {} then {}",
                backends_of(meter, db).await,
                who_is_connected(meter, db).await,
                last.0,
                last.1,
            );
        }
        tokio::time::sleep(STAT_POLL).await;
    }
}

/// Every walsender the server has, for the message that says a slot would not release: the backend
/// holding it is named by pid, its application name and the database it streams.
async fn walsenders(meter: &impl GenericClient) -> String {
    let row = meter
        .query_one(
            "SELECT coalesce(string_agg(format('%s app=%s db=%s', pid, \
             coalesce(application_name, '-'), coalesce(datname, '-')), ' | '), '(none)') \
             FROM pg_catalog.pg_stat_activity WHERE backend_type = 'walsender'",
            &[],
        )
        .await
        .expect("reading pg_stat_activity for walsenders");
    let listed: Option<String> = row
        .try_get(0)
        .expect("the walsender list (text, coalesced)");
    listed.unwrap_or_else(|| "(none)".to_string())
}

/// Wait until the server has released `slot`, so it can be dropped: a slot a walsender still holds
/// answers `replication slot "…" is active`, and [`PgReader::close`] returns when the stop was sent,
/// not when the backend exited. Unlike [`wait_gone`] this does not ask for the database to be empty —
/// a leg that is tearing down still holds its own admin session, and that is not what blocks the drop.
async fn wait_slot_free(meter: &impl GenericClient, slot: &str) {
    let deadline = Instant::now() + STAT_DEADLINE;
    while slot_held(meter, slot).await {
        if Instant::now() >= deadline {
            panic!(
                "the server still held slot `{slot}` after {STAT_DEADLINE:?}; walsenders: {}",
                walsenders(meter).await,
            );
        }
        tokio::time::sleep(STAT_POLL).await;
    }
}

/// Wait until the window's sessions are gone and, when `slot` names one, until the server has released
/// it. Exiting is what publishes a backend's statistics, so this is the same wait the counter needs —
/// it just has to happen before the slot is dropped, because a slot is only droppable once the walsender
/// that held it exited.
async fn wait_gone(meter: &impl GenericClient, db: &str, slot: Option<&str>) {
    let deadline = Instant::now() + STAT_DEADLINE;
    while !sessions_gone(meter, db, slot).await {
        if Instant::now() >= deadline {
            panic!(
                "sessions never left {db}{} within {STAT_DEADLINE:?}: {} backend(s) connected ({})",
                slot.map(|s| format!(" and released slot `{s}`"))
                    .unwrap_or_default(),
                backends_of(meter, db).await,
                who_is_connected(meter, db).await,
            );
        }
        tokio::time::sleep(STAT_POLL).await;
    }
}

/// The re-check on a live server: an `ADD COLUMN`, a retype, a `DROP COLUMN` and a `DROP TABLE` are
/// each found at the flush after they happened, each reported as the kind it is; a rename is not found
/// at all, because it is not a change a row can feel; a loss is reported by one flush and not by every
/// flush after it; and through all of it the reader goes on answering rows of the description it was
/// given, which `pgoutput` refreshes on its own when the next row of a new definition arrives.
#[tokio::test]
async fn pgsrc_ddl_check_finds_a_changed_definition_and_a_lost_one_on_a_live_server() {
    const TEST: &str = "pgsrc_ddl_check_finds_a_changed_definition_and_a_lost_one_on_a_live_server";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // `wal_sender_timeout` is `PGC_USER`, set for this session alone through the startup packet; an
    // idle walsender beats at half of it, so the stream stays readable through a leg that spends its
    // time on ALTERs rather than on rows.
    let dsn = format!(
        "{}?options=-c%20wal_sender_timeout%3D1s",
        servers[0].base_dsn
    );
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx: u32 = rand::random();
    let instance = format!("ddlchk{sfx}");
    let tbl = format!("lvsrc_ddl_{sfx}");
    let lost = format!("lvsrc_ddl_lost_{sfx}");
    let publication = format!("lvsrc_ddl_pub_{sfx}");
    let slot = slot_name(&instance);

    admin
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text, n numeric); \
             CREATE TABLE {lost}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR TABLE {tbl}, {lost} \
               WITH (publish = 'insert,update,delete,truncate');"
        ))
        .await
        .expect("two published tables and the publication that publishes every change of them");

    let mut reader = PgReader::connect(&Config {
        dsn: &dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
    })
    .await
    .expect("the stream: catalog session, slot, walsender session, START_REPLICATION");

    // --- the baseline: a relation the stream described is fingerprinted, and saying so is nothing ---
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v, n) VALUES (1, 'one', 10.5)"),
            &[],
        )
        .await
        .expect("the committed INSERT");
    let (rel_ids, _) = read_transaction(&mut reader, PgOp::Insert).await;
    let rel = rel_ids[0];
    let first = recheck(&mut reader, rel).await;
    assert!(
        first.watched >= 1,
        "the relation the stream described is not watched: {first:?}"
    );

    // --- the healthy flush: the same rows, so the same answer, so nothing to do ---
    let healthy = recheck(&mut reader, rel).await;

    // --- `ADD COLUMN`: found, and the reader stops serving the relation it cannot decode ---
    admin
        .execute(&format!("ALTER TABLE {tbl} ADD COLUMN c int"), &[])
        .await
        .expect("the committed ADD COLUMN");
    let added = recheck(&mut reader, rel).await;

    // --- the recovery is the server's: its next row re-describes the relation ---
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v, n, c) VALUES (2, 'two', 20.5, 1)"),
            &[],
        )
        .await
        .expect("the committed INSERT of the new definition's shape");
    let (rel_ids2, rows2) = read_transaction(&mut reader, PgOp::Insert).await;
    let after_recovery = recheck(&mut reader, rel).await;

    // --- the rename: the one DDL this re-check must NOT see ---
    admin
        .execute(&format!("ALTER TABLE {tbl} RENAME COLUMN v TO v2"), &[])
        .await
        .expect("the committed RENAME COLUMN");
    let renamed = recheck(&mut reader, rel).await;

    // --- `ALTER COLUMN … TYPE`: the live count holds, the digest does not ---
    admin
        .execute(
            &format!("ALTER TABLE {tbl} ALTER COLUMN n TYPE bigint"),
            &[],
        )
        .await
        .expect("the committed ALTER COLUMN TYPE");
    let retyped = recheck(&mut reader, rel).await;
    admin
        .execute(
            &format!("INSERT INTO {tbl}(id, v2, n, c) VALUES (3, 'three', 30, 1)"),
            &[],
        )
        .await
        .expect("the committed INSERT after the retype");
    let (rel_ids3, _) = read_transaction(&mut reader, PgOp::Insert).await;

    // --- `DROP COLUMN`: a loss, and the flush that saw it is the only one that says it ---
    admin
        .execute(&format!("ALTER TABLE {tbl} DROP COLUMN v2"), &[])
        .await
        .expect("the committed DROP COLUMN");
    let dropped = recheck(&mut reader, rel).await;
    let dropped_again = recheck(&mut reader, rel).await;

    // --- `DROP TABLE`: the second relation, watched since its own first row ---
    admin
        .execute(&format!("INSERT INTO {lost}(id, v) VALUES (1, 'x')"), &[])
        .await
        .expect("the committed INSERT into the table that is about to go");
    let (lost_ids, _) = read_transaction(&mut reader, PgOp::Insert).await;
    let lost_rel = lost_ids[0];
    let lost_baseline = recheck(&mut reader, lost_rel).await;
    admin
        .execute(&format!("DROP TABLE {lost}"), &[])
        .await
        .expect("the committed DROP TABLE");
    let gone = recheck(&mut reader, lost_rel).await;
    let gone_again = recheck(&mut reader, lost_rel).await;

    // --- teardown first: no slot retaining WAL, whatever the asserts below say ---
    let closed = reader.close().await;
    // `close` returns when the stop was sent; the slot cannot be dropped until that walsender has
    // actually exited, which is what this waits for (it answered `replication slot "…" is active`).
    wait_slot_free(&admin, &slot).await;
    let slot_admin = pg::connect(&dsn)
        .await
        .expect("a second admin connection, for the slot's own handle");
    let dropped_slot = Slot::named(slot_admin, &slot)
        .expect("the name this module sent is usable")
        .r#drop()
        .await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; \
             DROP TABLE IF EXISTS {tbl}; DROP TABLE IF EXISTS {lost};"
        ))
        .await;
    drop(admin);

    closed.expect("the reader closes both its sessions");
    dropped_slot.expect("this run's slot is gone");
    cleaned.expect("this run's tables and publication are gone");

    // ---- the asserts, with everything off the server ----

    // The first flush of a relation records what it is; it does not report it. A stream that has just
    // described a table has lost nothing.
    assert!(
        first.verdict.is_unchanged(),
        "the first sight of a relation was reported as a change: {first:?}"
    );
    assert_eq!(
        rel_ids,
        vec![rel],
        "one relation, the table this leg created"
    );

    // The healthy flush: nothing found, and the entry still served. That it cost exactly one
    // statement is the counter leg's, `…_rows_cost_no_query_and_a_flush_costs_one`.
    assert!(
        healthy.verdict.is_unchanged(),
        "a flush of an unchanged catalog made a verdict: {healthy:?}"
    );
    assert_eq!(
        healthy.columns(),
        vec!["id", "v", "n"],
        "a healthy re-check must not take a live relation out of the cache"
    );

    // The ADD COLUMN: found, as the kind it is, by the flush after the ALTER — and the reader keeps
    // answering rows of the description it was given. A `Relation` message that contradicts the
    // catalog is refused where it is read, by `RelationMaps`; a catalog that moved under a message the
    // session never got has only this re-check to notice it. Noticing is the whole of what the reader
    // may do: the rows of the three-column table that were committed before the ALTER are still
    // coming, and they are decodable under that description and no other.
    added.one(Moved::ColumnAdded, &tbl, "ADD COLUMN");
    added.still_answers(&["id", "v", "n"], "ADD COLUMN");

    // The recovery, with nobody asking for it: `pgoutput` re-described the relation on the row after
    // the ALTER, and the entry came back from `pg_catalog` with the new column in it.
    assert_eq!(rel_ids2, vec![rel], "the same relation again");
    assert_eq!(rows2, 1, "one row of the new definition");
    assert_eq!(
        after_recovery.columns(),
        vec!["id", "v", "n", "c"],
        "the re-described relation did not come back with the column the ALTER added"
    );
    assert!(
        after_recovery.verdict.is_unchanged(),
        "the recovery flush repeated the verdict the flush before already gave: {after_recovery:?}"
    );

    // The rename: invisible, and the entry never left the cache. This is the promise the fingerprint
    // makes to the owner — a rename invalidates nothing and re-plans nothing — proven on a server
    // that really renamed the column, not on a digest written by hand.
    assert!(
        renamed.verdict.is_unchanged(),
        "a RENAME COLUMN was reported as a change: {renamed:?}"
    );
    assert_eq!(
        renamed.columns(),
        vec!["id", "v", "n", "c"],
        "a rename took a readable relation out of the cache: {:?}",
        renamed.described
    );

    // The retype: same live columns, a different digest — the case a `count(*)` alone would have
    // missed, which is why the digest is in the statement at all. And again the stream is left alone:
    // a value that decodes under the old type still decodes, and the view's re-plan (the engine's
    // decision, `crate::engine::flush`) is what notices the types disagree.
    retyped.one(Moved::LayoutChanged, &tbl, "ALTER COLUMN TYPE");
    retyped.still_answers(&["id", "v", "n", "c"], "ALTER COLUMN TYPE");
    assert_eq!(rel_ids3, vec![rel], "and the stream re-described it again");

    // The DROP COLUMN: a loss, named as one. `pg_attribute` left the row and flipped `attisdropped`
    // — the live count is what saw it, on the real server, not in a fixture. The reader still answers
    // the four columns it was told about, because the rows of that table committed before the DROP are
    // exactly the ones that need it; the view's error state (the engine's half, proven in
    // `crate::engine::flush`) is what stops the data being read, not a broken stream.
    dropped.one_loss(Moved::ColumnDropped, &tbl, "DROP COLUMN");
    dropped.still_answers(&["id", "v2", "n", "c"], "DROP COLUMN");
    assert!(
        dropped_again.verdict.is_unchanged(),
        "the same DROP COLUMN was reported by two flushes in a row: {dropped_again:?}"
    );
    dropped_again.still_answers(&["id", "v2", "n", "c"], "DROP COLUMN, reported once");

    // The DROP TABLE: the other loss, and the only answer `pg_attribute` can give — no row for the
    // OID. Watched since its own first row, then gone: reported once, and it drops out of the set the
    // flush asks about, so a table nobody can restore is not a question asked every flush forever. Its
    // rows of the definition it died with still answer, exactly as above.
    assert!(
        lost_baseline.verdict.is_unchanged(),
        "the second table's baseline flush made a verdict: {lost_baseline:?}"
    );
    assert_eq!(
        lost_baseline.watched, 2,
        "the second table never joined the set the flush asks about"
    );
    gone.one_loss(Moved::TableGone, &lost, "DROP TABLE");
    gone.still_answers(&["id", "v"], "DROP TABLE");
    assert!(
        gone_again.verdict.is_unchanged(),
        "the same DROP TABLE was reported by two flushes in a row: {gone_again:?}"
    );
    assert_eq!(
        (gone.watched, gone_again.watched),
        (1, 1),
        "a table the catalog has no rows for is still asked about, or the one that is left went \
         with it: {gone:?} / {gone_again:?}"
    );
}

/// The cost of the flush, measured on a live server: nothing per event, exactly one statement per
/// flush, and nothing at all while the stream has described no relation.
///
/// The promises are differences between windows of the same shape, each the cheapest of [`SAMPLES`]
/// runs ([`settled_commits`] says why the cheapest is the honest one):
///
/// | window | what it costs |
/// |---|---|
/// | `FLUSHES` re-checks of a stream that described nothing | the same as no re-checks at all: an empty set is asked about |
/// | one re-check of a watched relation | more than none: the flush really does send the statement |
/// | `FLUSHES` re-checks of a watched relation | exactly `FLUSHES - 1` more than one of them: one statement per flush |
/// | a transaction of [`ROWS`] rows instead of one | nothing more: rows cost no query, only the flush does |
///
/// Every window opens its own stream and closes it, which is what makes its numbers published at all
/// (see [`settled_commits`]), and every window has the same session shape otherwise — connect, at most
/// one INSERT read through the stream, the re-checks, close, drop the slot — so the constant they
/// share cancels in the differences, and only the two things under test differ: whether the stream has
/// described a relation, and how many flushes ran.
#[tokio::test]
async fn pgsrc_ddl_check_rows_cost_no_query_and_a_flush_costs_one() {
    const TEST: &str = "pgsrc_ddl_check_rows_cost_no_query_and_a_flush_costs_one";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "ddlcost")
        .await
        .expect("a database of this leg's own, so the commit counter is nobody else's");
    // The meter reads the counter from the server's own database: a read of a statistics view is a
    // transaction, and it must not be one in the database being measured.
    let meter = pg::connect(&servers[0].base_dsn)
        .await
        .expect("a session on the server's own database, for the statistics view");

    // The table and its publication live for the whole leg: a window that made them would pay for the
    // DDL in the number it is trying to read. One published table, and no autovacuum of it (the toast
    // relation is the one thing the leg cannot fence, and it is why each window is sampled).
    let setup = pg::connect(&db.dsn)
        .await
        .expect("a session to create the leg's table");
    setup
        .batch_execute(
            "CREATE TABLE lvsrc_ddlc(id int primary key, v text) WITH (autovacuum_enabled = false); \
             CREATE PUBLICATION lvsrc_ddlc_pub FOR TABLE lvsrc_ddlc;",
        )
        .await
        .expect("one published table that this leg alone writes to");
    drop(setup);
    // Its backend has to be gone before the first window, or the first window's counter would still be
    // counting the DDL that made the table.
    wait_gone(&meter, &db.schema, None).await;

    // The six shapes, each sampled. `rows` is what the stream carried before the flushes — 0 leaves it
    // with nothing described — and `flushes` how many re-checks the window ran.
    let nothing_0 = cheapest(&meter, &db, 0, 0).await;
    let nothing_f = cheapest(&meter, &db, 0, FLUSHES).await;
    let one_0 = cheapest(&meter, &db, 1, 0).await;
    let one_1 = cheapest(&meter, &db, 1, 1).await;
    let one_f = cheapest(&meter, &db, 1, FLUSHES).await;
    let big_0 = cheapest(&meter, &db, ROWS, 0).await;
    let big_f = cheapest(&meter, &db, ROWS, FLUSHES).await;

    // --- teardown before the asserts: the table and publication go with the database ---
    let dropped_db = pg::drop_dbs(&[db]).await;
    dropped_db.expect("this leg's database is gone, counter and all");

    // ---- the asserts, with everything off the server ----

    // Nothing watched: the flush asks the server nothing, and `FLUSHES` of them change that by zero.
    assert_eq!(
        nothing_f, nothing_0,
        "{FLUSHES} flushes of a stream that has described no relation asked the server something: \
         {nothing_0} commits without them, {nothing_f} with them"
    );

    // A re-check of a watched relation really does ask the server something. The number of its own
    // window is two, not one, and the second commit is `tokio_postgres` preparing the fingerprint
    // statement the first time this session sends it (Parse and Describe in a round trip of their own,
    // then the execution) — a cost a session pays once and caches for the rest of its life, and no part
    // of the promise. So the promise is measured on the margin, where the statement is warm.
    assert!(
        one_1 > one_0,
        "a re-check of a watched relation asked the server nothing at all: {one_0} commits before it, \
         {one_1} after, over an idle source"
    );

    // The promise, measured: every flush after the first costs exactly one commit more than the last.
    // Not "at most": a re-check that quietly became two statements (a query per table in a loop, a
    // per-relation fingerprint, a retry) would answer 2 * (FLUSHES - 1) here.
    assert_eq!(
        one_f - one_1,
        (FLUSHES - 1) as i64,
        "{FLUSHES} flushes of a stream watching one relation cost {} commits over the first of them: \
         one statement per flush means {}",
        one_f - one_1,
        FLUSHES - 1
    );

    // Zero per event, twice over: the rows of a transaction cost nothing to read, whether the flush is
    // in the window or not. The equality is the measurement precisely because both sides hold the same
    // constant — the source's commit, the `Relation` message and its catalog read, the window's own
    // sessions. Nineteen nineties more row events bought no statement.
    assert_eq!(
        big_0,
        one_0,
        "reading a transaction of {ROWS} rows cost {} commits more than reading one of 1 row: the \
         per-event path asks the catalog something",
        big_0 - one_0
    );
    assert_eq!(
        big_f,
        one_f,
        "with the flush in the window, a transaction of {ROWS} rows cost {} commits more than one of \
         1 row: rows are not supposed to cost anything at all",
        big_f - one_f
    );
}

/// The cheapest of [`SAMPLES`] windows of one shape: see [`flush_cost`]. The floor is the cost of the
/// work; a commit the leg did not make (an autovacuum of the toast relation, of a shared catalog) can
/// only ever sit above it.
async fn cheapest(meter: &impl GenericClient, db: &pg::PgDb, rows: usize, flushes: usize) -> i64 {
    let mut best = i64::MAX;
    for _ in 0..SAMPLES {
        best = best.min(flush_cost(meter, db, rows, flushes).await);
    }
    best
}

/// One measured window: a stream of its own, `rows` rows through it (0 leaves the stream with nothing
/// described), `flushes` re-checks, and every session connected to the database closed before the
/// counter is read. Returns the commits the window cost.
///
/// A window owns its sessions because only an exited backend has published what it did, and a window
/// must not inherit another's unpublished commits (see [`settled_commits`]). It also owns its slot:
/// the slot decides where the stream begins, and a window must carry only its own transaction.
async fn flush_cost(meter: &impl GenericClient, db: &pg::PgDb, rows: usize, flushes: usize) -> i64 {
    let sfx: u32 = rand::random();
    let instance = format!("ddlc{sfx}");
    let slot = slot_name(&instance);
    let dsn = format!("{}?options=-c%20wal_sender_timeout%3D1s", db.dsn);
    let before = settled_commits(meter, &db.schema).await;

    let mut reader = PgReader::connect(&Config {
        dsn: &dsn,
        instance_id: &instance,
        publication: "lvsrc_ddlc_pub",
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
    })
    .await
    .expect("the stream of this window");

    if rows > 0 {
        // The source's session is its own and closes here: the INSERT is one of the commits the window
        // is charged for, and only an exited backend has published it.
        let source = pg::connect(&dsn)
            .await
            .expect("the window's own source session");
        let first = NEXT_ID.fetch_add(rows as u32 + 1, std::sync::atomic::Ordering::Relaxed);
        let mut sql = String::from("INSERT INTO lvsrc_ddlc(id, v) VALUES ");
        for i in 0..rows {
            if i > 0 {
                sql.push(',');
            }
            sql.push_str(&format!("({}, 'row{i}')", first + i as u32));
        }
        source
            .execute(&sql, &[])
            .await
            .expect("the window's committed transaction");
        drop(source);

        let (rel_ids, got) = read_transaction(&mut reader, PgOp::Insert).await;
        assert_eq!(
            got, rows,
            "the stream carried every row of the window's transaction"
        );
        let distinct: std::collections::HashSet<u32> = rel_ids.iter().copied().collect();
        assert_eq!(
            distinct.len(),
            1,
            "one transaction of one table delivered rows of {} different relations: {rel_ids:?}",
            distinct.len()
        );
    }

    for _ in 0..flushes {
        let v = reader
            .recheck_catalog()
            .await
            .expect("the per-flush fingerprint statement");
        assert!(
            v.is_unchanged(),
            "an idle source made a verdict inside a measured window: {v:?}"
        );
    }
    // The window measured what it means to: the relation joins the watched set as a consequence of the
    // stream describing it, and a window that never described one is the "nothing watched" shape.
    assert_eq!(
        reader.watched(),
        usize::from(rows > 0 && flushes > 0),
        "a window of rows={rows} flushes={flushes} ended watching {} relation(s)",
        reader.watched()
    );

    reader
        .close()
        .await
        .expect("both of the window's sessions close");
    // Gone, not merely told to go: exiting is what publishes a backend's statistics, and the slot is
    // droppable only once the walsender that held it exited.
    wait_gone(meter, &db.schema, Some(&slot)).await;
    // The slot's own session in a block of its own, and dropped inside it: a `Slot` holds its `Client`
    // for as long as the *binding* lives, so a `Slot` still named at the reading is a session the
    // server still counts — and a session that is counted has not published its commits.
    let was_there = {
        let slot_admin = pg::connect(&dsn)
            .await
            .expect("a session to drop this window's slot");
        let handle = Slot::named(slot_admin, &slot).expect("the name this window sent is usable");
        let was_there = handle.r#drop().await.expect("this window's slot is gone");
        drop(handle);
        was_there
    };
    assert!(
        was_there,
        "the slot this window created (`{slot}`) was not there to drop"
    );

    let after = settled_commits(meter, &db.schema).await;
    after - before
}
