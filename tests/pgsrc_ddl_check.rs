//! PostgreSQL as a SOURCE, the DDL-detection leg (issue #57, PR S3d): the catalog re-check of the
//! flush, live.
//!
//! Why this suite and not only the lib tests: [`lazyview::pgsrc::ddl_check`] makes one promise the
//! crate cannot prove against itself, and it is the one no fixture can be trusted about.
//!
//! - **the statement is the one this file says it is, and it *answers right*.** One pass over
//!   `pg_catalog.pg_attribute` for every relation the stream described, in one round trip, answering
//!   `attrelid`, the count of live columns and the digest of all of them, dropped ones included. The
//!   lib tests pin its text; only a server says it parses and plans on each major — and above all
//!   that a `DROP COLUMN` really leaves the `pg_attribute` row behind with only `attisdropped`
//!   flipped, that an `ALTER COLUMN … TYPE` leaves the live count alone and moves only the digest,
//!   that a `DROP TABLE` leaves no row for the OID, and that a `RENAME COLUMN` is invisible to it.
//!   Those are the facts each verdict rests on, and the whole kind-by-kind detail below is what a
//!   hand-written fixture cannot honestly give.
//!
//! What this leg does **not** prove is the *number of statements*: "one per flush, zero per event,
//! zero when nothing is described, and the single-round-trip `query_typed` form" is proved by the
//! statement-log seam in the lib tests ([`lazyview::pgsrc::ddl_check`]'s `check_via` +
//! `FingerprintServer`, the shape of `crate::pgsrc::fence`'s `FenceServer`), which counts the
//! statements the code sent exactly. It is deliberately not measured here through
//! `pg_stat_database`/`pg_stat_activity`: those views flush on their own timer, so a reading needs a
//! fixed settle window (a test may not wait on one — lv-super's rule, and #705) and a reading taken
//! before a flush *undercounts*, so an "at most N" assert passes while the code issued more. A count
//! is proved by counting, not by a statistics view. The only `pg_stat_activity`/`pg_replication_slots`
//! reads left below are the leg's own teardown — waiting for the walsender of *this run's* slot to
//! release it before the drop — which is a bounded wait on the leg's own state (the same wait S3a's
//! fence leg makes), not a measurement of anything.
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
use lazyview::pgsrc::stream::{Config, PgItem, PgOp, PgReader, ResumeFrom};
use tokio_postgres::GenericClient;

/// How long one `next_item` may take before the leg calls the session dead. The keepalives, at the
/// 1 s `wal_sender_timeout` the DSN asks for, keep the session alive well inside this.
const RECV_WAIT: Duration = Duration::from_secs(15);
/// How long a whole transaction may take to arrive, from the moment it was committed.
const STREAM_DEADLINE: Duration = Duration::from_secs(60);
/// The bound on the leg's own teardown wait — for the server to release this run's replication slot
/// once the walsender that held it has exited. A bound on the server noticing a socket closed, not on
/// the behaviour under test, and the same bounded wait S3a's fence leg makes before its slot drop.
const SLOT_FREE_DEADLINE: Duration = Duration::from_secs(30);
/// How often the teardown wait re-checks the condition itself. At most this often; never a fixed
/// observation window.
const SLOT_FREE_POLL: Duration = Duration::from_millis(50);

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
/// not when the backend exited. This is the leg waiting on its *own* state — the slot this run created
/// and the walsender that held it — for a bounded time, polling the condition itself at most every
/// [`SLOT_FREE_POLL`]. It measures nothing about the behaviour under test (the statement count is the
/// lib seam's, not this wait's); it exists only so the `DROP SLOT` below does not answer `active`.
async fn wait_slot_free(meter: &impl GenericClient, slot: &str) {
    let deadline = Instant::now() + SLOT_FREE_DEADLINE;
    while slot_held(meter, slot).await {
        if Instant::now() >= deadline {
            panic!(
                "the server still held slot `{slot}` after {SLOT_FREE_DEADLINE:?}; walsenders: {}",
                walsenders(meter).await,
            );
        }
        tokio::time::sleep(SLOT_FREE_POLL).await;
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
        resume_from: ResumeFrom::FirstStream,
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

    // The healthy flush: nothing found, and the entry still served. That it costs exactly one
    // statement is the lib seam's to prove (`ddl_check`'s `check_via` + `FingerprintServer` log), not
    // this leg's — a statement count is counted by what the code sent, never through a statistics
    // view that flushes on its own timer.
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
