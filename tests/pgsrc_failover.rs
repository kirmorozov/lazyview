//! PostgreSQL as a SOURCE across a REAL promotion. This is the leg no single server can run: a PG17+
//! failover logical slot is created on a streaming primary, mirrored to its physical standby, and then
//! the standby is **promoted for real** with `pg_promote`.
//!
//! The claim proven is the one a simulated failover cannot make. Rows are written in two batches: one
//! consumed on the primary, one NEVER consumed — the gap. After the promotion the gap must still decode
//! out of the resumed slot on the NEW primary, at or past the position the old primary had confirmed
//! (the silent-gap class this leg exists to catch), with the slot's WAL still
//! reservable, and the promoted node must have taken a fresh server identity (its timeline id grows by
//! exactly one and its history file parses). No engine here: this pins the SERVER's failover-slot
//! promotion contract, which is what the later reader legs resume on.
//!
//! Four things the server made this leg do, each measured on the pair rather than assumed:
//! * a freshly created idle failover slot can be refused by the standby until it is advanced past
//!   new xids, so the leg writes-and-consumes bursts until the standby's own row calls the copy usable
//!   (`common::pg_ha::HaPair::advance_until_synchronized`); slot synchronization remains asynchronous,
//!   so a later slot can already be persistent without being consumed;
//! * the gate for that is the STANDBY's row and it must exclude `temporary`; the primary's `synced`
//!   renders false even beside a perfect copy, so neither side's `synced` alone works;
//! * the gap's WAL has to be FLUSHED on the node before it is promoted, so `flushed_lsn` is waited on
//!   (PG17 renamed that column; only flushed WAL survives a promote anyway);
//! * a promoted node keeps naming the vanished standby in `synchronized_standby_slots`, and PG17 then
//!   makes logical decoding wait for a confirmation that can never arrive — so the leg pins that wait
//!   (bounded by a `statement_timeout`, never left to hang) and then applies the operator's
//!   restart-free fix, which is only restart-free because the pair's config came from a file and not
//!   from the command line.
//!
//! Every wait is a bounded condition on a value this file controls (the shared 50 ms `wait_until`);
//! nothing here counts rows through `pg_stat_*` and nothing sleeps a fixed window.
//!
//! The pair comes from `LAZYVIEW_TEST_PG_HA_PRIMARY_DSN` / `..._STANDBY_DSN` (the `pg<major>-ha`
//! services of `docker-compose.test.yml`, started by `scripts/pg-ha-pair.sh`);
//! `LAZYVIEW_TEST_REQUIRE_PG_HA=1` turns a missing pair into a failure, so the leg required by name
//! cannot be left green by a skip.

mod common;

use std::time::Duration;

use common::{pg_ha, wait_until};
use lazyview::datum::Datum;
use lazyview::pgsrc::resume;
use lazyview::pgsrc::slot::{self, cursor_text, parse_cursor, slot_name, ResumeVerdict, Slot};
use lazyview::pgsrc::stream::{self, Config, DecodedRow, PgItem, PgReader, ResumeFrom};
use lazyview::pgsrc::transport;
use tokio_postgres::error::SqlState;

/// Rows written and fully consumed on the primary before the promotion.
const BATCH_A: i64 = 400;
/// Rows written on the primary and NEVER consumed: the gap the new primary has to deliver.
const BATCH_B: i64 = 600;
/// A read that must not hang is bounded by the server, not by the test: long enough for a loaded host,
/// short enough that "it waits forever" is a verdict in seconds.
const READ_TIMEOUT: &str = "90s";
/// The budget for the read that is EXPECTED to wait forever (the stale `synchronized_standby_slots`
/// entry). Short on purpose: it is a probe, and its timeout is the assertion.
const STALE_READ_TIMEOUT: &str = "8s";

#[tokio::test]
async fn pgsrc_failover_failover_slot_resumes_after_promotion() {
    const TEST: &str = "pgsrc_failover_failover_slot_resumes_after_promotion";
    let Some(pair) = pg_ha::pair_or_skip(TEST) else {
        return;
    };

    // Names unique per run, so a reused pair and any other tenant of a server cannot collide.
    let sfx: u32 = rand::random();
    let slot = format!("lvsrc_fail_slot_{sfx}");
    let tbl = format!("lvsrc_fail_t_{sfx}");
    let scratch = format!("lvsrc_fail_scratch_{sfx}");
    let publication = format!("lvsrc_fail_pub_{sfx}");

    let setup = pair.primary().await.expect("connect the HA primary");
    setup
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the setup session's writes");

    // 1. the object under test: a PG17+ failover logical slot on the PRIMARY. The five-argument form is
    //    (name, plugin, temporary, twophase, failover), and the flag is read BACK from the catalog so the
    //    leg cannot pass on a typo in that fifth `true`.
    setup
        .query(
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
            &[&slot],
        )
        .await
        .expect("create the failover logical slot on the primary");
    let failover: bool = setup
        .query_one(
            "SELECT failover FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await
        .expect("read the failover flag back")
        .get(0);
    assert!(failover, "the slot was not created with failover = true");

    // 2. make the slot synchronizable. Skipping this because "the slot is brand new and the standby is
    //    idle, so it must sync now" is the mistake this leg spent the most time on: the standby refuses a
    //    slot whose catalog horizon precedes its own, and an idle slot's horizon never moves.
    setup
        .batch_execute(&format!(
            "CREATE TABLE {scratch}(id bigint primary key, v text); \
             CREATE PUBLICATION {publication} FOR ALL TABLES"
        ))
        .await
        .expect("create the scratch table and the publication");
    let rounds = pair
        .advance_until_synchronized(&slot, &publication, &scratch)
        .await
        .expect("the standby never took a usable copy of the failover slot");
    // The round count is a diagnostic, not an assertion: advance_until_synchronized only returns Ok once
    // the standby's own row calls the copy usable (and bails otherwise), so any value it returns is a real
    // round it ran. How many rounds it took is worth seeing on a slow pair.
    eprintln!("[pgsrc_failover] usable standby copy after {rounds} advance round(s)");

    // 3. batch A: a published table and rows, all written after the slot exists so every change is inside
    //    its decoding window.
    setup
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             INSERT INTO {tbl} SELECT g, 'a' || g FROM generate_series(1, {BATCH_A}) g"
        ))
        .await
        .expect("create the published table and write batch A");
    drop(setup);

    // 4. consume batch A, so confirmed_flush_lsn reaches a position X the standby must carry. pgoutput
    //    emits BINARY output: the binary getter takes it, the text getter refuses it (and would leave the
    //    position behind).
    let primary = pair.primary().await.expect("a session on the primary");
    primary
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the consuming session");
    let decoded: i64 = primary
        .query_one(
            "SELECT count(*) FROM pg_logical_slot_get_binary_changes( \
               $1, NULL, NULL, 'proto_version', '1', 'publication_names', $2)",
            &[&slot, &publication],
        )
        .await
        .expect("consume batch A out of the failover slot")
        .get(0);
    assert!(
        decoded >= BATCH_A,
        "the failover slot decoded {decoded} records for {BATCH_A} published rows"
    );
    let x: String = primary
        .query_one(
            "SELECT confirmed_flush_lsn::text FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await
        .expect("read the advanced confirmed_flush_lsn")
        .get(0);
    drop(primary);

    // 5. batch B is written and deliberately NOT consumed: it is the gap. Its WAL has to be on the node
    //    about to be promoted, and the standby's copy of the slot has to carry X.
    let writer = pair.primary().await.expect("a session to write the gap");
    writer
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the gap session");
    writer
        .execute(
            &format!(
                "INSERT INTO {tbl} SELECT g, 'b' || g FROM generate_series({}, {}) g",
                BATCH_A + 1,
                BATCH_A + BATCH_B
            ),
            &[],
        )
        .await
        .expect("write the gap batch (never consumed)");
    drop(writer);
    let gap_lsn = pair
        .primary_wal_lsn()
        .await
        .expect("the primary's position after the gap batch");
    pair.wait_standby_flushed(&gap_lsn)
        .await
        .expect("the standby never flushed the gap's WAL");
    pair.wait_failover_slot_at(&slot, &x)
        .await
        .expect("the standby's usable copy never carried the confirmed position");

    // 6. a REAL promotion, from the pre-promote timeline the standby itself reports.
    let tli_before = pair
        .standby_received_tli()
        .await
        .expect("read the standby's received timeline before promote");
    pair.promote().await.expect("promote the standby");

    // 7. the resumed slot: still there, still a failover slot, still at or past the position the old
    //    primary confirmed, and its WAL still reservable (a `lost` wal_status is the silent-gap shape this
    //    leg exists to catch, and it would make the gap unreadable rather than merely old).
    let new_primary = pair.standby().await.expect("connect the new primary");
    new_primary
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the new primary's reads");
    let row = new_primary
        .query_opt(
            // $1 is the position as the server printed it, cast in SQL (see wait_standby_flushed).
            "SELECT failover, confirmed_flush_lsn >= $1::text::pg_lsn, coalesce(wal_status, '') \
             FROM pg_replication_slots WHERE slot_name = $2",
            &[&x, &slot],
        )
        .await
        .expect("read the slot on the new primary");
    let (still_failover, at_or_past_x, wal_status): (bool, bool, String) = match row {
        Some(r) => (r.get(0), r.get(1), r.get(2)),
        None => panic!("the failover slot did not survive the promotion onto the new primary"),
    };
    assert!(still_failover, "the resumed slot lost failover = true");
    assert!(
        at_or_past_x,
        "the resumed slot's confirmed_flush_lsn is behind the position {x} confirmed on the old primary"
    );
    assert!(
        wal_status == "reserved" || wal_status == "extended",
        "the resumed slot's WAL is not reservable on the new primary (wal_status = {wal_status:?})"
    );
    drop(new_primary);

    // 8. the wait a promotion leaves behind, pinned rather than worked around. The promoted node still
    //    lists the physical slot of the standby it used to be, which lives on the OLD primary; while that
    //    entry stands, PG17 will not hand out the slot's changes until the (vanished) standby confirms
    //    them. Bounded by the server's own statement_timeout, so "it waits forever" arrives as a verdict
    //    in seconds instead of as a stalled leg.
    let stuck = pair.standby().await.expect("a session on the new primary");
    stuck
        .batch_execute(&format!("SET statement_timeout = '{STALE_READ_TIMEOUT}'"))
        .await
        .expect("bound the stale-entry read");
    let blocked = stuck
        .query_one(
            "SELECT count(*) FROM pg_logical_slot_peek_binary_changes( \
               $1, NULL, NULL, 'proto_version', '1', 'publication_names', $2)",
            &[&slot, &publication],
        )
        .await;
    let waited = blocked.expect_err(
        "with synchronized_standby_slots still naming the vanished standby, decoding the resumed \
         slot must WAIT for that standby's confirmation (which is why the operator's fix below is \
         part of the promotion, not an optimization)",
    );
    // 57014 (query_canceled) is the SHAPE of "the server canceled this because it was still waiting", and
    // the message says which timer fired. tokio-postgres's `Error` prints only "db error" and does not
    // chain its source (the DB message lives on the downcastable DbError), so the message is read from
    // `as_db_error()` — comparing Display would compare the word "db error".
    let db_msg = waited
        .as_db_error()
        .map(|e| e.message().to_string())
        .unwrap_or_default();
    assert_eq!(
        waited.code(),
        Some(&SqlState::QUERY_CANCELED),
        "the resumed slot's first read failed for a reason other than being canceled while waiting: \
         {db_msg:?} (code {:?})",
        waited.code()
    );
    assert!(
        db_msg.contains("statement timeout"),
        "the read was canceled by something other than the statement timeout, so it did not wait on \
         the vanished standby: {db_msg:?}"
    );
    drop(stuck);

    // 9. the operator's fix, and the reason it costs no restart: the value has to come from a FILE. A
    //    command-line `-c` beats postgresql.auto.conf, so the promoted node would sit waiting until
    //    someone restarted it; docker-compose.test.yml writes the pair into the standby's own
    //    postgresql.auto.conf (after pg_basebackup -R, which rewrites that file), which is what makes
    //    `source` a file and the GUC context sighup.
    let source = pair
        .clear_synchronized_standby_slots()
        .await
        .expect("clear the promoted node's stale synchronized_standby_slots");
    assert_eq!(
        source, "configuration file",
        "the promoted node's synchronized_standby_slots came from {source:?}: only a value that came \
         from a file can be cleared by ALTER SYSTEM + pg_reload_conf, so a promoted node whose pair \
         config came from the command line cannot resume its failover slot without a restart"
    );

    // 10. THE claim: the gap decodes on the new primary. These are rows the old primary never handed out,
    //     whose WAL the promoted node received as a standby — the resume is real, not a replay of what was
    //     already read. (The count also carries the Begin/Commit records of the batch, so the assertion is
    //     a floor and not an equality.)
    let reader = pair
        .standby()
        .await
        .expect("the reader's session on the new primary");
    reader
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the gap read");
    let gap: i64 = reader
        .query_one(
            "SELECT count(*) FROM pg_logical_slot_get_binary_changes( \
               $1, NULL, NULL, 'proto_version', '1', 'publication_names', $2)",
            &[&slot, &publication],
        )
        .await
        .expect("decode the gap out of the resumed slot on the new primary")
        .get(0);
    assert!(
        gap >= BATCH_B,
        "the gap was not readable on the new primary: {gap} records out of {BATCH_B} rows written on \
         the old primary and never consumed there"
    );
    drop(reader);

    // 11. server identity: the promoted node started a NEW timeline. The highest 8-hex .history file
    //     in pg_wal is its timeline id, and it must be exactly one past the pre-promote id.
    let new_primary = pair.standby().await.expect("the new primary, again");
    let tli_after: i64 = new_primary
        .query_one(
            r"SELECT coalesce(max(('x' || substring(name, 1, 8))::bit(32)::bigint), -1)
                FROM pg_ls_dir('pg_wal') AS t(name)
                WHERE name ~ '^[0-9A-F]{8}\.history$'",
            &[],
        )
        .await
        .expect("read the highest timeline history file")
        .get(0);
    assert_eq!(
        tli_after,
        tli_before + 1,
        "the promoted node's timeline id did not grow by exactly one \
         (before = {tli_before}, after = {tli_after})"
    );

    // and that timeline's history file parses: its first field names the timeline it branched FROM and its
    // second is the switch-point LSN (`hex/hex`) — the two things a follower needs to place the branch.
    // pg_read_file is a superuser function, and `lv` is this cluster's initdb superuser.
    let hist_file = format!("{tli_after:08X}.history");
    let hist: String = new_primary
        .query_one(
            "SELECT pg_read_file('pg_wal/' || name) FROM pg_ls_dir('pg_wal') AS t(name) WHERE name = $1",
            &[&hist_file],
        )
        .await
        .unwrap_or_else(|e| panic!("read the timeline history file {hist_file}: {e}"))
        .get(0);
    let first = hist.split_whitespace().next().unwrap_or("");
    let second = hist.split_whitespace().nth(1).unwrap_or("");
    assert_eq!(
        first.parse::<i64>(),
        Ok(tli_before),
        "history file {hist_file} does not name the timeline it branched from ({tli_before}): {hist:?}"
    );
    assert!(
        !second.is_empty()
            && second.contains('/')
            && second.chars().all(|c| c.is_ascii_hexdigit() || c == '/'),
        "history file {hist_file} has no switch-point LSN as its second field: {second:?}"
    );

    // Best-effort cleanup: a reused pair must start clean, and a promoted node may refuse some of it, so
    // failures here are not the leg's verdict (the leg recreates the pair regardless).
    let _ = new_primary
        .query("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await;
    let _ = new_primary
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; \
             DROP TABLE IF EXISTS {tbl}; DROP TABLE IF EXISTS {scratch}"
        ))
        .await;
}

/// Reads the next transaction whole and answers the `id` of every row in it, through the reader's own
/// decoder (the path an engine's writes are built from, not a SQL read of the table).
///
/// Bounded like every other wait here: the promoted node has the gap's WAL flushed, so a silence this
/// long is a stream that is not delivering, not a source that is idle.
async fn next_txn_ids(reader: &mut PgReader) -> Vec<i64> {
    let mut ids = Vec::new();
    let started = std::time::Instant::now();
    loop {
        let item = tokio::time::timeout(Duration::from_secs(60), reader.next_item())
            .await
            .expect("the promoted node's walsender answers within the recv bound")
            .expect("the stream stays readable")
            .expect("the server does not end the session on its own");
        match item {
            PgItem::Commit { .. } => {
                assert!(!ids.is_empty(), "a boundary with no row record inside it");
                return ids;
            }
            PgItem::Row { .. } => {
                let DecodedRow::Images(row) =
                    reader.decoded_row(&item).expect("a row record decodes")
                else {
                    panic!("the fixture's rows are readable: {item:?}");
                };
                let after = row.after().expect("an INSERT has a new row");
                match after.datum(row.slot_of(0).expect("id is published"), &row.columns[0]) {
                    Datum::Int(id) => ids.push(id),
                    other => panic!("id is a bigint: {other:?}"),
                }
            }
            PgItem::Begin { .. }
            | PgItem::Heartbeat { .. }
            | PgItem::Other
            | PgItem::Truncate { .. } => {}
        }
        assert!(
            started.elapsed() < Duration::from_secs(180),
            "no transaction boundary arrived (rows so far: {})",
            ids.len()
        );
    }
}

/// THE RESUME GATE, SEEN FROM BOTH SIDES OF ONE REAL FORK: a position saved at the fork resumes on
/// the promoted node and delivers its rows; a position past the fork stops, and the row behind it is
/// really gone.
///
/// Both proofs come off one real promote and read **DATA back, not only a verdict** — that is the
/// whole design of this leg: `src/pgsrc/resume.rs`'s
/// truth table already decides from a history file recorded off a promoted server, so what is missing
/// is `PgReader::connect` — the two gates in front of `START_REPLICATION` — judging a branch a server
/// actually made, and a stream that then hands over the rows it owes.
///
/// **Why one test and not two.** A standby is promotable once per reset (`scripts/pg-ha-pair.sh reset`
/// is what brings a pair back, and the leg file that owns this test says so), so the fork is a shared
/// and single-use resource; and the two halves are one fork seen from its two sides. The same history
/// file has to let a position before the switch point through AND stop a position past it — a guard
/// that only gets one side right is the bug this pair of asserts exists to catch, and splitting them
/// across two pair bring-ups would also let one half pass on a topology the other never saw.
///
/// **Why the stop half is written on the OLD primary.** A switchover leaves the old primary alive and
/// still writing on the pre-promote timeline, which is the only way "a saved position past the fork"
/// is a position that really exists rather than a number this file made up. Its row is then absent
/// from the promoted node — read back in SQL, not inferred — which is what makes the stop the right
/// answer instead of a precaution.
///
/// **Why the order of the gates is asserted, not assumed.** The slot the promoted node carries says
/// NOTHING about a position on the dead side of the fork: it is there, ours, reservable, and its flush
/// position is behind the saved one, which is the shape a resume wants — so `slot::admission` alone
/// answers `Usable` and the run would have asked `START_REPLICATION` for a position this timeline does
/// not mean. The leg pins that `Usable` beside the branch line the run actually got, because a reader
/// of the code cannot tell from the row that the server is about to be lied to.
#[tokio::test]
async fn pgsrc_failover_the_resume_gate_judges_both_sides_of_a_real_fork() {
    const TEST: &str = "pgsrc_failover_the_resume_gate_judges_both_sides_of_a_real_fork";
    let Some(pair) = pg_ha::pair_or_skip(TEST) else {
        return;
    };

    // Names unique per run, and the SLOT'S NAME from the reader's own rule: the half under test is
    // `PgReader::connect` finding the slot of ITS instance on a node that did not create it, so a name
    // this file invented would put the reader's naming under test instead of the gates.
    let sfx: u32 = rand::random();
    let instance = format!("hafork{sfx}");
    let slot = slot_name(&instance);
    let tbl = format!("lvsrc_ha_t_{sfx}");
    let scratch = format!("lvsrc_ha_scratch_{sfx}");
    let publication = format!("lvsrc_ha_pub_{sfx}");
    let opts = transport::Options {
        connect_timeout: Duration::from_secs(20),
        status_interval: Duration::from_millis(200),
    };

    let setup = pair.primary().await.expect("connect the HA primary");
    setup
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the setup session's writes");

    // 1. the failover slot and the published objects, in the order the sibling leg pins as the only
    //    one that works (an idle failover slot is refused by the standby's sync worker until it
    //    decodes past new xids, so the scratch burst comes before anything is asked of the copy).
    setup
        .query(
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
            &[&slot],
        )
        .await
        .expect("create the failover logical slot on the primary");
    setup
        .batch_execute(&format!(
            "CREATE TABLE {scratch}(id bigint primary key, v text); \
             CREATE TABLE {tbl}(id bigint primary key, v text); \
             CREATE PUBLICATION {publication} FOR ALL TABLES"
        ))
        .await
        .expect("create the tables and the publication");
    let rounds = pair
        .advance_until_synchronized(&slot, &publication, &scratch)
        .await
        .expect("the standby never took a usable copy of the failover slot");
    // The round count is a diagnostic, not an assertion: advance_until_synchronized only returns Ok once
    // the standby's own row calls the copy usable (and bails otherwise), so any value it returns is a real
    // round it ran. How many rounds it took is worth seeing on a slow pair.
    eprintln!("[pgsrc_failover] usable standby copy after {rounds} advance round(s)");

    // 2. what the run would have saved: batch A, consumed on the primary, and the position the server
    //    agreed it confirmed. That position — not one this file picked — is the saved cursor.
    setup
        .execute(
            &format!("INSERT INTO {tbl} SELECT g, 'a' || g FROM generate_series(1, {BATCH_A}) g"),
            &[],
        )
        .await
        .expect("write batch A");
    drop(setup);
    let primary = pair.primary().await.expect("a session on the primary");
    primary
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the consuming session");
    primary
        .query_one(
            "SELECT count(*) FROM pg_logical_slot_get_binary_changes( \
               $1, NULL, NULL, 'proto_version', '1', 'publication_names', $2)",
            &[&slot, &publication],
        )
        .await
        .expect("consume batch A out of the failover slot");
    let saved = Slot::named(primary, &slot)
        .expect("the slot name is one lazyview accepts")
        .current()
        .await
        .expect("read our own slot on the primary")
        .expect("the slot is there");
    let x = saved
        .confirmed_flush_lsn
        .expect("a consumed logical slot has a flush position");
    let primary_facts = resume::server_facts(&pair.primary_dsn, &slot, &publication, &opts)
        .await
        .expect("the primary answers its own identity");

    // 3. the gap: written, never consumed, flushed on the node about to be promoted, and the copy
    //    carrying the saved position. All three are the sibling leg's waits — without them the resume
    //    below would prove nothing about what the promoted node actually holds.
    let writer = pair.primary().await.expect("a session to write the gap");
    writer
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the gap session");
    writer
        .execute(
            &format!(
                "INSERT INTO {tbl} SELECT g, 'b' || g FROM generate_series({}, {}) g",
                BATCH_A + 1,
                BATCH_A + BATCH_B
            ),
            &[],
        )
        .await
        .expect("write the gap batch (never consumed)");
    drop(writer);
    let gap_lsn = pair
        .primary_wal_lsn()
        .await
        .expect("the primary's position after the gap batch");
    pair.wait_standby_flushed(&gap_lsn)
        .await
        .expect("the standby never flushed the gap's WAL");
    pair.wait_failover_slot_at(&slot, &cursor_text(x))
        .await
        .expect("the standby's usable copy never carried the saved position");

    // 4. the promotion, and the operator's fix that a promote leaves behind. The WAIT that stale
    //    `synchronized_standby_slots` causes is pinned by the leg above (this file's first test): a
    //    second leg re-pinning it would only double the pair's cost, so this one applies the fix and
    //    moves on to what only it can ask — but it has to apply it, because until it does, a walsender
    //    decoding this slot waits for a confirmation from a standby that no longer exists.
    let tli_before = pair
        .standby_received_tli()
        .await
        .expect("read the standby's received timeline before promote");
    assert_eq!(
        primary_facts.timeline as i64, tli_before,
        "the timeline the walsender session answered is not the one the standby was following"
    );
    pair.promote().await.expect("promote the standby");
    let source = pair
        .clear_synchronized_standby_slots()
        .await
        .expect("clear the promoted node's stale synchronized_standby_slots");
    assert_eq!(
        source, "configuration file",
        "the fix is only restart-free from a file"
    );

    // The promoted node's own facts, read the way a stream reads them. This is the whole reason the
    // timeline is carried: a basebackup keeps every digit of the cluster id (so the cluster check
    // passes, correctly), and the ONLY fact that changes is the branch.
    let promoted_facts = resume::server_facts(&pair.standby_dsn, &slot, &publication, &opts)
        .await
        .expect("the promoted node answers its own identity");
    assert_eq!(
        promoted_facts.system_identifier, primary_facts.system_identifier,
        "a promoted standby is the SAME cluster: its system_identifier changed, which is the fact the \
         carried timeline exists to tell apart from a different cluster"
    );
    assert_ne!(
        promoted_facts.timeline, primary_facts.timeline,
        "the promoted node answered on the timeline it was already on, so the branch rule below has \
         nothing to judge and the leg would pass on a fixture"
    );
    let new_primary = pair.standby().await.expect("connect the new primary");
    new_primary
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the new primary's reads");
    let history: String = new_primary
        .query_one(
            "SELECT pg_read_file('pg_wal/' || name) FROM pg_ls_dir('pg_wal') AS t(name) \
              WHERE name = $1",
            &[&format!("{:08X}.history", promoted_facts.timeline)],
        )
        .await
        .expect("read the promoted timeline's history file")
        .get(0);
    // The two spellings of one LSN, which is a trap worth naming: `pg_ctl` writes the history file's
    // switch point with the low half zero-padded (`0/03101710`) while `pg_lsn`'s own output, and
    // `cursor_text`, leave it unpadded (`0/3101710`) — the same digits, two renderings, so comparing
    // the file's text against a line's text would pass or fail on how many hex digits the switch point
    // happens to have (it passed on pg17 and pg18 and failed on pg19 for exactly that reason). What is
    // asserted below is the NUMBER, rendered the way the operator reads an LSN off this server.
    let switch_point = history
        .split_whitespace()
        .nth(1)
        .map(str::to_string)
        .expect("a history file names its switch point as its second field");
    let fork = parse_cursor(&switch_point).expect("the switch point is an LSN");
    assert!(
        x <= fork,
        "the leg's premise is broken: the saved position {} is already past the fork at {}",
        cursor_text(x),
        switch_point
    );

    // 5. SIDE ONE, the resume: a cursor saved at/before the fork on the pre-promote timeline, on a
    //    slot whose row the promoted node carries with the same name and the same position. Every fact
    //    in the claim is one the primary's own session answered — nothing here types digits.
    let claim = primary_facts.identity().saved_at(x);
    let mut reader = PgReader::connect(&Config {
        dsn: &pair.standby_dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(20),
        status_interval: Duration::from_millis(200),
        resume_from: ResumeFrom::Saved(claim.clone()),
    })
    .await
    .unwrap_or_else(|e| {
        panic!("a position at the fork of the timeline the server forked from resumes: {e:#}")
    });

    // THE DATA, not the verdict: the whole gap, in order, out of the stream — every row the old
    // primary never handed out, decoded through the reader's own row path.
    let ids = next_txn_ids(&mut reader).await;
    assert_eq!(
        ids,
        ((BATCH_A + 1)..=(BATCH_A + BATCH_B)).collect::<Vec<i64>>(),
        "the resumed stream did not deliver the gap on the promoted node"
    );
    let active = Slot::named(
        pair.standby().await.expect("a session to read the slot"),
        &slot,
    )
    .expect("the slot name is one lazyview accepts")
    .current()
    .await
    .expect("read our own slot on the new primary")
    .expect("the slot survived the promotion");
    assert!(
        active.active,
        "the promoted node never marked our slot active, so this was a verdict that never asked for \
         WAL: {active:?}"
    );
    assert_eq!(
        active.confirmed_flush_lsn,
        saved.confirmed_flush_lsn,
        "the resume moved the slot: the new primary restored at {} while the old confirmed {}",
        active
            .confirmed_flush_lsn
            .map_or_else(|| "nothing".to_string(), cursor_text),
        cursor_text(x)
    );
    let on_new: i64 = new_primary
        .query_one(&format!("SELECT count(*) FROM {tbl}"), &[])
        .await
        .expect("count the table on the new primary")
        .get(0);
    assert_eq!(
        on_new,
        BATCH_A + BATCH_B,
        "the table on the promoted node does not hold what the stream delivered"
    );
    // And the position the next save would write carries the NEW branch — the fact that keeps a
    // restart after a second promote from replaying this fork's WAL.
    assert_eq!(
        reader.cursor_at(x),
        format!(
            "{}[g={}:{}:timeline={}]",
            cursor_text(x),
            promoted_facts.system_identifier,
            promoted_facts.database,
            promoted_facts.timeline
        ),
        "a stream on the promoted node saves the branch it is reading, not the one it started on"
    );
    reader
        .close()
        .await
        .expect("the resumed stream ends cleanly");
    // The session has to be gone before the second `connect`: a slot serves one walsender, so a
    // still-active slot would make the stop below fail for the wrong reason. Bounded wait on the
    // server's own column, never a sleep.
    wait_until(
        "the promoted node stops reporting a walsender on our slot",
        Duration::from_secs(60),
        || async {
            let c = pair.standby().await?;
            Ok(Slot::named(c, &slot)
                .expect("the slot name is one lazyview accepts")
                .current()
                .await?
                .is_none_or(|st| !st.active))
        },
    )
    .await
    .expect("the promoted node kept a walsender on our slot after the stream closed");

    // 6. SIDE TWO, the stop: a position on the dead side of the same fork. It exists — the old primary
    //    is still alive in a switchover and still writing on the pre-promote timeline — and the row
    //    behind it is on that timeline only.
    let probe = BATCH_A + BATCH_B + 1;
    let old = pair.primary().await.expect("a session on the old primary");
    old.batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the old primary's writes");
    old.execute(
        &format!("INSERT INTO {tbl}(id, v) VALUES ($1, $2)"),
        &[&probe, &"written on the dead branch".to_string()],
    )
    .await
    .expect("write a row on the old primary, past the fork");
    let past: String = old
        .query_one("SELECT pg_current_wal_lsn()::text", &[])
        .await
        .expect("the old primary's position past the fork")
        .get(0);
    let past = parse_cursor(&past).expect("pg_current_wal_lsn prints an LSN");
    assert!(past > fork, "{past} is not past the fork at {fork}");
    let on_old: i64 = old
        .query_one(
            &format!("SELECT count(*) FROM {tbl} WHERE id = $1"),
            &[&probe],
        )
        .await
        .expect("count the probe row on the old primary")
        .get(0);
    let on_new: i64 = new_primary
        .query_one(
            &format!("SELECT count(*) FROM {tbl} WHERE id = $1"),
            &[&probe],
        )
        .await
        .expect("count the probe row on the new primary")
        .get(0);
    assert_eq!(
        (on_old, on_new),
        (1, 0),
        "the row past the fork is not what the leg needs it to be: it is on the old timeline only, \
         which is exactly the change a resume there could never replay"
    );

    // The gate's answer, from `connect`: one line, the branch point and the gone position in it.
    let e = PgReader::connect(&Config {
        dsn: &pair.standby_dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(20),
        status_interval: Duration::from_millis(200),
        resume_from: ResumeFrom::Saved(primary_facts.identity().saved_at(past)),
    })
    .await
    .err()
    .expect("a position on the dead side of the fork is no stream");
    let line = format!("{e:#}");
    for want in [
        &slot,
        &cursor_text(past),
        // the fork's NUMBER, in the rendering the server itself prints an LSN in — see the two
        // spellings note where the history file is read
        &cursor_text(fork),
        "cannot be replayed",
        "does not bring them back",
        "LAZYVIEW_START_MODE=rebuild",
        "lazyview never does that by itself",
    ] {
        assert!(
            line.contains(want),
            "the operator's line must carry {want}:\n{line}"
        );
    }
    // The order of the gates, proven rather than trusted. Ask the SLOT alone about this position and it
    // says nothing: the row is there, it is ours, its WAL is reservable, and its flush position is
    // BEHIND the saved one — the shape a resume wants, so `admission` answers `Usable` and the run
    // would have sent `START_REPLICATION ... AT <past>` to a server whose timeline 2 means something
    // else entirely by that number (a refused start at best, a silently wrong stream at worst). Only
    // the identity gate sees the branch, and it is the one that runs IN FRONT — which is what this
    // assert is worth: swap the two and the operator gets a healthy-looking stream instead of a stop.
    let row = Slot::named(
        pair.standby().await.expect("a session to read the slot"),
        &slot,
    )
    .expect("the slot name is one lazyview accepts")
    .current()
    .await
    .expect("read our own slot on the new primary")
    .expect("the stop dropped nothing");
    assert_eq!(
        slot::admission(Some(&row), Some(past)),
        ResumeVerdict::Usable,
        "the slot's row is SILENT about a position on the dead side of the fork, so the identity gate \
         in front of it is the only thing between this run and a stream on another branch: {row:?}"
    );
    assert!(
        !line.contains("is restored ahead of the position lazyview saved"),
        "the run got the SLOT's line where the IDENTITY's line is the true one: {line}"
    );
    assert!(
        !row.active,
        "a stop by the identity gate never became the slot's active pid: {row:?}"
    );

    // Best-effort cleanup, as in the sibling leg: the leg file resets the pair regardless.
    let _ = new_primary
        .query("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await;
    let _ = new_primary
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; \
             DROP TABLE IF EXISTS {tbl}; DROP TABLE IF EXISTS {scratch}"
        ))
        .await;
}

/// One row of `pg_replication_slots` as this test compares it before and after an admission:
/// `(active, confirmed_flush_lsn, synced, temporary)`, or `None` for no row. Read in SQL rather than
/// through `Slot::current`, so the comparison does not depend on the reader under test.
async fn slot_row(
    c: &tokio_postgres::Client,
    slot: &str,
) -> Option<(bool, Option<String>, bool, bool)> {
    c.query_opt(
        "SELECT active, confirmed_flush_lsn::text, coalesce(synced, false), \
                coalesce(temporary, false) \
         FROM pg_replication_slots WHERE slot_name = $1",
        &[&slot],
    )
    .await
    .expect("read pg_replication_slots")
    .map(|r| (r.get(0), r.get(1), r.get(2), r.get(3)))
}

/// A NODE IN RECOVERY IS WAITED FOR, AND A COPY THE STANDBY NEVER PERSISTED STOPS.
///
/// Phase 1, on the standby before any promote (a DSN pointed at a standby, or a failover address that
/// moved before the promote finished). Two admissions:
///
/// * `Saved`, with the claim of a slot that was consumed on the primary and whose copy the standby
///   holds `synced AND NOT temporary` at that position. The copy reads like a usable slot, and
///   PostgreSQL refuses to decode a synced slot while the node is in recovery. The answer must be
///   the reader's in-recovery wait, not an admission that `START_REPLICATION` then loses.
/// * `FirstStream`, which may create a slot: a failover slot cannot be created on a standby, and
///   lazyview must not try. The answer is the same wait, and no row of that name appears on either
///   node.
///
/// Neither is a gate's stop (`resume_stop` is `None`): the same start succeeds once the address
/// reaches a primary. Neither changes a slot row on either node.
///
/// Phase 2, after the promote: a failover slot made on the old primary and never consumed. Slot
/// synchronization is asynchronous, so its copy may be absent, temporary, or already persistent.
/// If it is not persistent, `Saved` must stop with the slot gate's line for the row the promoted
/// node holds (`Gone`, or the temporary row's line), never with a server error. If it is a
/// persistent synced copy, the same saved cursor is usable and must be admitted. Either way the
/// admission leaves the row as it was.
#[tokio::test]
async fn pgsrc_failover_a_standby_is_waited_for_and_an_unpersisted_copy_stops() {
    const TEST: &str = "pgsrc_failover_a_standby_is_waited_for_and_an_unpersisted_copy_stops";
    let Some(pair) = pg_ha::pair_or_skip(TEST) else {
        return;
    };

    let sfx: u32 = rand::random();
    let instance = format!("hawait{sfx}");
    let slot = slot_name(&instance);
    let first_instance = format!("hafirst{sfx}");
    let first = slot_name(&first_instance);
    let fresh_instance = format!("hafresh{sfx}");
    let fresh = slot_name(&fresh_instance);
    let tbl = format!("lvsrc_wait_t_{sfx}");
    let scratch = format!("lvsrc_wait_scratch_{sfx}");
    let publication = format!("lvsrc_wait_pub_{sfx}");
    let opts = transport::Options {
        connect_timeout: Duration::from_secs(20),
        status_interval: Duration::from_millis(200),
    };
    let cfg = |instance_id, resume_from| Config {
        dsn: &pair.standby_dsn,
        instance_id,
        publication: &publication,
        connect_timeout: Duration::from_secs(20),
        status_interval: Duration::from_millis(200),
        resume_from,
    };
    // The in-recovery answer: a wait with the reader's own line, never a gate's stop.
    let assert_waited = |e: &anyhow::Error, what: &str| {
        let line = format!("{e:#}");
        assert!(
            stream::resume_stop(e).is_none(),
            "{what}: a standby is a wait, not a gate's stop: {line}"
        );
        for want in [
            "is in recovery",
            "pg_is_in_recovery() is true",
            "point the source DSN at the primary",
        ] {
            assert!(
                line.contains(want),
                "{what}: the in-recovery line must carry {want}: {line}"
            );
        }
    };

    let primary = pair.primary().await.expect("connect the HA primary");
    primary
        .batch_execute(&format!("SET statement_timeout = '{READ_TIMEOUT}'"))
        .await
        .expect("bound the primary session");
    let standby = pair.standby().await.expect("connect the HA standby");

    // 1. A failover slot whose copy the standby holds persistent, at a position consumed on the
    //    primary: the claim a run would have saved.
    primary
        .query(
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
            &[&slot],
        )
        .await
        .expect("create the failover logical slot on the primary");
    primary
        .batch_execute(&format!(
            "CREATE TABLE {scratch}(id bigint primary key, v text); \
             CREATE TABLE {tbl}(id bigint primary key, v text); \
             CREATE PUBLICATION {publication} FOR ALL TABLES"
        ))
        .await
        .expect("create the tables and the publication");
    pair.advance_until_synchronized(&slot, &publication, &scratch)
        .await
        .expect("the standby never took a usable copy of the failover slot");
    primary
        .execute(
            &format!("INSERT INTO {tbl} SELECT g, 'a' || g FROM generate_series(1, 20) g"),
            &[],
        )
        .await
        .expect("write a batch");
    primary
        .query_one(
            "SELECT count(*) FROM pg_logical_slot_get_binary_changes( \
               $1, NULL, NULL, 'proto_version', '1', 'publication_names', $2)",
            &[&slot, &publication],
        )
        .await
        .expect("consume the batch out of the failover slot");
    let x = parse_cursor(
        &slot_row(&primary, &slot)
            .await
            .expect("the slot is there")
            .1
            .expect("a consumed logical slot has a flush position"),
    )
    .expect("confirmed_flush_lsn prints an LSN");
    pair.wait_failover_slot_at(&slot, &cursor_text(x))
        .await
        .expect("the standby's persistent copy never carried the saved position");
    let primary_facts = resume::server_facts(&pair.primary_dsn, &slot, &publication, &opts)
        .await
        .expect("the primary answers its own identity");
    let claim = primary_facts.identity().saved_at(x);

    // 2. PHASE 1: the standby, in recovery. Rows before, both admissions, rows after.
    let rows_before = (
        slot_row(&primary, &slot).await,
        slot_row(&standby, &slot).await,
    );
    assert_eq!(
        rows_before.1.as_ref().map(|r| (r.2, r.3)),
        Some((true, false)),
        "the premise: the standby holds a persistent synced copy, which reads like a usable slot"
    );
    match PgReader::admit(&cfg(&instance, ResumeFrom::Saved(claim.clone()))).await {
        Ok(admitted) => {
            let started = match admitted.start().await {
                Ok(_) => "a running stream".to_string(),
                Err(e) => format!("{e:#}"),
            };
            panic!(
                "a standby admitted a saved cursor: its synced copy read as usable, and the start \
                 that follows answered: {started}"
            );
        }
        Err(e) => assert_waited(&e, "Saved on the standby"),
    }
    let e = PgReader::admit(&cfg(&first_instance, ResumeFrom::FirstStream))
        .await
        .err()
        .expect("a standby admits no first stream");
    assert_waited(&e, "FirstStream on the standby");
    assert_eq!(
        (
            slot_row(&primary, &first).await,
            slot_row(&standby, &first).await
        ),
        (None, None),
        "a first stream on a standby made a slot"
    );
    assert_eq!(
        (
            slot_row(&primary, &slot).await,
            slot_row(&standby, &slot).await
        ),
        rows_before,
        "an admission on a standby changed a slot row"
    );

    // 3. PHASE 2: a failover slot never consumed.  Slot synchronization is asynchronous:
    //    "never consumed" does not mean "not yet persisted".  The slotsync worker can persist
    //    a copy once a consistent snapshot is available, even though no consumer advanced the
    //    primary slot.  Judge the row after the promote instead of assuming a timing.
    primary
        .query(
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
            &[&fresh],
        )
        .await
        .expect("create the second failover slot on the primary");
    let fresh_x = parse_cursor(
        &slot_row(&primary, &fresh)
            .await
            .expect("the second slot is there")
            .1
            .expect("a new logical slot has a flush position"),
    )
    .expect("confirmed_flush_lsn prints an LSN");
    let lsn = pair
        .primary_wal_lsn()
        .await
        .expect("the primary's position after the second slot");
    pair.wait_standby_flushed(&lsn)
        .await
        .expect("the standby never flushed the second slot's creation");
    let copy_before = slot_row(&standby, &fresh).await;
    eprintln!("[pgsrc_failover] the standby's copy of {fresh} before the promote: {copy_before:?}");
    pair.promote().await.expect("promote the standby");
    let promoted = pair.standby().await.expect("connect the new primary");
    let row = slot_row(&promoted, &fresh).await;
    eprintln!("[pgsrc_failover] the promoted node's row of {fresh}: {row:?}");
    let persistent = matches!(&row, Some(r) if r.2 && !r.3);
    let unpersisted = row.is_none() || matches!(&row, Some(r) if r.3);
    assert!(
        persistent || unpersisted,
        "the promoted node must hold no row, a temporary copy, or a persistent synced copy: {row:?}"
    );
    let admission = PgReader::admit(&cfg(
        &fresh_instance,
        ResumeFrom::Saved(primary_facts.identity().saved_at(fresh_x)),
    ))
    .await;
    if persistent {
        let admitted = admission.unwrap_or_else(|e| {
            panic!("a persistent synced copy must be admitted on the promoted node: {e:#}")
        });
        assert_eq!(
            admitted.start_at(),
            fresh_x,
            "a persistent synced copy must resume at the saved position"
        );
    } else {
        let e = admission.err().unwrap_or_else(|| {
            panic!("an unpersisted copy admitted a resume on the promoted node: {row:?}")
        });
        let line = format!("{e:#}");
        let stop = stream::resume_stop(&e).unwrap_or_else(|| {
            panic!("the answer is the slot gate's stop, not a server error: {line}")
        });
        assert!(
            stop.slot,
            "the slot gate answers, not the identity gate: {line}"
        );
        let want = if row.is_none() {
            "does not exist on the server"
        } else {
            "is temporary on this server"
        };
        for want in [want, fresh.as_str(), "LAZYVIEW_START_MODE=rebuild"] {
            assert!(line.contains(want), "the stop must carry {want}: {line}");
        }
    }
    assert_eq!(
        slot_row(&promoted, &fresh).await,
        row,
        "the admission changed the promoted node's slot row"
    );

    // Best-effort cleanup: the leg resets the pair regardless.
    for name in [&slot, &fresh] {
        let _ = promoted
            .query("SELECT pg_drop_replication_slot($1)", &[name])
            .await;
    }
    let _ = promoted
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; \
             DROP TABLE IF EXISTS {tbl}; DROP TABLE IF EXISTS {scratch}"
        ))
        .await;
}
