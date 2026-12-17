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
//! * a freshly created idle failover slot is refused by the standby until it is advanced past new xids,
//!   so the leg writes-and-consumes bursts until the standby's own row calls the copy usable
//!   (`common::pg_ha::HaPair::advance_until_synchronized`);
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

use common::pg_ha;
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
