//! PostgreSQL as a SOURCE across a REAL promotion (H3 / H5 of the pgsrc-HA plan,
//! `tmp/out/lvs-pgsrc/ha-plan/breakdown.md`). This is the leg no single server can run: a PG17+
//! failover logical slot is created on a primary, advanced to a known position, mirrored to a
//! streaming physical standby, and then the standby is **promoted for real** with `pg_promote`. The
//! claim proven is the one a simulated failover cannot: that the failover slot survives onto the new
//! primary, still `failover = true`, still at the position we confirmed (so the WAL of the gap is
//! readable on the new primary — ruling 3, the silent-gap class finding A-01 exists to catch), and
//! that the promoted node took a fresh server identity (timeline id grew by exactly one and wrote a
//! parseable history file).
//!
//! No engine: this exercises the SERVER's failover-slot promotion contract, which is what the later
//! reader legs will resume on. Every wait is a bounded condition on a value this file controls (the
//! shared 50 ms `wait_until` in the harness) — promotion is confirmed by `pg_is_in_recovery()` going
//! false and hand-off by the standby's own `pg_replication_slots` row, never by a `pg_stat_*` count
//! and never by a fixed sleep. The gate that the failover slot reached the standby is the STANDBY's
//! `synced` (the primary's `synced` is documented to render false even when correct — see
//! `tests/common/pg_ha.rs`).
//!
//! The pair comes from `LAZYVIEW_TEST_PG_HA_PRIMARY_DSN` / `..._STANDBY_DSN` (the `pg<major>-ha`
//! services of `docker-compose.test.yml`); `LAZYVIEW_TEST_REQUIRE_PG_HA=1` turns a missing pair into
//! a failure so the CI leg required by name cannot be left green by a skip.

mod common;

use common::pg_ha;

#[tokio::test]
async fn pgsrc_failover_failover_slot_resumes_after_promotion() {
    const TEST: &str = "pgsrc_failover_failover_slot_resumes_after_promotion";
    let Some(pair) = pg_ha::pair_or_skip(TEST) else {
        return;
    };

    // Unique names so a re-run on a reused pair (and any shared server) never collides.
    let sfx: u32 = rand::random();
    let slot = format!("lvsrc_fail_slot_{sfx}");
    let tbl = format!("lvsrc_fail_t_{sfx}");
    let publication = format!("lvsrc_fail_pub_{sfx}");

    // 1. the object under test: a PG17+ failover logical slot on the PRIMARY. The 5-argument form
    //    (name, plugin, temporary, twophase, failover) is what marks it failover; the flag is read
    //    back from the catalog so the leg cannot pass by a typo in that fifth `true`.
    let primary = pair.primary().await.expect("connect the HA primary");
    primary
        .query(
            "SELECT pg_create_logical_replication_slot($1, 'pgoutput', false, false, true)",
            &[&slot],
        )
        .await
        .expect("create the failover logical slot on the primary");
    let failover: bool = primary
        .query_one(
            "SELECT failover FROM pg_replication_slots WHERE slot_name = $1",
            &[&slot],
        )
        .await
        .expect("read back the failover flag")
        .get(0);
    assert!(failover, "the slot was not created with failover = true");

    // 2. data to decode: a published table + rows, all written AFTER the slot was created so every
    //    change is inside the slot's decoding window.
    primary
        .batch_execute(&format!(
            "CREATE TABLE {tbl}(id int primary key, v text); \
             CREATE PUBLICATION {publication} FOR ALL TABLES; \
             INSERT INTO {tbl} SELECT g, 'v' || g FROM generate_series(1, 1000) g"
        ))
        .await
        .expect("create the published table and write rows");

    // 3. consume the stream to advance confirmed_flush_lsn to a known X the standby must reach.
    //    pgoutput emits BINARY output, so this is the binary getter (the text getter refuses it).
    let decoded: i64 = primary
        .query_one(
            &format!(
                "SELECT count(*) FROM pg_logical_slot_get_binary_changes(\
                   '{slot}', NULL, NULL, 'proto_version', '1', 'publication_names', '{publication}')"
            ),
            &[],
        )
        .await
        .expect("consume the failover slot to advance confirmed_flush_lsn")
        .get(0);
    assert!(
        decoded > 0,
        "the failover slot decoded no rows for the published table"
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

    // 4. the standby must actually RECEIVE the failover slot at X. Without this the promotion would
    //    only prove a slot that never crossed the wire; with it, survival after promote is the real
    //    H5 claim.
    pair.wait_failover_slot_synced(&slot, &x)
        .await
        .expect("the failover slot never synchronized to the standby at the advanced position");

    // 5. remember the pre-promote timeline (a scalar state read), then a REAL promotion.
    let tli_before = pair
        .standby_received_tli()
        .await
        .expect("read the standby's received timeline before promote");
    pair.promote().await.expect("promote the standby");

    // 6. the NEW primary (the promoted standby, same DSN) must still hold the failover slot, usable,
    //    at or past the position we confirmed on the old primary.
    let new_primary = pair.standby().await.expect("connect the new primary");
    let row = new_primary
        .query_opt(
            "SELECT failover, confirmed_flush_lsn >= $1::pg_lsn, coalesce(wal_status, '') \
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
        "the resumed slot's confirmed_flush_lsn is behind the position ({x}) confirmed on the old primary"
    );
    assert!(
        wal_status == "reserved" || wal_status == "extended",
        "the resumed slot's WAL is not reservable on the new primary (wal_status = {wal_status:?})"
    );

    // usable: peeking the stream is the same call a reader would make; it must not error and must
    // read as a live logical slot on the new primary.
    let peeked: i64 = new_primary
        .query_one(
            &format!(
                "SELECT count(*) FROM pg_logical_slot_peek_binary_changes(\
                   '{slot}', NULL, NULL, 'proto_version', '1', 'publication_names', '{publication}')"
            ),
            &[],
        )
        .await
        .expect("peek the resumed failover slot on the new primary")
        .get(0);
    assert!(peeked >= 0, "peek on the resumed slot returned a negative count");

    // 7. server identity (H3): the promoted node started a NEW timeline. The highest 8-hex .history
    //    file in pg_wal is the timeline id; it must be exactly one more than the pre-promote id.
    let tli_after: i64 = new_primary
        .query_one(
            "SELECT coalesce(max(('x' || substring(name, 1, 8))::bit(32)::bigint), -1) \
             FROM pg_ls_dir('pg_wal') AS t(name) \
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

    // the history file for the new timeline parses: its first whitespace field names the timeline it
    // branched FROM (tli_before) and the second is the switch-point LSN (`hex/hex`).
    let hist_file = format!("{:08X}.history", tli_after);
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
        second.contains('/')
            && second
                .chars()
                .all(|c| c.is_ascii_hexdigit() || c == '/'),
        "history file {hist_file} second field is not a switch-point LSN: {second:?}"
    );

    // best-effort cleanup: a reused pair must start clean. Ignore failures — a promoted node may
    // refuse the drop and the leg recreates the pair regardless.
    let _ = new_primary
        .query("SELECT pg_drop_replication_slot($1)", &[&slot])
        .await;
}
