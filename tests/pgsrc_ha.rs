//! PostgreSQL as a SOURCE, the failover-readiness verdict (issue #57, PR H2): `pgsrc::ha::readiness`
//! against a live primary.
//!
//! Why a live leg and not only the lib fixtures: three things `ha.rs` decides can only be answered
//! by a server. (1) The fixes it PRINTS are real statements — the test finds the recreate fix for a
//! slot made `failover => false`, executes that text verbatim as the operator would, and watches the
//! verdict itself flip from `degraded` to `ready`. "Names the real statement" is proven by running
//! it, not by asserting on prose. (2) **Reads only**, enforced by the server rather than by this
//! file: the verdict runs on a session with `default_transaction_read_only = on`, so any DML the
//! module ever grows errors out of the session and out of the test, and `pg_stat_database` must show
//! exactly [`ha::read_statement_count`] reads (each one [`TX_PER_READ`] round trips) committed and
//! zero rolled back — which also catches the statement a read-only transaction would not refuse
//! (`ALTER SYSTEM` is not DML, and the view it must never touch is a view). (3) Both arms of the
//! slot-sync gate on one server: the GUC set and the slot failover-ready reads `ready`, and the same
//! server with the GUC empty reads `degraded` and prints the whole §2 pair, the standby's half
//! included. (4) The two shapes the lib fixtures can only imitate: the primary renders `synced` false
//! even for a perfect configuration (docs 17 §52.19 — recorded, never gated), and the physical slot
//! the synchronized GUC names carries its nullable columns (`plugin`, `database`,
//! `confirmed_flush_lsn`, `wal_status`) as real nulls the row reader must survive with `try_get`.
//!
//! How the count is taken, and why it is taken that way (measured on pg17, pg18 and pg19,
//! 2026-12-10): a backend keeps its transaction counts in a pending table of its own and hands them
//! to the shared `pg_stat_database` only when it exits or on the ~1 s statistics timer. A session
//! reading its own delta therefore sees flat 0 over five committed statements, and
//! `pg_stat_flush_stats()`, which would force the hand-off, is not a function on these majors. So:
//! the counted session connects to a database this leg owns alone (`pg::new_pg_db`, nothing else
//! commits there), it
//! disconnects before the reading (its exit is what publishes the counts), and the reader is a
//! session connected to a *different* database (`pg_stat_database` names every database, so the
//! reader's own transactions cannot land in the number it reads), polled until it stops moving. A
//! control session — same connection, same `SET`s, no verdict — pays for what a session costs by
//! itself, so what is left is exactly the verdict's statement set.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`
//! (first entry) and `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always sets)
//! turns a missing server into a failure instead of a printed SKIP. Everything is named per run and
//! torn down before the asserts — the slots, the publication, the table, the database, and the one
//! server-global write (the `synchronized_standby_slots` fixture is `ALTER SYSTEM RESET`), so the
//! shared servers are found as CI started them.
//!
//! One `#[tokio::test]` and nothing else in this binary: the count is exact, and an exact count does
//! not survive a sibling test committing in the same database.

mod common;

use common::pg;
use lazyview::pgsrc::ha::{self, Platform, Verdict};
use tokio_postgres::Client;

/// The committed / rolled-back transaction counters of database `db`, read from a session that is
/// connected somewhere else entirely: `pg_stat_database` is one shared view naming every database,
/// and the reader's own transactions must not join the number (they would be invisible to it anyway
/// — module header). No row means the database has never been accessed, so nothing has been counted.
async fn counters(on: &Client, db: &str) -> (i64, i64) {
    let db = db.to_string();
    on.query_opt(
        "SELECT xact_commit, xact_rollback FROM pg_catalog.pg_stat_database WHERE datname = $1",
        &[&db],
    )
    .await
    .expect("pg_stat_database")
    .map(|row| (row.get(0), row.get(1)))
    .unwrap_or((0, 0))
}

/// Reads [`counters`] until the number has really stopped: one statistics-flush period first (the
/// timer's granularity measured on these majors is ~1 s), then three equal reads a third of a second
/// apart. By then the counted session's exit has reached the shared store, and nothing else commits
/// in this database. Bounded, because a number that never settles has to fail the assert that reads
/// it rather than spin here.
async fn settled(on: &Client, db: &str) -> (i64, i64) {
    tokio::time::sleep(std::time::Duration::from_millis(1500)).await;
    let mut prev = counters(on, db).await;
    let mut stable = 1;
    for _ in 0..60 {
        tokio::time::sleep(std::time::Duration::from_millis(350)).await;
        let next = counters(on, db).await;
        if next == prev {
            stable += 1;
            if stable >= 3 {
                return next;
            }
        } else {
            stable = 1;
            prev = next;
        }
    }
    prev
}

/// Waits, bounded, until the backend that called [`read_only_session`] under `app` is gone: leaving
/// is the event that publishes its counts, and the asserts read them right after.
async fn wait_gone(on: &Client, app: &str) {
    let app = app.to_string();
    for _ in 0..250 {
        let n: i64 = on
            .query_one(
                "SELECT COUNT(*) FROM pg_catalog.pg_stat_activity WHERE application_name = $1",
                &[&app],
            )
            .await
            .expect("pg_stat_activity")
            .get(0);
        if n == 0 {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }
}

/// A session on `db` of the kind the count is taken over: named so its exit can be watched, and
/// read-only so the server itself refuses any write `readiness` might ever grow. The control session
/// and the verdict's session are made by this one function, which is what makes subtracting the
/// control's number honest.
async fn read_only_session(dsn: &str, app: &str) -> Client {
    let client = pg::connect(dsn)
        .await
        .expect("session on the fixture database");
    client
        .batch_execute(&format!(
            "SET application_name = '{app}'; SET default_transaction_read_only = on"
        ))
        .await
        .expect("name the session and make it read-only");
    client
}

/// Runs each statement as its own simple query and reports the first failure only after all of them
/// were attempted. Two reasons this is not one `batch_execute`: the server refuses `ALTER SYSTEM`
/// inside a transaction block (and a multi-statement simple query IS one), and the teardown must not
/// skip the cleanup of the rest because one statement failed — a slot left behind retains WAL on a
/// server the whole suite shares.
async fn runs(client: &Client, stmts: &[String]) -> Option<String> {
    let mut first = None;
    for stmt in stmts {
        if let Err(e) = client.batch_execute(stmt).await {
            first = first.or_else(|| Some(format!("{stmt}: {e}")));
        }
    }
    first
}

/// Waits, bounded, until the running postmaster reports `name` = `want`. `ALTER SYSTEM` only writes
/// `postgresql.auto.conf` and `pg_reload_conf()` only posts SIGHUP, so the value the verdict reads
/// arrives some time later; without this the second verdict would be `ready` or `degraded` depending
/// on a race. 200 × 50 ms, then the asserts report what the server says.
async fn wait_guc(client: &Client, name: &str, want: &str) {
    let name = name.to_string();
    for _ in 0..200 {
        let got: String = client
            .query_one("SELECT current_setting($1)", &[&name])
            .await
            .expect("current_setting")
            .get(0);
        if got == want {
            return;
        }
        tokio::time::sleep(std::time::Duration::from_millis(50)).await;
    }
}

/// How many committed transactions one parameterized statement costs on the wire: the driver
/// prepares it (`Parse`/`Describe`/`Sync`) and then executes it (`Bind`/`Execute`/`Sync`), and in
/// autocommit PostgreSQL closes an implicit transaction after each of those round trips — measured on
/// pg17, pg18 and pg19: the five reads this module issues are ten commits. The number is still the
/// verdict's own statement set, because the control session's setup cancels out of the same
/// arithmetic: a sixth statement of any kind would add two more commits, and a write would abort the
/// session outright (and move `xact_rollback`, which is asserted to stand still).
const TX_PER_READ: i64 = 2;

/// The one live leg.
#[tokio::test]
async fn pgsrc_ha_readiness_prints_the_real_statement() {
    const TEST: &str = "pgsrc_ha_readiness_prints_the_real_statement";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let server = &servers[0];
    // The operator's session, on the server's own database: `ALTER SYSTEM` and the teardown of the
    // fixture database run here, so it never commits into the counted database.
    let admin = pg::connect(&server.base_dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    // The major the server itself reports — the same number the transport's floor decides on, passed
    // to `readiness` exactly as a caller will.
    let num: i64 = admin
        .query_one("SELECT current_setting('server_version_num')::int8", &[])
        .await
        .expect("server_version_num")
        .get(0);
    let major = (num / 10000) as u32;
    assert!(major >= 17, "the source floor: {major}");

    // A database this leg owns alone (the harness registers it for `drop_dbs`), because the counted
    // delta is only exact where nothing else commits. Names per run: the slots and the GUC are
    // cluster-wide on a server the smoke, the transport and the slot legs share.
    let db = pg::new_pg_db(server, "ha")
        .await
        .expect("a database of our own for the counting");
    let sfx: u32 = rand::random();
    let table = format!("{}.items", db.schema);
    let publication = format!("lv_items_pub_{sfx}");
    let slot = format!("lv_items_eu_{sfx}");
    let phys = format!("lv_items_phys_{sfx}");
    assert!(phys.len() <= 63, "{phys}");

    // --- the fixture, played by the operator (lazyview itself never writes) ---
    let op = pg::connect(&db.dsn)
        .await
        .expect("operator session on the fixture database");
    op.batch_execute(&format!(
        "CREATE TABLE {table}(id int primary key, v text); \
         ALTER TABLE {table} REPLICA IDENTITY FULL; \
         CREATE PUBLICATION {publication} FOR TABLE {table} \
           WITH (publish = 'insert,update,delete');"
    ))
    .await
    .expect("create the source table and publication");
    // The plain create an operator makes when they never heard of the HA flag: only `temporary` is
    // named, so `failover` stays at its `false` default. Naming the two-phase argument is not
    // available — pg17, pg18 and pg19 all answer `two_phase => false` with "function … does not
    // exist" (its real name on these majors is `twophase`, the trap slot.rs's `CREATE_SQL` documents,
    // which is why lazyview names `temporary` and `failover` and leaves the rest at defaults).
    op.batch_execute(&format!(
        "SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput', temporary => false)"
    ))
    .await
    .expect("create the slot WITHOUT failover: the degraded shape under test");
    op.batch_execute(&format!(
        "SELECT pg_create_physical_replication_slot('{phys}')"
    ))
    .await
    .expect("create the physical slot the standby would stream through");
    // `ALTER SYSTEM` on the operator's own session, one statement per query (a batched one sits in a
    // transaction block the server refuses), then a reload and a bounded wait: the verdict must read
    // the GUC the fixture set, not whichever side of the reload it lands on.
    admin
        .batch_execute(&format!(
            "ALTER SYSTEM SET synchronized_standby_slots = '{phys}'"
        ))
        .await
        .expect("name it (the primary's half of the §2 recipe)");
    admin
        .batch_execute("SELECT pg_reload_conf()")
        .await
        .expect("ask the postmaster to re-read its configuration");
    wait_guc(&admin, "synchronized_standby_slots", &phys).await;

    // --- the count: a control session, then the verdict, each on its own read-only session ---
    let base = settled(&admin, &db.schema).await;
    let control_app = format!("lvsrc_ha_control_{sfx}");
    drop(read_only_session(&db.dsn, &control_app).await);
    wait_gone(&admin, &control_app).await;
    let after_control = settled(&admin, &db.schema).await;
    let control = after_control.0 - base.0;

    let verdict_app = format!("lvsrc_ha_verdict_{sfx}");
    let verdict = read_only_session(&db.dsn, &verdict_app).await;
    let v1 = ha::readiness(&verdict, &slot, &publication, major)
        .await
        .expect("readiness is a read: it answers, it does not fail");
    drop(verdict);
    wait_gone(&admin, &verdict_app).await;
    let after_verdict = settled(&admin, &db.schema).await;

    // --- the operator runs the printed recreate fix, VERBATIM ---
    // The text `v1.fixes` carried is cut out and executed as-is: if the module ever prints a
    // statement that is not real, this is where CI says so.
    let recreate = v1
        .fixes
        .iter()
        .find(|f| {
            f.contains("pg_create_logical_replication_slot") && f.contains("failover => true")
        })
        .expect("the degraded verdict carries the recreate fix")
        .clone();
    let stmt = &recreate[recreate
        .find("SELECT pg_create_logical_replication_slot")
        .expect("the fix carries the statement itself")..];
    op.batch_execute(&format!("SELECT pg_drop_replication_slot('{slot}')"))
        .await
        .expect("the operator drops the slot without the flag");
    op.batch_execute(stmt).await.unwrap_or_else(|e| {
        panic!("the printed recreate fix is not a real statement: {e}\n{stmt}")
    });
    let v2 = ha::readiness(&op, &slot, &publication, major)
        .await
        .expect("readiness again, on the repaired slot");

    // --- the other arm of the slot-sync gate, on the same server ---
    // With the primary's GUC empty the verdict must print the whole §2 pair — the standby's half this
    // session cannot reach included — and name the empty GUC as the reason. The reset is the teardown's
    // own statement, run here first. Both this verdict and `v2` ride the operator's session because the
    // counting is over; `v1`, which is the same call, already ran under `default_transaction_read_only`.
    admin
        .batch_execute("ALTER SYSTEM RESET synchronized_standby_slots")
        .await
        .expect("empty the primary's half of the pair");
    admin
        .batch_execute("SELECT pg_reload_conf()")
        .await
        .expect("ask the postmaster to re-read its configuration");
    wait_guc(&admin, "synchronized_standby_slots", "").await;
    let v3 = ha::readiness(&op, &slot, &publication, major)
        .await
        .expect("readiness with the slot-sync GUC empty");

    // --- teardown before the asserts: nothing is left on the shared servers if an assert fails ---
    if let Some(err) = runs(
        &op,
        &[
            format!("SELECT pg_drop_replication_slot('{slot}')"),
            format!("SELECT pg_drop_replication_slot('{phys}')"),
            format!("DROP PUBLICATION IF EXISTS {publication}"),
            format!("DROP TABLE IF EXISTS {table}"),
        ],
    )
    .await
    {
        panic!("cleanup left something behind on the shared server: {err}");
    }
    drop(op);
    if let Some(err) = runs(
        &admin,
        &[
            "ALTER SYSTEM RESET synchronized_standby_slots".to_string(),
            "SELECT pg_reload_conf()".to_string(),
        ],
    )
    .await
    {
        panic!("the server-global fixture is still set: {err}");
    }
    pg::drop_dbs(&[db])
        .await
        .expect("drop the database this leg owned");
    drop(admin);

    // --- asserts, after the server has been cleaned up ---
    // (1) Reads only, from the server's own bookkeeping: nothing aborted, and the committed count is
    // the statement set this module claims — the control session, which made the same connection and
    // ran the same `SET`s and no verdict, pays for the rest.
    assert_eq!(
        after_verdict.1, base.1,
        "readiness rolled a transaction back: it asked for something it should not ask"
    );
    assert_eq!(
        (after_verdict.0 - after_control.0) - control,
        TX_PER_READ * ha::read_statement_count() as i64,
        "the verdict's session committed {} transactions of its own, not the {} reads × {TX_PER_READ} \
         round trips this module claims (base {base:?}, control {control}, after the verdict \
         {after_verdict:?})",
        after_verdict.0 - after_control.0,
        ha::read_statement_count()
    );

    // (2) The facts the live server says (and the nullable columns it really leaves null).
    assert_eq!(v1.facts.platform, Platform::SelfManaged);
    assert!(
        v1.facts.system_identifier.is_some(),
        "pg_control_system answers on this role: {:?}",
        v1.facts.system_identifier_error
    );
    assert_eq!(
        v1.facts.publication_tables, 1,
        "the publication publishes the table"
    );
    let named = v1.facts.logical(&slot).expect("the named slot row");
    assert_eq!(named.failover, Some(false), "created without the flag");
    assert_eq!(named.wal_status.as_deref(), Some("reserved"));
    assert!(
        named.promote_margin.is_some(),
        "the §5.5 margin rides in the same query"
    );
    assert_eq!(
        named.synced,
        Some(false),
        "the primary renders synced false even beside a real physical slot (docs 17 §52.19) — the \
         column is recorded, never gated"
    );
    let physical = v1
        .facts
        .physical(&phys)
        .expect("the named physical slot row");
    assert!(
        physical.plugin.is_none()
            && physical.database.is_none()
            && physical.confirmed_flush_lsn.is_none(),
        "the physical row's nullable columns read as nulls, not as errors: {physical:?}"
    );
    assert_eq!(
        physical.failover,
        Some(false),
        "physical slots always read failover = false (docs 17 §52.19) — the verdict must not and \
         does not gate on it"
    );

    // (3) The verdict and its printed fixes: degraded, naming the slot; the protocol command for the
    // existing slot, the SQL recreate for the operator who would rather make a new one, and the exact
    // `ALTER SYSTEM` statements for the standby side this session cannot reach.
    assert_eq!(v1.verdict, Verdict::Degraded, "{}", v1.line);
    assert!(
        v1.reasons
            .iter()
            .any(|r| r.contains(&slot) && r.contains("not failover-ready")),
        "{:?}",
        v1.reasons
    );
    assert!(
        !v1.reasons.iter().any(|r| r.contains("synced")),
        "synced is recorded, not gated, even at false: {:?}",
        v1.reasons
    );
    let fixes = v1.fixes.join("\n");
    assert!(
        fixes.contains(&format!("ALTER_REPLICATION_SLOT {slot} (FAILOVER true)")),
        "the printed fix must name the replication protocol's own command: {fixes}"
    );
    assert!(fixes.contains("on a replication connection"), "{fixes}");
    assert!(
        !fixes.contains("UPDATE pg_replication_slots"),
        "the view cannot be written: {fixes}"
    );
    assert!(
        fixes.contains("ALTER SYSTEM SET primary_slot_name")
            && fixes.contains("hot_standby_feedback")
            && fixes.contains("dbname"),
        "the standby-side statements are printed because they cannot be read from here: {fixes}"
    );

    // (4) The printed recreate fix was executed verbatim above, and the verdict flipped: the same
    // server, the same query set, one real statement apart.
    assert_eq!(v2.verdict, Verdict::Ready, "{}", v2.line);
    assert_eq!(v2.line, "failover: ready");
    let named = v2.facts.logical(&slot).expect("the recreated slot row");
    assert_eq!(named.failover, Some(true), "the flag the printed fix set");

    // (5) The empty-GUC arm on a live server: the reason names the GUC, and the fix prints the §2 pair
    // — including the standby's half, which this session can only ever print.
    assert_eq!(v3.verdict, Verdict::Degraded, "{}", v3.line);
    assert!(
        v3.reasons
            .iter()
            .any(|r| r.contains("synchronized_standby_slots is empty")),
        "{:?}",
        v3.reasons
    );
    let pair = v3.fixes.join("\n");
    assert!(
        pair.contains("ALTER SYSTEM SET sync_replication_slots = 'on'")
            && pair.contains("ALTER SYSTEM SET synchronized_standby_slots"),
        "the §2 recipe's ALTER SYSTEM pair, named exactly: {pair}"
    );
}
