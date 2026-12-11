//! PostgreSQL as a SOURCE, the failover-readiness verdict (issue #57, PR H2): `pgsrc::ha::readiness`
//! against a live primary.
//!
//! Why a live leg and not only the lib fixtures: four things `ha.rs` decides can only be answered by
//! a server. (1) The fixes it PRINTS are real statements — the leg finds the recreate fix for a slot
//! made `failover => false`, executes that text verbatim as the operator would, and watches the
//! verdict itself flip from `degraded` to `ready`; and it runs the printed `CREATE PUBLICATION` for
//! a name only a quoted identifier can name (a space, an upper-case letter, an embedded `"`), which
//! the server then holds under exactly that string. "Names the real statement" is proven by running
//! it, not by prose. (2) **Reads only**, enforced by the server rather than by this file: every
//! verdict runs on a session whose startup packet carries `default_transaction_read_only = on`
//! ([`pg::connect_named`]), so any DML the module ever grows errors out of the session and out of the
//! leg — and the verdict still has to answer, which is the assert. The server's own bookkeeping is
//! the second half: the committed count must be exactly what this file predicts and the rolled-back
//! count must be zero (a read-only session is what makes the first of those two unfakeable, and
//! `ALTER SYSTEM` is not DML, so the view this module must never touch is a view). (3) Both arms of
//! the slot-sync gate on one server: the GUC set and the slot failover-ready reads `ready`, and the
//! same server with the GUC empty reads `degraded` and prints the whole §2 pair, the standby's half
//! included. (4) The two shapes the lib fixtures can only imitate: the primary renders `synced` false
//! even for a perfect configuration (docs 17 §52.19 — recorded, never gated), and the physical slot
//! the synchronized GUC names carries its nullable columns (`plugin`, `database`,
//! `confirmed_flush_lsn`, `wal_status`) as real nulls the row reader must survive with `try_get`.
//!
//! How the count is taken, and why it is taken that way (measured on pg17, pg18 and pg19,
//! 2026-12-11). A backend keeps its transaction counts in a pending table of its own and hands them
//! to the shared `pg_stat_database` when it exits or on the ~1 s statistics timer (and forcing that
//! hand-off is not available: `pg_stat_flush_stats()` is no function on these majors), so a session
//! never sees its own delta and the reading is done from outside, after the backend is gone:
//! [`wait_gone`] watches `pg_stat_activity`, and the
//! flush happens in that same exit callback (`pgstat_shutdown_hook` reports before it destroys the
//! session's entry), so once the row is gone the numbers are there. Nothing waits on a window: the
//! leg *predicts* the number instead, because it can. The counted database is one this leg created
//! and owns alone (`pg::new_pg_db`, nothing else ever commits there), and every session that writes
//! into it is written in this file and accounted for:
//!
//! - the `CREATE SCHEMA` `pg::new_pg_db` runs there ([`TX_PER_NEW_DB`]), on a session long gone;
//! - the fixture's statements, one simple query apiece ([`TX_PER_SIMPLE_QUERY`] × `setup.len()`);
//! - a session that connects with the verdict's startup packet and leaves: **0**, which the leg
//!   asserts rather than assumes — and which is why those settings ride in the startup packet and not
//!   in `SET` statements ([`pg::connect_named`]);
//! - the verdict: [`ha::read_statement_count`] reads, two round trips each ([`TX_PER_READ`]).
//!
//! [`counted`] waits, through the shared 50 ms helper, for the predicted total, and the assert that
//! reads it is the exact one: one statement more or less anywhere, or one rolled-back transaction,
//! turns the leg red with the server's own numbers in the message.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`
//! (first entry) and `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always sets)
//! turns a missing server into a failure instead of a printed SKIP. Everything is named per run and
//! torn down before the asserts — the slots, the publications, the table, the database, and the one
//! server-global write (the `synchronized_standby_slots` fixture is `ALTER SYSTEM RESET`), so the
//! shared servers are found as CI started them.
//!
//! One `#[tokio::test]` and nothing else in this binary: the count is exact, and an exact count does
//! not survive a sibling test committing in the same database.

mod common;

use common::pg;
use common::wait_until;
use lazyview::pgsrc::ha::{self, Platform, Verdict};
use std::time::Duration;
use tokio_postgres::Client;

/// What one simple query costs the counted database: PostgreSQL closes an implicit transaction at
/// the end of every one, so one statement per `batch_execute` is one `xact_commit` (measured on
/// pg17, pg18 and pg19). This and [`ha::read_statement_count`] are what let the leg predict the
/// server's counters instead of watching them for a window to settle.
const TX_PER_SIMPLE_QUERY: i64 = 1;

/// What [`pg::new_pg_db`] costs the database it makes: its one `CREATE SCHEMA`, on a session that
/// has already exited by the time the leg reads the counters (tests/common/pg.rs).
const TX_PER_NEW_DB: i64 = TX_PER_SIMPLE_QUERY;

/// How many committed transactions one parameterized statement costs on the wire: the driver
/// prepares it (`Parse`/`Describe`/`Sync`) and then executes it (`Bind`/`Execute`/`Sync`), and in
/// autocommit PostgreSQL closes an implicit transaction after each of those round trips — measured on
/// pg17, pg18 and pg19: the five reads this module issues are ten commits. A sixth statement of any
/// kind would add two more, and a write would abort the session outright (and move `xact_rollback`,
/// which is asserted to stay at zero).
const TX_PER_READ: i64 = 2;

/// The bound every wait in this file puts on the server, through the shared 50 ms helper. None of
/// them is expected to use it: an exited backend's counts are visible as soon as its
/// `pg_stat_activity` row is gone (module header), and `pg_reload_conf` answers in milliseconds. The
/// bound is there so a server that never answers fails the leg instead of hanging it.
const BOUND: Duration = Duration::from_secs(30);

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

/// Waits, bounded and through the shared 50 ms helper, until the counted database has reached the
/// number of committed transactions this leg predicts for it, and hands back the last read. The
/// counters only ever rise, so "at least `want`" is the condition a wait can wait for (it is also
/// what absorbs a flush that lands after the `pg_stat_activity` row is gone) and the assert that
/// reads the returned pair is the exact one. A `want` that never arrives is a lie in the module or in
/// this file's accounting, and the caller's assert says so with the server's own numbers rather than
/// with a timeout.
async fn counted(on: &Client, db: &str, want: i64, what: &str) -> (i64, i64) {
    let last = std::cell::Cell::new((0_i64, 0_i64));
    let (on, db) = (on, db.to_string());
    // The helper's own timeout is deliberately not the failure: fall through to the caller's assert.
    let _ = wait_until(what, BOUND, || {
        let (on, db) = (on, db.clone());
        let last = &last;
        async move {
            let got = counters(on, &db).await;
            last.set(got);
            Ok(got.0 >= want)
        }
    })
    .await;
    last.into_inner()
}

/// Waits, bounded, until the backend that connected under `app` is gone: leaving is the event that
/// publishes its counts, and the counting reads them right after (module header).
async fn wait_gone(on: &Client, app: &str) {
    let (on, app) = (on, app.to_string());
    wait_until(&format!("the session `{app}` to leave"), BOUND, || {
        let (on, app) = (on, app.clone());
        async move {
            let n: i64 = on
                .query_one(
                    "SELECT COUNT(*) FROM pg_catalog.pg_stat_activity WHERE application_name = $1",
                    &[&app],
                )
                .await
                .expect("pg_stat_activity")
                .get(0);
            Ok(n == 0)
        }
    })
    .await
    .expect("a session this leg opened never left");
}

/// Waits, bounded, until the running postmaster reports `name` = `want`. `ALTER SYSTEM` only writes
/// `postgresql.auto.conf` and `pg_reload_conf()` only posts SIGHUP, so the value the verdict reads
/// arrives some time later; without this the verdict after the reset would be `ready` or `degraded`
/// depending on a race.
async fn wait_guc(client: &Client, name: &str, want: &str) {
    let (client, name, want) = (client, name.to_string(), want.to_string());
    wait_until(&format!("`{name}` to read `{want}`"), BOUND, || {
        let (client, name, want) = (client, name.clone(), want.clone());
        async move {
            let got: String = client
                .query_one("SELECT current_setting($1)", &[&name])
                .await
                .expect("current_setting")
                .get(0);
            Ok(got == want)
        }
    })
    .await
    .expect("the postmaster never re-read its configuration");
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

/// One verdict, on a session of its own that the server keeps read-only ([`pg::connect_named`]): the
/// module's answer has to come back from a session where a write is an error, and every verdict gets
/// that guarantee, not only the counted one. The session lives exactly as long as one verdict.
async fn verdict(dsn: &str, app: &str, slot: &str, publication: &str, major: u32) -> ha::Readiness {
    let session = pg::connect_named(dsn, app, true)
        .await
        .expect("a read-only session on the fixture database");
    let r = ha::readiness(&session, slot, publication, major)
        .await
        .unwrap_or_else(|e| {
            panic!(
                "readiness is a read: it answers from a read-only session, it does not fail: {e:#}"
            )
        });
    drop(session);
    r
}

/// The one live leg.
#[tokio::test]
async fn pgsrc_ha_readiness_prints_the_real_statement() {
    const TEST: &str = "pgsrc_ha_readiness_prints_the_real_statement";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let server = &servers[0];
    // The operator's session, on the server's own database: `ALTER SYSTEM`, the reload and the
    // teardown of the fixture database run here, so it never commits into the counted database.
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

    // A database this leg owns alone (the harness registers it for `drop_dbs`), because the count is
    // only exact where every transaction in it was written here. Names per run: the slots and the GUC
    // are cluster-wide on a server the smoke, the transport and the slot legs share.
    let db = pg::new_pg_db(server, "ha")
        .await
        .expect("a database of our own for the counting");
    let sfx: u32 = rand::random();
    let table = format!("{}.items", db.schema);
    let publication = format!("lv_items_pub_{sfx}");
    let slot = format!("lv_items_eu_{sfx}");
    let phys = format!("lv_items_phys_{sfx}");
    assert!(phys.len() <= 63, "{phys}");
    // A publication name only a quoted identifier can name — a space, an upper-case letter and an
    // embedded `"` — for the arm that runs the printed `CREATE PUBLICATION`. A name is an identifier
    // here too, so the same 63-byte ceiling applies, and this one is well under it.
    let quoted_pub = format!("Lv Items \"Pub_{sfx}");
    assert!(quoted_pub.len() <= 63, "{quoted_pub}");

    // --- the fixture, played by the operator (lazyview itself never writes) ---
    // One statement per simple query rather than one batched `batch_execute`, because the number the
    // leg predicts is `setup.len()` transactions: a batch would fold five statements into one
    // transaction whose count nobody could read off the source.
    let setup: Vec<String> = vec![
        format!("CREATE TABLE {table}(id int primary key, v text)"),
        format!("ALTER TABLE {table} REPLICA IDENTITY FULL"),
        format!(
            "CREATE PUBLICATION {publication} FOR TABLE {table} \
             WITH (publish = 'insert,update,delete')"
        ),
        // The plain create an operator makes when they never heard of the HA flag: only `temporary`
        // is named, so `failover` stays at its `false` default. Naming the two-phase argument is not
        // available — pg17, pg18 and pg19 all answer `two_phase => false` with "function … does not
        // exist" (its real name on these majors is `twophase`, the trap slot.rs's `CREATE_SQL`
        // documents, which is why lazyview names `temporary` and `failover` and leaves the rest at
        // defaults).
        format!(
            "SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput', temporary => false)"
        ),
        format!("SELECT pg_create_physical_replication_slot('{phys}')"),
    ];
    let setup_app = format!("lvsrc_ha_setup_{sfx}");
    let op = pg::connect_named(&db.dsn, &setup_app, false)
        .await
        .expect("operator session on the fixture database");
    if let Some(err) = runs(&op, &setup).await {
        panic!("the fixture is not a legal source: {err}");
    }
    drop(op);
    wait_gone(&admin, &setup_app).await;
    let want = TX_PER_NEW_DB + TX_PER_SIMPLE_QUERY * setup.len() as i64;
    let after_setup = counted(&admin, &db.schema, want, "the fixture's statements").await;

    // The primary's half of the §2 recipe, on `admin`: `ALTER SYSTEM` writes only
    // `postgresql.auto.conf` and `pg_reload_conf()` only posts SIGHUP, so both are followed by the
    // bounded [`wait_guc`] — the verdict must read the GUC the fixture set, not whichever side of the
    // reload it lands on. Both statements are booked in the server's own database, never in the
    // counted one.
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

    // --- the count: a control session of the verdict's shape, then the verdict itself ---
    // The control is the honest half of the arithmetic: same connection, same startup packet, no
    // verdict, and the number must not move. That is true only because the two settings ride in the
    // startup packet — `SET`s at session start would be transactions of their own (module header) —
    // and the leg asserts it rather than trusting it.
    let control_app = format!("lvsrc_ha_control_{sfx}");
    drop(
        pg::connect_named(&db.dsn, &control_app, true)
            .await
            .expect("control session on the fixture database"),
    );
    wait_gone(&admin, &control_app).await;
    let after_control = counted(&admin, &db.schema, want, "a session that costs nothing").await;

    // The verdict, on a session the server keeps read-only from its first statement: a write would
    // have failed the call, not an assert, and the call answering at all is part of the proof.
    let verdict_app = format!("lvsrc_ha_verdict_{sfx}");
    let session = pg::connect_named(&db.dsn, &verdict_app, true)
        .await
        .expect("the verdict's read-only session");
    let v1 = ha::readiness(&session, &slot, &publication, major)
        .await
        .expect("readiness is a read: it answers from a read-only session, it does not fail");
    drop(session);
    wait_gone(&admin, &verdict_app).await;
    let reads = TX_PER_READ * ha::read_statement_count() as i64;
    let after_verdict = counted(&admin, &db.schema, want + reads, "the verdict's reads").await;

    // --- the operator runs the printed recreate fix, VERBATIM ---
    // The text `v1.fixes` carried is cut out and executed as-is: if the module ever prints a
    // statement that is not real, this is where CI says so. The repairs ride the operator's own
    // (writable) session; the counting is over, so nothing reads a counter after this.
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
    let op = pg::connect_named(&db.dsn, &format!("lvsrc_ha_operator_{sfx}"), false)
        .await
        .expect("the operator's session for the repairs");
    if let Some(err) = runs(&op, &[format!("SELECT pg_drop_replication_slot('{slot}')")]).await {
        panic!("the operator could not drop the slot: {err}");
    }
    op.batch_execute(stmt).await.unwrap_or_else(|e| {
        panic!("the printed recreate fix is not a real statement: {e}\n{stmt}")
    });
    let v2 = verdict(
        &db.dsn,
        &format!("lvsrc_ha_v2_{sfx}"),
        &slot,
        &publication,
        major,
    )
    .await;

    // --- the other arm of the slot-sync gate, on the same server ---
    // With the primary's GUC empty the verdict must print the whole §2 pair — the standby's half this
    // session cannot reach included — and name the empty GUC as the reason. The reset is the
    // teardown's own statement, run here first.
    admin
        .batch_execute("ALTER SYSTEM RESET synchronized_standby_slots")
        .await
        .expect("empty the primary's half of the pair");
    admin
        .batch_execute("SELECT pg_reload_conf()")
        .await
        .expect("ask the postmaster to re-read its configuration");
    wait_guc(&admin, "synchronized_standby_slots", "").await;
    let v3 = verdict(
        &db.dsn,
        &format!("lvsrc_ha_v3_{sfx}"),
        &slot,
        &publication,
        major,
    )
    .await;

    // --- the printed `CREATE PUBLICATION`, run: the operator's own name survives the quoting ---
    // The lib test pins the text; this proves the text is a statement. The name needs quoting, so an
    // unquoted print would be a syntax error right here instead of quietly naming something else.
    // Everything runs as printed except the plan's `FOR TABLE …` placeholder, which the leg fills
    // with its own table the way an operator would fill it with theirs.
    let v_pub = verdict(
        &db.dsn,
        &format!("lvsrc_ha_pub_{sfx}"),
        &slot,
        &quoted_pub,
        major,
    )
    .await;
    assert_eq!(
        v_pub.facts.publication_tables, 0,
        "the leg's second publication must not exist yet: {quoted_pub}"
    );
    let pub_fix = v_pub
        .fixes
        .iter()
        .find(|f| f.starts_with("CREATE PUBLICATION "))
        .expect("a missing publication prints its own create statement");
    let head = pub_fix
        .split(" FOR TABLE ")
        .next()
        .expect("the printed create carries the FOR TABLE placeholder");
    assert_eq!(
        head,
        format!("CREATE PUBLICATION \"{}\"", quoted_pub.replace('"', "\"\"")),
        "the printed name is not one quoted identifier: {pub_fix}"
    );
    let stmt = format!("{head} FOR TABLE {table}");
    op.batch_execute(&stmt).await.unwrap_or_else(|e| {
        panic!("the printed CREATE PUBLICATION is not a real statement: {e}\n{stmt}")
    });
    let stored: i64 = op
        .query_one(
            "SELECT COUNT(*) FROM pg_catalog.pg_publication WHERE pubname::text = $1",
            &[&quoted_pub],
        )
        .await
        .expect("pg_publication")
        .get(0);
    assert_eq!(
        stored, 1,
        "the printed statement did not create the publication under the name it printed: {quoted_pub}"
    );
    let v_pub2 = verdict(
        &db.dsn,
        &format!("lvsrc_ha_pub2_{sfx}"),
        &slot,
        &quoted_pub,
        major,
    )
    .await;
    assert_eq!(
        v_pub2.facts.publication_tables, 1,
        "the quoted publication publishes the table this leg created"
    );

    // --- teardown before the asserts: nothing is left on the shared servers if an assert fails ---
    if let Some(err) = runs(
        &op,
        &[
            format!("SELECT pg_drop_replication_slot('{slot}')"),
            format!("SELECT pg_drop_replication_slot('{phys}')"),
            format!("DROP PUBLICATION IF EXISTS {publication}"),
            // The second publication is dropped from the very text the module printed, the way the
            // operator who created it from that text would drop it.
            format!(
                "DROP PUBLICATION IF EXISTS {}",
                head.strip_prefix("CREATE PUBLICATION ")
                    .expect("the printed create starts with the statement")
            ),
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
    // (1) Reads only, from the server's own bookkeeping, as the exact arithmetic of this file: the
    // database's own `CREATE SCHEMA`, the fixture's statements, nothing for a session that only
    // connected, and the verdict's reads — with nothing rolled back at any point. A write `readiness`
    // ever grew could not hide here anyway: its session was read-only from the startup packet, so the
    // server would have refused it and the call itself would have failed.
    assert_eq!(
        after_setup,
        (want, 0),
        "the counted database does not hold exactly the {} transactions this leg wrote into it \
         ({} fixture statements plus the database's own CREATE SCHEMA), and nothing else ever \
         commits here",
        want,
        setup.len(),
    );
    assert_eq!(
        after_control,
        (want, 0),
        "a read-only session that ran no verdict cost the counted database {} committed \
         transactions of its own: the session setup is a statement again, and the verdict's number \
         below would no longer be the verdict's own",
        after_control.0 - want,
    );
    assert_eq!(
        after_verdict,
        (want + reads, 0),
        "the verdict's session committed {} transactions of its own, not the {} reads × \
         {TX_PER_READ} round trips this module claims ({} of the total are the fixture's, and \
         nothing may roll back)",
        after_verdict.0 - want,
        ha::read_statement_count(),
        want,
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
