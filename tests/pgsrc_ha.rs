//! PostgreSQL as a SOURCE, the failover-readiness verdict (issue #57, PR H2): `pgsrc::ha::readiness`
//! against a live primary.
//!
//! Why a live leg and not only the lib fixtures: four things `ha.rs` decides can only be answered by
//! a server.
//!
//! 1. The fixes it PRINTS are real statements. The leg finds the recreate fix for a slot made
//!    `failover => false`, executes that text verbatim as the operator would, and watches the verdict
//!    itself flip from `degraded` to `ready`; and it runs the printed `CREATE PUBLICATION` for a name
//!    only a quoted identifier can name (a space, an upper-case letter, an embedded `"`), which the
//!    server then holds under exactly that string. "Names the real statement" is proven by running it,
//!    not by prose.
//! 2. **Reads only**, enforced by the server rather than by this file. Every verdict runs on a session
//!    whose startup packet carries `default_transaction_read_only = on` ([`pg::connect_named`]), so a
//!    DML the module ever grows is an error inside the call rather than a row the leg would have to
//!    notice — and the call answering anyway IS the assert. [`read_only_proof`] keeps that guarantee
//!    from going quiet: the session reports both read-only GUCs as `on` and the server refuses an
//!    INSERT of this leg's own making into its own table, while the operator's writable session is
//!    accepted for the same INSERT. So the refusal is the session's read-only-ness, and the verdict's
//!    success on such a session is a proof rather than a hope.
//! 3. Both arms of the slot-sync gate on one server: the GUC set and the slot failover-ready reads
//!    `ready`, and the same server with the GUC empty reads `degraded` and prints the whole §2 pair,
//!    the standby's half included (a session on the primary can only ever print that half).
//! 4. The two shapes the lib fixtures can only imitate: the primary renders `synced` false even for a
//!    perfect configuration (docs 17 §52.19 — recorded, never gated), and the physical slot the
//!    synchronized GUC names carries its nullable columns (`plugin`, `database`,
//!    `confirmed_flush_lsn`, `wal_status`) as real nulls the row reader must survive with `try_get`.
//!
//! No statistics, no windows, no sleeps. What the leg waits for, it waits for as a *condition with a
//! value it knows*: [`wait_guc`] waits for the postmaster to report the setting the leg itself just
//! wrote with `ALTER SYSTEM` (through the shared 50 ms helper in `tests/common`), because
//! `pg_reload_conf()` only posts a signal and the verdict would otherwise read whichever side of the
//! reload it happened to land on. Nothing here watches `pg_stat_database` settle: a committed
//! transaction count depends on the driver's session setup, on the major and on the statistics timer,
//! so a leg that asserts one has to be calibrated against a measurement — and calibration is what
//! turns a proof into tomorrow's flake (measured and ruled out on 2026-12-11: a session's
//! establishment itself is charged transactions, differently by shape, which no source file can
//! predict). "Reads only" is therefore proven the way a server can be made to testify: a session that
//! refuses writes, answering correctly ([`read_only_proof`]).
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`
//! (first entry) and `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always sets)
//! turns a missing server into a failure instead of a printed SKIP. Everything is named per run and
//! torn down before the asserts — the slots, the publications, the table, the database, and the one
//! server-global write (the `synchronized_standby_slots` fixture is `ALTER SYSTEM RESET`), so the
//! shared servers are found as CI started them.
//!
//! One `#[tokio::test]` and nothing else in this binary: the fixture writes a cluster-wide GUC, so a
//! sibling test on the same server would be racing it for `synchronized_standby_slots`.

mod common;

use common::pg;
use common::wait_until;
use lazyview::pgsrc::ha::{self, Platform, Verdict};
use std::time::Duration;
use tokio_postgres::error::SqlState;
use tokio_postgres::Client;

/// The bound every wait in this file puts on the server, through the shared 50 ms helper. It is not
/// expected to be used: `pg_reload_conf()` answers in milliseconds on an idle server. The bound is
/// there so a server that never answers fails the leg instead of hanging it.
const BOUND: Duration = Duration::from_secs(30);

/// What the server said, in the words the leg reports. `tokio_postgres::Error`'s own `Display` is a
/// kind label (`db error`) and keeps the server's message in the error's source, and in a leg whose
/// asserts ARE the evidence, "db error" is not evidence: the SQLSTATE is the server's contract and
/// the message is its prose, so both go, plus detail and hint when it bothers to send them.
fn said(e: &tokio_postgres::Error) -> String {
    match e.as_db_error() {
        Some(d) => {
            let extra = [d.detail(), d.hint()]
                .into_iter()
                .flatten()
                .map(|s| format!(" — {s}"))
                .collect::<String>();
            format!("{} {}: {}{extra}", e, d.code().code(), d.message())
        }
        None => match std::error::Error::source(e) {
            Some(src) => format!("{e}: {src}"),
            None => e.to_string(),
        },
    }
}

/// Waits, bounded, until the running postmaster reports `name` = `want`. `ALTER SYSTEM` only writes
/// `postgresql.auto.conf` and `pg_reload_conf()` only posts SIGHUP, so the value the verdict reads
/// arrives some time later; the leg knows the value it asked for, so it waits for that — never for a
/// window to pass.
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
            first = first.or_else(|| Some(format!("{stmt}: {}", said(&e))));
        }
    }
    first
}

/// Proves, from the server, that this session is the read-only session the leg claims to open: it
/// reports both read-only GUCs as `on`, and an INSERT of this leg's own making, into its own table,
/// is refused.
///
/// This is what keeps the read-only proof from going quiet. The setting arrives in the startup packet
/// ([`pg::connect_named`]), where nothing that runs afterwards can reset it and where it is in force
/// before the first statement; if it ever stopped arriving — a driver change, a refactor back to a
/// `SET`, a DSN that overrode it — the verdict would silently be running on a writable session, which
/// is the one thing this leg exists to notice. And the INSERT would then succeed, which is what this
/// says instead. The writable control lives in the setup phase, on the operator's session: the same
/// INSERT accepted there, so what refuses this one is the session's read-only-ness and not the table,
/// the role or the publication.
///
/// The aborted statement leaves no open transaction behind: in autocommit every statement is its own
/// implicit transaction, which is why [`verdict`] can run the module's reads on the same session
/// immediately after.
async fn read_only_proof(session: &Client, table: &str) {
    for guc in ["default_transaction_read_only", "transaction_read_only"] {
        let got: String = session
            .query_one(&format!("SHOW {guc}"), &[])
            .await
            .unwrap_or_else(|e| panic!("the session cannot report {guc}: {}", said(&e)))
            .get(0);
        assert_eq!(
            got, "on",
            "the verdict's session does not run read-only ({guc} = {got})"
        );
    }
    let stmt =
        format!("INSERT INTO {table}(id, v) VALUES (1, 'a write the module must never attempt')");
    // The refusal has to be the read-only rule rather than a typo or a permission, or the leg would
    // pass for the wrong reason. `25006 read_only_sql_transaction` is what PostgreSQL raises for
    // `cannot execute INSERT in a read-only transaction`; the code is asserted rather than the
    // sentence, because the code is the server's contract and the sentence is its prose. A syntax
    // error, a missing table or a missing grant would refuse the write just as loudly, and the leg
    // would go on believing it had proven something it had not.
    let err = match session.batch_execute(&stmt).await {
        Ok(()) => panic!(
            "the verdict's session accepted a write, so the verdict below proves nothing: {stmt}"
        ),
        Err(e) => e,
    };
    let db = err.as_db_error().unwrap_or_else(|| {
        panic!(
            "the write was refused by something other than the server, so the leg's guarantee is \
             unproven: {}: {stmt}",
            said(&err)
        )
    });
    assert_eq!(
        db.code(),
        &SqlState::READ_ONLY_SQL_TRANSACTION,
        "the write was refused, but not by the read-only rule ({} {}), so the leg's guarantee is \
         something else and the verdict's success proves less than it seems: {stmt}",
        db.code().code(),
        db.message(),
    );
}

/// One verdict, on a session of its own that the server keeps read-only ([`pg::connect_named`]) and
/// whose read-only-ness this file checks before asking ([`read_only_proof`]): every verdict gets the
/// guarantee, not only the first one. The session lives exactly as long as one verdict.
async fn verdict(
    dsn: &str,
    app: &str,
    slot: &str,
    publication: &str,
    major: u32,
    table: &str,
) -> ha::Readiness {
    let session = pg::connect_named(dsn, app, true)
        .await
        .expect("a read-only session on the fixture database");
    read_only_proof(&session, table).await;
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
    // teardown of the fixture database run here.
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

    // A database this leg owns alone (the harness registers it for `drop_dbs`). Names per run: the
    // slots and the GUC are cluster-wide on a server the smoke, the transport and the slot legs share.
    let db = pg::new_pg_db(server, "ha")
        .await
        .expect("a database of our own for the fixture");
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
    let op = pg::connect_named(&db.dsn, &format!("lvsrc_ha_operator_{sfx}"), false)
        .await
        .expect("the operator's (writable) session on the fixture database");
    if let Some(err) = runs(&op, &setup).await {
        panic!("the fixture is not a legal source: {err}");
    }
    // The writable control for [`read_only_proof`]: the same INSERT, on a session the server does not
    // keep read-only, is accepted. What refuses the verdict's session is therefore that session.
    op.batch_execute(&format!(
        "INSERT INTO {table}(id, v) VALUES (1, 'the writable control for the read-only proof')"
    ))
    .await
    .expect("the operator's writable session accepts the write the verdict's session must refuse");

    // The primary's half of the §2 recipe, on `admin`: `ALTER SYSTEM` writes only
    // `postgresql.auto.conf` and `pg_reload_conf()` only posts SIGHUP, so both are followed by the
    // bounded [`wait_guc`] — the verdict must read the GUC the fixture set, not whichever side of the
    // reload it lands on.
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

    // --- the verdict, on a session the server keeps read-only from its first statement ---
    // A write would have failed the call, not an assert — and the call answering at all is part of the
    // proof, which [`read_only_proof`] first makes sure is a real guarantee.
    let v1 = verdict(
        &db.dsn,
        &format!("lvsrc_ha_v1_{sfx}"),
        &slot,
        &publication,
        major,
        &table,
    )
    .await;

    // --- the operator runs the printed recreate fix, VERBATIM ---
    // The text `v1.fixes` carried is cut out and executed as-is: if the module ever prints a
    // statement that is not real, this is where CI says so. The repairs ride the operator's own
    // (writable) session.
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
    if let Some(err) = runs(&op, &[format!("SELECT pg_drop_replication_slot('{slot}')")]).await {
        panic!("the operator could not drop the slot: {err}");
    }
    op.batch_execute(stmt).await.unwrap_or_else(|e| {
        panic!(
            "the printed recreate fix is not a real statement: {}\n{stmt}",
            said(&e)
        )
    });
    let v2 = verdict(
        &db.dsn,
        &format!("lvsrc_ha_v2_{sfx}"),
        &slot,
        &publication,
        major,
        &table,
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
        &table,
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
        &table,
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
        panic!(
            "the printed CREATE PUBLICATION is not a real statement: {}\n{stmt}",
            said(&e)
        )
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
        &table,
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
    // (1) The facts the live server says (and the nullable columns it really leaves null).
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

    // (2) The verdict and its printed fixes: degraded, naming the slot; the protocol command for the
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

    // (3) The printed recreate fix was executed verbatim above, and the verdict flipped: the same
    // server, the same query set, one real statement apart.
    assert_eq!(v2.verdict, Verdict::Ready, "{}", v2.line);
    assert_eq!(v2.line, "failover: ready");
    let named = v2.facts.logical(&slot).expect("the recreated slot row");
    assert_eq!(named.failover, Some(true), "the flag the printed fix set");

    // (4) The empty-GUC arm on a live server: the reason names the GUC, and the fix prints the §2 pair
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
