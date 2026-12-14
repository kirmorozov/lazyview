//! PostgreSQL as a SOURCE, the slot leg (issue #57, PR S2c): the lifecycle of the replication slot
//! itself, live.
//!
//! Why these tests and not only the lib tests: `src/pgsrc/slot.rs` decides five things that only a
//! server can answer for — that the name `slot_name` builds is stored verbatim (so the walsender
//! command and the SQL function mean one slot, not two), that a slot made through
//! `pg_create_logical_replication_slot` really is `failover = true` in `pg_replication_slots` (the
//! owner's HA fold: a slot that is not failover-ready is lost on a promotion, and the flag is the
//! only evidence there is), that `restart_lsn`/`confirmed_flush_lsn` come back through our LSN
//! parser as the numbers they are, that dropping one actually removes it, and that a row of
//! `pg_replication_slots` matching our name but not our **kind** (physical, another plugin,
//! another database) is refused at the read rather than read as ours. A lib test can pin
//! the statements; only the server pins the effect. The failover half is what the CI grid runs on
//! each major the source floor keeps (pg17, pg18, pg19): the option exists from 17, so there is no
//! older-major leg to run and no branch to cover.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`
//! (first entry) and `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always
//! sets) turns a missing server into a failure instead of a printed SKIP. Slots are named per run
//! (`lvsrc_slot*_…_<rand>`) because the server is shared with the smoke and the transport legs, and
//! everything is dropped before the asserts, so a failure leaves no slot behind retaining WAL.

mod common;

use std::time::Duration;

use anyhow::Context;
use common::pg;
use lazyview::pgsrc::slot::{cursor_text, failover_fix, parse_cursor, Slot};
use lazyview::pgsrc::transport::{Options, ReplicationStream};

/// The bound on the two server-side round trips of the walsender leg: slack, not work — the
/// statements are one query each once the server answers.
const SERVER_DEADLINE: Duration = Duration::from_secs(30);

/// The slot of one run: a name this module accepts, unique because the server is shared with the
/// smoke and the transport legs that run beside this suite.
fn slot_of(prefix: &str) -> String {
    let name = format!("lvsrc_{prefix}_{}", rand::random::<u32>());
    assert!(name.len() <= 63, "{name}");
    assert!(
        name.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
        "{name}"
    );
    name
}

/// The row's lifecycle, on an ordinary (non-walsender) session: absent, created failover-ready,
/// reported with its positions, and gone after `drop` — with `drop` idempotent, because that is
/// what makes a half-finished run cleanable.
#[tokio::test]
async fn pgsrc_slot_lifecycle_create_current_drop() {
    const TEST: &str = "pgsrc_slot_lifecycle_create_current_drop";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = servers[0].base_dsn.clone();
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    // The name comes from the instance id, as the engine will get it from `Config::instance_id`.
    // Uppercase and a dash are deliberate: they are what the sanitizer exists for, and the name the
    // server stores has to be exactly the one our module produced — the SQL function takes the name
    // as text and folds nothing, while `CREATE_REPLICATION_SLOT` on the walsender takes an
    // identifier and folds it to lowercase, so verbatim storage of an already-lowercase name is the
    // only spelling under which both paths mean the same slot.
    let instance = format!("Lvsrc-Instance-{}", rand::random::<u32>());
    let slot = Slot::for_instance(admin, &instance);
    let name = slot.name().to_string();
    assert!(
        name.starts_with("lv_lvsrc_instance_"),
        "{name} from `{instance}`"
    );
    assert_eq!(
        name,
        name.to_lowercase(),
        "the name the server will be sent, verbatim"
    );

    let absent = slot
        .current()
        .await
        .expect("pg_replication_slots is readable");
    let created = slot.create().await;
    let state = slot
        .current()
        .await
        .expect("pg_replication_slots is readable");
    let twice = slot.create().await;
    // Teardown through the tested call itself: `drop` is the row's third lifecycle step, and an
    // idempotent one, so the cleanup and the assertion are the same statement.
    let dropped = slot.drop().await;
    let dropped_again = slot.drop().await;
    let after = slot
        .current()
        .await
        .expect("pg_replication_slots is readable");

    // --- asserts, after the server has been cleaned up ---
    assert!(
        absent.is_none(),
        "a name this run made is not on the server before `create`"
    );
    let consistent = created.expect("pg_create_logical_replication_slot on an ordinary session");
    assert!(
        consistent > 0,
        "the slot reports the position it starts from"
    );
    let state = state.expect("the server names the slot it just made");
    assert_eq!(state.name, name);
    assert!(
        !state.active,
        "nothing streams it: no walsender holds it open"
    );
    assert!(
        state.failover,
        "the slot lazyview creates is failover-ready from the moment it exists (17+, the floor)"
    );
    for (what, at) in [
        ("restart_lsn", state.restart_lsn),
        ("confirmed_flush_lsn", state.confirmed_flush_lsn),
    ] {
        if let Some(at) = at {
            assert!(at > 0 && at <= consistent, "{what} = {at} vs {consistent}");
        }
    }
    let e = twice.expect_err("the same name twice is an error, not a second slot");
    // The whole chain, not `e.to_string()`: `Slot::create` wraps the server's answer with
    // `.with_context`, and anyhow prints only that outermost text, so the needle — the server's
    // `replication slot "…" already exists` — is reachable only through the alternate Display.
    let words = format!("{e:#}");
    assert!(
        words.contains("already exists"),
        "the server's own words: {words}"
    );
    assert!(dropped.expect("`drop` removes the slot"));
    assert!(
        !dropped_again.expect("`drop` of a slot that is gone is not an error"),
        "a teardown can be called again on a run that got partway"
    );
    assert!(
        after.is_none(),
        "the slot is gone from pg_replication_slots"
    );
}

/// The failover half of the fold, on the session that actually streams: the walsender command
/// lazyview sends makes a `failover = true` slot, the same slot our ordinary-session read finds by
/// the same name, and the statement printed for an operator's slot that lacks it is
/// `ALTER_REPLICATION_SLOT <slot> (FAILOVER true)` on a replication connection — never a write to
/// `pg_replication_slots`, which is a view.
#[tokio::test]
async fn pgsrc_slot_is_created_failover_ready() {
    const TEST: &str = "pgsrc_slot_is_created_failover_ready";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = servers[0].base_dsn.clone();
    let admin = pg::connect(&dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let name = slot_of("slotw");
    // A publication is only needed by `START_REPLICATION`; this leg stops after the slot exists,
    // so the name is a placeholder and no table is created.
    let publication = format!("lvsrc_slotw_pub_{}", rand::random::<u32>());
    let opts = Options {
        connect_timeout: SERVER_DEADLINE,
        status_interval: Duration::from_millis(200),
    };
    let opened = ReplicationStream::open(&dsn, &name, &publication, &opts).await;
    let mut stream = match opened {
        Ok(s) => s,
        Err(e) => panic!("a walsender session for `{name}`: {e}"),
    };
    let created = stream.create_slot().await;
    // What this module's own read says about the slot the walsender made, and what the server says
    // directly: the same slot under the same name, seen from the two sessions that can reach it.
    let handle = Slot::named(admin, &name).expect("the name this module sent is usable");
    let seen = handle
        .current()
        .await
        .expect("pg_replication_slots is readable");
    let row = tokio::time::timeout(
        SERVER_DEADLINE,
        handle.client().query_opt(
            "select plugin, slot_type, active, failover from pg_replication_slots \
             where slot_name::text = $1",
            &[&name],
        ),
    )
    .await
    .expect("pg_replication_slots answers within the bound")
    .with_context(|| format!("reading pg_replication_slots for `{name}`"))
    .expect("the read works");
    // Teardown first: nothing of this test is left on a shared server when the asserts run.
    let closed = stream.close().await;
    let dropped = handle.drop().await;
    let gone = handle
        .current()
        .await
        .expect("pg_replication_slots is readable");

    // --- asserts, after the server has been cleaned up ---
    let consistent = created.expect(
        "CREATE_REPLICATION_SLOT … LOGICAL pgoutput (SNAPSHOT 'nothing', FAILOVER true) \
         on the walsender session",
    );
    assert!(consistent > 0, "the answer carries the consistent point");
    let seen = seen.expect("our read finds the slot the walsender made, by the same name");
    assert_eq!(seen.name, name);
    assert!(
        !seen.active,
        "created and not started: no walsender holds it"
    );
    assert!(seen.failover, "our reader sees the flag the server set");
    assert_eq!(
        seen.ensure_failover(),
        None,
        "a failover-ready slot needs no operator fix"
    );
    let row = row.expect("the slot the walsender just made is in pg_replication_slots");
    let plugin: String = row.get(0);
    let slot_type: String = row.get(1);
    let active: bool = row.get(2);
    let failover: bool = row.get(3);
    assert_eq!(plugin, "pgoutput", "the plugin lazyview decodes");
    assert_eq!(slot_type, "logical", "a logical slot, not a physical one");
    assert!(!active, "the server agrees: nobody is streaming it");
    assert!(
        failover,
        "the slot lazyview creates is failover-synced: a promotion does not lose the position \
         it resumed from (#RELEASE-17-LOGICAL, and 17 is the source's floor)"
    );
    closed.expect("the unstarted walsender session closes");
    assert!(
        dropped.expect("the slot this test made is dropped"),
        "`drop` reports it was there to drop"
    );
    assert!(gone.is_none(), "and it is gone from pg_replication_slots");
    // The fix lazyview prints for an operator's slot that lacks the flag is the replication
    // protocol's own command — the SQL session cannot run it, and the view cannot be written.
    let fix = failover_fix(&name);
    assert!(
        fix.contains(&format!("ALTER_REPLICATION_SLOT {name} (FAILOVER true)")),
        "{fix}"
    );
    assert!(fix.contains("on a replication connection"), "{fix}");
    assert!(
        !fix.contains("UPDATE pg_replication_slots"),
        "the view cannot be written: {fix}"
    );
    // And the position the slot was made at survives the text a `Cursor` holds for it, which is
    // what a restart resumes from.
    assert_eq!(parse_cursor(&cursor_text(consistent)).unwrap(), consistent);
}

/// A row of `pg_replication_slots` that matches our slot name is not yet OUR slot, and the
/// read says so at the read: a PHYSICAL slot of the name, a LOGICAL slot of another plugin
/// (`test_decoding`), and a logical pgoutput slot of another database are each refused with
/// one clear error naming the slot, what the server says it is, and what lazyview needs; and
/// once the collision is cleared, the same name is accepted as ours — our own slot, made by
/// our own statement, reads back unchanged. Before the kind columns joined `CURRENT_SQL` the
/// physical row was folded into a usable `SlotState` (its NULL `failover` became `false`),
/// the other rows read as ours outright, and the failure surfaced later and less clearly.
/// The refusals are the user-mistake rule: one ERROR, no retry loop, and nothing dropped or
/// changed by us — the legs below drop the foreign rows with raw statements precisely
/// because `Slot::drop` must refuse them, not touch them.
#[tokio::test]
async fn pgsrc_slot_refuses_foreign_slot_of_our_name() {
    const TEST: &str = "pgsrc_slot_refuses_foreign_slot_of_our_name";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let server = &servers[0];
    let dsn = server.base_dsn.clone();

    // Names this run made, so a foreign row of one is this leg's fixture and nobody else's.
    let phys = slot_of("slotkphys");
    let decoding = slot_of("slotkdec");
    let crossdb = slot_of("slotkdb");

    // The bound on the whole leg: slack, not work — every step below is one statement on a
    // server the suite has already booted, and the file's per-query bound above is 30 s.
    let outcome = tokio::time::timeout(SERVER_DEADLINE * 4, async {
        // (a) our own database's name, asked of the server rather than hardcoded: it is the
        //     needle the refusals must carry for "what lazyview needs".
        let admin = pg::connect(&dsn)
            .await
            .expect("admin connection to the PostgreSQL source");
        let here: String = admin
            .query_one("SELECT current_database()::text", &[])
            .await
            .expect("the server names its database")
            .try_get(0)
            .expect("current_database()::text (name cast to text, NOT NULL)");

        // (b) the foreign rows. The physical and the other-plugin slots are made on the source
        //     database by raw statements — an ordinary session, the functions, the way an
        //     operator (or a colleague's tool) makes them.
        let made_phys = admin
            .execute(
                "SELECT pg_create_physical_replication_slot($1)",
                &[&phys],
            )
            .await;
        let made_dec = admin
            .execute(
                "SELECT pg_create_logical_replication_slot($1, 'test_decoding', \
                 temporary => false)",
                &[&decoding],
            )
            .await;
        drop(admin);
        //     The cross-database slot needs a session ON its database: slots are cluster-wide
        //     in the view but belong to one database's catalog, and that is the fact this case
        //     is about. The database is this leg's own (`lvt_slotk_…`), dropped at the end.
        let other = pg::new_pg_db(server, "slotk")
            .await
            .expect("a database of our own for the other-database leg");
        let on_other = pg::connect(&other.dsn)
            .await
            .expect("a session on the other database");
        let made_db = on_other
            .execute(
                "SELECT pg_create_logical_replication_slot($1, 'pgoutput', temporary => false)",
                &[&crossdb],
            )
            .await;

        // (c) the three refusals, each on a session of its own (`Slot` owns its client) on the
        //     SOURCE database — the session lazyview's own reader would be.
        let refused_phys = {
            let c = pg::connect(&dsn).await.expect("refusal session 1");
            Slot::named(c, &phys)
                .expect("the name this run made is usable")
                .current()
                .await
        };
        let refused_dec = {
            let c = pg::connect(&dsn).await.expect("refusal session 2");
            Slot::named(c, &decoding)
                .expect("the name this run made is usable")
                .current()
                .await
        };
        let refused_db = {
            let c = pg::connect(&dsn).await.expect("refusal session 3");
            Slot::named(c, &crossdb)
                .expect("the name this run made is usable")
                .current()
                .await
        };

        // (d) teardown before asserts: the FOREIGN rows go by raw statements — `Slot::drop`
        //     runs the same read, so it refuses them by design, and the test may not ask the
        //     product to touch what the product must not touch. Each on the session that owns
        //     it. Errors are reported, not swallowed: a leaked row pins WAL on a shared server.
        let cleared_phys = {
            let c = pg::connect(&dsn).await.expect("cleanup session 1");
            c.execute("SELECT pg_drop_replication_slot($1)", &[&phys]).await
        };
        let cleared_dec = {
            let c = pg::connect(&dsn).await.expect("cleanup session 2");
            c.execute("SELECT pg_drop_replication_slot($1)", &[&decoding])
                .await
        };
        let cleared_db = on_other
            .execute("SELECT pg_drop_replication_slot($1)", &[&crossdb])
            .await;
        drop(on_other);

        // (e) the same names, now ours: made by our own `create`, read by our own `current`,
        //     removed by our own `drop`. This is "our own slot unchanged" proved on the very
        //     names the refusals just refused.
        let ours_phys = {
            let c = pg::connect(&dsn).await.expect("our-slot session 1");
            let h = Slot::named(c, &phys).expect("the name is usable");
            let made = h.create().await;
            let state = h.current().await;
            let dropped = h.drop().await;
            (made, state, dropped)
        };
        let ours_dec = {
            let c = pg::connect(&dsn).await.expect("our-slot session 2");
            let h = Slot::named(c, &decoding).expect("the name is usable");
            let made = h.create().await;
            let state = h.current().await;
            let dropped = h.drop().await;
            (made, state, dropped)
        };
        let ours_db = {
            let c = pg::connect(&dsn).await.expect("our-slot session 3");
            let h = Slot::named(c, &crossdb).expect("the name is usable");
            let made = h.create().await;
            let state = h.current().await;
            let dropped = h.drop().await;
            (made, state, dropped)
        };
        // The name of that database is the needle the third refusal must carry; take it before
        // the drop consumes the registration.
        let other_db = other.schema.clone();
        pg::drop_dbs(std::slice::from_ref(&other))
            .await
            .expect("this leg's database is dropped");

        (
            here,
            other_db,
            made_phys,
            made_dec,
            made_db,
            refused_phys,
            refused_dec,
            refused_db,
            cleared_phys,
            cleared_dec,
            cleared_db,
            ours_phys,
            ours_dec,
            ours_db,
        )
    })
    .await
    .expect("the foreign-name leg finishes within the bound");

    // --- asserts, after the server has been cleaned up ---
    let (
        here,
        other_db,
        made_phys,
        made_dec,
        made_db,
        refused_phys,
        refused_dec,
        refused_db,
        cleared_phys,
        cleared_dec,
        cleared_db,
        ours_phys,
        ours_dec,
        ours_db,
    ) = outcome;
    made_phys.expect("the fixture: a physical slot of our name exists");
    made_dec.expect("the fixture: a test_decoding slot of our name exists");
    made_db.expect("the fixture: a logical pgoutput slot of the same name exists on another database");
    for cleared in [cleared_phys, cleared_dec, cleared_db] {
        cleared.expect("every foreign row this leg made is dropped");
    }
    // The refusals: each is one Err whose message names the slot, what the server says it
    // is, and what lazyview needs (LOGICAL, pgoutput, this database). The whole chain, not
    // `to_string()`, as this file's other leg explains.
    let said = |e: anyhow::Error| format!("{e:#}");
    let needs = |words: &str, name: &str| {
        assert!(words.contains(name), "the refusal names the slot: {words}");
        assert!(words.contains("LOGICAL"), "…says the kind we need: {words}");
        assert!(
            words.contains("pgoutput"),
            "…says the plugin we need: {words}"
        );
        assert!(
            words.contains(&format!("`{here}`")),
            "…says the database we need: {words}"
        );
        assert!(
            words.contains("never changes or drops"),
            "…says we touch nothing: {words}"
        );
    };
    let words = said(refused_phys.expect_err("a PHYSICAL slot of our name is refused at the read"));
    needs(&words, &phys);
    assert!(words.contains("PHYSICAL"), "…and what the row is: {words}");
    let words = said(
        refused_dec.expect_err("a LOGICAL slot of another plugin of our name is refused at the read"),
    );
    needs(&words, &decoding);
    assert!(
        words.contains("test_decoding"),
        "…and the plugin the row has: {words}"
    );
    let words = said(
        refused_db.expect_err("a logical slot of ANOTHER database is refused at the read"),
    );
    needs(&words, &crossdb);
    assert!(
        words.contains(&format!("`{other_db}`")),
        "…and the database the row belongs to: {words}"
    );
    // Our own slot on each of the same names, unchanged: created by our statement
    // (failover-ready), read by our read, dropped by our drop.
    for (name, (made, state, dropped)) in [
        (&phys, ours_phys),
        (&decoding, ours_dec),
        (&crossdb, ours_db),
    ] {
        let consistent = made.unwrap_or_else(|e| panic!("our own slot `{name}` is accepted: {e:#}"));
        assert!(consistent > 0, "the new slot reports its position");
        let state = state
            .expect("our own kind of slot reads back without a refusal")
            .unwrap_or_else(|| panic!("the server names the slot we just made: `{name}`"));
        assert_eq!(state.name, name);
        assert!(
            state.failover,
            "the slot lazyview creates is still failover-ready (the NULL rule unchanged)"
        );
        assert!(
            dropped.expect("our own slot drops"),
            "`drop` reports `{name}` was there to drop"
        );
    }
}
