//! PostgreSQL as a SOURCE, the slot leg (issue #57, PR S2c): the lifecycle of the replication slot
//! itself, live.
//!
//! Why these tests and not only the lib tests: `src/pgsrc/slot.rs` decides four things that only a
//! server can answer for — that the name `slot_name` builds is stored verbatim (so the walsender
//! command and the SQL function mean one slot, not two), that a slot made through
//! `pg_create_logical_replication_slot` really is `failover = true` in `pg_replication_slots` (the
//! owner's HA fold: a slot that is not failover-ready is lost on a promotion, and the flag is the
//! only evidence there is), that `restart_lsn`/`confirmed_flush_lsn` come back through our LSN
//! parser as the numbers they are, and that dropping one actually removes it. A lib test can pin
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
