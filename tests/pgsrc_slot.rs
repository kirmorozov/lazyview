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
use lazyview::pgsrc::slot::{cursor_text, failover_fix, parse_cursor, Slot, SlotState};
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

// ---------------------------------------------------------------------------------------------
// The kind check, live: a row of `pg_replication_slots` that matches our slot name is not yet
// OUR slot. Three legs, one per foreign shape — a PHYSICAL slot of the name, a LOGICAL slot of
// another plugin (`test_decoding`), and a logical pgoutput slot of another database — each
// refused at [`Slot::current`]'s own read with one clear error (the user-mistake rule: one
// ERROR, no retry loop, nothing dropped by us), and each name then re-read as ours once the
// collision is cleared, our own slot unchanged. Three separate tests because "red on main for
// each" means each refuses on its own: on main every one of these reads returns `Ok` and each
// leg's `expect_err` is its own failure.
// ---------------------------------------------------------------------------------------------

/// The name of the database the DSN connects to, asked of the server: the refusal's "what
/// lazyview needs" half must carry the database the run actually streams, not a hardcoded one.
async fn this_database(dsn: &str) -> String {
    let c = pg::connect(dsn)
        .await
        .expect("a session to ask the server its own database");
    c.query_one("SELECT current_database()::text", &[])
        .await
        .expect("the server names its database")
        .try_get(0)
        .expect("current_database()::text (name cast to text, NOT NULL)")
}

/// Reads `name` exactly the way the reader does: our own [`Slot::current`] on a fresh session
/// on the source database. The result is returned, never unwrapped here — every leg finishes
/// its server cleanup before the first assert, so a failed leg leaves no slot behind.
async fn read_as_ours(dsn: &str, name: &str) -> anyhow::Result<Option<SlotState>> {
    let c = pg::connect(dsn)
        .await
        .context("opening the session of the slot read")?;
    Slot::named(c, name)?.current().await
}

/// Our own `create` on `name`, on a session of its own. Returned, not unwrapped.
async fn ours_create(dsn: &str, name: &str) -> anyhow::Result<u64> {
    let c = pg::connect(dsn)
        .await
        .context("opening the session of the slot create")?;
    Slot::named(c, name)?.create().await
}

/// Our own `drop` on `name`, on a session of its own. Returned, not unwrapped.
async fn ours_drop(dsn: &str, name: &str) -> anyhow::Result<bool> {
    let c = pg::connect(dsn)
        .await
        .context("opening the session of the slot drop")?;
    Slot::named(c, name)?.drop().await
}

/// Removes `name` through the raw server function — deliberately **not** `Slot::drop`: a
/// foreign row must be refused by the product, so the test may not ask the product to touch
/// what the product must not touch.
async fn drop_raw(dsn: &str, name: &str) -> anyhow::Result<()> {
    let c = pg::connect(dsn)
        .await
        .context("opening the cleanup session")?;
    c.execute("SELECT pg_drop_replication_slot($1)", &[&name])
        .await
        .with_context(|| format!("pg_drop_replication_slot `{name}`"))?;
    Ok(())
}

/// Whether `name` is a row of `pg_replication_slots` right now, asked of the server **raw** —
/// deliberately **not** through [`Slot::current`], which refuses a foreign row and so could never
/// report that such a row is still there. This is the "the product left the foreign slot alone"
/// half of the drop test: the only way to prove `Slot::drop` did not remove what it must not touch
/// is to look past the product, straight at the catalog.
async fn foreign_exists(dsn: &str, name: &str) -> bool {
    let c = pg::connect(dsn)
        .await
        .expect("a session to check the foreign slot survived the drop attempt");
    c.query_opt(
        "SELECT 1 FROM pg_catalog.pg_replication_slots WHERE slot_name::text = $1",
        &[&name],
    )
    .await
    .expect("pg_replication_slots is readable")
    .is_some()
}

/// What every refusal must carry in its ONE message: the slot's name, and what lazyview
/// needs (LOGICAL, `pgoutput`, this database), plus the promise that we touch nothing. What
/// the row IS is case-specific and asserted by each leg beside this.
fn assert_refusal(words: &str, name: &str, here: &str) {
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
}

/// Our own slot, on a name the refusal has just refused: made by our own statement, read by
/// our own read, removed by our own drop — the "our own slot unchanged" half, shared by the
/// three legs and run after each foreign row is gone.
async fn assert_ours_unchanged(
    name: &str,
    made: anyhow::Result<u64>,
    state: anyhow::Result<Option<SlotState>>,
    dropped: anyhow::Result<bool>,
) {
    let consistent = made.unwrap_or_else(|e| panic!("our own slot `{name}` is accepted: {e:#}"));
    assert!(consistent > 0, "the new slot reports its position");
    let state = state
        .unwrap_or_else(|e| panic!("our kind of row reads back without a refusal: {e:#}"))
        .unwrap_or_else(|| panic!("the server names the slot we just made: `{name}`"));
    assert_eq!(state.name, name);
    assert!(
        state.failover,
        "the slot lazyview creates is still failover-ready (the failover NULL rule unchanged)"
    );
    assert!(
        dropped.expect("our own slot drops"),
        "`drop` reports `{name}` was there to drop"
    );
}

/// A PHYSICAL slot wearing our name — the case the #689 comment names, where the row's NULL
/// `failover` used to be folded into a usable `SlotState` (`None` -> `false`) and read as
/// ours. The refusal fires at the read; the same name then reads as ours once the physical
/// row is dropped (by raw statement: `Slot::drop` must refuse that row, not remove it).
#[tokio::test]
async fn pgsrc_slot_refuses_physical_slot_of_our_name() {
    const TEST: &str = "pgsrc_slot_refuses_physical_slot_of_our_name";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = servers[0].base_dsn.clone();
    let name = slot_of("slotkphys");

    // Every server round trip first, teardown before any assert: the server is shared.
    let out = tokio::time::timeout(4 * SERVER_DEADLINE, async {
        let here = this_database(&dsn).await;
        let made = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session for the physical fixture");
            c.execute("SELECT pg_create_physical_replication_slot($1)", &[&name])
                .await
        };
        let refused = read_as_ours(&dsn, &name).await;
        let cleared = drop_raw(&dsn, &name).await;
        let ours_made = ours_create(&dsn, &name).await;
        let ours_state = read_as_ours(&dsn, &name).await;
        let ours_dropped = ours_drop(&dsn, &name).await;
        (
            here,
            made,
            refused,
            cleared,
            ours_made,
            ours_state,
            ours_dropped,
        )
    })
    .await
    .expect("the physical-name leg finishes within the bound");
    let (here, made, refused, cleared, ours_made, ours_state, ours_dropped) = out;

    made.expect("the fixture: a PHYSICAL slot of our name exists");
    cleared.expect("the foreign row this leg made is dropped");
    let e = refused.expect_err("a PHYSICAL slot of our name is refused at the read");
    let words = format!("{e:#}");
    assert_refusal(&words, &name, &here);
    assert!(
        words.contains("PHYSICAL"),
        "…and says what the row is: {words}"
    );
    assert_ours_unchanged(&name, ours_made, ours_state, ours_dropped).await;
}

/// A LOGICAL slot of ANOTHER PLUGIN under our name — what a colleague's pipeline or a
/// `pg_recvlogical`-style tool makes. The name matches; the decoder does not; the read
/// refuses rather than stream a foreign plugin's decisions, and the same name is ours again
/// once the foreign row is gone.
#[tokio::test]
async fn pgsrc_slot_refuses_other_plugin_slot_of_our_name() {
    const TEST: &str = "pgsrc_slot_refuses_other_plugin_slot_of_our_name";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = servers[0].base_dsn.clone();
    let name = slot_of("slotkdec");

    let out = tokio::time::timeout(4 * SERVER_DEADLINE, async {
        let here = this_database(&dsn).await;
        let made = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session for the test_decoding fixture");
            c.execute(
                "SELECT pg_create_logical_replication_slot($1, 'test_decoding', \
                 temporary => false)",
                &[&name],
            )
            .await
        };
        let refused = read_as_ours(&dsn, &name).await;
        let cleared = drop_raw(&dsn, &name).await;
        let ours_made = ours_create(&dsn, &name).await;
        let ours_state = read_as_ours(&dsn, &name).await;
        let ours_dropped = ours_drop(&dsn, &name).await;
        (
            here,
            made,
            refused,
            cleared,
            ours_made,
            ours_state,
            ours_dropped,
        )
    })
    .await
    .expect("the other-plugin-name leg finishes within the bound");
    let (here, made, refused, cleared, ours_made, ours_state, ours_dropped) = out;

    made.expect("the fixture: a LOGICAL test_decoding slot of our name exists");
    cleared.expect("the foreign row this leg made is dropped");
    let e = refused.expect_err("a LOGICAL slot of another plugin is refused at the read");
    let words = format!("{e:#}");
    assert_refusal(&words, &name, &here);
    assert!(
        words.contains("test_decoding"),
        "…and says the plugin the row has: {words}"
    );
    assert_ours_unchanged(&name, ours_made, ours_state, ours_dropped).await;
}

/// A logical **pgoutput** slot of ANOTHER DATABASE under our name: `pg_replication_slots` is
/// cluster-wide, so the same name on two databases is two rows and the other one is not
/// ours — reading it as ours would resume this instance from another database's position.
/// The fixture creates the row from a session on its own database (a leg of this test's
/// own, dropped before the asserts); the refusal then names both databases: the row's and
/// ours.
#[tokio::test]
async fn pgsrc_slot_refuses_slot_of_another_database() {
    const TEST: &str = "pgsrc_slot_refuses_slot_of_another_database";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let server = &servers[0];
    let dsn = server.base_dsn.clone();
    let name = slot_of("slotkdb");

    let out = tokio::time::timeout(4 * SERVER_DEADLINE, async {
        let here = this_database(&dsn).await;
        let other = pg::new_pg_db(server, "slotk")
            .await
            .expect("a database of our own for the other-database leg");
        let other_db = other.schema.clone();
        let made = {
            let c = pg::connect(&other.dsn)
                .await
                .expect("a session on the other database");
            c.execute(
                "SELECT pg_create_logical_replication_slot($1, 'pgoutput', temporary => false)",
                &[&name],
            )
            .await
        };
        let refused = read_as_ours(&dsn, &name).await;
        // The foreign row goes on the session of its own database: the drop function takes
        // the slot of the database you are on, which is the fact this case is about.
        let cleared = {
            let c = pg::connect(&other.dsn)
                .await
                .expect("a second session on the other database");
            c.execute("SELECT pg_drop_replication_slot($1)", &[&name])
                .await
        };
        pg::drop_dbs(std::slice::from_ref(&other))
            .await
            .expect("this leg's database is dropped");
        let ours_made = ours_create(&dsn, &name).await;
        let ours_state = read_as_ours(&dsn, &name).await;
        let ours_dropped = ours_drop(&dsn, &name).await;
        (
            here,
            other_db,
            made,
            refused,
            cleared,
            ours_made,
            ours_state,
            ours_dropped,
        )
    })
    .await
    .expect("the other-database-name leg finishes within the bound");
    let (here, other_db, made, refused, cleared, ours_made, ours_state, ours_dropped) = out;

    made.expect("the fixture: a logical pgoutput slot of the same name exists on another database");
    cleared.expect("the foreign row this leg made is dropped");
    let e = refused.expect_err("a logical slot of another database is refused at the read");
    let words = format!("{e:#}");
    assert_refusal(&words, &name, &here);
    assert!(
        words.contains(&format!("`{other_db}`")),
        "…and says the database the row belongs to: {words}"
    );
    assert_ours_unchanged(&name, ours_made, ours_state, ours_dropped).await;
}

/// The most safety-relevant line of this module, live: `Slot::drop` of a **foreign** row wearing
/// our name is a refusal, not a removal. `drop` reads the slot through [`Slot::current`] first, so
/// the same kind check that refuses the read runs *before* the server's `pg_drop_replication_slot`
/// — the product must never destroy another tool's replication slot (dropping it stops that tool's
/// stream and loses the position it had reached). Two legs, one per foreign shape (a PHYSICAL slot,
/// then a LOGICAL `test_decoding` slot): make the foreign row under our name, call our `drop`,
/// assert it returned the refusal, then read `pg_replication_slots` RAW — past the product, which
/// would refuse the row — and assert the foreign slot is STILL there, before clearing it with a raw
/// drop. On main `current` folded such a row into a usable state and `drop` ran
/// `pg_drop_replication_slot`, so each leg is its own red: the drop removed it. The physical shape
/// is #689's fold (a physical slot's NULL `failover` used to read as ours); the other-plugin shape
/// is the colleague's pipeline or a `pg_recvlogical`-style tool.
#[tokio::test]
async fn pgsrc_slot_drop_refuses_a_foreign_slot_and_leaves_it() {
    const TEST: &str = "pgsrc_slot_drop_refuses_a_foreign_slot_and_leaves_it";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = servers[0].base_dsn.clone();

    // Every server round trip first, teardown before the asserts: the server is shared, so a failed
    // leg leaves no foreign slot behind. Each shape captures what our `drop` answered and whether
    // the foreign row survived it — both read *before* the raw clear, so the "still there" reading
    // sees the product's own effect, not the cleanup's. The two foreign names are made here, before
    // the block, so the asserts can name the row each leg refused. The bound is slack for the legs.
    let phys_name = slot_of("slotdphys");
    let dec_name = slot_of("slotddec");
    let out = tokio::time::timeout(8 * SERVER_DEADLINE, async {
        let here = this_database(&dsn).await;

        // --- shape 1: a PHYSICAL slot of our name (#689's fold) ---
        let phys_made = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session for the physical drop fixture");
            c.execute(
                "SELECT pg_create_physical_replication_slot($1)",
                &[&phys_name],
            )
            .await
        };
        let phys_drop = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session to attempt dropping the physical row");
            Slot::named(c, &phys_name)
                .expect("the name this module sent is usable")
                .drop()
                .await
        };
        let phys_still = foreign_exists(&dsn, &phys_name).await;
        let phys_cleared = drop_raw(&dsn, &phys_name).await;

        // --- shape 2: a LOGICAL slot of another plugin (test_decoding) ---
        let dec_made = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session for the test_decoding drop fixture");
            c.execute(
                "SELECT pg_create_logical_replication_slot($1, 'test_decoding', \
                 temporary => false)",
                &[&dec_name],
            )
            .await
        };
        let dec_drop = {
            let c = pg::connect(&dsn)
                .await
                .expect("a session to attempt dropping the test_decoding row");
            Slot::named(c, &dec_name)
                .expect("the name this module sent is usable")
                .drop()
                .await
        };
        let dec_still = foreign_exists(&dsn, &dec_name).await;
        let dec_cleared = drop_raw(&dsn, &dec_name).await;

        (
            here,
            phys_made,
            phys_drop,
            phys_still,
            phys_cleared,
            dec_made,
            dec_drop,
            dec_still,
            dec_cleared,
        )
    })
    .await
    .expect("both drop-refusal legs finish within the bound");
    let (
        here,
        phys_made,
        phys_drop,
        phys_still,
        phys_cleared,
        dec_made,
        dec_drop,
        dec_still,
        dec_cleared,
    ) = out;

    // --- asserts: the semantic half first (what the drop did), then the raw cleanup result, so a
    // red reads as "the drop removed it" rather than as a teardown error. ---
    phys_made.expect("the fixture: a PHYSICAL slot of our name exists");
    let e = phys_drop.expect_err("Slot::drop of a PHYSICAL row of our name is refused, not run");
    let words = format!("{e:#}");
    assert_refusal(&words, &phys_name, &here);
    assert!(
        words.contains("PHYSICAL"),
        "…and says what the row is: {words}"
    );
    assert!(
        phys_still,
        "the refused drop left the PHYSICAL slot in place — the product must not destroy another \
         tool's replication slot (this is the line #689's fold exists to protect)"
    );
    phys_cleared.expect("the foreign PHYSICAL row this leg made is dropped (raw)");

    dec_made.expect("the fixture: a LOGICAL test_decoding slot of our name exists");
    let e = dec_drop
        .expect_err("Slot::drop of a LOGICAL test_decoding row of our name is refused, not run");
    let words = format!("{e:#}");
    assert_refusal(&words, &dec_name, &here);
    assert!(
        words.contains("test_decoding"),
        "…and says the plugin the row has: {words}"
    );
    assert!(
        dec_still,
        "the refused drop left the test_decoding slot in place — the product must not destroy \
         another tool's replication slot"
    );
    dec_cleared.expect("the foreign test_decoding row this leg made is dropped (raw)");
}
