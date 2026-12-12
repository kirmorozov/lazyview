//! PostgreSQL as a SOURCE, the cursor leg (issue #57, PR H1 of the failover plan): does the
//! server itself mean what our `Cursor` says it means?
//!
//! Why these tests and not only the lib tests: `src/source/postgres/cursor.rs` pins three things
//! that are facts about **PostgreSQL**, not about our code — that the text of an LSN parses to the
//! number the server's own arithmetic gets (`pg_lsn`'s subtraction from `0/0`), that our canonical
//! rendering is the fixed point of parse-then-display over whatever spelling the major prints
//! (measured here, and it differs: pg17 and pg18 print `0/1BAED88`, pg19 pads the low half to
//! eight digits and prints `0/01BAED88` — so the text the metadata tables store is the unpadded
//! one `pgwire_replication::Lsn` renders, pinned beside this suite by the slot module's drift
//! test, and the parse accepts both, which is what lets a text stored by pg17 read on pg19),
//! that the order of two cursors is the order of the numbers (`pg_lsn`'s own operators, where
//! text order flips on pairs like `0/9` against `0/10`), and that the carried identity is exactly
//! what `pg_control_system` and `current_database` report, through the `[g=…]` container the
//! metadata tables store. A lib test can pin our rules against themselves; only the server pins
//! them against **itself**. This suite is the live proof of H1, run for real on every major the
//! source floor keeps (pg17, pg18, pg19) in the CI `integration-pgsrc` job.
//!
//! Every statement here is a read (`SELECT` of `pg_lsn` text and operators, `pg_control_system`,
//! `current_database`): no slot, no publication, no table, nothing to tear down — the owner's
//! no-new-writes rule made easy. LSN texts enter as SQL **literals** cast to `pg_lsn`, never as
//! bound parameters: `tokio_postgres` has no `pg_lsn` `ToSql`, and a driver-inferred `$1` cannot
//! be placed in a `pg_lsn`-typed position (`pg_lsn`'s input function takes the internal
//! `cstring`, found the hard way twice), while a literal runs through the server's own literal
//! parser — the most server-own-words path there is — after the char check in `lsn_literal`
//! admits only hex halves over a slash. Every row read goes through `try_get` with the column's
//! real SQL type (the render is `text`, the difference of two LSNs is the `numeric` the operator
//! returns — widened so two 64-bit positions cannot overflow — read via `::text`,
//! `system_identifier` is `int8`): a type lie is an `Err`, never a panic.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`
//! (first entry) and `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always
//! sets) turns a missing server into a failure instead of a printed SKIP; with
//! `LAZYVIEW_TEST_STRICT=pgsrc_` a SKIP of any test here is itself a failure.

mod common;

use std::time::Duration;

use anyhow::Context;
use common::pg;
use lazyview::source::{Cursor, Flavor};

/// The bound on each server round trip: slack, not work — every statement is one query once the
/// server answers, and a stalled server must fail the test, not hang the suite.
const SERVER_DEADLINE: Duration = Duration::from_secs(30);

/// One `SELECT` against the shared harness connection, bounded, with the statement in the error.
async fn one<F, T>(
    admin: &tokio_postgres::Client,
    what: &str,
    sql: &str,
    params: &[&(dyn tokio_postgres::types::ToSql + Sync)],
    read: F,
) -> T
where
    F: FnOnce(&tokio_postgres::Row) -> anyhow::Result<T>,
{
    let row = tokio::time::timeout(SERVER_DEADLINE, admin.query_one(sql, params))
        .await
        .unwrap_or_else(|_| panic!("{what}: the server did not answer within the bound"))
        .with_context(|| format!("{what}: `{sql}`"))
        .expect("the read works");
    read(&row)
        .with_context(|| format!("{what}: reading one column of `{sql}`"))
        .expect("the column is there")
}

/// The server's own words for the position it is at right now, as `pg_lsn` prints them.
async fn live_lsn(admin: &tokio_postgres::Client) -> String {
    one(
        admin,
        "reading the live WAL position",
        "SELECT pg_catalog.pg_current_wal_flush_lsn()::text",
        &[],
        |r| {
            let v = r.try_get::<_, Option<String>>(0)?;
            v.context("a flush position exists on a primary")
        },
    )
    .await
}

/// The LSN `text` as an SQL literal, which is how the server's own literal parser reads a
/// `pg_lsn`. The char check is what makes embedding honest: only hex digits over a slash — what
/// `pg_lsn`'s output prints and what our canonical form renders — reach a query, and a text that
/// fails it fails the test right here, naming the statement it came from.
fn lsn_literal(what: &str, text: &str) -> String {
    assert!(
        !text.is_empty() && text.chars().all(|c| c.is_ascii_hexdigit() || c == '/'),
        "{what}: `{text}` is not an LSN text of hex halves over a slash"
    );
    format!("'{text}'::pg_lsn")
}

/// The number the server sees behind an LSN text: `pg_lsn - pg_lsn` is `numeric` (the operator
/// widens so the difference of two 64-bit positions cannot overflow), so the server's verdict on
/// a value comes back as that numeric's decimal text; against `0/0` it is the value itself. The
/// text enters as a validated literal (see [`lsn_literal`]), which is exactly how a `pg_lsn`
/// literal in a query reaches the server's own input parser.
async fn servers_value(admin: &tokio_postgres::Client, what: &str, text: &str) -> String {
    let sql = format!(
        "SELECT (({} - '0/0'::pg_lsn))::text",
        lsn_literal(what, text)
    );
    one(admin, what, &sql, &[], |r| {
        let v = r.try_get::<_, Option<String>>(0)?;
        v.context("the difference of two LSNs is never NULL")
    })
    .await
}

/// How the server itself spells an LSN text: its output function on the value its input function
/// parsed — the one spelling one number has on this major (pg17/pg18 unpadded, pg19 padded).
async fn servers_text(admin: &tokio_postgres::Client, what: &str, text: &str) -> String {
    let sql = format!("SELECT ({})::text", lsn_literal(what, text));
    one(admin, what, &sql, &[], |r| {
        let v = r.try_get::<_, Option<String>>(0)?;
        v.context("the rendering of an LSN is never NULL")
    })
    .await
}

/// The canonical text our copy set renders for `at` (the `Cursor` display is the flavor's own
/// arm — this is the text the metadata tables hold).
fn our_text(at: u64) -> String {
    Cursor::from_parts(
        Flavor::Postgres,
        format!("{:X}/{:X}", at >> 32, at & 0xFFFF_FFFF),
        0,
    )
    .to_string()
}

/// One number, one meaning, across the two spellings. The live position, parsed by us, must be
/// the number the server's own arithmetic derives from the server's own text; our canonical text
/// and the server's must be the same number to the server (it re-prints both as one text); and
/// the server's spelling must read back through the flavor as exactly our canonical form — the
/// fixed point the metadata round trip rides on, on every major even where the server pads
/// (pg19) and our stored text does not. The same three claims, at the edges of the range: zero,
/// the single-digit halves where text order and numeric order disagree, the 8-hex-digit ceiling
/// of each half, the 32-bit boundary, and the top of the type.
#[tokio::test]
async fn pgsrc_cursor_lsn_text_is_the_servers_own_spelling() {
    const TEST: &str = "pgsrc_cursor_lsn_text_is_the_servers_own_spelling";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let admin = pg::connect(&servers[0].base_dsn)
        .await
        .expect("connection to the PostgreSQL source");

    // The live position: the server's moving word for where it is. Whatever this major's padding
    // style, our parser reads it, and reads it as the server's own arithmetic does.
    let live = live_lsn(&admin).await;
    let cursor = Flavor::Postgres
        .parse_cursor(&live)
        .unwrap_or_else(|| panic!("the server printed `{live}`, which is not an LSN to us"));
    let want = cursor.to_position().pos.to_string();
    assert_eq!(
        servers_value(&admin, "subtracting the live LSN from 0/0", &live).await,
        want,
        "the server and our parser agree on the number behind `{live}`"
    );
    // One number, one server spelling: the server re-prints our canonical text and its own as
    // the same text — the stored text and the server's text can differ at most by this major's
    // padding choice, never by value — and that spelling parses back through the flavor to
    // exactly our canonical form.
    let ours = cursor.to_string();
    let printed_live = servers_text(&admin, "rendering the server's live text back", &live).await;
    let printed_ours = servers_text(&admin, "rendering our canonical text", &ours).await;
    assert_eq!(
        printed_ours, printed_live,
        "the server spells `{ours}` and `{live}` as one text"
    );
    assert_eq!(
        Flavor::Postgres
            .parse_cursor(&printed_live)
            .expect("the server's own spelling parses")
            .to_string(),
        ours,
        "our canonical form is the fixed point of parse-then-display"
    );

    // The edges of the range, rendered by us: the server's arithmetic on our text gives our
    // number, and the server's spelling of it reads back as exactly our text.
    for at in [
        0u64,
        1,
        9,
        15,
        0xFFFF_FFFF,
        0x1_0000_0000,
        0x1C29_8628,
        u64::MAX,
    ] {
        let text = our_text(at);
        let want = at.to_string();
        assert_eq!(
            servers_value(&admin, "subtracting an LSN from 0/0", &text).await,
            want,
            "the server's own arithmetic on `{text}` gives 0x{at:x} (= {want})"
        );
        let printed = servers_text(&admin, "rendering an LSN through the server", &text).await;
        assert_eq!(
            Flavor::Postgres
                .parse_cursor(&printed)
                .unwrap_or_else(|| panic!("the server printed `{printed}` for `{text}`"))
                .to_string(),
            text,
            "the server's spelling of `{text}` reads back as `{text}`"
        );
    }
}

/// Our order is the server's order, including on the pairs where the text lies. Each pair is
/// asked twice of the server (`<` and `=` on `pg_lsn` literals, which the server parses with its
/// own input function) and once of us (`Cursor::cmp`), and the verdicts must agree — the
/// operators are the server's, not ours, so a text-ordered bug in `postgres::cursor::cursor_key`
/// cannot pass this test. The headline pair is named outright: as plain text `0/10` sorts before
/// `0/9`; the server puts it after, and so must we.
#[tokio::test]
async fn pgsrc_cursor_orders_as_the_server_orders() {
    const TEST: &str = "pgsrc_cursor_orders_as_the_server_orders";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let admin = pg::connect(&servers[0].base_dsn)
        .await
        .expect("connection to the PostgreSQL source");

    for (a, b) in [
        ("0/9", "0/10"),
        ("0/0", "0/1"),
        ("F/FFFFFFFE", "F/FFFFFFFF"),
        ("FFFF/FFFFFFFF", "10000000/0"),
        ("0/1C298628", "0/1C298629"),
    ] {
        let (la, lb) = (
            lsn_literal("the left LSN of the pair", a),
            lsn_literal("the right LSN of the pair", b),
        );
        let lt: Option<bool> = one(
            &admin,
            "comparing two LSNs with <",
            &format!("SELECT ({la} < {lb})"),
            &[],
            |r| Ok(r.try_get::<_, Option<bool>>(0)?),
        )
        .await;
        let eq: Option<bool> = one(
            &admin,
            "comparing two LSNs with =",
            &format!("SELECT ({la} = {lb})"),
            &[],
            |r| Ok(r.try_get::<_, Option<bool>>(0)?),
        )
        .await;
        let (lt, eq) = (
            lt.expect("a comparison answers"),
            eq.expect("a comparison answers"),
        );
        assert!(
            !eq,
            "the pairs are distinct LSNs, not the same one spelled twice: {a} = {b}?"
        );
        let ca = Flavor::Postgres.parse_cursor(a).expect("an LSN to us");
        let cb = Flavor::Postgres.parse_cursor(b).expect("an LSN to us");
        let want = if lt {
            std::cmp::Ordering::Less
        } else {
            std::cmp::Ordering::Greater
        };
        assert_eq!(
            ca.cmp(&cb),
            want,
            "the server says `{a}` {} `{b}` (text order says the opposite for at least one pair); our `Cursor` must agree",
            if lt { "<" } else { ">" }
        );
    }
    // The flip itself, asserted on the text side too, so the pair above proves something: as
    // plain strings PostgreSQL's two positions sort the wrong way round.
    assert!(
        "0/10" < "0/9",
        "the text order really does disagree with the LSN order on this pair"
    );
}

/// The identity a `Cursor` carries for a failover resume, built from the server's own words and
/// round-tripped through the `[g=…]` container: the system identifier out of
/// `pg_catalog.pg_control_system()` (an `int8` — read as one, with `try_get`) and the database
/// name out of `pg_catalog.current_database()`, joined as `system_identifier:database` (the ha
/// plan §3: the timeline is never in it, because a promote advances the timeline and an identity
/// that changes on switchover is a false stop every time). Both spellings this grid has — the
/// server's own (padded on pg19) and our canonical — must carry it verbatim and store it in our
/// canonical form, and the cursor must still compare Equal to the same position without it:
/// carried, never ordered, which is what lets H3's verdict compare identities without the order
/// ever noticing them.
#[tokio::test]
async fn pgsrc_cursor_carried_identity_round_trips_the_servers_own_words() {
    const TEST: &str = "pgsrc_cursor_carried_identity_round_trips_the_servers_own_words";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let admin = pg::connect(&servers[0].base_dsn)
        .await
        .expect("connection to the PostgreSQL source");

    let system_id: Option<i64> = one(
        &admin,
        "reading the cluster identity",
        "SELECT system_identifier FROM pg_catalog.pg_control_system()",
        &[],
        |r| Ok(r.try_get::<_, Option<i64>>(0)?),
    )
    .await;
    let db: Option<String> = one(
        &admin,
        "reading the database name",
        "SELECT pg_catalog.current_database()",
        &[],
        |r| Ok(r.try_get::<_, Option<String>>(0)?),
    )
    .await;
    let system_id = system_id.expect("pg_control_system reports a system identifier");
    let db = db.expect("the session has a current database");
    assert!(
        system_id > 0,
        "the identifier is the initdb one: {system_id}"
    );

    let live = live_lsn(&admin).await;
    let ours = Flavor::Postgres
        .parse_cursor(&live)
        .expect("the server's own position parses")
        .to_string();
    let identity = format!("{system_id}:{db}");
    assert!(
        !identity.contains('[') && !identity.contains(']'),
        "the `[g=…]` container holds what the server reports: `{identity}`"
    );
    // Both spellings of the same position carry the identity verbatim, and both store it beside
    // our canonical LSN — the one text the metadata tables hold, whatever padding this major
    // prints on its own.
    for at in [live.as_str(), ours.as_str()] {
        let text = format!("{at}[g={identity}]");
        let carried = Flavor::Postgres
            .parse_cursor(&text)
            .unwrap_or_else(|| panic!("the server's own identity fits the container: `{text}`"));
        assert_eq!(
            carried.gtid(),
            Some(identity.as_str()),
            "the identity is carried verbatim, from `{at}` too"
        );
        assert_eq!(
            carried.to_string(),
            format!("{ours}[g={identity}]"),
            "and stored in our canonical form for the next start"
        );
        // Carried, never ordered: with or without the identity, the same LSN is the same
        // position — this is what makes the H3 verdict an identity check that never leaks into
        // comparisons.
        let bare = Flavor::Postgres
            .parse_cursor(at)
            .expect("the same LSN alone");
        assert_eq!(carried, bare);
        assert_eq!(carried.cmp(&bare), std::cmp::Ordering::Equal);
    }
}
