//! PostgreSQL as a SOURCE, the capability-flags leg (issue #57, PR S4f): the copy set's answers,
//! asked of a live primary.
//!
//! Why a live leg for an audit: S4f's guarantee is "capability flags, not server-name branches",
//! and a flag can be checked two ways. The static half — no `Flavor::` match and no product name
//! deciding behaviour outside the flavor modules — is the lib test
//! [`lazyview::source`] carries (`source_caps_are_the_only_behaviour_switch`, plus the copy-set
//! greps of `no_server_name_decides_behaviour_in_the_copy_set`). What no lib test can say is whether
//! the ANSWER a flag holds is the answer the server gives: a flag that reads `true` while the server
//! does the opposite is green in every unit test and wrong in production, which is the class of bug
//! #57's acceptance exists to close. So each flag this family can put to a server is asked here, of
//! the server itself, per major (CI runs this binary once per pin of the source floor: pg17, pg18,
//! pg19 — the same grid and the same require-by-name gate as the other PostgreSQL-source legs).
//!
//! What each leg asks, and why that is the server's answer rather than a restatement of the flag:
//!
//! 1. [`pgsrc_flags_the_catalog_answers_for_the_copy_set_flags`] — the flags whose claim is a
//!    catalog fact: `gtid` (a source with no MySQL-family GTIDs has no setting that names one),
//!    `two_phase` (the slot this module creates, read back from `pg_replication_slots`: its plugin,
//!    its type, and whether it was created for two-phase), and `cursor_purgeable` (the server bounds
//!    a slot's own WAL retention, which is what makes a lost resume point an expected event rather
//!    than a broken cursor). The three flags that name MySQL-family quirks this family has no
//!    counterpart to (`fresh_snapshot`, `json_cast`, `sql_generation_expressions`) have nothing to
//!    ask, so the leg records them as `false` on every major and says so.
//! 2. [`pgsrc_flags_the_decoded_stream_answers_for_the_copy_set_flags`] — the flags whose claim is
//!    about ROWS, read off the stream the engine reads: the whole record bytes come out of
//!    [`lazyview::pgsrc::stream`] untouched (`PgItem::Row::data`, "reading cells out of it is PR
//!    S2h's") and are decoded here with the crate's own public [`lazyview::pgoutput::parse`], so the
//!    evidence is the server's bytes and not a re-parse of someone's model of them. Four claims:
//!    `generated_in_image` (a table that HAS a `STORED` generated column, per
//!    `pg_catalog.pg_attribute`, whose image carries none of it), `old_image` (the whole old row
//!    arrives for a `REPLICA IDENTITY FULL` table and the key alone for one with a primary key,
//!    which is exactly why the connect preflight refuses the second shape instead of degrading),
//!    `cascades_logged` (a foreign-key cascade reaches the child as the CHILD's own delete record,
//!    which is why no parent preload is needed — the difference between this family and InnoDB), and
//!    `ddl_in_stream` (a committed `ALTER TABLE` on a published table sends no record at all, so the
//!    per-flush catalog re-check is the only place a layout is noticed).
//!
//! Every assert is written as `flag == what the server did`, never as `the server did what the flag
//! says`: a flag that moves away from the server turns this leg red, and so does a server that moves
//! away from the flag (pg18 is where pgoutput grew the ability to publish generated columns, which
//! is why the generated-column claim is measured on all three majors and not assumed).
//!
//! Nothing here reads a product name: the version is asked as `server_version_num`, a number the
//! floor's rule is written against, and no assert compares a string to a server's own name.
//!
//! No statistics, no windows tuned by hand, no sleeps: what the leg waits for it waits for as a
//! condition with a value it knows (the shared 50 ms helper in `tests/common`), and the one place a
//! statement must be ABSENT, the leg reads the stream for a bounded window after proving the session
//! answers on both sides of it — the shape `tests/pgsrc_items.rs` uses for a record a publication
//! does not publish.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS` and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always sets) turns a missing
//! server into a failure rather than a printed SKIP. Tables, the publication and the slot are named
//! per run and dropped before the asserts, so a failure leaves no slot behind retaining WAL on the
//! shared servers.

mod common;

use common::pg;
use lazyview::pgoutput::{self, Column, Message, OldTuple};
use lazyview::pgsrc::slot::{self, Slot};
use lazyview::pgsrc::stream::{Config, PgItem, PgOp, PgReader, ResumeFrom};
use lazyview::source::{Flavor, SourceCaps};
use std::time::{Duration, Instant};
use tokio_postgres::Client;

/// How long one `next_item` may take before the leg calls the session dead. Generous: the DSN sets
/// `wal_sender_timeout=1s`, so a beat is expected about twice a second.
const RECV_WAIT: Duration = Duration::from_secs(15);
/// How long a whole transaction may take to arrive, from the moment it was committed.
const STREAM_DEADLINE: Duration = Duration::from_secs(60);
/// How long the leg watches a stream that must be silent (a statement that sends no record). It is
/// bounded and it is always bracketed by a record that DOES arrive on each side, so the silence is
/// the missing record and never a dead session.
const QUIET_WINDOW: Duration = Duration::from_secs(3);
/// The bound on a server-side read-back (a slot's row, a catalog answer).
const SERVER_DEADLINE: Duration = Duration::from_secs(30);

/// The copy set's answer for this family — the value the legs below put to the server. Read once,
/// through the public seam (`Flavor::detect`), the way the engine reads it after connect.
fn copy_set() -> SourceCaps {
    Flavor::Postgres.detect()
}

/// What the server said, in its own words (`tokio_postgres::Error`'s `Display` is a kind label, and
/// in a leg whose asserts ARE the evidence "db error" is not evidence): the SQLSTATE is the
/// server's contract and the message is its prose, so both go, plus detail and hint when it
/// bothers to send them (the shape `tests/pgsrc_ha.rs` uses for the same reason).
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

/// One `count(*)`-shaped answer, read as the type the server gives it (`int8`) and never through a
/// `Row::get` that would panic on a surprise.
async fn count(c: &Client, sql: &str) -> i64 {
    let row = tokio::time::timeout(
        SERVER_DEADLINE,
        c.query_opt(sql, &[] as &[&(dyn tokio_postgres::types::ToSql + Sync)]),
    )
    .await
    .unwrap_or_else(|_| panic!("`{sql}` did not answer within {SERVER_DEADLINE:?}"))
    .unwrap_or_else(|e| panic!("`{sql}` answered an error: {}", said(&e)));
    let n: i64 = row
        .expect("a count always answers one row")
        .try_get(0)
        .expect("count(*)::bigint is int8, and never NULL");
    n
}

/// The same, with one `text` argument (a relation or setting name).
async fn count_1(c: &Client, sql: &str, arg: &str) -> i64 {
    let row = tokio::time::timeout(SERVER_DEADLINE, c.query_opt(sql, &[&arg.to_string()]))
        .await
        .unwrap_or_else(|_| {
            panic!("`{sql}` with `{arg}` did not answer within {SERVER_DEADLINE:?}")
        })
        .unwrap_or_else(|e| panic!("`{sql}` with `{arg}` answered an error: {}", said(&e)));
    let n: i64 = row
        .expect("a count always answers one row")
        .try_get(0)
        .expect("count(*)::bigint is int8, and never NULL");
    n
}

/// What `pg_class.oid` is for a relation of this run, as the number the stream names it by.
async fn oid_of(c: &Client, name: &str) -> u32 {
    let row = c
        .query_opt(
            "SELECT oid::bigint FROM pg_catalog.pg_class WHERE relname::text = $1",
            &[&name.to_string()],
        )
        .await
        .unwrap_or_else(|e| {
            panic!(
                "the catalog read for `{name}` answered an error: {}",
                said(&e)
            )
        });
    let oid: i64 = row
        .unwrap_or_else(|| panic!("`{name}` is not in pg_catalog.pg_class"))
        .try_get(0)
        .expect("pg_class.oid is oid, cast to bigint here, and never NULL");
    u32::try_from(oid).expect("a relation OID fits the u32 the stream carries")
}

/// The name the catalog gives an OID the stream named — the join between the record's number and
/// the table this leg created.
async fn name_of(c: &Client, oid: u32) -> String {
    let row = c
        .query_opt(
            "SELECT relname::text FROM pg_catalog.pg_class WHERE oid::bigint = $1",
            &[&(oid as i64)],
        )
        .await
        .unwrap_or_else(|e| {
            panic!(
                "the catalog read for OID {oid} answered an error: {}",
                said(&e)
            )
        });
    row.and_then(|r| r.try_get::<_, Option<String>>(0).ok())
        .flatten()
        .unwrap_or_else(|| {
            panic!("the stream named OID {oid}, which pg_catalog.pg_class does not know")
        })
}

/// One transaction as the item layer handed it over, with the record bytes kept: this leg's asserts
/// are about the cells inside them, which the item layer deliberately does not read.
#[derive(Debug, Default)]
struct Transaction {
    /// The `Begin`'s transaction id (`0` = no Begin was seen).
    xid: u32,
    /// `Commit.end` (`0` = no Commit was seen).
    end: u64,
    /// Each row record: the relation it named, the operation, and the pgoutput record untouched.
    rows: Vec<(u32, PgOp, Vec<u8>)>,
    /// Every other item that arrived while reading, rendered: a statement this leg says sent nothing
    /// is disproved by one of these, so they are kept rather than counted.
    others: Vec<String>,
    /// `Heartbeat`s seen on the way (the session's proof of life).
    beats: usize,
}

impl Transaction {
    /// The row records of one relation, in arrival order.
    fn rows_of(&self, rel_id: u32) -> Vec<(PgOp, Vec<u8>)> {
        self.rows
            .iter()
            .filter(|(id, _, _)| *id == rel_id)
            .map(|(_, op, data)| (*op, data.clone()))
            .collect()
    }
}

/// Renders an item that is not a row, for the "nothing arrived" asserts.
fn kind(item: &PgItem) -> String {
    match item {
        PgItem::Begin { xid, .. } => format!("Begin({xid})"),
        PgItem::Row { rel_id, op, .. } => format!("Row({rel_id},{op:?})"),
        PgItem::Commit { end, .. } => format!("Commit({end})"),
        PgItem::Truncate { rel_ids } => format!("Truncate({rel_ids:?})"),
        PgItem::Heartbeat { .. } => "Heartbeat".to_string(),
        PgItem::Other => "Other".to_string(),
    }
}

/// Reads forward to the end of the next transaction that changed a row. Collected rather than
/// asserted in place: a broken invariant must fail the leg after this run's teardown, not in the
/// middle of reading (a slot left behind retains WAL for every other leg on the shared server).
async fn read_transaction(reader: &mut PgReader) -> Transaction {
    let mut txn = Transaction::default();
    let deadline = Instant::now() + STREAM_DEADLINE;
    while Instant::now() < deadline {
        let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
            .await
            .expect("an item within the recv bound (the keepalives keep the session alive)")
            .expect("the stream stays readable")
            .expect("the server does not end the stream mid-transaction");
        match item {
            PgItem::Begin { xid, .. } => txn.xid = xid,
            PgItem::Row { rel_id, op, data } => txn.rows.push((rel_id, op, data.to_vec())),
            PgItem::Commit { end, .. } => {
                if !txn.rows.is_empty() {
                    txn.end = end;
                    return txn;
                }
            }
            other => {
                if matches!(other, PgItem::Heartbeat { .. }) {
                    txn.beats += 1;
                } else {
                    txn.others.push(kind(&other));
                }
            }
        }
    }
    panic!("no whole transaction arrived inside {STREAM_DEADLINE:?} (so far: {txn:?})");
}

/// Watches the stream for `window` and returns every item that is not a beat: the way a leg proves a
/// statement sent NO record while proving, by the beats, that the session is answering.
async fn quiet(reader: &mut PgReader, window: Duration) -> Vec<String> {
    let mut seen = Vec::new();
    let deadline = Instant::now() + window;
    while Instant::now() < deadline {
        let left = deadline.saturating_duration_since(Instant::now());
        match tokio::time::timeout(left.min(RECV_WAIT), reader.next_item()).await {
            Ok(Ok(Some(item))) => {
                if !matches!(item, PgItem::Heartbeat { .. }) {
                    seen.push(kind(&item));
                }
            }
            Ok(Ok(None)) => panic!("the stream ended while it should have been idle"),
            Ok(Err(e)) => {
                panic!("the session stopped answering while it should have been idle: {e:#}")
            }
            // The window's slice expired with nothing to report: the loop's deadline decides.
            Err(_) => {}
        }
    }
    seen
}

/// The cells of a pgoutput tuple, as text: `None` for a NULL, the marker `'u'` sends for an
/// unchanged TOASTed value, and the value itself for the text format the publisher uses without the
/// `binary` option (which this family never asks for).
fn cells(tuple: &pgoutput::Tuple) -> Vec<Option<String>> {
    tuple
        .columns()
        .map(
            |c| match c.expect("the record's own bounds are the decoder's, checked at parse") {
                Column::Null => None,
                Column::Unchanged => Some("<unchanged>".to_string()),
                Column::Text(v) => Some(String::from_utf8_lossy(v).into_owned()),
                Column::Binary(v) => Some(format!("<binary {} bytes>", v.len())),
            },
        )
        .collect()
}

/// Decodes one row record the way a consumer must: the whole record, tag byte included.
fn decode(record: &[u8]) -> Message<'_> {
    pgoutput::parse(record)
        .unwrap_or_else(|e| panic!("the server's own record does not decode: {e:?}"))
}

// ---------------------------------------------------------------------------------------------

/// The flags whose claim is a catalog fact, answered by `pg_catalog` on each major of the source
/// floor: no GTID to read, a slot that is not a two-phase slot, and a server that bounds a slot's
/// WAL retention itself.
#[tokio::test]
async fn pgsrc_flags_the_catalog_answers_for_the_copy_set_flags() {
    const TEST: &str = "pgsrc_flags_the_catalog_answers_for_the_copy_set_flags";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let dsn = &servers[0].base_dsn;
    let admin = pg::connect(dsn)
        .await
        .expect("an admin session on the PostgreSQL source");
    let caps = copy_set();

    // The floor, as the server's own number (never as its name): below 17 there is no source code
    // left to run, so a leg that ran on 16 would be measuring a server the product refuses.
    let version_num = {
        let row = admin
            .query_opt("SELECT current_setting('server_version_num')::bigint", &[])
            .await
            .expect("the server can report its own version number");
        row.expect("server_version_num always answers")
            .try_get::<_, i64>(0)
            .expect("server_version_num is int8 after the cast, and never NULL")
    };
    assert!(
        version_num >= 170000,
        "the source floor is PostgreSQL 17, and this leg's server answered {version_num}"
    );

    // `gtid`: the flag says there is no MySQL-family GTID set to resume by. The server's answer is
    // whether it has any setting that names one at all — a server that grew GTIDs would have to
    // change the flag, and this is where that would first disagree.
    let gtid_settings = count(
        &admin,
        "SELECT count(*)::bigint FROM pg_catalog.pg_settings WHERE lower(name) LIKE '%gtid%'",
    )
    .await;
    println!("probe gtid: {gtid_settings} settings name a GTID (server_version_num {version_num})");
    assert_eq!(
        caps.gtid,
        gtid_settings > 0,
        "the flag says {} while the server has {gtid_settings} setting(s) naming a GTID",
        caps.gtid
    );

    // `two_phase`: the flag says no transaction is ever logged as prepared, because the slot this
    // module creates is not a two-phase slot. The server is asked about THAT slot — the name
    // `pgsrc::slot` derives from the instance id, made by the module's own statement.
    let sfx: u32 = rand::random();
    let instance = format!("flagsc{sfx}");
    let slot = slot::slot_name(&instance);
    let slot_admin = pg::connect(dsn)
        .await
        .expect("a second session, for the slot handle that `Slot` owns");
    let handle = Slot::named(slot_admin, &slot).expect("the name this module derives is usable");
    let made = handle.create().await;
    // The slot is read back while it still exists, and nothing asserts before the teardown: a
    // failed leg must not leave a slot pinning WAL on a server every other leg shares.
    let slot_read = {
        let client = pg::connect(dsn)
            .await
            .expect("a session to read the slot back");
        client
            .query_opt(
                "SELECT slot_type::text, plugin::text, two_phase \
                   FROM pg_catalog.pg_replication_slots WHERE slot_name::text = $1",
                &[&slot],
            )
            .await
            .map_err(|e| said(&e))
    };
    let dropped = handle.r#drop().await;
    made.expect("the module's own statement creates its slot");
    dropped.expect("the slot is dropped");
    let slot_row = {
        let row = slot_read
            .unwrap_or_else(|e| panic!("reading `{slot}` back from pg_replication_slots: {e}"))
            .unwrap_or_else(|| panic!("the slot this run created is not in pg_replication_slots"));
        (
            row.try_get::<_, Option<String>>(0)
                .expect("slot_type::text (name cast to text; NULL for no slot)"),
            row.try_get::<_, Option<String>>(1)
                .expect("plugin::text (name cast to text; NULL for a physical slot)"),
            row.try_get::<_, Option<bool>>(2)
                .expect("two_phase (bool; NULL for a slot that is not logical)"),
        )
    };
    let (slot_type, plugin, two_phase) = slot_row;
    println!(
        "probe two_phase: slot `{slot}` type {:?} plugin {:?} two_phase {:?} (flag {})",
        slot_type, plugin, two_phase, caps.two_phase
    );
    assert_eq!(
        (slot_type.as_deref(), plugin.as_deref()),
        (Some("logical"), Some("pgoutput")),
        "the source's slot is a logical pgoutput slot: the answers below are that plugin's"
    );
    assert_eq!(
        two_phase,
        Some(caps.two_phase),
        "the flag says a slot of this family logs no transaction as prepared (D2.9), and the server \
         says `two_phase` for the slot this module created is {:?} — a NULL there means the row this \
         leg read is not a logical slot's, not that the server answered the question",
        two_phase
    );

    // `cursor_purgeable`: the flag says a resume point the source no longer serves is an expected
    // event, because the SERVER decides how long a slot keeps WAL and it can decide "not longer
    // than this". The catalog answer is that the two knobs that bound it exist on this major:
    // `max_slot_wal_keep_size` (a slot whose window is exceeded is invalidated) and `wal_keep_size`
    // (how much the server keeps for slots regardless). A source that kept every binlog file, like
    // the MySQL family, has neither.
    let knobs = count(
        &admin,
        "SELECT count(*)::bigint FROM pg_catalog.pg_settings \
           WHERE name IN ('max_slot_wal_keep_size', 'wal_keep_size')",
    )
    .await;
    println!("probe cursor_purgeable: {knobs} of the 2 WAL-retention knobs the server bounds itself with");
    assert_eq!(
        knobs, 2,
        "this major bounds a slot's WAL retention by name: both `max_slot_wal_keep_size` and \
         `wal_keep_size` are settings it has"
    );
    assert!(
        caps.cursor_purgeable,
        "with the server bounding a slot's own retention, a cursor `can_resume` no longer answers \
         for is an expected event (`Config::on_missing_binlog` decides what it costs)"
    );

    // The three answers that name a MySQL-family quirk — a prepared-statement cache that outlives a
    // DDL, a `CAST(? AS JSON)` parameter cast, a `GENERATION_EXPRESSION` column — have no
    // counterpart to ask about here: the copy set answers `false` because the question is not this
    // family's, and the leg records that as the invariant it is (a flip would be a behaviour change
    // with no server answer behind it).
    println!(
        "flags with no server question ({} / {} / {}): MySQL-family quirks with no counterpart here",
        caps.fresh_snapshot, caps.json_cast, caps.sql_generation_expressions
    );
    assert!(
        !(caps.fresh_snapshot || caps.json_cast || caps.sql_generation_expressions),
        "`fresh_snapshot`, `json_cast` and `sql_generation_expressions` answer false because the \
         MySQL family's questions are not this family's; a true here needs a server that says why"
    );
}

// ---------------------------------------------------------------------------------------------

/// The flags whose claim is about ROWS, answered by the stream the engine reads: an image that
/// carries no generated column, a whole old row only where the table logs one, a cascade that
/// arrives as the child's own record, and a DDL that sends nothing.
#[tokio::test]
async fn pgsrc_flags_the_decoded_stream_answers_for_the_copy_set_flags() {
    const TEST: &str = "pgsrc_flags_the_decoded_stream_answers_for_the_copy_set_flags";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    // `wal_sender_timeout` is `PGC_USER`, so the DSN's `options` parameter sets it for this session
    // alone and an idle walsender answers with a beat about twice a second: the beats are what make
    // the silence below a missing record rather than a dead session.
    let dsn = format!(
        "{}?options=-c%20wal_sender_timeout%3D1s",
        servers[0].base_dsn
    );
    let admin = pg::connect(&dsn)
        .await
        .expect("an admin session on the PostgreSQL source");
    let caps = copy_set();

    let sfx: u32 = rand::random();
    let instance = format!("flagss{sfx}");
    let gen = format!("lvsrc_flags_gen_{sfx}");
    let full = format!("lvsrc_flags_full_{sfx}");
    let par = format!("lvsrc_flags_par_{sfx}");
    let chd = format!("lvsrc_flags_chd_{sfx}");
    let ddl = format!("lvsrc_flags_ddl_{sfx}");
    let publication = format!("lvsrc_flags_pub_{sfx}");
    let slot = slot::slot_name(&instance);

    admin
        .batch_execute(&format!(
            "CREATE TABLE {gen}(id int primary key, v text, \
                     g text GENERATED ALWAYS AS (upper(v) || '!') STORED); \
             CREATE TABLE {full}(id int primary key, v text); \
             ALTER TABLE {full} REPLICA IDENTITY FULL; \
             CREATE TABLE {par}(id int primary key); \
             CREATE TABLE {chd}(id int primary key, par int REFERENCES {par}(id) ON DELETE CASCADE, \
                                v text); \
             CREATE PUBLICATION {publication} FOR TABLE {gen}, {full}, {par}, {chd} \
               WITH (publish = 'insert,update,delete');"
        ))
        .await
        .expect("a table with a stored generated column, a table logging the whole old row \
                 (FULL identity) and no generated column of its own — PG18 refuses to DELETE from \
                 a FULL table whose old image would carry an unpublished generated column —, a \
                 parent, a cascade child, and the publication that publishes all four");

    let gen_oid = oid_of(&admin, &gen).await;
    let full_oid = oid_of(&admin, &full).await;
    let par_oid = oid_of(&admin, &par).await;
    let chd_oid = oid_of(&admin, &chd).await;

    let mut reader = PgReader::connect(&Config {
        dsn: &dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(200),
        resume_from: ResumeFrom::FirstStream,
    })
    .await
    .expect("the item stream on this run's publication: catalog session, slot, walsender session");
    assert_eq!(reader.slot_name(), slot, "the slot of this instance's id");

    // --- the generated column: the catalog has it, the image does not ------------------------
    admin
        .execute(
            &format!("INSERT INTO {gen}(id, v) VALUES (1, $1)"),
            &[&"abc".to_string()],
        )
        .await
        .expect("the committed INSERT into the table with a stored generated column");
    let inserted = read_transaction(&mut reader).await;
    let stored_cols = count_1(
        &admin,
        "SELECT count(*)::bigint \
           FROM pg_catalog.pg_class c JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
          WHERE c.relname::text = $1 AND a.attgenerated::text = 's'",
        &gen,
    )
    .await;

    // --- the old row: the whole of it for a FULL table ---------------------------------------
    // The FULL table carries no generated column on purpose: from PG18 a DELETE whose FULL old
    // image would include an unpublished STORED generated column is refused at the statement
    // itself (`CheckCmdReplicaIdentity`, E42P10 — found by this leg on pg18 and pg19), so the
    // generated column and the whole old row are two tables' claims, not one table's.
    admin
        .execute(
            &format!("INSERT INTO {full}(id, v) VALUES (1, $1)"),
            &[&"abc".to_string()],
        )
        .await
        .expect("the committed INSERT into the FULL-identity table");
    read_transaction(&mut reader).await;
    admin
        .execute(&format!("DELETE FROM {full} WHERE id = 1"), &[])
        .await
        .expect("the committed DELETE from the FULL-identity table");
    let deleted_full = read_transaction(&mut reader).await;

    // --- the two sides of the silent window ---------------------------------------------------
    admin
        .execute(&format!("INSERT INTO {par}(id) VALUES (1)"), &[])
        .await
        .expect("the committed INSERT of the parent row the child points at");
    read_transaction(&mut reader).await;
    admin
        .execute(
            &format!("INSERT INTO {chd}(id, par, v) VALUES (11, 1, $1)"),
            &[&"before".to_string()],
        )
        .await
        .expect("the committed INSERT before the DDL (the stream answers on this side)");
    let before_ddl = read_transaction(&mut reader).await;

    // --- the DDL that must send nothing: a published table changes shape, an unpublished one appears
    admin
        .batch_execute(&format!(
            "ALTER TABLE {par} ADD COLUMN extra int; CREATE TABLE {ddl}(id int primary key);"
        ))
        .await
        .expect(
            "the committed DDL: a new column on a published table, and a table nobody publishes",
        );
    let silence = quiet(&mut reader, QUIET_WINDOW).await;

    admin
        .execute(
            &format!("INSERT INTO {chd}(id, par, v) VALUES (12, 1, $1)"),
            &[&"after".to_string()],
        )
        .await
        .expect("the committed INSERT after the DDL (the stream answers on that side too)");
    let after_ddl = read_transaction(&mut reader).await;

    // --- the cascade: the child's rows arrive as the child's own records ----------------------
    admin
        .execute(&format!("DELETE FROM {par} WHERE id = 1"), &[])
        .await
        .expect("the committed DELETE of the parent, which cascades to the children");
    let cascade = read_transaction(&mut reader).await;

    // --- the catalog answers this leg still needs, taken before the teardown -------------------
    let chd_name = name_of(&admin, chd_oid).await;

    // --- teardown first, so a failure below leaves no slot and no table behind ----------------
    let closed = reader.close().await;
    let slot_admin = pg::connect(&dsn)
        .await
        .expect("a session for the slot's own handle");
    let handle = Slot::named(slot_admin, &slot).expect("the name this module derives is usable");
    let dropped = handle.r#drop().await;
    let cleaned = admin
        .batch_execute(&format!(
            "DROP PUBLICATION IF EXISTS {publication}; \
             DROP TABLE IF EXISTS {gen}; DROP TABLE IF EXISTS {full}; DROP TABLE IF EXISTS {chd}; \
             DROP TABLE IF EXISTS {par}; DROP TABLE IF EXISTS {ddl};"
        ))
        .await;

    // --- now assert ----------------------------------------------------------------------------
    closed.expect("both sessions closed cleanly");
    dropped.expect("the slot is dropped");
    cleaned.expect("the publication and every table of this run are dropped");

    // (1) `generated_in_image`: the server says the table HAS a stored generated column, and its
    // image carries no cell for it. The flag must be the image's answer.
    assert_eq!(
        stored_cols, 1,
        "`{gen}` has one STORED generated column in pg_catalog.pg_attribute — the claim below is \
         about the stream, not about a table that never had one"
    );
    let inserted_rows = inserted.rows_of(gen_oid);
    assert_eq!(
        inserted_rows.len(),
        1,
        "one INSERT of one row: {inserted:?}"
    );
    let image = match decode(&inserted_rows[0].1) {
        Message::Insert { rel_id, new } => {
            assert_eq!(
                rel_id, gen_oid,
                "the record names the relation this run created, as pg_class.oid says it"
            );
            cells(&new)
        }
        other => panic!("the record for the INSERT is not an INSERT: {other:?}"),
    };
    println!("probe generated_in_image: catalog has {stored_cols} stored generated column(s); the image is {image:?}");
    // The generated value is `upper(v) || '!'` = "ABC!" — chosen so it differs from every base
    // cell by CONTENT, not case: a probe that ignored case would answer on the base column's own
    // "abc" and prove nothing.
    let image_carries_generated = image.iter().flatten().any(|v| v == "ABC!");
    assert!(
        !image_carries_generated,
        "the image of a row whose STORED generated column the catalog knows ({stored_cols} of them) \
         carries its value — pgoutput is publishing generated columns, which the flag and \
         `pgsrc::preflight` both say it does not: {image:?}"
    );
    assert_eq!(
        caps.generated_in_image, image_carries_generated,
        "`generated_in_image` must say what the server's images do (pgoutput published none before \
         18 and after 18 only STORED ones on request — lv-super 2026-12-03)"
    );
    assert_eq!(
        image,
        vec![Some("1".to_string()), Some("abc".to_string())],
        "the image is the base row: the two columns the statement named, in column order"
    );

    // (2) `old_image`: the whole old row arrives for the table whose `REPLICA IDENTITY` logs it, and
    // only the key for one that does not. The flag's `true` is the preflight's refusal, not a hope.
    let deleted_rows = deleted_full.rows_of(full_oid);
    assert_eq!(
        deleted_rows.len(),
        1,
        "one DELETE of one row: {deleted_full:?}"
    );
    let (tag, old) = match decode(&deleted_rows[0].1) {
        Message::Delete { old, .. } => old,
        other => panic!("the record for the DELETE is not a DELETE: {other:?}"),
    };
    let old_cells = cells(&old);
    println!("probe old_image (REPLICA IDENTITY FULL): tag {tag:?} cells {old_cells:?}");
    assert_eq!(
        tag,
        OldTuple::Full,
        "a table whose `REPLICA IDENTITY` is FULL sends the whole old row"
    );
    assert_eq!(
        old_cells,
        vec![Some("1".to_string()), Some("abc".to_string())],
        "and the whole old row is every column the image has, so a route can read a unit key out of it"
    );
    assert!(
        caps.old_image,
        "`old_image` is true for a source whose streamed tables were refused at connect unless they \
         log the whole old row (`pgsrc::preflight`), which is the arm the probe above just read"
    );

    // (3) `ddl_in_stream`: the statement between two committed rows sent nothing at all, while the
    // session answered on both sides of it.
    assert_eq!(
        before_ddl
            .rows
            .iter()
            .map(|(_, op, _)| *op)
            .collect::<Vec<_>>(),
        vec![PgOp::Insert],
        "the row before the DDL"
    );
    assert_eq!(
        after_ddl
            .rows
            .iter()
            .map(|(_, op, _)| *op)
            .collect::<Vec<_>>(),
        vec![PgOp::Insert],
        "and the row after it arrived: the session kept answering, so what is missing below is the \
         record, not the stream"
    );
    println!(
        "probe ddl_in_stream: {} item(s) that were not beats arrived around the DDL: {silence:?}",
        silence.len()
    );
    assert!(
        silence.is_empty(),
        "the committed `ALTER TABLE … ADD COLUMN` on a published table (and a `CREATE TABLE` of a \
         table nobody publishes) sent {silence:?}: logical decoding carries no DDL, which is why a \
         layout is reconciled only by the per-flush catalog re-check"
    );
    assert!(
        !caps.ddl_in_stream,
        "`ddl_in_stream` must be false while the stream sends no record for a DDL"
    );

    // (4) `cascades_logged`: one DELETE of the parent arrives as the parent's record AND each child's
    // own record — the whole reason the engine preloads nothing and traces no parent. The children
    // also answer `old_image`'s other arm: a key-only old tuple where the table has only a key.
    let parent_rows = cascade.rows_of(par_oid);
    let child_rows = cascade.rows_of(chd_oid);
    println!(
        "probe cascades_logged: one DELETE of `{par}` arrived as {} record(s) for it and {} for the \
         child ({} record(s) in the transaction)",
        parent_rows.len(),
        child_rows.len(),
        cascade.rows.len()
    );
    assert_eq!(
        parent_rows.iter().map(|(op, _)| *op).collect::<Vec<_>>(),
        vec![PgOp::Delete],
        "the parent's own delete: {cascade:?}"
    );
    assert!(
        !child_rows.is_empty(),
        "the cascade's child rows arrive as the CHILD's own records — a cascade InnoDB logs inside \
         the storage engine and never shows: {cascade:?}"
    );
    assert_eq!(
        chd_name, chd,
        "the OID the child's records named is this run's child table, as pg_catalog said before the \
         teardown"
    );
    for (op, data) in &child_rows {
        assert_eq!(
            *op,
            PgOp::Delete,
            "a cascaded child row is a delete: {cascade:?}"
        );
        let (tag, old) = match decode(data) {
            Message::Delete { old, .. } => old,
            other => panic!("the child's record is not a DELETE: {other:?}"),
        };
        let old_cells = cells(&old);
        assert_eq!(
            tag,
            OldTuple::Key,
            "a table with a primary key and no `REPLICA IDENTITY` sends the key — the shape \
             `pgsrc::preflight` refuses for a streamed table: {old_cells:?}"
        );
        // The key tuple is FULL-WIDTH: pgoutput pads every column outside the replica identity
        // with an 'n' (measured on pg17: a key tuple for a 3-column table carries ncols 3 and
        // reads [Some("11"), None, None]). So "the key alone" on the wire is: one cell carries a
        // value, and it is the primary-key column — which is exactly why a route may not read a
        // unit key out of a key tuple and `pgsrc::preflight` refuses such a table.
        assert_eq!(
            old_cells.len(),
            3,
            "a key tuple is as wide as the table, the non-identity columns sent as null \
             placeholders: {old_cells:?}"
        );
        assert_eq!(
            old_cells.iter().flatten().count(),
            1,
            "and exactly one of its cells carries a value — the key alone: {old_cells:?}"
        );
        assert!(
            matches!(old_cells.first(), Some(Some(v)) if v == "11" || v == "12"),
            "and the cell that carries it is the first column, the primary key, with the row's \
             own id: {old_cells:?}"
        );
    }
    assert!(
        caps.cascades_logged,
        "`cascades_logged` must be true while the server sends the child's rows as its own"
    );
}
