//! PostgreSQL as a SOURCE, the exported-snapshot first build (issue #57, PR S3b), live.
//!
//! Why the servers and not only the lib tests: `src/pgsrc/build.rs` makes one promise the whole
//! first build stands on — **the snapshot exported with the slot is the committed state at the
//! slot's `consistent_point`**: the read that sets it sees exactly that state, and the stream
//! starting at the same number then delivers everything above it. Only a server can answer that:
//! the lib tests pin the statements, the row reads and the ordering rule; these legs create a
//! real slot with `SNAPSHOT 'export'` (on the crate's own walsender session — the command is a
//! walsender command), read by its snapshot on plain sessions, commit a write the read must not
//! see, and let `PgReader` start from the slot's restored position to deliver exactly that write
//! — the pair with no gap and no silent loss, on every major the source floor keeps (pg17,
//! pg18, pg19).
//!
//! The other things only the server answers, each its own leg below:
//! - every identifier shape the requote must carry — double quote, backtick, space, reserved
//!   word, upper/mixed case, non-ASCII — run end to end (lv-super's addendum of 2026-12-11:
//!   each shape a case that fails if `dialect::postgres` requotes wrong), and the result-set's
//!   column names are asserted to **equal the layout's own**, which is the quoted-label rule
//!   (an unquoted alias would come back folded and the assert would fire);
//! - an unaliased expression item is labelled by the layout's column name and still computes
//!   the plan's own expression (the mixed-case name comes back unfolded);
//! - every nullable column arrives as NULL through `try_get` + `cell_value` (the read's own
//!   panic rule — `Row::get` would have died here instead of decoding);
//! - the resume cursor equals the slot's position, and the slot the export made is failover
//!   ready and persistent the moment the export answered (`pg_replication_slots` on a session
//!   that never touched the exporter);
//! - the read's session carries exactly the text forms `cell_value` decodes (`SHOW`, on the
//!   read's own session, from the server).
//!
//! The export session's quiet rule is exercised, not narrated: every leg exports, runs its
//! reads on *other* sessions while the export session sits idle (the protocol retires the
//! snapshot at its next command), and only then drops it and tears the slot down.
//!
//! Where the read comes from: the plans are the analyzer's (`parse_definition` /
//! `referenced_tables` / `plan` over a catalog read out of `pg_catalog`), the layout is
//! `crate::mv::layout_from` over the columns as the source's own catalog names them, and the
//! read text is `Layout::source_sql_family(Family::Postgres, …)` — the family branch S3b grows
//! onto S3b1's seam, the same two calls `mv.rs` makes for the MySQL family. The cell codec is
//! the target's `cell_value`, run by `BuildRead` itself: what these legs assert is the shipped
//! path, not a copy of it.
//!
//! Gated like every other pgsrc leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`, and
//! `LAZYVIEW_TEST_REQUIRE_PG=1` (CI's `integration-pgsrc` job always sets it) turns a missing
//! server into a failure instead of a printed SKIP. Every test here is named `pgsrc_build_…`,
//! the prefix that job's `LAZYVIEW_TEST_STRICT` runs on, so a skip of one of them is a failure.

mod common;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use anyhow::{bail, Context, Result};
use common::pg;
use lazyview::analyze::{parse_definition, ViewPlan};
use lazyview::analyzer::{plan, referenced_tables};
use lazyview::catalog::{Column, TableInfo};
use lazyview::mv::{layout_from, Layout, MvCol};
use lazyview::pgsrc::build::{resume_from, BuildRead, ChunkRows, ExportSession, ExportedSnapshot};
use lazyview::pgsrc::slot::{cursor_text, parse_cursor, slot_name, Slot};
use lazyview::pgsrc::stream::{Config as StreamConfig, PgItem, PgOp, PgReader, ResumeFrom};
use lazyview::pgsrc::transport::Options;
use mysql_async::Value;
use tokio_postgres::Client;

/// How long one `next_item` may take before the leg calls the stream dead (the same bound
/// `tests/pgsrc_items.rs` uses — keepalives keep the session alive well inside it).
const RECV_WAIT: Duration = Duration::from_secs(15);
/// How long the whole stream may take to deliver what the test committed.
const STREAM_DEADLINE: Duration = Duration::from_secs(60);

/// The session settings every source session of these legs gets — the same two the transport's
/// own legs pass, so an export session looks exactly like a streaming one to the server.
fn opts() -> Options {
    Options {
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(500),
    }
}

/// The `(data_type, column_type)` pair `crate::pgsrc::catalog`'s `catalog_types` answers for a
/// `format_type` text — the target's type map read backwards, in the rows these fixtures use.
/// Copied from `tests/pgsrc_source_select.rs` (the same map, so a cell that decodes there
/// decodes here): an unmapped type is a fixture this suite does not know, so it fails rather
/// than planning a column on a guessed kind.
fn catalog_types(pg_type: &str) -> Result<(String, String)> {
    let t = pg_type.trim().to_ascii_lowercase();
    let paren = match (t.find('('), t.rfind(')')) {
        (Some(o), Some(c)) if c > o => t[o..=c].to_string(),
        _ => String::new(),
    };
    let base = t.split('(').next().unwrap_or(t.as_str()).trim();
    let plain = |my: &str| Ok((my.to_string(), format!("{my}{paren}")));
    if base.starts_with("timestamp") {
        return if t.ends_with("with time zone") {
            plain("timestamp")
        } else {
            plain("datetime")
        };
    }
    if base.starts_with("time") {
        return plain("time");
    }
    match base {
        "smallint" => plain("smallint"),
        "integer" => plain("integer"),
        "bigint" => plain("bigint"),
        "boolean" => Ok(("tinyint".into(), "tinyint(1)".into())),
        "numeric" | "decimal" => plain("decimal"),
        "real" => Ok(("float".into(), "float".into())),
        "double precision" => Ok(("double".into(), "double".into())),
        "date" => plain("date"),
        "bytea" => Ok(("varbinary".into(), "varbinary".into())),
        "json" | "jsonb" => Ok(("json".into(), "json".into())),
        "character varying" => plain("varchar"),
        "character" => plain("char"),
        "text" | "uuid" => Ok(("text".into(), "text".into())),
        other => bail!("the suite's catalog map has no row for {other:?}"),
    }
}

/// One table as the loader reads it: `pg_catalog.pg_attribute` (name, `format_type`, NOT NULL)
/// and `pg_catalog.pg_index` (primary key), every cell asked for as the catalog column's own
/// type — the same loader `tests/pgsrc_source_select.rs` proves, so the layout here is built
/// from what `pg_catalog` says, not from what the DDL asked for.
async fn load_table(pg: &Client, schema: &str, name: &str) -> Result<TableInfo> {
    let rows = pg
        .query(
            "SELECT a.attname::text, pg_catalog.format_type(a.atttypid, a.atttypmod)::text, \
                    a.attnotnull \
               FROM pg_catalog.pg_attribute a \
               JOIN pg_catalog.pg_class c ON c.oid = a.attrelid \
               JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
              WHERE n.nspname::text = $1 AND c.relname::text = $2 \
                AND a.attnum > 0 AND NOT a.attisdropped \
              ORDER BY a.attnum",
            &[&schema, &name],
        )
        .await
        .with_context(|| format!("pg_attribute of {schema}.{name}"))?;
    let mut columns = Vec::with_capacity(rows.len());
    for r in &rows {
        let att: Option<String> = r.try_get(0)?;
        let ty: Option<String> = r.try_get(1)?;
        let not_null: Option<bool> = r.try_get(2)?;
        let (att, ty, not_null) = match (att, ty, not_null) {
            (Some(n), Some(t), Some(nn)) => (n, t, nn),
            _ => bail!("{schema}.{name}: a pg_attribute row came back NULL"),
        };
        let (data_type, column_type) = catalog_types(&ty)?;
        let mut col = Column::new(&att, &data_type, &column_type, None, None, None, false);
        col.nullable = !not_null;
        columns.push(col);
    }
    anyhow::ensure!(!columns.is_empty(), "{schema}.{name} has no columns");
    let pk_rows = pg
        .query(
            "SELECT a.attname::text \
               FROM pg_catalog.pg_index i \
               JOIN pg_catalog.pg_class tc ON tc.oid = i.indrelid \
               JOIN pg_catalog.pg_namespace n ON n.oid = tc.relnamespace \
               JOIN pg_catalog.pg_attribute a ON a.attrelid = i.indrelid \
                 AND a.attnum = ANY(i.indkey) \
              WHERE n.nspname::text = $1 AND tc.relname::text = $2 AND i.indisprimary \
              ORDER BY array_position(i.indkey, a.attnum)",
            &[&schema, &name],
        )
        .await
        .with_context(|| format!("pg_index of {schema}.{name}"))?;
    let mut pk = Vec::with_capacity(pk_rows.len());
    for r in &pk_rows {
        let col: Option<String> = r.try_get(0)?;
        pk.push(
            columns
                .iter()
                .position(|c| Some(&c.name) == col.as_ref())
                .with_context(|| {
                    format!("{schema}.{name}: a primary key column outside pg_attribute")
                })?,
        );
    }
    Ok(TableInfo {
        schema: schema.into(),
        name: name.into(),
        columns,
        pk,
        unique_keys: vec![],
        cascades: vec![],
        is_view: false,
        view_bases: vec![],
    })
}

/// The plan of `def` over the catalog `cat` — the analyzer's, not a hand-written text — and the
/// layout `crate::mv::layout_from` derives from the plan plus the columns the source's own
/// catalog answers for the view's shape (`names`, in projection order). This is the PostgreSQL
/// source's half of what `mv::probe` does for MySQL: the names are the server's, the layout
/// rules are the one copy in `mv.rs` (no second layout for this family).
async fn case_of(
    cat: &HashMap<(String, String), Arc<TableInfo>>,
    schema: &str,
    def: &str,
    table: &str,
    names: &[&str],
) -> Result<(ViewPlan, Layout)> {
    let d = parse_definition(&format!("CREATE VIEW lv_build_probe AS {def}"))
        .with_context(|| format!("parse {def}"))?;
    for r in referenced_tables(&d.query, schema) {
        anyhow::ensure!(
            cat.contains_key(&r),
            "{def}: the catalog has no {}.{}",
            r.0,
            r.1
        );
    }
    let plan = plan(&d, schema, cat).with_context(|| format!("plan {def}"))?;
    let src = cat
        .get(&(schema.into(), table.into()))
        .with_context(|| format!("the suite's catalog has no {schema}.{table}"))?;
    let mut cols: Vec<MvCol> = Vec::with_capacity(names.len());
    for n in names {
        let c = src
            .columns
            .iter()
            .find(|c| c.name == *n)
            .with_context(|| format!("{table} has no column {n:?} as the server names it"))?;
        cols.push(MvCol {
            src_name: c.name.clone(),
            name: c.name.clone(),
            column_type: c.column_type.clone(),
            data_type: c.data_type.clone(),
            charset: c.charset.clone(),
            collation: c.collation.clone(),
            nullable: c.nullable,
        });
    }
    let layout = layout_from(&plan, cols).with_context(|| format!("layout of {def}"))?;
    Ok((plan, layout))
}

/// The read text the build will run, taken from the layout's own family branch — the same call
/// `BuildRead::start` makes, exposed here so the leg can inspect the rendered SQL and let the
/// server describe it next to running it.
fn build_read_text(layout: &Layout, plan: &ViewPlan) -> Result<String> {
    layout
        .source_sql_family(lazyview::dialect::Family::Postgres, plan, None)
        .context("the PostgreSQL build read")
}

/// Runs the build read by `exported` on a session of its own: `BuildRead` to exhaustion, plus
/// the result columns exactly as the server described them (prepared from the same rendered
/// text — the quoted labels as the server reads them, not as the layout hoped for them). A
/// fresh session every call, which is the point: a snapshot exported on the (idle) export
/// session is settable by any other session, and a leg may re-run the read while the export
/// session lives.
///
/// The session is `PgDb::client()`, not a bare connect on the DSN: the leg's tables live in the
/// run's own schema, the plan names them the way its operator wrote them (unqualified), and the
/// read resolves those names the way any session of this server does — through `search_path`. A
/// bare connect would resolve them against `public` and answer `relation does not exist`, which
/// is a fact about the session, not about the build.
async fn run_build_read(
    db: &pg::PgDb,
    layout: &Layout,
    plan: &ViewPlan,
    exported: &ExportedSnapshot,
) -> Result<(Vec<String>, Vec<Vec<Value>>)> {
    let reader = db.client().await.context("the build read session")?;
    let mut read = BuildRead::start(&reader, layout, plan, exported)
        .await
        .context("opening the build read")?;
    let text = build_read_text(layout, plan)?;
    let st = reader
        .prepare(&text)
        .await
        .with_context(|| format!("preparing the build read: {text}"))?;
    let names: Vec<String> = st.columns().iter().map(|c| c.name().to_string()).collect();
    let mut rows: Vec<Vec<Value>> = Vec::new();
    loop {
        // Two rows per `FETCH`: the chunking path itself, not one big fetch.
        let chunk = read
            .next_chunk(ChunkRows::new(2)?)
            .await
            .with_context(|| format!("the build read after {} row(s)", rows.len()))?;
        if chunk.is_empty() {
            break;
        }
        rows.extend(chunk);
    }
    read.finish().await.context("finishing the build read")?;
    Ok((names, rows))
}

/// Drops everything a leg created at the server level (the schema's own tables go with the
/// database when the leg ends, but a slot retains WAL and a publication is database-global —
/// neither may outlive the leg). The export session must already be dropped: it is never the
/// slot's holder, but an active streamer would block the drop. Its own fresh session: `Client`
/// is not `Clone` and a [`Slot`] handle takes its session by value (the rule [`Slot`] is
/// documented on), so the handle cannot ride one of the leg's own sessions.
async fn teardown(dsn: &str, slot: &str, publication: &str) {
    let Ok(client) = pg::connect(dsn).await else {
        return;
    };
    let Ok(handle) = Slot::named(client, slot) else {
        return;
    };
    let _ = handle.drop().await;
    let client = handle.into_client();
    let _ = client
        .batch_execute(&format!("DROP PUBLICATION IF EXISTS {publication}"))
        .await;
}

// ---------------------------------------------------------------------------
// The leg: the snapshot is the committed state at the slot's position, and the
// stream from that position carries everything after it
// ---------------------------------------------------------------------------

/// The spec's first acceptance, live and end to end: export the snapshot with the slot, and
/// (a) the read set to that snapshot sees **exactly** the rows committed at or before the slot's
/// `consistent_point` — including the NULL of a nullable column — and (b) a row committed behind
/// the snapshot, present to an ordinary `SELECT`, is invisible to the read (on a second fresh
/// session, while the export session sits idle) and then delivered by `PgReader` starting from
/// the slot's restored position, with its commit's end at or above the snapshot's point. The
/// read and the stream are one coverage: nothing missed, nothing the first build already had
/// replayed from below.
#[tokio::test]
async fn pgsrc_build_export_snapshot_read_sees_the_slot_point_and_the_stream_covers_the_rest() {
    const TEST: &str =
        "pgsrc_build_export_snapshot_read_sees_the_slot_point_and_the_stream_covers_the_rest";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let server = &servers[0];
    let db = pg::new_pg_db(server, "buildsnap").await.unwrap();
    let sfx: u32 = rand::random();
    let tbl = format!("lv_bld_orders_{sfx}");
    let publication = format!("lv_bld_pub_{sfx}");
    let instance = format!("bld{sfx}");
    let slot = slot_name(&instance);

    let pg = db.client().await.unwrap();
    pg.batch_execute(&format!(
        "CREATE TABLE {tbl}(id bigint PRIMARY KEY, v text); \
         INSERT INTO {tbl}(id, v) VALUES (1, 'before'), (2, NULL); \
         CREATE PUBLICATION {publication} FOR TABLE {tbl}"
    ))
    .await
    .expect("the source table, its rows and its publication");

    let src = load_table(&pg, &db.schema, &tbl).await.unwrap();
    let mut cat: HashMap<(String, String), Arc<TableInfo>> = HashMap::new();
    cat.insert((src.schema.clone(), src.name.clone()), Arc::new(src));
    let def = format!("SELECT id, v FROM {tbl}");
    let (plan, layout) = case_of(&cat, &db.schema, &def, &tbl, &["id", "v"])
        .await
        .unwrap();

    // (a) the export and its read. The export session stays open and idle across both reads —
    // the protocol's rule is that its next command, or its close, retires the snapshot.
    let session = ExportSession::open(&db.dsn, &slot, &publication, &opts())
        .await
        .expect("the export session");
    assert_eq!(session.name(), slot);
    let exported = session.export().await.expect("the export");
    let (names, rows) = run_build_read(&db, &layout, &plan, &exported)
        .await
        .expect("the build read by the exported snapshot");
    assert_eq!(
        names,
        vec!["id".to_string(), "v".to_string()],
        "the read's columns are the layout's own, exact"
    );
    assert!(
        exported.consistent_point > 0,
        "the slot answered its position"
    );

    // (b) a write committed behind the snapshot…
    let writer = db.client().await.unwrap();
    writer
        .execute(
            &format!("INSERT INTO {tbl}(id, v) VALUES (3, $1)"),
            &[&"after".to_string()],
        )
        .await
        .expect("the INSERT committed behind the snapshot");
    let visible: i64 = writer
        .query_one(&format!("SELECT count(*)::bigint FROM {tbl}"), &[])
        .await
        .unwrap()
        .try_get(0)
        .unwrap();
    assert_eq!(
        visible, 3,
        "the write is on the server for anybody who looks now"
    );
    drop(writer);

    // …invisible to a second fresh read session set to the same snapshot…
    let (names2, rows2) = run_build_read(&db, &layout, &plan, &exported)
        .await
        .expect("the second read by the same still-living snapshot");
    assert_eq!(names2, names, "the same read text, the same descriptors");
    drop(session); // the snapshot is spent; the slot outlives its exporter.

    // …and delivered by the stream that starts at the slot. `PgReader::connect` finds the
    // existing slot (the instance's own name) and starts from its restored position — the
    // position `resume_from` says this build streams from.
    //
    // This line is also the live proof of the reuse path, and it is what found that the path could
    // not run: the exported slot is already there by definition, so `connect` met
    // `replication slot "…" already exists` and treated it as a failure — the match asked the
    // TOP sentence of the error for the server's words, and that sentence is `Slot::create`'s own
    // (`creating the replication slot …`). The reuse decision now reads the SQLSTATE (42710
    // duplicate_object) from the whole chain, and `is_already_there`'s lib test in
    // `src/pgsrc/stream.rs` pins the shape this leg meets.
    let mut reader = PgReader::connect(&StreamConfig {
        dsn: &db.dsn,
        instance_id: &instance,
        publication: &publication,
        connect_timeout: Duration::from_secs(10),
        status_interval: Duration::from_millis(500),
        resume_from: ResumeFrom::FirstStream,
    })
    .await
    .expect("the stream of the slot the build exported");

    let deadline = Instant::now() + STREAM_DEADLINE;
    let mut row_rel: Option<u32> = None;
    let mut row_op: Option<PgOp> = None;
    let mut commit_end = 0u64;
    let mut commit_cursor = String::new();
    while Instant::now() < deadline && commit_end == 0 {
        let item = tokio::time::timeout(RECV_WAIT, reader.next_item())
            .await
            .expect("an item within the recv bound")
            .expect("the stream stays readable")
            .expect("the server does not end the stream");
        match item {
            PgItem::Row { rel_id, op, .. } => {
                if row_rel.is_none() {
                    row_rel = Some(rel_id);
                    row_op = Some(op);
                }
            }
            PgItem::Commit { end, cursor } if row_rel.is_some() => {
                commit_end = end;
                commit_cursor = cursor;
            }
            _ => {}
        }
    }
    // The stream's own description of the relation its row named, taken while the reader lives.
    let described_name = row_rel.map(|rel| {
        reader
            .table(rel)
            .unwrap_or_else(|e| panic!("the stream described the table its row names: {e:#}"))
            .name
            .clone()
    });
    drop(reader);
    // Teardown before the asserts (the house rule: a failure leaves no slot holding WAL).
    teardown(&db.dsn, &slot, &publication).await;

    let described_name = described_name.expect("the post-export INSERT arrived on the stream");
    assert_eq!(described_name, tbl, "the row is ours");
    assert_eq!(row_op, Some(PgOp::Insert), "the row is the INSERT");
    assert!(
        commit_end >= exported.consistent_point,
        "the transaction the read did not see commits at {} — at or above the snapshot's point \
         {}: the pair covers the timeline",
        cursor_text(commit_end),
        cursor_text(exported.consistent_point)
    );
    // The commit's cursor is the number the build would persist as its resume — and it parses
    // back to exactly that number.
    assert_eq!(parse_cursor(&commit_cursor).unwrap(), commit_end);

    // The snapshot's verdicts, last so every server object is already gone: the read saw the
    // committed state at the point — both original rows, the NULL decoded as NULL (not a panic,
    // not an empty string) — and never saw the row committed behind it.
    let mut saw: Vec<(i64, Option<Vec<u8>>)> = rows
        .into_iter()
        .map(|mut r| {
            let v = r.pop().unwrap();
            let id = r.pop().unwrap();
            let Value::Int(id) = id else {
                panic!("the bigint key decodes to Int, got {id:?}")
            };
            let v = match v {
                Value::NULL => None,
                Value::Bytes(b) => Some(b),
                other => panic!("the text column decodes to Bytes or NULL, got {other:?}"),
            };
            (id, v)
        })
        .collect();
    saw.sort();
    assert_eq!(
        saw,
        vec![(1, Some(b"before".to_vec())), (2, None)],
        "the read sees exactly the committed state at the slot's point"
    );
    assert_eq!(
        rows2.len(),
        2,
        "the snapshot still does not see the post-export INSERT, on a second session"
    );
}

// ---------------------------------------------------------------------------
// The resume cursor, the slot position, the failover flag
// ---------------------------------------------------------------------------

/// The resume rule against the server's own numbers: a first build's resume cursor equals the
/// slot's `consistent_point` (`resume_from(…, None)`), the same text `Cursor` persists and
/// `Slot` parses; a saved position below the point is refused rather than trusted; and the slot
/// the export made is there, `failover = true` (the HA flag the floor requires) and persistent,
/// visible on a session that never touched the exporter.
#[tokio::test]
async fn pgsrc_build_resume_cursor_equals_the_slot_position() {
    const TEST: &str = "pgsrc_build_resume_cursor_equals_the_slot_position";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "buildresume").await.unwrap();
    let sfx: u32 = rand::random();
    let slot = slot_name(&format!("res{sfx}"));
    // The export works against an empty database too: no tables, no publication — the statement
    // is about the slot and the snapshot, and this leg is about their numbers.
    let session = ExportSession::open(&db.dsn, &slot, &format!("lv_unused_pub_{sfx}"), &opts())
        .await
        .expect("the export session");
    let exported = session.export().await.expect("exporting the snapshot");
    drop(session);

    // The cursor is the slot's own position, in the one form the metadata persists.
    let resume = resume_from(&exported, None).unwrap();
    assert_eq!(resume, exported.consistent_point);
    assert_eq!(
        parse_cursor(&cursor_text(resume)).unwrap(),
        resume,
        "the persisted text round-trips to the slot's number"
    );
    // A saved position at the point or past it survives; below it is the refused mispair.
    assert_eq!(
        resume_from(&exported, Some(resume + 7)).unwrap(),
        resume + 7
    );
    let e = resume_from(&exported, Some(resume.saturating_sub(1)))
        .unwrap_err()
        .to_string();
    assert!(e.contains("below"), "{e}");

    // The server agrees the slot is there — on a session that never touched the exporter, so
    // "persistent the moment the statement answered" is the server's word, not ours — and its
    // numbers are sane beside the export's (a fresh slot: `restart_lsn` at or below the point,
    // no flush acked yet). The handle takes its own session by value: `Client` is not `Clone`.
    let handle = Slot::named(db.client().await.unwrap(), &slot).unwrap();
    let current = handle
        .current()
        .await
        .unwrap()
        .expect("the slot the export just made, visible on another session");
    teardown(&db.dsn, &slot, &format!("lv_unused_pub_{sfx}")).await;
    assert!(
        current.failover,
        "the first build's slot is failover ready like every slot of this instance"
    );
    assert!(
        current
            .restart_lsn
            .is_some_and(|r| r <= exported.consistent_point),
        "restart {:?} <= consistent {}",
        current.restart_lsn.map(cursor_text),
        cursor_text(exported.consistent_point)
    );
    // A failover-ready slot is created WITH its flush point: the server writes the consistent
    // point into `confirmed_flush_lsn` at the create, which is the number a standby resumes from
    // (an ordinary slot leaves it NULL until a client first acks — this instance asks for
    // FAILOVER true on every slot, including the build's). So the resume cursor the build would
    // persist is not our invention: it is the position the server itself wrote into the slot, on
    // a session that never spoke to the exporter.
    assert_eq!(
        current.confirmed_flush_lsn,
        Some(exported.consistent_point),
        "the slot's own flush point is the export's consistent point: server {}, export {}",
        current
            .confirmed_flush_lsn
            .map(cursor_text)
            .unwrap_or_else(|| "NULL".to_string()),
        cursor_text(exported.consistent_point),
    );
}

// ---------------------------------------------------------------------------
// Every identifier shape, requoted and run
// ---------------------------------------------------------------------------

/// The addendum's live proof, one column per shape: names carrying a double quote, a backtick,
/// a space, a reserved word, upper/mixed case and non-ASCII characters are created quoted,
/// reach the plan backtick-quoted (the flavor its renderer writes), are requoted by the build
/// read, and run. Three asserts per shape: the rendered text carries that column's label
/// quoted and exact, the read's CELLS carry that column's own value (a requote that picked the
/// wrong column or died is caught here), and the result set's column names equal the LAYOUT's
/// names exactly (an unquoted label would come back folded and fire this assert).
#[tokio::test]
async fn pgsrc_build_read_labels_every_identifier_shape_the_live_server_holds() {
    const TEST: &str = "pgsrc_build_read_labels_every_identifier_shape_the_live_server_holds";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "buildshapes").await.unwrap();
    let sfx: u32 = rand::random();
    let publication = format!("lv_bld_shapes_pub_{sfx}");

    // One table, one column per shape — each column carries its own tagged value so a shifted
    // read cannot pass. `id` (folded), `Case`, `Weird Name`, `has"quote`, ``with`tick``,
    // `select` (a reserved word), `Ünïcodé` (non-ASCII). The names are written as PostgreSQL
    // keeps them; the definitions reach the analyzer in the plan renderer's own backtick flavor.
    let tbl = format!("lv_bld_shapes_{sfx}");
    let pg = db.client().await.unwrap();
    pg.batch_execute(&format!(
        "CREATE TABLE {tbl}( \
             id bigint PRIMARY KEY, \
             \"Case\" text, \"Weird Name\" text, \"has\"\"quote\" text, \
             \"with`tick\" text, \"select\" text, \"Ünïcodé\" text \
         ); \
         INSERT INTO {tbl}(id, \"Case\", \"Weird Name\", \"has\"\"quote\", \"with`tick\", \
                           \"select\", \"Ünïcodé\") \
         VALUES (1, 'a', 'b', 'c', 'd', 'e', 'f'); \
         CREATE PUBLICATION {publication} FOR TABLE {tbl}"
    ))
    .await
    .expect("the shapes table");

    let src = load_table(&pg, &db.schema, &tbl).await.unwrap();
    // The server kept the case and the odd characters exactly: this is the catalog the layout
    // of a PostgreSQL source is built from.
    let want_cols = [
        "id",
        "Case",
        "Weird Name",
        "has\"quote",
        "with`tick",
        "select",
        "Ünïcodé",
    ];
    let got: Vec<&str> = src.columns.iter().map(|c| c.name.as_str()).collect();
    assert_eq!(
        got, want_cols,
        "the server answers the names it was given, exactly"
    );

    let mut cat: HashMap<(String, String), Arc<TableInfo>> = HashMap::new();
    cat.insert((src.schema.clone(), src.name.clone()), Arc::new(src));
    // The definition in the flavor the plan's renderer writes: this family's odd names arrive
    // from a MySQL-flavored text between backticks — exactly what the requote exists to carry.
    // Only the name's OWN quote character doubles in that flavor: a double quote inside a
    // backtick name is an ordinary character (`with``tick` is the name with one backtick in it,
    // as [`unquoted_name`] unfolds it), which is why the two shapes are written differently here.
    let def = format!(
        "SELECT id, `Case`, `Weird Name`, `has\"quote`, `with``tick`, `select`, `Ünïcodé` FROM {tbl}"
    );
    let (plan, layout) = case_of(&cat, &db.schema, &def, &tbl, &want_cols)
        .await
        .unwrap();
    let text = build_read_text(&layout, &plan).unwrap();
    for shape in want_cols {
        let label = format!("\"{}\"", shape.replace('"', "\"\""));
        assert!(
            text.contains(&format!("AS {label}")),
            "the label of `{shape}` is quoted and exact in: {text}"
        );
    }

    let instance = format!("shp{sfx}");
    let slot = slot_name(&instance);
    let session = ExportSession::open(&db.dsn, &slot, &publication, &opts())
        .await
        .expect("the export session");
    let exported = session.export().await.expect("the export");
    let (names, rows) = run_build_read(&db, &layout, &plan, &exported)
        .await
        .expect("the shapes read");
    drop(session);
    teardown(&db.dsn, &slot, &publication).await;

    assert_eq!(
        names, want_cols,
        "the result set names every column exactly as the layout does, on this server"
    );
    assert_eq!(rows.len(), 1);
    let cells: Vec<Option<Vec<u8>>> = rows[0]
        .iter()
        .skip(1)
        .map(|v| match v {
            Value::Bytes(b) => Some(b.clone()),
            Value::NULL => None,
            other => panic!("a text column decoded as {other:?}"),
        })
        .collect();
    assert_eq!(
        cells,
        ["a", "b", "c", "d", "e", "f"]
            .iter()
            .map(|s| Some(s.as_bytes().to_vec()))
            .collect::<Vec<_>>(),
        "each shape's column carried its own value: the requote picked the right column for every one of them"
    );
}

// ---------------------------------------------------------------------------
// The unaliased expression item, the NULLs, the session forms
// ---------------------------------------------------------------------------

/// The addendum's (4) and (5) end to end: a view whose second item is an expression with no
/// `AS` in the plan's text — the shape the unlabeled read refuses — takes the **layout's own**
/// column name as its label, quoted: the mixed-case `Double X2` comes back from the server
/// exactly that way (an unquoted alias would have been folded, and this assert fires), and the
/// value is the plan's own expression, not a re-render of it.
#[tokio::test]
async fn pgsrc_build_unaliased_expression_item_takes_the_layout_name() {
    const TEST: &str = "pgsrc_build_unaliased_expression_item_takes_the_layout_name";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "buildexpr").await.unwrap();
    let sfx: u32 = rand::random();
    let tbl = format!("lv_bld_expr_{sfx}");
    let publication = format!("lv_bld_expr_pub_{sfx}");
    let pg = db.client().await.unwrap();
    pg.batch_execute(&format!(
        "CREATE TABLE {tbl}(id bigint PRIMARY KEY); \
         INSERT INTO {tbl}(id) VALUES (4), (21); \
         CREATE PUBLICATION {publication} FOR TABLE {tbl}"
    ))
    .await
    .expect("the expression table");

    let src = load_table(&pg, &db.schema, &tbl).await.unwrap();
    // The catalog and this leg both need the table: the map gets a clone, the leg keeps the
    // original to read the key column's types from below.
    let mut cat: HashMap<(String, String), Arc<TableInfo>> = HashMap::new();
    cat.insert(
        (src.schema.clone(), src.name.clone()),
        Arc::new(src.clone()),
    );
    // The plan's text carries `id * 2` with no name of its own; the layout names the column
    // `Double X2` — the name a source probe with a column list gives it, in the case the view
    // was defined with.
    let def = format!("SELECT id, id * 2 FROM {tbl}");
    let d = parse_definition(&format!("CREATE VIEW lv_build_probe AS {def}")).unwrap();
    let plan = plan(&d, &db.schema, &cat).unwrap();
    let id_col = src.columns.iter().find(|c| c.name == "id").unwrap();
    let cols = vec![
        MvCol {
            src_name: "id".into(),
            name: "id".into(),
            column_type: id_col.column_type.clone(),
            data_type: id_col.data_type.clone(),
            charset: None,
            collation: None,
            nullable: false,
        },
        MvCol {
            src_name: "Double X2".into(),
            name: "Double X2".into(),
            column_type: "bigint".into(),
            data_type: "bigint".into(),
            charset: None,
            collation: None,
            nullable: false,
        },
    ];
    let layout = layout_from(&plan, cols).unwrap();
    let text = build_read_text(&layout, &plan).unwrap();
    assert!(
        text.contains("AS \"Double X2\""),
        "the layout names the item the plan left nameless: {text}"
    );

    let instance = format!("exp{sfx}");
    let slot = slot_name(&instance);
    let session = ExportSession::open(&db.dsn, &slot, &publication, &opts())
        .await
        .expect("the export session");
    let exported = session.export().await.expect("the export");
    let (names, rows) = run_build_read(&db, &layout, &plan, &exported)
        .await
        .expect("the expression read");
    drop(session);
    teardown(&db.dsn, &slot, &publication).await;

    assert_eq!(
        names,
        vec!["id".to_string(), "Double X2".to_string()],
        "the folded-alias trap: the label is the layout's, quoted, case kept — the server did not fold it"
    );
    let mut pairs: Vec<(i64, i64)> = rows
        .into_iter()
        .map(|mut r| {
            let Value::Int(v) = r.pop().unwrap() else {
                panic!("bigint to Int")
            };
            let Value::Int(i) = r.pop().unwrap() else {
                panic!("bigint to Int")
            };
            (i, v)
        })
        .collect();
    pairs.sort();
    assert_eq!(
        pairs,
        vec![(4, 8), (21, 42)],
        "the expression is the plan's own, computed live"
    );
}

/// Every nullable column, live, in one row of all-NULL: each arrives as `Value::NULL` through
/// `try_get` + `cell_value` (the exact `Option<&str>` read the module promises — `Row::get`
/// would have panicked this leg down), beside a row with a value in every one of them, and the
/// NOT NULL key never NULL.
#[tokio::test]
async fn pgsrc_build_nullable_columns_arrive_as_nulls() {
    const TEST: &str = "pgsrc_build_nullable_columns_arrive_as_nulls";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "buildnull").await.unwrap();
    let sfx: u32 = rand::random();
    let tbl = format!("lv_bld_null_{sfx}");
    let publication = format!("lv_bld_null_pub_{sfx}");
    let pg = db.client().await.unwrap();
    pg.batch_execute(&format!(
        "CREATE TABLE {tbl}( \
             id bigint PRIMARY KEY, t text, n integer, m numeric(10,2), \
             ts timestamp, jb jsonb, raw bytea \
         ); \
         INSERT INTO {tbl}(id) VALUES (1); \
         INSERT INTO {tbl}(id, t, n, m, ts, jb, raw) \
         VALUES (2, 'x', 7, '1.25', '2026-12-13 01:02:03', '{{\"k\": 1}}'::jsonb, '\\x0aff'::bytea); \
         CREATE PUBLICATION {publication} FOR TABLE {tbl}"
    ))
        .await
        .expect("the nullable table");

    let src = load_table(&pg, &db.schema, &tbl).await.unwrap();
    let names = ["id", "t", "n", "m", "ts", "jb", "raw"];
    let mut cat: HashMap<(String, String), Arc<TableInfo>> = HashMap::new();
    cat.insert((src.schema.clone(), src.name.clone()), Arc::new(src));
    let def = format!("SELECT id, t, n, m, ts, jb, raw FROM {tbl}");
    let (plan, layout) = case_of(&cat, &db.schema, &def, &tbl, &names).await.unwrap();
    for (i, n) in names.iter().enumerate() {
        assert_eq!(
            layout.cols[i].nullable,
            *n != "id",
            "{n} keeps the nullability the catalog answered"
        );
    }

    let instance = format!("nul{sfx}");
    let slot = slot_name(&instance);
    let session = ExportSession::open(&db.dsn, &slot, &publication, &opts())
        .await
        .expect("the export session");
    let exported = session.export().await.expect("the export");
    let (col_names, rows) = run_build_read(&db, &layout, &plan, &exported)
        .await
        .expect("the nullable read");
    drop(session);
    teardown(&db.dsn, &slot, &publication).await;
    assert_eq!(col_names, names.to_vec());
    assert_eq!(rows.len(), 2);
    let all_null = rows
        .iter()
        .find(|r| matches!(r[0], Value::Int(1)))
        .expect("the all-NULL row");
    for (i, v) in all_null.iter().enumerate().skip(1) {
        assert_eq!(
            v,
            &Value::NULL,
            "nullable column {} of the NULL row decoded as {v:?}",
            names[i]
        );
    }
    let full = rows
        .iter()
        .find(|r| matches!(r[0], Value::Int(2)))
        .expect("the filled row");
    assert_eq!(full[1], Value::Bytes(b"x".to_vec()), "text");
    assert_eq!(full[2], Value::Int(7), "integer");
    assert!(
        !full.contains(&Value::NULL),
        "no cell of the filled row is NULL"
    );
}

/// The session the read runs in is the session the codec is written for: `BuildRead::start`
/// sets the four forms itself, and the server says so (this leg is what keeps a role- or
/// database-level `ALTER … SET` from quietly changing a text form under the decoding above).
#[tokio::test]
async fn pgsrc_build_read_runs_the_session_forms_the_codec_decodes() {
    const TEST: &str = "pgsrc_build_read_runs_the_session_forms_the_codec_decodes";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "buildguc").await.unwrap();
    let sfx: u32 = rand::random();
    let tbl = format!("lv_bld_guc_{sfx}");
    let publication = format!("lv_bld_guc_pub_{sfx}");
    let pg = db.client().await.unwrap();
    pg.batch_execute(&format!(
        "CREATE TABLE {tbl}(id bigint PRIMARY KEY, v text); \
         CREATE PUBLICATION {publication} FOR TABLE {tbl}"
    ))
    .await
    .expect("the table");
    let src = load_table(&pg, &db.schema, &tbl).await.unwrap();
    let mut cat: HashMap<(String, String), Arc<TableInfo>> = HashMap::new();
    cat.insert((src.schema.clone(), src.name.clone()), Arc::new(src));
    let def = format!("SELECT id, v FROM {tbl}");
    let (plan, layout) = case_of(&cat, &db.schema, &def, &tbl, &["id", "v"])
        .await
        .unwrap();

    let instance = format!("guc{sfx}");
    let slot = slot_name(&instance);
    let session = ExportSession::open(&db.dsn, &slot, &publication, &opts())
        .await
        .expect("the export session");
    let exported = session.export().await.expect("the export");
    let reader = db.client().await.unwrap();
    let mut read = BuildRead::start(&reader, &layout, &plan, &exported)
        .await
        .expect("the GUC read opens");
    // What this very session answers for the four forms — not what the code meant to set.
    let mut got: Vec<(String, String)> = Vec::new();
    for name in [
        "TimeZone",
        "DateStyle",
        "bytea_output",
        "extra_float_digits",
    ] {
        let v: String = reader
            .query_one(&format!("SHOW {name}"), &[])
            .await
            .unwrap()
            .try_get(0)
            .unwrap();
        got.push((name.into(), v));
    }
    read.next_chunk(ChunkRows::new(10).expect("10 rows is a chunk"))
        .await
        .unwrap();
    read.finish().await.unwrap();
    drop(reader);
    drop(session);
    teardown(&db.dsn, &slot, &publication).await;
    assert_eq!(
        got,
        vec![
            ("TimeZone".into(), "UTC".into()),
            ("DateStyle".into(), "ISO, MDY".into()),
            ("bytea_output".into(), "hex".into()),
            ("extra_float_digits".into(), "1".into()),
        ],
        "the read's own session carries the forms cell_value decodes"
    );
}
