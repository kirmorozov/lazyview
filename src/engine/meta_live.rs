//! The engine's own PostgreSQL metadata store and leadership lock, live (M1b of #57): the
//! connection the engine builds for a `postgres://` metadata endpoint ([`meta_role_opts`],
//! [`connect_meta_wait`], the role's [`RoleConn`]) and the lock it opens there ([`open_lock`]), on
//! every server in `LAZYVIEW_TEST_PG_DSNS` (`crate::livetest`; `LAZYVIEW_TEST_REQUIRE_PG=1` turns a
//! missing server into a failure). Each leg runs in a database of its own whose name is the schema
//! the engine has to create, so the schema's absence before and presence after are both asked.

use super::connect::{connect_meta_wait, meta_role_opts, RoleConn};
use super::startup::{open_lock, LockStart};
use super::{LeaderState, Writes};
use crate::coord;
use crate::livetest::{servers, Server};
use crate::meta::{self, MetaStore, StateUpdate};
use crate::metrics::Metrics;
use crate::source::Flavor;
use crate::stats::{BuiltIndex, CarryIndex, FailedIndex, PendingIndex};
use anyhow::{bail, Context, Result};
use std::sync::Arc;
use std::time::Duration;
use tokio::sync::watch;
use tokio_postgres::{Client, NoTls};

/// The statement bound of the engine-built connection, as `LAZYVIEW_TARGET_TIMEOUT_MS` gives it.
const BOUND: Duration = Duration::from_secs(10);
/// How long a condition the leg waits for may take: the lock's standby poll backs off to 5 s.
const WAIT: Duration = Duration::from_secs(30);
const INSTANCE: &str = "lvm1b";
/// A DSN no MySQL server answers: the source DSN `meta_role_opts` falls back to when no metadata
/// endpoint is named. These legs always name one, so it is never dialled.
const UNUSED_SOURCE: &str = "mysql://unused@127.0.0.1:1/unused";

/// A database of the leg's own on one server, dropped (with its sessions) at the end.
struct FreshDb {
    admin: Client,
    name: String,
    dsn: String,
}

async fn connect(dsn: &str) -> Result<Client> {
    let (client, conn) = tokio_postgres::connect(dsn, NoTls)
        .await
        .with_context(|| format!("connecting to {}", crate::config::safe_dsn(dsn)))?;
    tokio::spawn(async move {
        let _ = conn.await;
    });
    Ok(client)
}

/// `dsn` with its database replaced by `db`, the query string kept.
fn with_db(dsn: &str, db: &str) -> String {
    let (head, rest) = dsn.split_once("://").unwrap_or(("postgres", dsn));
    let (authority, tail) = rest.split_once('/').unwrap_or((rest, ""));
    let query = tail.find('?').map_or("", |i| &tail[i..]);
    format!("{head}://{authority}/{db}{query}")
}

impl FreshDb {
    async fn new(server: &Server, tag: &str) -> Result<FreshDb> {
        static SEQ: std::sync::atomic::AtomicUsize = std::sync::atomic::AtomicUsize::new(0);
        let n = SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        let name = format!("lvm1b_{tag}_{}_{n}", std::process::id());
        let admin = connect(&server.dsn).await?;
        admin
            .batch_execute(&format!("CREATE DATABASE {name}"))
            .await
            .with_context(|| format!("[{}] CREATE DATABASE {name}", server.flavor))?;
        let dsn = with_db(&server.dsn, &name);
        Ok(FreshDb { admin, name, dsn })
    }

    async fn drop_db(self) -> Result<()> {
        self.admin
            .batch_execute(&format!(
                "DROP DATABASE IF EXISTS {} WITH (FORCE)",
                self.name
            ))
            .await
            .with_context(|| format!("DROP DATABASE {}", self.name))
    }
}

async fn schema_present(c: &Client, schema: &str) -> Result<bool> {
    Ok(c.query_opt(
        "SELECT 1 FROM pg_catalog.pg_namespace WHERE nspname = $1",
        &[&schema],
    )
    .await?
    .is_some())
}

/// The relations of `schema`, sorted, as `relname:relkind`.
async fn relations(c: &Client, schema: &str) -> Result<Vec<String>> {
    let rows = c
        .query(
            "SELECT c.relname::text || ':' || c.relkind::text FROM pg_catalog.pg_class c \
             JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
             WHERE n.nspname = $1 AND c.relkind IN ('r', 'v') ORDER BY 1",
            &[&schema],
        )
        .await?;
    rows.iter()
        .map(|r| r.try_get::<_, String>(0).context("relation name"))
        .collect()
}

/// The engine's metadata role on `dsn`, exactly as `Engine::start` builds it.
async fn engine_store(dsn: &str, metrics: &Arc<Metrics>) -> Result<RoleConn<MetaStore>> {
    let opts = meta_role_opts(Some(dsn), UNUSED_SOURCE)?;
    if !matches!(opts, crate::target::Opts::Postgres(_)) {
        bail!("a postgres:// metadata DSN was not read as the PostgreSQL store");
    }
    let (_tx, mut rx) = watch::channel(false);
    let store = connect_meta_wait(&opts, "metadata store", metrics, &mut rx, 5)
        .await?
        .context("no shutdown was asked for")?;
    Ok(RoleConn::new(store, opts, BOUND, metrics).with_statement_deadline(BOUND))
}

fn update<'a>(name: &'a str, state: &'a str) -> StateUpdate<'a> {
    StateUpdate {
        name,
        target: "mv_a",
        definition_id: 7,
        hash: "0123456789abcdef",
        mode: "full",
        detail: Some("det"),
        route: Some("rt"),
        access: Some("acc"),
        state,
        error: None,
        managed: false,
        rebuild_served: 0,
    }
}

async fn last_error(c: &Client, schema: &str, name: &str) -> Result<Option<String>> {
    let row = c
        .query_one(
            &format!(
                "SELECT last_error FROM {}.\"_lazyview_state\" WHERE name = $1 AND target = 'mv_a'",
                crate::target::postgres::quote_ident(schema)
            ),
            &[&name],
        )
        .await?;
    row.try_get::<_, Option<String>>(0)
        .context("_lazyview_state.last_error")
}

/// The setup run creates the schema the DSN names and lazyview's tables in it; the operations
/// run's check refuses before that and passes after; then every accessor of `crate::meta` goes
/// through the engine-built connection and comes back with what it wrote.
async fn round_trip(server: &Server, db: &FreshDb) -> Result<()> {
    let metrics = Arc::new(Metrics::default());
    let check = connect(&db.dsn).await?;
    let mut m = engine_store(&db.dsn, &metrics).await?;
    let schema = db.name.clone();
    let s = schema.as_str();
    if schema_present(&check, s).await? {
        bail!("[{}] schema {s} exists before the setup run", server.flavor);
    }
    match m.run(async |c| meta::verify(c, s, s).await).await {
        Err(e) if e.is::<meta::SetupRequired>() => {}
        other => bail!("the operations run's check before setup answered {other:?}"),
    }
    m.run(async |c| meta::ensure(c, s, s).await).await?;
    m.run(async |c| meta::ensure(c, s, s).await).await?;
    let rels = relations(&check, s).await?;
    let want = [
        "_lazyview:r",
        "_lazyview_overview:v",
        "_lazyview_state:r",
        "_lazyview_status:r",
    ];
    if rels != want {
        bail!(
            "[{}] the schema holds {rels:?}, not {want:?}",
            server.flavor
        );
    }
    m.run(async |c| meta::verify(c, s, s).await).await?;

    // Definitions: the management user's row, read back.
    check
        .execute(
            &format!(
                "INSERT INTO {}.\"_lazyview\" (definition, enabled) VALUES ($1, true)",
                crate::target::postgres::quote_ident(s)
            ),
            &[&"CREATE VIEW v AS SELECT 1"],
        )
        .await?;
    let defs = m.run(async |c| meta::load_definitions(c, s).await).await?;
    if defs.len() != 1 || defs[0].definition != "CREATE VIEW v AS SELECT 1" {
        bail!("load_definitions answered {} row(s)", defs.len());
    }

    // State rows.
    m.run(async |c| meta::set_state(c, update("v", "ready")).await)
        .await?;
    m.run(async |c| meta::set_state(c, update("v_old", "ready")).await)
        .await?;
    m.run(async |c| meta::set_last_error(c, "v", "mv_a", Some("late")).await)
        .await?;
    if last_error(&check, s, "v").await?.as_deref() != Some("late") {
        bail!("set_last_error did not land");
    }
    let pending = [PendingIndex {
        target: "mv_a".into(),
        index: "i_p".into(),
        since_unix: 100,
    }];
    let built = [BuiltIndex {
        target: "mv_a".into(),
        index: "i_b".into(),
    }];
    let carry = [CarryIndex {
        target: "mv_a".into(),
        index: "i_c".into(),
        columns: vec!["c1".into()],
        parts: vec![None],
        unique: false,
        fulltext: false,
    }];
    let failed = [FailedIndex {
        target: "mv_a".into(),
        index: "i_f".into(),
        fingerprint: "ff".into(),
        reason: "boom".into(),
        since_unix: 200,
    }];
    m.run(async |c| meta::set_pending_indexes(c, "v", "mv_a", &pending).await)
        .await?;
    m.run(async |c| meta::set_built_indexes(c, "v", "mv_a", &built).await)
        .await?;
    m.run(async |c| meta::set_carry_indexes(c, "v", "mv_a", &carry).await)
        .await?;
    m.run(async |c| meta::set_failed_indexes(c, "v", "mv_a", &failed).await)
        .await?;
    let targets = ["mv_a".to_string()];
    m.run(async |c| meta::serve_rebuild(c, 7, "v", &targets, 3).await)
        .await?;
    let rows = m.run(async |c| meta::load_state(c).await).await?;
    let row = rows
        .get(&("v".to_string(), "mv_a".to_string()))
        .context("load_state lost the row set_state wrote")?;
    if row.state != "ready"
        || row.rebuild_served != 3
        || row.pending_indexes.len() != 1
        || row.built_indexes.len() != 1
        || row.carry_indexes.len() != 1
        || row.failed_indexes.len() != 1
    {
        bail!(
            "the row came back as state {} served {} indexes {}/{}/{}/{}",
            row.state,
            row.rebuild_served,
            row.pending_indexes.len(),
            row.built_indexes.len(),
            row.carry_indexes.len(),
            row.failed_indexes.len()
        );
    }
    let mut keys = m.run(async |c| meta::state_keys(c).await).await?;
    keys.sort();
    if keys != [("v".into(), "mv_a".into()), ("v_old".into(), "mv_a".into())] {
        bail!("state_keys answered {keys:?}");
    }
    m.run(async |c| meta::delete_stale_state(c, 7, "v").await)
        .await?;
    let keys = m.run(async |c| meta::state_keys(c).await).await?;
    if keys != [("v".to_string(), "mv_a".to_string())] {
        bail!("delete_stale_state left {keys:?}");
    }

    // The status row: the lock's epoch row first (the engine's own `FencingRow`), then the
    // identity and the position under that epoch.
    let mut row = meta::postgres::EpochRow::new(&db.dsn, s, 5);
    let epoch = coord::FencingRow::bump(&mut row, INSTANCE).await?;
    if epoch != 1 || coord::FencingRow::epoch(&mut row, INSTANCE).await? != 1 {
        bail!("the first bump answered epoch {epoch}");
    }
    let names = ["v".to_string()];
    m.run(async |c| meta::touch_refreshed(c, &names, INSTANCE, epoch).await)
        .await?;
    m.run(async |c| meta::save_identity(c, INSTANCE, "sys:db").await)
        .await?;
    let id = m
        .run(async |c| meta::load_identity(c, INSTANCE).await)
        .await?;
    if id.as_deref() != Some("sys:db") {
        bail!("load_identity answered {id:?}");
    }
    let at = Flavor::Postgres
        .parse_cursor("0/1C298628")
        .context("an LSN the PostgreSQL grammar refuses")?;
    let kept = m
        .run(async |c| meta::save_position(c, INSTANCE, &at, epoch).await)
        .await?;
    let loaded = m
        .run(async |c| meta::load_position(c, INSTANCE, Flavor::Postgres).await)
        .await?;
    let (row_cursor, _) = m
        .run(async |c| meta::load_position_row(c, INSTANCE, Flavor::Postgres).await)
        .await?;
    if kept.to_string() != "0/1C298628"
        || loaded.map(|c| c.to_string()).as_deref() != Some("0/1C298628")
        || row_cursor.map(|c| c.to_string()).as_deref() != Some("0/1C298628")
    {
        bail!("the cursor did not round-trip: kept {kept}");
    }
    let pos = crate::binlog::Position {
        file: String::new(),
        pos: 0,
    };
    m.run(async |c| meta::save_position_pair(c, INSTANCE, &pos, epoch).await)
        .await?;
    if m.run(async |c| meta::save_position_pair(c, INSTANCE, &pos, epoch + 1).await)
        .await
        .is_ok()
    {
        bail!("save_position_pair passed the epoch fence with an epoch that is not the row's");
    }
    m.run(async |c| meta::mark_all_error(c, "stopped").await)
        .await?;
    let rows = m.run(async |c| meta::load_state(c).await).await?;
    if rows.values().any(|r| r.state != "error") {
        bail!("mark_all_error left a row out");
    }
    m.run(async |c| meta::delete_state(c, "v", "mv_a").await)
        .await?;
    if !m.run(async |c| meta::load_state(c).await).await?.is_empty() {
        bail!("delete_state left the row");
    }
    Ok(())
}

#[tokio::test]
async fn pgsrc_meta_engine_store_creates_its_schema_and_round_trips_every_accessor() {
    let Some(servers) = servers("pgsrc_meta_engine_store") else {
        return;
    };
    for server in &servers {
        let db = FreshDb::new(server, "store").await.unwrap();
        let r = round_trip(server, &db).await;
        let gone = db.drop_db().await;
        r.unwrap_or_else(|e| panic!("[{}] {e:#}", server.flavor));
        gone.unwrap();
    }
}

/// One instance's lock, opened the way `Engine::start` opens it: what the leg keeps of it.
struct Instance {
    metrics: Arc<Metrics>,
    stop: watch::Sender<bool>,
    _shutdown: watch::Sender<bool>,
    _leader: watch::Receiver<LeaderState>,
}

/// `open_lock` on `dsn` for [`INSTANCE`], with a beat of 2 s and a lease of 8 s: longer than the
/// standby's poll (5 s at most), so the waiting session is not ended for being idle.
async fn open(
    dsn: String,
    schema: String,
    metrics: Arc<Metrics>,
    stop: watch::Receiver<bool>,
    leader_tx: watch::Sender<LeaderState>,
    mut shutdown: watch::Receiver<bool>,
) -> Result<Option<(coord::Leadership, tokio::task::JoinHandle<()>)>> {
    let (beat, lease) = (Duration::from_secs(2), Duration::from_secs(8));
    let start = LockStart {
        heartbeat: beat,
        lease,
        instance_id: INSTANCE.into(),
        metrics,
        leader_tx,
        fence: Arc::new(Writes::None),
        shutdown: shutdown.clone(),
        stop,
    };
    let lease = coord::Lease::new(beat, lease, beat)?;
    open_lock(
        Some(&dsn),
        UNUSED_SOURCE,
        &schema,
        5,
        lease,
        &mut shutdown,
        start,
    )
    .await
}

fn instance() -> (
    Instance,
    watch::Receiver<bool>,
    watch::Sender<LeaderState>,
    watch::Receiver<bool>,
) {
    let (stop, stop_rx) = watch::channel(false);
    let (shutdown, shutdown_rx) = watch::channel(false);
    let (leader_tx, leader_rx) = watch::channel(LeaderState::Uncertain);
    (
        Instance {
            metrics: Arc::new(Metrics::default()),
            stop,
            _shutdown: shutdown,
            _leader: leader_rx,
        },
        stop_rx,
        leader_tx,
        shutdown_rx,
    )
}

/// Advisory locks granted under `key` on the server: the halves compared as `int4`, the way the
/// lock's own ownership check (`coord::PG_LOCK_OWNED`) reads them.
async fn held(c: &Client, key: i64) -> Result<i64> {
    let row = c
        .query_one(
            "SELECT count(*) FROM pg_catalog.pg_locks WHERE locktype = 'advisory' AND granted \
             AND classid::int4 = ($1::int8 >> 32)::int4 \
             AND objid::int4 = (($1::int8 << 32) >> 32)::int4",
            &[&key],
        )
        .await?;
    row.try_get::<_, i64>(0).context("pg_locks count")
}

/// Waits until `f` answers true, at most [`WAIT`].
async fn until(what: &str, mut f: impl AsyncFnMut() -> Result<bool>) -> Result<()> {
    let end = tokio::time::Instant::now() + WAIT;
    while !f().await? {
        if tokio::time::Instant::now() >= end {
            bail!("{what}: not within {WAIT:?}");
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    Ok(())
}

/// Two instances of one service on one PostgreSQL store: the first takes the advisory lock and
/// epoch 1; the second stands by (its standby gauge says so, and it holds nothing) until the first
/// stops, then takes the lock over at epoch 2; once it stops too, the lock is free.
async fn takeover(server: &Server, db: &FreshDb) -> Result<()> {
    let check = connect(&db.dsn).await?;
    let metrics = Arc::new(Metrics::default());
    let mut m = engine_store(&db.dsn, &metrics).await?;
    let s = db.name.clone();
    m.run(async |c| meta::ensure(c, &s, &s).await).await?;
    let key = coord::advisory_key(&s, INSTANCE);
    // What the store says: the epoch row, and how many sessions hold the key.
    let seen = async || -> Result<(Option<i64>, i64)> {
        Ok((
            meta::postgres::epoch_of(&check, &s, INSTANCE).await?,
            held(&check, key).await?,
        ))
    };

    let (a, a_stop, a_leader, a_shutdown) = instance();
    let (leader_a, done_a) = open(
        db.dsn.clone(),
        s.clone(),
        a.metrics.clone(),
        a_stop,
        a_leader,
        a_shutdown,
    )
    .await?
    .context("the first instance was asked to shut down")?;
    let now = seen().await?;
    if leader_a.epoch != 1 || now != (Some(1), 1) {
        bail!(
            "the first instance took epoch {}; (epoch row, holders) = {now:?}",
            leader_a.epoch
        );
    }

    let (b, b_stop, b_leader, b_shutdown) = instance();
    let b_metrics = b.metrics.clone();
    let waiting = tokio::spawn(open(
        db.dsn.clone(),
        s.clone(),
        b_metrics.clone(),
        b_stop,
        b_leader,
        b_shutdown,
    ));
    until("the second instance stands by", async || {
        Ok(Metrics::get(&b_metrics.gauges.standby) == 1)
    })
    .await?;
    let now = seen().await?;
    if waiting.is_finished() || now != (Some(1), 1) {
        bail!(
            "[{}] the second instance did not wait: finished {}, (epoch row, holders) = {now:?}",
            server.flavor,
            waiting.is_finished()
        );
    }

    a.stop.send(true)?;
    tokio::time::timeout(WAIT, done_a)
        .await
        .context("the first instance's beat task did not end")??;
    let (leader_b, done_b) = tokio::time::timeout(WAIT, waiting)
        .await
        .context("the second instance did not take over")???
        .context("the second instance was asked to shut down")?;
    let now = seen().await?;
    let standby = Metrics::get(&b_metrics.gauges.standby);
    if leader_b.epoch != 2 || now != (Some(2), 1) || standby != 0 {
        bail!(
            "the takeover took epoch {} (standby {standby}); (epoch row, holders) = {now:?}",
            leader_b.epoch
        );
    }
    b.stop.send(true)?;
    tokio::time::timeout(WAIT, done_b)
        .await
        .context("the second instance's beat task did not end")??;
    until("the lock is released", async || {
        Ok(held(&check, key).await? == 0)
    })
    .await
}

#[tokio::test]
async fn pgsrc_meta_engine_lock_waits_for_the_holder_and_takes_over() {
    let Some(servers) = servers("pgsrc_meta_engine_lock") else {
        return;
    };
    for server in &servers {
        let db = FreshDb::new(server, "lock").await.unwrap();
        let r = takeover(server, &db).await;
        let gone = db.drop_db().await;
        r.unwrap_or_else(|e| panic!("[{}] {e:#}", server.flavor));
        gone.unwrap();
    }
}
