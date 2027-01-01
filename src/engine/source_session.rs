use crate::accumulate::UnitChunk;
use crate::analyze::ViewPlan;
use crate::binlog::{self, Position, ServerInfo};
use crate::cascade;
use crate::catalog::{Catalog, TableInfo};
use crate::engine::connect::{server_identity, session_sql_mode, RoleConn, SourceConnection};
use crate::metrics::Metrics;
use crate::mv::{self, Layout, Vanished};
use crate::source::{self, mysql, Cursor, FenceReport, FenceState, Flavor, GtidState, SourceCaps};
use crate::supervisor;
use crate::target;
use anyhow::{bail, Context, Result};
use mysql_async::prelude::*;
use mysql_async::{Conn, Row, Value};
use std::sync::Arc;

impl SourceConnection {
    async fn mysql<T>(
        &mut self,
        what: &str,
        f: impl AsyncFnOnce(&mut Conn) -> Result<T>,
    ) -> Result<T> {
        match self {
            SourceConnection::Mysql(c) => f(c).await,
            SourceConnection::Postgres(_) => {
                bail!("{what} is not written for a PostgreSQL source connection")
            }
        }
    }

    pub(super) async fn ping(&mut self) -> Result<()> {
        match self {
            SourceConnection::Mysql(c) => {
                c.query_drop("DO 1").await?;
                Ok(())
            }
            SourceConnection::Postgres(c) => {
                c.client.query_one("SELECT 1", &[]).await?;
                Ok(())
            }
        }
    }

    pub(super) async fn server_info(&mut self) -> Result<ServerInfo> {
        match self {
            SourceConnection::Mysql(c) => binlog::server_info(c).await,
            // The version the connect already read, held to the source's floor.
            SourceConnection::Postgres(c) => {
                let n = c.server_version_num;
                crate::pgsrc::transport::check_server_version(n)?;
                Ok(ServerInfo {
                    flavor: Flavor::Postgres,
                    version: format!("PostgreSQL {}.{}", n / 10000, n % 10000),
                    // PostgreSQL has no lower_case_table_names GUC. NameCase's default is zero;
                    // its own fold_name rule handles unquoted identifiers separately.
                    lower_case_table_names: 0,
                })
            }
        }
    }

    pub(super) async fn server_identity(
        &mut self,
        flavor: Flavor,
        fail_first: Option<usize>,
        try_no: usize,
    ) -> Result<String> {
        self.mysql("server identity", async move |c| {
            server_identity(c, flavor, fail_first, try_no).await
        })
        .await
    }

    pub(super) async fn session_sql_mode(&mut self) -> Result<String> {
        match self {
            SourceConnection::Mysql(c) => session_sql_mode(c).await,
            SourceConnection::Postgres(_) => Ok(String::new()),
        }
    }

    pub(super) async fn startup_checks(
        &mut self,
        schema: &str,
        defs_schema: &str,
        source_schema: Option<&str>,
    ) -> Result<()> {
        match self {
            SourceConnection::Mysql(c) => {
                super::startup::managed_service_checks(c).await;
                super::startup::binlog_filter_checks(c, schema, defs_schema, source_schema).await;
                Ok(())
            }
            // These probes describe MySQL's binlog and managed-service settings.
            SourceConnection::Postgres(_) => Ok(()),
        }
    }

    pub(super) async fn read_session(
        &mut self,
        flavor: Flavor,
        ceil_s: u64,
        setting: &str,
    ) -> Result<(bool, u32)> {
        self.mysql("PostgreSQL read endpoint session", async move |c| {
            source::read_preflight(c, flavor, ceil_s, setting).await?;
            let wsrep = source::init_read_session(c, flavor, ceil_s).await?;
            Ok((wsrep, c.id()))
        })
        .await
    }

    pub(super) async fn init_read_session(
        &mut self,
        flavor: Flavor,
        ceil_s: u64,
    ) -> Result<(bool, u32)> {
        self.mysql("PostgreSQL read endpoint session", async move |c| {
            let wsrep = source::init_read_session(c, flavor, ceil_s).await?;
            Ok((wsrep, c.id()))
        })
        .await
    }

    pub(super) async fn wait_for_read_position(
        &mut self,
        flavor: Flavor,
        wsrep: bool,
        target: &str,
        ceil_s: u64,
        endpoint: &str,
        bound_ms: u64,
    ) -> Result<u32> {
        self.mysql("PostgreSQL read endpoint wait", async move |c| {
            super::read::wait_for_read_position(
                c, flavor, wsrep, target, ceil_s, endpoint, bound_ms,
            )
            .await?;
            Ok(c.id())
        })
        .await
    }

    pub(super) async fn gtid_state(&mut self) -> Result<GtidState> {
        match self {
            SourceConnection::Mysql(c) => binlog::gtid_state(c).await,
            // The server has none of the variables: its cursor carries a cluster identity.
            SourceConnection::Postgres(_) => Ok(GtidState::default()),
        }
    }

    pub(super) async fn current_position(&mut self) -> Result<Position> {
        match self {
            SourceConnection::Mysql(c) => binlog::current_position(c).await,
            SourceConnection::Postgres(c) => {
                let row = c
                    .client
                    .query_one("SELECT pg_catalog.pg_current_wal_lsn()::text", &[])
                    .await
                    .context("reading pg_current_wal_lsn()")?;
                let text: String = row.try_get(0).context("pg_current_wal_lsn() as text")?;
                let at = crate::pgsrc::slot::parse_cursor(&text)?;
                Ok(Position {
                    file: crate::pgsrc::slot::cursor_text(at),
                    pos: at,
                })
            }
        }
    }

    pub(super) async fn can_resume(&mut self, cursor: &Cursor) -> Result<bool> {
        self.mysql("source resume check", async move |c| {
            source::can_resume(c, cursor).await
        })
        .await
    }

    pub(super) async fn gtid_wait(&mut self, gtid: &str) -> Result<Option<Option<i64>>> {
        self.mysql("GTID visibility wait", async move |c| {
            mysql::gtid_wait(c, gtid).await
        })
        .await
    }

    pub(super) async fn read_node(&mut self) -> Result<Option<bool>> {
        self.mysql("read-only node probe", async move |c| {
            Ok(mysql::read_node(c).await.ok())
        })
        .await
    }

    pub(super) async fn commit_order(
        &mut self,
        at: &Position,
        instance_id: &str,
        fallback: &str,
        state: &mut FenceState,
        report: &mut FenceReport,
        metrics: &Metrics,
    ) -> Result<mysql::CommitStep> {
        match self {
            SourceConnection::Mysql(c) => {
                // #1005: a lock conflict the server answered — a metadata lock held on the fence
                // table answers the write with 1205 at `lock_wait_timeout` — ended the statement on
                // a live connection, so it is repeated on this connection (`Policy::STATEMENTS`, an
                // INFO line and `lock_conflicts_retried` when a retry wins it). What still comes
                // back is the caller's, which never heals the session for an answered conflict
                // (`supervisor::transient_conn`). The step itself is host-neutral
                // (`mysql::commit_order`), so the repeat is here, where the metrics live.
                // Cost: `Policy::STATEMENTS` allows three retries, hence at most four calls to
                // `mysql::commit_order`. Each call issues at most five queries: four probe
                // statements (variable, Aurora status, table existence, optional CREATE), then one
                // commit; with the probe cached it is just the commit. A failed probe stops earlier
                // and leaves its cache unset, so a lock-conflict retry probes again; the wrapper is
                // at most 20 queries. The wrapper allocates at most one boxed future per try and one
                // cause String per repeated lock conflict (replaced by the next one). The called
                // fence path retains its fixed-size allocations: at most two SQL Strings for CREATE
                // and two for the commit, one Position file String on success, one error-context
                // String on a failed variable probe, and at most one fence-warning String on a
                // ruled-out/error path. No retry walks or allocates a row- or event-sized collection.
                let mut on = (c, at, instance_id, fallback, state, report, metrics);
                supervisor::retrying_lock_conflicts(
                    metrics,
                    "writing the commit fence",
                    supervisor::Policy::STATEMENTS,
                    &mut on,
                    |on| {
                        Box::pin(async move {
                            let (c, at, id, fallback, state, report, m) = on;
                            mysql::commit_order(c, at, id, fallback, state, report, &mut || {
                                m.beat()
                            })
                            .await
                        })
                    },
                )
                .await
            }
            SourceConnection::Postgres(_) => {
                bail!("commit-order fence is not written for a PostgreSQL source connection")
            }
        }
    }

    pub(super) async fn snapshot_position(
        &mut self,
        fail_first: Option<usize>,
        try_no: usize,
    ) -> Result<Option<Position>> {
        self.mysql("consistent snapshot position", async move |c| {
            source::maria::snapshot_position(c, fail_first, try_no).await
        })
        .await
    }

    pub(super) async fn table_marker(
        &mut self,
        schema: &str,
        name: &str,
    ) -> Result<Option<String>> {
        match self {
            SourceConnection::Mysql(c) => target::mysql::table_marker(c, schema, name).await,
            SourceConnection::Postgres(c) => c.table_marker(schema, name).await,
        }
    }

    pub(super) async fn table_kind(&mut self, schema: &str, name: &str) -> Result<Option<String>> {
        match self {
            SourceConnection::Mysql(c) => target::mysql::table_kind(c, schema, name).await,
            SourceConnection::Postgres(c) => c.table_kind(schema, name).await,
        }
    }

    pub(super) async fn catalog_get(
        &mut self,
        catalog: &mut Catalog,
        schema: &str,
        name: &str,
        caps: SourceCaps,
    ) -> Result<Option<Arc<TableInfo>>> {
        match self {
            SourceConnection::Mysql(c) => catalog.get(c, schema, name, caps).await,
            SourceConnection::Postgres(c) => catalog.get_postgres(c, schema, name).await,
        }
    }

    pub(super) async fn routines(&mut self) -> Result<Vec<(String, String)>> {
        match self {
            SourceConnection::Mysql(c) => {
                let rows: Vec<(String, String)> = c
                    .query("SELECT CAST(ROUTINE_SCHEMA AS CHAR), CAST(ROUTINE_NAME AS CHAR) FROM information_schema.ROUTINES WHERE ROUTINE_TYPE = 'FUNCTION'")
                    .await?;
                Ok(rows)
            }
            // `information_schema.ROUTINES` is the MySQL family's catalog: a PostgreSQL plan names
            // its functions by the dialect's allow-list (`engine::plan`), which never asks this.
            SourceConnection::Postgres(_) => bail!(
                "a PostgreSQL source is not asked for the MySQL family's routine catalog: its \
                 planner identifies functions by the PostgreSQL allow-list"
            ),
        }
    }

    /// The source rows of `chunk` (`None`: the whole view), in the form the diff compares. MySQL
    /// family: [`mv::read_source`]. PostgreSQL (E3b): the plan's own template and key filter
    /// ([`mv::read_source_pg`]) on this session's prepared reads ([`crate::pgsrc::read`]); its
    /// cells are already the values a built row holds, so no normalization follows.
    pub(super) async fn read_source(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        chunk: Option<&UnitChunk>,
        metrics: &Metrics,
        fresh: bool,
    ) -> Result<Vec<Vec<Value>>> {
        match self {
            SourceConnection::Mysql(c) => {
                mv::read_source(c, plan, layout, chunk, metrics, fresh).await
            }
            SourceConnection::Postgres(c) => {
                crate::pgsrc::read::source_rows(c, plan, layout, chunk, metrics).await
            }
        }
    }

    /// One statement of a lookup, a derivation or a hop, its rows as values in statement order:
    /// the neutral rows every family answers (E3b). MySQL family: [`mv::exec_source_map`], each row
    /// unwrapped as the driver reads it. PostgreSQL: [`crate::pgsrc::read::query`] (`fresh` is
    /// MariaDB's and means nothing there). Cost, both families: one walk of the result set into
    /// the one returned `Vec` (O(rows), bounded by the statement's result: a lookup, derivation or
    /// hop chunk), no second `Vec` of driver rows.
    pub(super) async fn exec_source(
        &mut self,
        sql: String,
        params: Vec<Value>,
        fresh: bool,
    ) -> Result<Vec<Vec<Value>>> {
        match self {
            SourceConnection::Mysql(c) => {
                mv::exec_source_map(c, sql, params, fresh, Row::unwrap).await
            }
            SourceConnection::Postgres(c) => {
                let (client, reads) = c.reader();
                crate::pgsrc::read::query(client, reads, &sql, &params).await
            }
        }
    }

    /// One statement of a hop, each row handed to `on_row` as it arrives rather than collected:
    /// the neutral rows of [`Self::exec_source`]. MySQL family: [`mv::exec_source_rows`], each row
    /// unwrapped. PostgreSQL: [`crate::pgsrc::read::query_each`] (`fresh` means nothing there).
    pub(super) async fn exec_source_rows<F>(
        &mut self,
        sql: String,
        params: Vec<Value>,
        fresh: bool,
        mut on_row: F,
    ) -> Result<()>
    where
        F: FnMut(Vec<Value>),
    {
        match self {
            SourceConnection::Mysql(c) => {
                mv::exec_source_rows(c, sql, params, fresh, |row: Row| on_row(row.unwrap())).await
            }
            SourceConnection::Postgres(c) => {
                let (client, reads) = c.reader();
                crate::pgsrc::read::query_each(client, reads, &sql, &params, on_row).await
            }
        }
    }

    /// Which units of a target chunk the source no longer has ([`mv::vanished`]). PostgreSQL (E3b):
    /// the same statement ([`mv::vanished_statement`]) on this session, its answers keyed by the
    /// stream's decoder (the unit columns lead each row).
    pub(super) async fn vanished(
        &mut self,
        plan: &ViewPlan,
        layout: &Layout,
        chunk: &UnitChunk,
        metrics: &Metrics,
        fresh: bool,
    ) -> Result<Vanished> {
        match self {
            SourceConnection::Mysql(c) => {
                mv::vanished(c, plan, layout, chunk, metrics, fresh).await
            }
            SourceConnection::Postgres(c) => {
                crate::pgsrc::read::vanished(c, plan, layout, chunk, metrics).await
            }
        }
    }

    /// The layout of `plan`: the MySQL family's probe view, or a PostgreSQL source's read-only
    /// description of the plan's statement ([`mv::probe_pg`], E3a).
    pub(super) async fn probe(&mut self, schema: &str, plan: &ViewPlan) -> Result<Layout> {
        match self {
            SourceConnection::Mysql(c) => mv::probe(c, schema, plan).await,
            SourceConnection::Postgres(c) => mv::probe_pg(&c.client, plan).await,
        }
    }

    /// The server's half of a PostgreSQL source's connect gate (E3a): settings, role and the
    /// publication itself ([`crate::pgsrc::preflight::server`]). Once per start.
    pub(super) async fn pg_preflight_server(
        &mut self,
        publication: &str,
    ) -> Result<crate::pgsrc::preflight::Report> {
        match self {
            SourceConnection::Postgres(c) => {
                crate::pgsrc::preflight::server(&c.client, publication).await
            }
            SourceConnection::Mysql(_) => {
                bail!("the PostgreSQL connect gate is not asked of a MySQL-family source")
            }
        }
    }

    /// One view's half of a PostgreSQL source's connect gate (E3a): the publication covers its
    /// tables whole and each logs its whole old row ([`crate::pgsrc::preflight::view`]). Once per
    /// plan of the view, never per event.
    pub(super) async fn pg_preflight_view(
        &mut self,
        publication: &str,
        planned: &[crate::pgsrc::preflight::Planned],
    ) -> Result<()> {
        match self {
            SourceConnection::Postgres(c) => {
                crate::pgsrc::preflight::view(&c.client, publication, planned).await
            }
            SourceConnection::Mysql(_) => {
                bail!("the PostgreSQL connect gate is not asked of a MySQL-family source")
            }
        }
    }

    pub(super) async fn seed_cache(
        &mut self,
        plan: &ViewPlan,
        skipped: &mut Vec<bool>,
    ) -> Result<cascade::Cache> {
        self.mysql("cascade cache seed", async move |c| {
            super::build::seed_cache(c, plan, skipped).await
        })
        .await
    }

    pub(super) async fn source_clock(&mut self) -> Result<Option<i64>> {
        match self {
            SourceConnection::Mysql(c) => {
                Ok(c.query_first::<i64, _>("SELECT UNIX_TIMESTAMP()").await?)
            }
            SourceConnection::Postgres(c) => Ok(c
                .client
                .query_one("SELECT EXTRACT(EPOCH FROM pg_catalog.now())::int8", &[])
                .await?
                .try_get(0)?),
        }
    }

    pub(super) async fn leftover_tables(
        &mut self,
        schema: &str,
        prefix: &str,
    ) -> Result<Vec<String>> {
        match self {
            SourceConnection::Mysql(c) => {
                let rows: Vec<String> = c
                    .exec(
                        "SELECT CAST(TABLE_NAME AS CHAR) FROM information_schema.TABLES \
                         WHERE TABLE_SCHEMA = ? AND TABLE_COMMENT LIKE ?",
                        (schema, format!("{}%", prefix)),
                    )
                    .await
                    .unwrap_or_default();
                Ok(rows)
            }
            SourceConnection::Postgres(c) => c.marked_tables(schema, prefix).await,
        }
    }
}

macro_rules! role_operation {
    ($name:ident ( $($arg:ident : $ty:ty),* $(,)? ) -> $ret:ty) => {
        pub(super) async fn $name(&mut self, $($arg : $ty),*) -> $ret {
            self.run(async move |c| c.$name($($arg),*).await).await
        }
    };
}

impl RoleConn<SourceConnection> {
    pub(super) async fn ping(&mut self) -> Result<()> {
        self.note_ping();
        self.run(async |c| c.ping().await).await
    }

    role_operation!(server_info() -> Result<ServerInfo>);
    role_operation!(
        server_identity(flavor: Flavor, fail_first: Option<usize>, try_no: usize) -> Result<String>
    );
    role_operation!(session_sql_mode() -> Result<String>);
    role_operation!(
        startup_checks(schema: &str, defs_schema: &str, source_schema: Option<&str>) -> Result<()>
    );
    role_operation!(
        read_session(flavor: Flavor, ceil_s: u64, setting: &str) -> Result<(bool, u32)>
    );
    role_operation!(init_read_session(flavor: Flavor, ceil_s: u64) -> Result<(bool, u32)>);
    role_operation!(
        wait_for_read_position(
            flavor: Flavor,
            wsrep: bool,
            target: &str,
            ceil_s: u64,
            endpoint: &str,
            bound_ms: u64,
        ) -> Result<u32>
    );
    role_operation!(gtid_state() -> Result<GtidState>);
    role_operation!(current_position() -> Result<Position>);
    role_operation!(can_resume(cursor: &Cursor) -> Result<bool>);
    role_operation!(gtid_wait(gtid: &str) -> Result<Option<Option<i64>>>);
    role_operation!(read_node() -> Result<Option<bool>>);
    role_operation!(
        commit_order(
            at: &Position,
            instance_id: &str,
            fallback: &str,
            state: &mut FenceState,
            report: &mut FenceReport,
            metrics: &Metrics,
        ) -> Result<mysql::CommitStep>
    );
    role_operation!(
        snapshot_position(fail_first: Option<usize>, try_no: usize) -> Result<Option<Position>>
    );
    role_operation!(table_marker(schema: &str, name: &str) -> Result<Option<String>>);
    role_operation!(table_kind(schema: &str, name: &str) -> Result<Option<String>>);
    role_operation!(
        catalog_get(
            catalog: &mut Catalog,
            schema: &str,
            name: &str,
            caps: SourceCaps,
        ) -> Result<Option<Arc<TableInfo>>>
    );
    role_operation!(routines() -> Result<Vec<(String, String)>>);
    role_operation!(
        read_source(
            plan: &ViewPlan,
            layout: &Layout,
            chunk: Option<&UnitChunk>,
            metrics: &Metrics,
            fresh: bool,
        ) -> Result<Vec<Vec<Value>>>
    );
    role_operation!(
        exec_source(sql: String, params: Vec<Value>, fresh: bool) -> Result<Vec<Vec<Value>>>
    );
    role_operation!(
        vanished(
            plan: &ViewPlan,
            layout: &Layout,
            chunk: &UnitChunk,
            metrics: &Metrics,
            fresh: bool,
        ) -> Result<Vanished>
    );
    role_operation!(probe(schema: &str, plan: &ViewPlan) -> Result<Layout>);
    role_operation!(
        pg_preflight_server(publication: &str) -> Result<crate::pgsrc::preflight::Report>
    );
    role_operation!(
        pg_preflight_view(
            publication: &str,
            planned: &[crate::pgsrc::preflight::Planned],
        ) -> Result<()>
    );
    role_operation!(seed_cache(plan: &ViewPlan, skipped: &mut Vec<bool>) -> Result<cascade::Cache>);
    role_operation!(source_clock() -> Result<Option<i64>>);
    role_operation!(leftover_tables(schema: &str, prefix: &str) -> Result<Vec<String>>);
}
