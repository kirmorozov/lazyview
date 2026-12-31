//! How lazyview talks to one target instance: the family discriminator, the connection and
//! the options of one target, and the facts a connection's statements are built from.
//! Dispatched once per target connection: every target-facing function in `crate::mv` matches
//! on [`Kind`] at its top and calls one function of the family's module. No trait objects,
//! nothing on a per-row path.

use anyhow::{bail, Result};
use mysql_async::Value;

use crate::accumulate::{UnitChunk, UnitKind, UnitSet};
use crate::analyze::quote_ident as q;
use crate::analyze::Presence;
use crate::datum::Datum;
use crate::metrics::Metrics;
use crate::mv::{Layout, MvCol, Upsert, WriteOpts};
use crate::supervisor::{Timeout, CONNECT_TIMEOUT};

/// One bounded batch of materialized units. The target hands each batch to the caller and drops
/// its driver rows before asking for the next one; no whole result is returned to the caller.
pub(crate) type MaterializedSink<'a> = dyn FnMut(UnitSet) -> Result<()> + Send + 'a;

pub(crate) mod decls;
pub mod mysql;
pub mod postgres;

/// The family of one server: the discriminator [`crate::dialect::Family`] defines (the copyable
/// seam), re-exported here as the target's type and extended below with lazyview's host-side
/// answers about it. A source is always MySQL-family (`crate::config::Flavor` is the source's
/// product; this is the target's).
pub use crate::dialect::Family as Kind;

impl Kind {
    /// The family a target DSN names. Only the scheme decides; the family module parses the
    /// rest. `postgres://` and `postgresql://` are a PostgreSQL target; `mysql://` and
    /// `mariadb://` a MySQL-family one; anything else is an error. A *source* DSN is never a
    /// PostgreSQL one (`LAZYVIEW_DSN` rejects it in `crate::config`).
    pub fn from_dsn(dsn: &str) -> Result<Kind> {
        let scheme = dsn
            .split_once("://")
            .map(|(s, _)| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        match scheme.as_str() {
            "mysql" | "mariadb" => Ok(Kind::Mysql),
            // The connect level (DSN, connection, session, opts) is real
            // (src/target/postgres.rs, PR T1); the statements land with T2-T5.
            "postgres" | "postgresql" => Ok(Kind::Postgres),
            _ => bail!(
                "invalid target DSN: scheme `{scheme}` is not mysql://, mariadb:// or postgres://"
            ),
        }
    }

    /// The family a *source* DSN (`LAZYVIEW_DSN`) names, mirroring [`Kind::from_dsn`]:
    /// only the scheme decides. `postgres://` and `postgresql://` name a PostgreSQL
    /// source, which is not supported yet — one message, the `LAZYVIEW_DSN` rejection in
    /// `crate::config`; the enabling PR returns [`Kind::Postgres`] instead. Any other
    /// scheme (or a bare one) is answered `Mysql`: the DSN itself stays validated by the
    /// MySQL-only parser [`crate::binlog::replica_opts`], as today.
    pub fn from_source_dsn(dsn: &str) -> Result<Kind> {
        let scheme = dsn
            .split_once("://")
            .map(|(s, _)| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        match scheme.as_str() {
            "postgres" | "postgresql" => {
                bail!("PostgreSQL sources are not supported yet (postgres:// LAZYVIEW_DSN)")
            }
            _ => Ok(Kind::Mysql),
        }
    }

    /// Opens one target connection of this family: the driver connect plus the family's
    /// session settings (`mysql::init_session` / `postgres::session_setup`, which the
    /// PostgreSQL connect applies itself). One dispatch per connection.
    ///
    /// The PostgreSQL arm is the TARGET's connect (`connect_target`), so it carries the target's
    /// version floor too: a server older than that floor (`MIN_TARGET_MAJOR`,
    /// `src/target/postgres/connect.rs`) is refused here, at the one connect every target path
    /// shares, rather than halfway through a write. The source's catalog session and the control
    /// store's lock session connect through `postgres::PgConn::connect` — the bare session — and
    /// keep their own rules.
    ///
    /// One owner of the connect timeout: both families use
    /// [`CONNECT_TIMEOUT`](crate::supervisor::CONNECT_TIMEOUT), the constant the write pool's
    /// `Endpoint::conn` bounds a pooled connection with, so a target connect is not timed by a
    /// second, different constant. An expired deadline raises the pool's own
    /// [`Timeout`](crate::supervisor::Timeout), the caller-side arm of
    /// [`is_overload`](crate::supervisor::is_overload); the driver's own failures keep their
    /// chain, so the same classifier reaches [`crate::binlog::is_transient`] for the server
    /// codes and IO kinds. A caller adds no second connect timeout of its own: the
    /// `Engine::target_conn` above this keeps its fail-fast `retry_at` parking and its one
    /// documented liveness bound for the whole reconnect sequence.
    pub(crate) async fn connect(
        &self,
        opts: &Opts,
        lock_wait_s: u64,
        row_lock_wait: Option<std::time::Duration>,
        metrics: &Metrics,
    ) -> Result<Conn> {
        match (self, opts) {
            (Kind::Mysql, Opts::Mysql(o)) => {
                let mut c =
                    match tokio::time::timeout(CONNECT_TIMEOUT, mysql_async::Conn::new(o.clone()))
                        .await
                    {
                        Ok(r) => r?,
                        Err(_) => {
                            return Err(anyhow::Error::new(Timeout(CONNECT_TIMEOUT)).context(
                                format!(
                                    "connecting to {}:{}: timed out after {CONNECT_TIMEOUT:?}",
                                    o.ip_or_hostname(),
                                    o.tcp_port()
                                ),
                            ))
                        }
                    };
                mysql::init_session(&mut c, lock_wait_s, row_lock_wait, metrics).await?;
                Ok(Conn::Mysql(c))
            }
            (Kind::Postgres, Opts::Postgres(d)) => {
                postgres::PgConn::connect_target(d, lock_wait_s, row_lock_wait, CONNECT_TIMEOUT)
                    .await
                    .map(Conn::Postgres)
            }
            _ => unreachable!("internal: target family and parsed DSN disagree"),
        }
    }
}

/// Which MySQL-family **product** a target's server is (#332).
///
/// [`Kind`] is the SQL *family*: the discriminator [`crate::dialect::Family`] defines and the
/// tokenizer and parser profiles branch on (`src/dialect/mod.rs:36-61`). A product must not become
/// one of its variants — splitting `Mysql` into `Mysql | MariaDb | Percona` would fork the SQL
/// dialect the two products share, and `src/dialect/**` is on lazy-wire-fire's copy set, so the
/// fork would be copied into a second tree. The product is therefore its own answer, carried by a
/// connection as [`ServerInfo`] and read by the index-kind gate and the online clauses of
/// [`decls`](crate::target::decls): the two products answer `FULLTEXT` and `LOCK=NONE` differently
/// (`tmp/out/lvs-indexes/plan/online-ddl-research.md` items 1 and 2), and the family alone cannot
/// tell them apart — which is exactly what the red case of #332 asserted.
///
/// There is no `Percona` variant: Percona Server for MySQL is a drop-in fork of MySQL with MySQL's
/// index kinds and MySQL's online DDL (its `VERSION()` carries the MySQL version it forked from and
/// only `version_comment` says Percona), so it answers `Mysql` with its version. That is lv-super's
/// ruling on the shape of #332 (`tmp/out/lvsuper/idx-rungs-plan.md` §5 ruling 3: add a `Percona`
/// variant *only* where its index-kind answers differ from MySQL's, and none do).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Product {
    /// MySQL, and Percona Server for MySQL with it (`ALGORITHM=INPLACE` with `LOCK=NONE`).
    Mysql,
    /// MariaDB: `ALGORITHM=NOCOPY`, one `FULLTEXT` per statement, and no `LOCK=NONE` at all on a
    /// table that already carries a `FULLTEXT` (online-ddl-research.md items 1 and 2).
    MariaDb,
}

impl Product {
    /// The product a target DSN's scheme **declares**: `mysql://` names MySQL, `mariadb://` names
    /// MariaDB. Only the scheme decides here, and a scheme is only a claim — the server's own answer
    /// of `VERSION()` at connect is authoritative ([`ServerInfo::detect`], and the resolution rule
    /// [`ServerInfo::disagreement`] pins). Anything else is refused: `postgres://` names no
    /// MySQL-family product (the family is [`Kind`]'s seam), and `clickhouse://` stays refused while
    /// no target module exists for it (D2).
    pub fn from_dsn(dsn: &str) -> Result<Product> {
        let scheme = dsn
            .split_once("://")
            .map(|(s, _)| s.trim().to_ascii_lowercase())
            .unwrap_or_default();
        match scheme.as_str() {
            "mysql" => Ok(Product::Mysql),
            "mariadb" => Ok(Product::MariaDb),
            "postgres" | "postgresql" => bail!(
                "invalid target DSN: scheme `{scheme}` names a PostgreSQL target, which has no \
                 MySQL-family product to name (`Kind::from_dsn` is the family's seam)"
            ),
            _ => bail!(
                "invalid target DSN: scheme `{scheme}` is not mysql://, mariadb:// or postgres://"
            ),
        }
    }

    /// The product a server reports about itself. The *word* is the discriminator, never the
    /// version number: MariaDB's `VERSION()` embeds the MySQL it is compatible with (a pinned
    /// MariaDB 10.11 answers `10.11.x-MariaDB-1:10.11.x+maria~ubu2204`), while MySQL's never says
    /// MariaDB. This is the **only** place a version text is read as a product; every gate then
    /// consumes the connection's [`ServerInfo`], so no statement path sniffs the string again.
    pub fn from_version(version: &str) -> Product {
        if version.to_ascii_lowercase().contains("mariadb") {
            Product::MariaDb
        } else {
            Product::Mysql
        }
    }
}

/// What one target's server is, as the **server** said: the family, and inside the MySQL family the
/// [`Product`] with the exact version text it was read out of.
///
/// **One answer per connection**, asked once at connect and carried by it: `Engine::target_conn`
/// reads it with the write options (the `@@version` read they already make), and `Engine::decl_conn`
/// and the build's own connect read it with [`ServerInfo::detect`]. It replaces the two per-statement
/// sniffs this layer used to keep (#332): the reconcile's `SELECT CAST(VERSION() AS CHAR)` before
/// every DDL statement, and the `@@version` test that chose the upsert form. The index-kind gate and
/// the online clauses of [`decls`](crate::target::decls) read this answer and nothing else, so the
/// shape of a statement can never disagree with the connection it rides.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ServerInfo {
    /// A MySQL-family server: its product, and the `VERSION()` text that named it.
    Mysql {
        /// What the server says it is — authoritative over the DSN's [`Self::Mysql::declared`]
        /// claim, because a `mysql://` endpoint can be running MariaDB.
        product: Product,
        /// The server's own version text, for the *capability* gates that need a number (the
        /// `AS new` row alias from MySQL 8.0.19, and PR-3's `STORED` gate). Never re-read for the
        /// product. Empty on a [`ServerInfo::declared`] answer, which no server was ever asked.
        version: String,
        /// What the DSN's scheme declared, when it named a product at all; `None` where no DSN was
        /// in hand (a connection a test opened from parsed options).
        declared: Option<Product>,
    },
    /// A PostgreSQL server: there is no MySQL-family product to name, and the family alone answers
    /// every kind gate there (PostgreSQL has no `FULLTEXT` index type at all).
    Postgres,
}

impl ServerInfo {
    /// The MySQL-family answer for a server reporting `version`, resolved against what the DSN's
    /// scheme declared. **The server wins** (lv-super, 2026-12-02, on the shape of #332): the DSN is
    /// a declaration, `VERSION()` at connect is the answer, so `mysql://` aimed at a MariaDB server
    /// is gated as MariaDB. A disagreement is reported by [`ServerInfo::disagreement`] for the one
    /// INFO line a connect site makes ([`ServerInfo::note_disagreement`]).
    pub fn mysql(declared: Option<Product>, version: impl Into<String>) -> ServerInfo {
        let version = version.into();
        let product = Product::from_version(&version);
        ServerInfo::Mysql {
            product,
            version,
            declared,
        }
    }

    /// The answer of a target no server has been asked yet: the DSN's claim is then the best answer
    /// (the build's pre-flight validation of a declaration runs before any connect, and it must gate
    /// a `mariadb://` target as MariaDB — the whole point of #332), and [`ServerInfo::disagreement`]
    /// stays silent because no server has contradicted it. An unclaimed MySQL-family answer is the
    /// family's own product: only a *source* DSN can be unclaimed (`Kind::from_source_dsn` takes any
    /// scheme the MySQL parser reads), and a source carries no declared indexes to gate — the
    /// source's product is [`crate::config::Flavor`], which no gate here reads.
    pub fn declared(kind: Kind, declared: Option<Product>) -> ServerInfo {
        match (kind, declared) {
            (Kind::Mysql, Some(p)) => ServerInfo::Mysql {
                product: p,
                version: String::new(),
                declared: Some(p),
            },
            (Kind::Mysql, None) => ServerInfo::Mysql {
                product: Product::Mysql,
                version: String::new(),
                declared: None,
            },
            (Kind::Postgres, None) => ServerInfo::Postgres,
            (Kind::Postgres, Some(_)) => {
                unreachable!("internal: a PostgreSQL target names no MySQL-family product")
            }
        }
    }

    /// The one product answer of one MySQL-family connection, asked of the server at connect.
    /// `declared` is what the DSN's scheme claimed ([`Product::from_dsn`], or `None` where no DSN
    /// string was in hand); the server's answer wins and a disagreement costs one INFO line
    /// ([`ServerInfo::note_disagreement`]). `what` names the connection in that line. `pub`: the
    /// engine's connect sites and the integration tests ask a connection they opened themselves.
    pub async fn detect(
        conn: &mut mysql_async::Conn,
        declared: Option<Product>,
        what: &str,
    ) -> Result<ServerInfo> {
        let srv = ServerInfo::mysql(declared, mysql::server_version(conn).await?);
        srv.note_disagreement(what);
        Ok(srv)
    }

    /// The family whose statements this server takes.
    pub fn family(&self) -> Kind {
        match self {
            ServerInfo::Mysql { .. } => Kind::Mysql,
            ServerInfo::Postgres => Kind::Postgres,
        }
    }

    /// The product, for the gates that need one: `None` for a PostgreSQL target, whose family alone
    /// answers every kind gate.
    pub fn product(&self) -> Option<Product> {
        match self {
            ServerInfo::Mysql { product, .. } => Some(*product),
            ServerInfo::Postgres => None,
        }
    }

    /// What the DSN's scheme claimed, which a connect hands to [`ServerInfo::detect`] (and to the
    /// write options' one `@@version` read) so that the server's answer can be measured against the
    /// claim: `None` where no DSN named a product. (The answer itself, claim included, is what
    /// [`ServerInfo::declared`] builds.)
    pub fn claimed(&self) -> Option<Product> {
        match self {
            ServerInfo::Mysql { declared, .. } => *declared,
            ServerInfo::Postgres => None,
        }
    }

    /// The DSN declared a different product than the server reported: `Some((declared, detected))`.
    /// There is no disagreement until a server has answered — a [`ServerInfo::declared`] answer, whose
    /// `version` is empty, has never been contradicted, so it stays `None` and says nothing. The
    /// detected answer is the one every gate uses, so a disagreement changes no behaviour and is
    /// worth exactly one INFO line — [`ServerInfo::note_disagreement`] — naming both, never a second
    /// opinion. A unit case pins this resolution in `src/target/mod.rs`'s tests.
    pub fn disagreement(&self) -> Option<(Product, Product)> {
        match self {
            ServerInfo::Mysql {
                product,
                declared,
                version,
            } if !version.is_empty() => declared.filter(|d| *d != *product).map(|d| (d, *product)),
            ServerInfo::Mysql { .. } | ServerInfo::Postgres => None,
        }
    }

    /// The one INFO line of a connection whose DSN and server disagree about the product, naming both and
    /// the version text that decided. Called by each of the two connect sites, so a
    /// `mysql://`-declared MariaDB says so once per connection and is then gated as MariaDB.
    pub fn note_disagreement(&self, what: &str) {
        if let Some((declared, detected)) = self.disagreement() {
            let version = match self {
                ServerInfo::Mysql { version, .. } => version.as_str(),
                ServerInfo::Postgres => "",
            };
            tracing::info!(
                "{what}: the target's DSN declares {declared:?} but the server reports \
                 {detected:?} (`{version}`); lazyview gates this connection's indexes and online \
                 clauses with the server's answer"
            );
        }
    }
}

/// The family **and** the declared product of one target DSN, both read from the same scheme, so
/// the two facts a target carries can never disagree ([`ServerInfo::declared`] depends on it).
pub fn product_of_dsn(dsn: &str) -> Result<(Kind, Option<Product>)> {
    match Kind::from_dsn(dsn)? {
        Kind::Mysql => Ok((Kind::Mysql, Some(Product::from_dsn(dsn)?))),
        Kind::Postgres => Ok((Kind::Postgres, None)),
    }
}

/// The declared [`ServerInfo`] of one target DSN — the answer before any server has been asked.
/// `Engine::new` gives every target this, and its two connect sites replace it with the server's own
/// answer ([`ServerInfo::detect`], and the `@@version` read of the write connection), so a `mysql://`
/// endpoint running MariaDB is gated as MariaDB (#332).
pub fn server_of_dsn(dsn: &str) -> Result<ServerInfo> {
    let (kind, declared) = product_of_dsn(dsn)?;
    Ok(ServerInfo::declared(kind, declared))
}

/// `fut`, a build or swap statement on a target, runs for as long as the target answers (#379,
/// [`crate::supervisor::while_answering`]). Every `every` (the target's statement bound,
/// `LAZYVIEW_TARGET_TIMEOUT_MS`), a connect of its own must get through the handshake and the
/// session setup within the engine's connect bound ([`CONNECT_TIMEOUT`]), and is closed again. A
/// slow target is waited for. Only a silent one is given up on, and the caller drops the
/// connection the statement was on. A build's round trips to its source run under the same rule,
/// with the source's DSN as a MySQL `opts` (#531, `crate::mv::fill` and the build task).
///
/// The probe's connect is boxed: it is built only when a statement outlasts `every`, and inline it
/// would make every bounded statement's future as large as a connect's (the binlog loop runs dozens
/// of them in line, #542, and its thread's stack overflowed in a debug build).
pub(crate) async fn while_answering<T>(
    opts: &Opts,
    kind: Kind,
    every: std::time::Duration,
    metrics: &Metrics,
    fut: impl std::future::Future<Output = Result<T>>,
) -> Result<T> {
    type Probe<'a> = std::pin::Pin<Box<dyn std::future::Future<Output = Result<()>> + Send + 'a>>;
    let probe = move || -> Probe<'_> {
        Box::pin(async move {
            let c = kind
                .connect(
                    opts,
                    crate::config::DEFAULT_LOCK_WAIT_S,
                    // A liveness probe: connect and disconnect, no writes — no #416 bound.
                    None,
                    metrics,
                )
                .await?;
            let _ = c.disconnect().await;
            Ok(())
        })
    };
    crate::supervisor::while_answering(every, CONNECT_TIMEOUT, probe, fut).await
}

/// One column read back from a target catalog during resume. MySQL also carries the metadata that
/// distinguishes the server's generated invisible primary key from a user column with the same name
/// and type; PostgreSQL leaves those fields empty.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TableColumn {
    pub(crate) name: String,
    pub(crate) column_type: String,
    pub(crate) extra: String,
    pub(crate) primary: bool,
    /// The number of columns in the table's PRIMARY index. A generated key is the only part.
    pub(crate) primary_parts: i64,
}

impl TableColumn {
    pub(crate) fn new(name: String, column_type: String) -> Self {
        Self {
            name,
            column_type,
            extra: String::new(),
            primary: false,
            primary_parts: 0,
        }
    }
}

/// The column facts used by the family resume checks. The tuple implementation keeps the pure
/// comparison tests independent of MySQL's catalog-only metadata.
pub(crate) trait ColumnInfo {
    fn name(&self) -> &str;
    fn column_type(&self) -> &str;
    fn extra(&self) -> &str {
        ""
    }
    fn primary(&self) -> bool {
        false
    }
    fn primary_parts(&self) -> i64 {
        0
    }
}

impl ColumnInfo for TableColumn {
    fn name(&self) -> &str {
        &self.name
    }

    fn column_type(&self) -> &str {
        &self.column_type
    }

    fn extra(&self) -> &str {
        &self.extra
    }

    fn primary(&self) -> bool {
        self.primary
    }

    fn primary_parts(&self) -> i64 {
        self.primary_parts
    }
}

impl ColumnInfo for (String, String) {
    fn name(&self) -> &str {
        &self.0
    }

    fn column_type(&self) -> &str {
        &self.1
    }
}

impl PartialEq<(String, String)> for TableColumn {
    fn eq(&self, other: &(String, String)) -> bool {
        self.name == other.0 && self.column_type == other.1
    }
}

/// A target connection. One variant per family: no trait object, no allocation, and the
/// family is chosen here, once, not per statement below this point.
pub enum Conn {
    Mysql(mysql_async::Conn),
    Postgres(crate::target::postgres::PgConn),
}

impl Conn {
    /// The build path's ownership check `table_kind`, dispatched by this connection's family
    /// (T6): the build code holds a `Conn`, so it never names a family below this point.
    pub(crate) async fn table_kind(&mut self, schema: &str, name: &str) -> Result<Option<String>> {
        match self {
            Conn::Mysql(c) => mysql::table_kind(c, schema, name).await,
            Conn::Postgres(c) => c.table_kind(schema, name).await,
        }
    }

    /// The build path's ownership marker read (see [`marker`]), dispatched by family (T6).
    pub(crate) async fn table_marker(
        &mut self,
        schema: &str,
        name: &str,
    ) -> Result<Option<String>> {
        match self {
            Conn::Mysql(c) => mysql::table_marker(c, schema, name).await,
            Conn::Postgres(c) => c.table_marker(schema, name).await,
        }
    }

    /// Visible + invisible column names, types and MySQL key metadata of an existing table (the
    /// resume check), dispatched by family: a PostgreSQL target reads its own catalog on its own
    /// connection.
    pub(crate) async fn table_columns(
        &mut self,
        schema: &str,
        name: &str,
    ) -> Result<Vec<TableColumn>> {
        match self {
            Conn::Mysql(c) => mysql::table_columns(c, schema, name).await,
            Conn::Postgres(c) => c.table_columns(schema, name).await,
        }
    }

    /// Whether an existing table has the unique index its rows are upserted by (see
    /// [`Layout::row_key`]), dispatched by family (the resume check).
    pub(crate) async fn has_row_index(
        &mut self,
        schema: &str,
        table: &str,
        layout: &Layout,
    ) -> Result<bool> {
        match self {
            Conn::Mysql(c) => mysql::has_row_index(c, schema, table, layout).await,
            Conn::Postgres(c) => c.has_row_index(schema, table, layout).await,
        }
    }

    /// Checks the ownership marker on the same connection immediately before a destructive DDL.
    /// An absent table is harmless (`DROP ... IF EXISTS`); an existing table is droppable only
    /// when its marker is the one lazyview wrote for this view and definition.
    pub(crate) async fn ensure_owned(
        &mut self,
        schema: &str,
        name: &str,
        marker: &str,
    ) -> Result<()> {
        if self.table_kind(schema, name).await?.is_some()
            && self.table_marker(schema, name).await?.as_deref() != Some(marker)
        {
            return Err(foreign_table_error(schema, name));
        }
        Ok(())
    }

    /// Adds the ownership marker to a pre-marker table after lazyview's metadata and layout have
    /// identified it as its own. This is the upgrade path for tables made by an older build.
    pub(crate) async fn mark_table(
        &mut self,
        schema: &str,
        name: &str,
        marker: &str,
    ) -> Result<()> {
        match self {
            Conn::Mysql(c) => mysql::mark_table(c, schema, name, marker).await,
            Conn::Postgres(c) => c.mark_table(schema, name, marker).await,
        }
    }

    /// `DROP TABLE IF EXISTS` (a shadow left by an interrupted build, a view's table after a
    /// retarget), dispatched by family. The marker check and the drop use this one connection.
    pub(crate) async fn drop_table(
        &mut self,
        schema: &str,
        name: &str,
        marker: &str,
        metrics: &Metrics,
    ) -> Result<()> {
        self.ensure_owned(schema, name, marker).await?;
        match self {
            Conn::Mysql(c) => mysql::drop_table(c, schema, name, metrics).await,
            Conn::Postgres(c) => c.drop_table(schema, name).await,
        }
    }

    /// The lookup paths' read of a materialized table (M-02's fourth arm): `SELECT DISTINCT`
    /// over the layout's unit columns, filtered by [`MvFilter`], as the values `crate::mv`
    /// compares. Each family renders its own SQL, so the MySQL quoting of a plan's own predicate
    /// never reaches a PostgreSQL target. The target hands at most `batch` units to `sink` at a
    /// time and returns the number of driver rows answered; `metrics` counts the statements it
    /// actually answered. Neither family retains a whole result for the caller.
    #[allow(clippy::too_many_arguments)] // read_materialized: the batch, metrics and sink are its explicit inputs.
    pub(crate) async fn read_materialized(
        &mut self,
        schema: &str,
        table: &str,
        layout: &Layout,
        filter: MvFilter<'_>,
        batch: usize,
        metrics: &Metrics,
        sink: &mut MaterializedSink<'_>,
    ) -> Result<usize> {
        match self {
            Conn::Mysql(c) => {
                mysql::read_materialized(c, schema, table, layout, filter, batch, metrics, sink)
                    .await
            }
            Conn::Postgres(c) => {
                c.read_materialized(schema, table, layout, filter, batch, metrics, sink)
                    .await
            }
        }
    }

    /// Closes the connection (the PostgreSQL driver task ends with it).
    pub(crate) async fn disconnect(self) -> Result<()> {
        match self {
            Conn::Mysql(c) => Ok(c.disconnect().await?),
            Conn::Postgres(_) => Ok(()),
        }
    }
}

/// The parsed options of one target DSN (parsed once at startup, see [`opts`]).
#[derive(Clone)]
pub enum Opts {
    Mysql(mysql_async::Opts),
    /// The PostgreSQL DSN, verbatim: `tokio_postgres` parses it at connect time.
    Postgres(String),
}

impl Opts {
    /// The family these options connect to.
    pub(crate) fn kind(&self) -> Kind {
        match self {
            Opts::Mysql(_) => Kind::Mysql,
            Opts::Postgres(_) => Kind::Postgres,
        }
    }
}

/// Parses a target DSN once: its family and options (`src/engine/startup.rs:581`, at startup).
/// The MySQL-family parser stays in [`crate::binlog`]: a target DSN is not a replica DSN.
pub fn opts(dsn: &str) -> Result<(Kind, Opts)> {
    match Kind::from_dsn(dsn)? {
        Kind::Mysql => Ok((Kind::Mysql, Opts::Mysql(crate::binlog::replica_opts(dsn)?))),
        Kind::Postgres => Ok((Kind::Postgres, Opts::Postgres(dsn.to_string()))),
    }
}

/// The schema a target DSN names (its path after the host), from its parsed options.
pub(crate) fn schema_of(opts: &Opts, what: &str) -> Result<String> {
    match opts {
        Opts::Mysql(o) => mysql::schema_of(o, what),
        Opts::Postgres(d) => {
            let rest = d.split_once("://").map(|(_, r)| r).unwrap_or(d);
            let path = rest.split_once('/').map(|(_, p)| p).unwrap_or("");
            let schema = path.split(['?', '#']).next().unwrap_or("");
            if schema.is_empty() {
                bail!("{what} DSN must name a database (postgres://user:pass@host:port/<schema>)");
            }
            Ok(schema.to_string())
        }
    }
}

/// A destructive target DDL refused because the table at that name is not lazyview's table.
/// Callers use the type to emit the owner's single ERROR line instead of retrying a user mistake.
#[derive(Debug)]
pub(crate) struct ForeignTable(pub(crate) String);

impl std::fmt::Display for ForeignTable {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for ForeignTable {}

pub(crate) fn foreign_table_error(schema: &str, name: &str) -> anyhow::Error {
    ForeignTable(format!(
        "refusing to drop or replace `{schema}`.`{name}`: the table has no matching lazyview ownership marker"
    ))
    .into()
}

pub(crate) fn is_foreign_table(e: &anyhow::Error) -> bool {
    e.chain()
        .any(|c| c.downcast_ref::<ForeignTable>().is_some())
}

/// Ownership marker prefix of the comment of every table lazyview creates (see [`marker`]).
pub const MARKER_PREFIX: &str = "lazyview:v1 ";

/// Ownership marker for the tables of view `view` built from definition `def_id`, stored as the
/// table comment: `lazyview:v1 view=<name> def=<id>`, the name percent-encoded (`%`, quotes,
/// backslashes, spaces and control characters), so the comment needs no escaping.
/// Family-independent text; only where it is stored differs (a MySQL table comment, a
/// PostgreSQL `COMMENT ON TABLE`).
pub fn marker(view: &str, def_id: u64) -> String {
    let mut name = String::new();
    for c in view.chars() {
        if matches!(c, '%' | '\'' | '"' | '\\' | ' ' | '`') || c.is_control() {
            let mut buf = [0u8; 4];
            for b in c.encode_utf8(&mut buf).bytes() {
                name.push_str(&format!("%{b:02X}"));
            }
        } else {
            name.push(c);
        }
    }
    format!("{MARKER_PREFIX}view={name} def={def_id}")
}

/// Name of the shadow table a new version is built into (≤ 64 chars).
pub fn shadow_name(name: &str) -> String {
    side_name(name, "__lv_new")
}

/// Name the replaced version is renamed to during a swap.
pub fn old_name(name: &str) -> String {
    side_name(name, "__lv_old")
}

/// `v__lv_new` / `v__lv_old` → `v` (other names unchanged).
pub fn base_name(name: &str) -> &str {
    name.strip_suffix("__lv_new")
        .or_else(|| name.strip_suffix("__lv_old"))
        .unwrap_or(name)
}

fn side_name(name: &str, suffix: &str) -> String {
    let n = format!("{name}{suffix}");
    if n.len() <= 64 {
        n
    } else {
        format!("_lv_{}{suffix}", crate::analyze::definition_hash(name))
    }
}

/// The quoted form of one identifier of one family: the dialect's one quoting rule per family
/// ([`crate::dialect::quote_ident`]), which the AST constructors ask too. MySQL answers through
/// the copyable dialect and PostgreSQL through the same dispatch. One dispatch per plan / per
/// connect, never per row. `HandMade::wanted` calls this seam for carried index declarations; the
/// family-local renderers (this module, `crate::fence`, `crate::analyzer::rename`) fold into it as
/// their callers land.
pub(crate) fn quote_ident(kind: Kind, id: &str) -> String {
    crate::dialect::quote_ident(kind, id)
}

/// The multi-row INSERT of `n` rows into `table`, upserting by the row key with `upsert`.
/// One dispatch per statement (never per row): the family's own function renders it.
pub(crate) fn insert_sql(
    kind: Kind,
    schema: &str,
    table: &str,
    layout: &Layout,
    n: usize,
    upsert: Option<Upsert>,
    key: Option<&[usize]>,
) -> String {
    match kind {
        // key is unused: MySQL's forms conflict against any unique key.
        Kind::Mysql => mysql::insert_sql(schema, table, layout, n, upsert),
        Kind::Postgres => postgres::insert_sql(schema, table, layout, n, key),
    }
}

/// `(predicate, parameters)` matching exactly `chunk`'s keys on `cols` (a DELETE's or a read's
/// WHERE). Dispatched once per statement.
pub(crate) fn unit_filter(
    kind: Kind,
    chunk: &UnitChunk,
    cols: &[String],
    kinds: &[UnitKind],
) -> (String, Vec<Value>) {
    match kind {
        Kind::Mysql => mysql::unit_filter(chunk, cols, kinds),
        Kind::Postgres => postgres::unit_filter(chunk, cols, kinds),
    }
}

/// `CREATE TABLE` of `layout` for `table`, with an optional ownership marker. Dispatched
/// once per DDL statement.
pub(crate) fn create_table_sql(
    kind: Kind,
    layout: &Layout,
    schema: &str,
    table: &str,
    marker: Option<&str>,
) -> String {
    match kind {
        Kind::Mysql => mysql::create_sql_marked(layout, schema, table, marker),
        Kind::Postgres => postgres::create_table_sql(layout, schema, table, marker),
    }
}

/// What a view's definition can do to give its table a key (owner ruling of 2026-12-22): the
/// advice of the WARN every view without one gets, and of a refusal ([`KeyRefused`]).
pub(crate) const HOW_TO_KEY: &str = "select the source key of a single keyed table, or GROUP BY \
     / DISTINCT the columns its rows are unique by; it may then also declare that key (PRIMARY KEY)";

/// Whether the layout gives the view's table a PRIMARY KEY of its own: the key the view derives (a
/// unit made of its source keys, its GROUP BY, its DISTINCT) or declares, as [`unit_index`] renders
/// it. The answer is the view's, not one target's: every target of a view shares the layout's key
/// budget and with it the widths [`unit_index`] reads (`KeyPlan::part`).
pub(crate) fn has_primary_key(layout: &Layout) -> bool {
    let plan = KeyPlan::for_layout(layout, Kind::from_key_budget(layout.key_budget));
    matches!(unit_index(layout, &plan), Some((true, _)))
}

/// A view whose table has no primary key of its own, refused on a target that requires one and
/// cannot add its own (#570, #945, owner ruling of 2026-12-22): the message names the view, the
/// setting and the fix. The view is not built on that target, and the engine does not try again
/// until the definition changes or a rebuild is asked for: what is missing is the operator's to
/// give, so a retry would only repeat the same refusal (owner 2026-12-04: a user mistake is one
/// ERROR line, and lazyview carries on).
#[derive(Debug)]
pub(crate) struct KeyRefused(pub(crate) String);

impl std::fmt::Display for KeyRefused {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.0)
    }
}

impl std::error::Error for KeyRefused {}

/// Whether `e` is (or carries, under context) a [`KeyRefused`].
pub(crate) fn is_key_refused(e: &anyhow::Error) -> bool {
    e.chain().any(|c| c.downcast_ref::<KeyRefused>().is_some())
}

/// Whether an existing table's columns are the layout's. MySQL's catalog rows carry the metadata
/// needed to recognize its generated invisible key; the tuple form is useful to the pure tests.
pub(crate) fn layout_matches<C: ColumnInfo>(kind: Kind, layout: &Layout, existing: &[C]) -> bool {
    match kind {
        Kind::Mysql => mysql::layout_matches(layout, existing),
        Kind::Postgres => postgres::layout_matches(layout, existing),
    }
}

/// Fold one decoded materialized row into the lookup's unit set. The row is consumed immediately;
/// no second row-vector collection is needed by either target family.
pub(crate) fn insert_materialized_row(out: &mut UnitSet, row: Vec<Value>) {
    out.insert(row.into_iter().map(Datum::from_value).collect());
}

/// The lookup paths read a materialized table for the units its rows hold: a chunk of a lineage
/// key's columns, or a pinned cascade child's presence column. Each family renders the statement
/// for its own target (see [`Conn::read_materialized`]).
#[derive(Clone, Copy)]
pub(crate) enum MvFilter<'a> {
    /// `chunk` over `cols`: one bare (unquoted) column name per position of the chunk, as a
    /// lineage key's columns are (see `crate::accumulate::UnitChunk::filter`).
    Keys {
        chunk: &'a UnitChunk,
        cols: &'a [String],
    },
    /// A pinned cascade child's presence column and the parent key it marks (the analogue of
    /// `crate::analyze::Presence::marks`, which renders the MySQL family's quoting because
    /// `analyze` is the copyable seam).
    Presence { p: &'a Presence, value: &'a Datum },
}

/// Creates the shadow table of `name` with the ownership marker as its comment. One dispatch
/// per build (T6): the connection's variant and `kind` must agree, as in [`Kind::connect`].
pub(crate) async fn create_shadow_marked(
    conn: &mut Conn,
    kind: Kind,
    schema: &str,
    name: &str,
    layout: &Layout,
    marker: &str,
    metrics: &Metrics,
) -> Result<String> {
    match (conn, kind) {
        (Conn::Mysql(c), Kind::Mysql) => {
            mysql::create_shadow_marked(c, schema, name, layout, marker, metrics).await
        }
        (Conn::Postgres(c), Kind::Postgres) => c.create_shadow(schema, name, layout, marker).await,
        _ => bail!("internal: target connection and family disagree"),
    }
}

/// Atomically replaces `name` with its shadow table (or renames the shadow when `name` is new).
/// One dispatch per swap (T6): the PostgreSQL arm is `PgConn::swap`, the transactional block
/// of T4.6, on the target's own connection. `swap_lock_wait_s` is the swap's own bounded lock
/// wait (N-01); `session_lock_wait_s` is the general wait the MySQL session is restored to
/// after the swap (the connection is shared with the engine's other statements). `single_try`
/// runs the block once, without the retry policy: the binlog loop's tail uses it, so the shared
/// reader never waits for a lock (N-02); the swap task off the loop does not.
#[allow(clippy::too_many_arguments)] // swap: the operation's explicit inputs are its call-site contract; grouping them would hide that flow.
pub(crate) async fn swap(
    conn: &mut Conn,
    kind: Kind,
    schema: &str,
    name: &str,
    marker: &str,
    swap_lock_wait_s: u64,
    session_lock_wait_s: u64,
    single_try: bool,
    metrics: &Metrics,
) -> Result<()> {
    match (conn, kind) {
        (Conn::Mysql(c), Kind::Mysql) => {
            mysql::swap(
                c,
                schema,
                name,
                marker,
                swap_lock_wait_s,
                session_lock_wait_s,
                single_try,
                metrics,
            )
            .await
        }
        (Conn::Postgres(c), Kind::Postgres) => {
            c.swap(schema, name, marker, swap_lock_wait_s).await
        }
        _ => bail!("internal: target connection and family disagree"),
    }
}

/// A swap that gave up on the table's metadata lock after its own bounded wait: the driver's
/// 1205 / 55P03 from the swap task, or the loop's own tail that does not wait at all. A call
/// site reports it and leaves the swap to the next rebuild, and [`is_lock_wait_timeout`] names
/// it a lock wait (not a build failure), so the state row stays `building` (guard R1 on #254).
#[derive(Debug)]
pub(crate) struct SwapLockWait {
    pub per_try_s: u64,
    pub tries: u32,
}

impl std::fmt::Display for SwapLockWait {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "the swap's lock wait timed out after {} s per try ({} tries): the table's metadata \
             lock is held by an open reader",
            self.per_try_s, self.tries
        )
    }
}

impl std::error::Error for SwapLockWait {}

/// Whether `e` is a write the server refused because a **lock wait expired**: MySQL error 1205 (a
/// `lock_wait_timeout` expiry for a table lock, or an `innodb_lock_wait_timeout` expiry for a row
/// lock, #416), PostgreSQL SQLSTATE 55P03 (`lock_not_available`, its `lock_timeout`, which covers
/// both kinds), or a [`SwapLockWait`] reported by an earlier try. Call sites report such a swap and
/// leave it to the next rebuild instead of retrying it (N-01, N-02), and a target WRITE that meets
/// it is contention, not a target failing: the state row stays `building`
/// ([`crate::engine::refresh`]'s record) and the lag entry's `failures` — the march to a down
/// report — does not grow ([`crate::engine::lag::met_row_lock_bound`], #416). The peer answered;
/// its rows are held by someone else's transaction.
pub(crate) fn is_lock_wait_timeout(e: &anyhow::Error) -> bool {
    e.chain().any(|c| {
        c.downcast_ref::<SwapLockWait>().is_some()
            || matches!(
                c.downcast_ref::<mysql_async::Error>(),
                Some(mysql_async::Error::Server(se)) if se.code == 1205
            )
            || c.downcast_ref::<tokio_postgres::Error>().is_some_and(|e| {
                e.code() == Some(&tokio_postgres::error::SqlState::LOCK_NOT_AVAILABLE)
            })
    })
}

/// How a write to a target died, for the per-class counters of Part B (`lazyview_target_write_err_*`
/// in src/metrics.rs, added by [`crate::engine::Engine::note_target_write_err`]). The classes are the
/// network edges the chaos suite's needles name (`target_write_error_logged` in tests/chaos.rs): a
/// link cut mid-write, a stream closed under an open transaction, a backend the server terminated, a
/// server-side error, a peer that never answered the connect at all.
///
/// Classified from the rendered chain rather than the drivers' types on purpose: `mysql_async` and
/// `tokio_postgres` report the same edge in different types (a cut PG stream arrives as a closed
/// connection or a `db error`, `mysql_async`'s as an io error), and the class is an operator's label
/// — no retry policy branches on it, so a misclassification costs a wrong label, never a wrong action.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
pub(crate) enum WriteErr {
    /// The socket was reset mid-write (`ECONNRESET`).
    Reset,
    /// The stream ended while a statement was open (`EOF`, broken pipe).
    Closed,
    /// The server ended the session: `pg_terminate_backend`, an idle-session kill.
    Terminated,
    /// The server answered with an error of its own (`db error`, a constraint, a full disk).
    Server,
    /// The target never answered the connect (refused, unroutable, unreachable host).
    Connect,
    /// Anything else — a statement that timed out on a live link, an unexpected driver error.
    Other,
}

impl WriteErr {
    /// The label of the class: the suffix of its counter's name, and the text of the log line.
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            WriteErr::Reset => "reset",
            WriteErr::Closed => "closed",
            WriteErr::Terminated => "terminated",
            WriteErr::Server => "server",
            WriteErr::Connect => "connect",
            WriteErr::Other => "other",
        }
    }

    pub(crate) fn classify(e: &anyhow::Error) -> WriteErr {
        let m = format!("{e:#}").to_lowercase();
        // Order matters: every one of these strings contains "connect", so the classes that name
        // what happened to an established link are asked before the one that names never reaching
        // the target at all.
        if m.contains("reset by peer")
            || m.contains("connection reset")
            || m.contains("os error 104")
        {
            WriteErr::Reset
        } else if m.contains("terminating connection")
            || m.contains("server closed the connection unexpectedly")
        {
            WriteErr::Terminated
        } else if m.contains("connection closed")
            || m.contains("broken pipe")
            || m.contains("io error")
            || m.contains("unexpected end of file")
        {
            WriteErr::Closed
        } else if m.contains("could not connect")
            || m.contains("connecting to")
            || m.contains("connection refused")
            || m.contains("no route to host")
            || m.contains("network is unreachable")
            || m.contains("name or service not known")
        {
            WriteErr::Connect
        } else if m.contains("db error") || m.contains("server returned") {
            WriteErr::Server
        } else {
            WriteErr::Other
        }
    }

    /// The words a log line uses for the link condition of a failed write, in the vocabulary the
    /// operator (and the chaos suite's `target_write_error_logged` needles) searches: a link cut
    /// mid-write is a reset, a stream that ended under an open statement — or a peer that closed
    /// the socket before the first byte of the answer, which is what a driver reports as an
    /// `early eof` — is a closed connection, and a session the server ended says so itself.
    ///
    /// It says nothing about the [`WriteErr`] CLASS, and the class stays exactly what
    /// [`Self::classify`] decided: a connect that reached EOF is still a connect (lv-super ruling
    /// 2026-11-22 keeps the two questions apart, and the counter's label comes from the class).
    /// A message none of the three families describes returns `""`: the caller then keeps the
    /// driver's own words, which are in the line anyway.
    pub(crate) fn link_words(e: &anyhow::Error) -> &'static str {
        let m = format!("{e:#}").to_lowercase();
        if m.contains("reset by peer")
            || m.contains("connection reset")
            || m.contains("os error 104")
        {
            "connection reset by peer"
        } else if m.contains("terminating connection")
            || m.contains("server closed the connection unexpectedly")
        {
            "server closed the connection unexpectedly"
        } else if m.contains("connection closed")
            || m.contains("broken pipe")
            || m.contains("io error")
            || m.contains("eof")
        {
            "connection closed"
        } else {
            ""
        }
    }
}

/// The statements that give a new pooled connection the family's session settings. Dispatched
/// once per pooled connection (never per statement). `row_lock_wait` is the #416 bound on one
/// row-lock wait, set on the sessions that carry target writes (see
/// [`crate::target::Kind::connect`]); `None` keeps the family's defaults for it.
pub(crate) fn session_setup(
    kind: Kind,
    sql_mode: &str,
    lock_wait_s: u64,
    row_lock_wait: Option<std::time::Duration>,
) -> Vec<String> {
    match kind {
        Kind::Mysql => {
            let mut stmts = Vec::from(crate::dialect::mysql::session_setup(sql_mode, lock_wait_s));
            if let Some(bound) = row_lock_wait {
                stmts.push(crate::dialect::mysql::innodb_lock_wait_setup(bound));
            }
            stmts
        }
        Kind::Postgres => postgres::session_setup(lock_wait_s, row_lock_wait),
    }
}

/// Applies the family's session settings to a fresh direct connection. One dispatch per
/// connection setup. (The PostgreSQL connection applies them inside its `connect`.)
/// `row_lock_wait`: the #416 row-lock bound for sessions that carry target writes (see
/// [`Kind::connect`]); `None` on the source's and the engine's own sessions.
pub(crate) async fn init_session(
    conn: &mut mysql_async::Conn,
    kind: Kind,
    lock_wait_s: u64,
    row_lock_wait: Option<std::time::Duration>,
    metrics: &Metrics,
) -> Result<()> {
    match kind {
        Kind::Mysql => mysql::init_session(conn, lock_wait_s, row_lock_wait, metrics).await,
        Kind::Postgres => postgres::init_session(conn, lock_wait_s).await,
    }
}

/// [`WriteOpts`] of the server `conn` is connected to. One dispatch per connection setup.
/// (The engine's PostgreSQL arm reads them from the [`postgres::PgConn`] directly.)
/// `pub`: the integration tests build write options for a connection they open themselves.
pub async fn write_opts(
    conn: &mut mysql_async::Conn,
    kind: Kind,
    batch_rows: usize,
    batch_bytes: usize,
) -> Result<WriteOpts> {
    Ok(write_opts_with(
        conn,
        kind,
        batch_rows,
        batch_bytes,
        &Metrics::default(),
        None,
    )
    .await?
    .0)
}

/// [`write_opts`] with the [`Metrics`] the shared retry policy counts on (the engine's sites) and
/// with the product the target's DSN declared. The `@@version` read that picks the upsert form is
/// the same read the connection's single [`ServerInfo`] answer is made of (#332), so a MySQL-family
/// write connection asks the server what it is once, not twice. The tuple's second half is that
/// answer: the engine stores it beside the connection and the declared-index gate reads it.
pub(crate) async fn write_opts_with(
    conn: &mut mysql_async::Conn,
    kind: Kind,
    batch_rows: usize,
    batch_bytes: usize,
    metrics: &Metrics,
    declared: Option<Product>,
) -> Result<(WriteOpts, ServerInfo)> {
    match kind {
        Kind::Mysql => {
            mysql::write_opts(conn, kind, batch_rows, batch_bytes, metrics, declared).await
        }
        Kind::Postgres => Ok((
            postgres::write_opts(conn, kind, batch_rows, batch_bytes).await?,
            ServerInfo::Postgres,
        )),
    }
}

/// Kills write op `id` and waits until the server no longer lists it (the zombie fence). One
/// dispatch per fence, never per row.
pub(crate) async fn fence(kind: Kind, opts: &Opts, id: u32, metrics: &Metrics) -> Result<()> {
    match (kind, opts) {
        (Kind::Mysql, Opts::Mysql(o)) => mysql::kill_and_wait(o, id, metrics).await,
        (Kind::Postgres, _) => postgres::fence_and_wait(opts, id, metrics).await,
        _ => unreachable!("internal: target family and parsed DSN disagree"),
    }
}

// --- The index planner (T3): which indexes a layout's table gets, and the key parts of each.
// Family-independent code: a column's key widths come from the family of the view's most
// restrictive target, the key text is quoted for the family whose table is being created, and
// the byte budget is the view's (`Layout::key_budget`) instead of one family's constant. The
// family modules only render what this decides (the index set is decided once per view).

/// Key bytes an index of a MySQL-family target may use: InnoDB's limit (DYNAMIC row format).
pub(crate) const MY_KEY_BYTES: u64 = 3072;
/// Key bytes an index of a PostgreSQL target may use: the share of an 8 KiB page that is left to
/// a b-tree tuple (0.6); its index names carry the 63-byte cap of [`postgres::index_name`].
pub(crate) const PG_KEY_BYTES: u64 = 2704;
/// Maximum number of columns in an index: InnoDB's limit, the tighter of the two families' so
/// that both of a view's targets get the same index columns.
const MAX_KEY_PARTS: usize = 16;

/// The key bytes a view's indexes may use: the tightest limit among its targets, so the one
/// index set this planner decides fits every table it is created in (T3.1). A MySQL-only view
/// keeps 3072, the number every build used before PostgreSQL targets existed.
pub(crate) fn min_key_budget(kinds: impl IntoIterator<Item = Kind>) -> u64 {
    kinds
        .into_iter()
        .map(|k| match k {
            Kind::Mysql => MY_KEY_BYTES,
            Kind::Postgres => PG_KEY_BYTES,
        })
        .min()
        .unwrap_or(MY_KEY_BYTES)
}

impl Kind {
    /// The family a view's index choice is made for, from the key budget [`min_key_budget`] gave
    /// it: any budget tighter than the MySQL family's means one of the view's targets is a
    /// PostgreSQL one. One family decides for the whole view, because `crate::mv` writes one set
    /// of ops to all of a view's targets and a row key cannot differ between them.
    pub(crate) fn from_key_budget(key_budget: u64) -> Kind {
        if key_budget < MY_KEY_BYTES {
            Kind::Postgres
        } else {
            Kind::Mysql
        }
    }
}

/// The unique index behind [`crate::mv::Layout::row_key`].
#[derive(Debug, Clone, PartialEq)]
pub(crate) enum RowIndex {
    /// The PRIMARY KEY on the unit.
    Primary,
    /// `_lv_row`, a UNIQUE index over these (whole) columns.
    Unique(String),
}

/// How a column can be part of an index.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) enum KeyPart {
    /// Fixed size, in bytes (an upper bound).
    Fixed(u64),
    /// String of `len` characters (bytes for binary strings) of at most `per_char` bytes each.
    /// TEXT / BLOB columns (`must_prefix`) can only be indexed by a prefix, which only the MySQL
    /// family can express.
    Str {
        len: u64,
        per_char: u64,
        must_prefix: bool,
    },
    /// Not indexable (JSON, spatial, unknown types).
    None,
}

impl KeyPart {
    /// Bytes the whole column takes in a key (None: it cannot be indexed whole).
    pub(crate) fn full_bytes(&self) -> Option<u64> {
        match *self {
            KeyPart::Fixed(b) => Some(b),
            KeyPart::Str {
                len,
                per_char,
                must_prefix: false,
            } => Some(len * per_char),
            _ => None,
        }
    }
}

/// What one target's index plan is computed from (T3.1): whose widths, whose quoting, how many
/// bytes. A view's targets share `widths` and `budget` and differ only in `dialect`.
#[derive(Debug, Clone, Copy)]
pub(crate) struct KeyPlan {
    /// The family whose column types decide the widths (the view's most restrictive target).
    pub(crate) widths: Kind,
    /// The family of the table being created: how the key parts are quoted.
    pub(crate) dialect: Kind,
    /// Bytes an index key may take: `Layout::key_budget`, from [`min_key_budget`].
    pub(crate) budget: u64,
}

impl KeyPlan {
    /// The plan for a table of the family `dialect` of a view whose layout carries the budget.
    pub(crate) fn for_layout(layout: &Layout, dialect: Kind) -> KeyPlan {
        KeyPlan {
            widths: Kind::from_key_budget(layout.key_budget),
            dialect,
            budget: layout.key_budget,
        }
    }

    /// `name` as this family's DDL writes it.
    pub(crate) fn quote(&self, name: &str) -> String {
        match self.dialect {
            Kind::Mysql => q(name),
            Kind::Postgres => postgres::quote_ident(name),
        }
    }

    /// How `col` can be part of an index of this plan's family.
    pub(crate) fn part(&self, col: &MvCol) -> KeyPart {
        match self.widths {
            Kind::Mysql => mysql::key_part(col),
            Kind::Postgres => postgres::key_part(col),
        }
    }
}

/// Key parts of `cols` within the plan's budget. The MySQL family takes fixed-size columns whole
/// and lets string columns share the rest (each whole if it fits, else a prefix). A PostgreSQL
/// index never carries a prefix (T3.2): there the whole key goes or nothing does, which is the
/// same decision [`min_key_budget`] already makes.
///
/// #278: what a **declared** key may not get is a prefix nobody wrote. `E8` refuses
/// `CREATE INDEX … (name(4))` at parse, so a declared part whose own length does not fit the
/// budget is refused here — `None`, which the caller turns into the named budget error — instead
/// of being rendered as `name(764)`. `must_prefix` parts are the engine's own answer to an
/// unsized `TEXT`/`BLOB` (no length was ever declared, so a prefix is the only key there can be)
/// and keep being prefixed. `unit_index`, `row_index` and the lineage/partial keys are sized by
/// the same seam and keep their prefixes for exactly that reason.
/// Renders the parts of a **declared** key within the plan's budget, or `None` when the key as
/// declared does not fit. A declared key is never shortened: E11 (c) asks for the refusal, "not
/// rendered with a prefix the user never wrote" — `name(765)` indexes a different key than the one
/// the user declared, and E8 refuses the `name(4)` spelling outright, so there is no honest way to
/// ask for a prefix. The engine's own keys, whose names nobody wrote, keep [`fit_key_prefixed`].
pub(crate) fn fit_key(cols: &[(&MvCol, KeyPart)], plan: &KeyPlan) -> Option<String> {
    // InnoDB's own limit, and the tighter of the two families': a key with more parts than this is
    // refused rather than rendered (E11: "separately a 17-column index").
    if cols.len() > MAX_KEY_PARTS {
        return None;
    }
    // Whole columns only: a part that cannot be indexed whole (`KeyPart::None`, a `must_prefix`
    // string) has no whole size and refuses the key, exactly as the whole-key path of
    // [`unit_index`] and [`row_index`] already reads it.
    let whole: Option<u64> = cols.iter().map(|(_, k)| k.full_bytes()).sum();
    if whole? > plan.budget {
        return None;
    }
    Some(
        cols.iter()
            .map(|(c, _)| plan.quote(&c.name))
            .collect::<Vec<_>>()
            .join(", "),
    )
}

/// The engine's own keys (`_lv_a*`, `_lv_p*`, the non-unique unit index): the budget seam that may
/// shorten a long string to a prefix, because the name and the shape of these indexes belong to
/// lazyview and no user declared them. A **declared** key goes through [`fit_key`] instead, which
/// refuses rather than invents a prefix.
pub(crate) fn fit_key_prefixed(cols: &[(&MvCol, KeyPart)], plan: &KeyPlan) -> Option<String> {
    // The same part cap as the strict seam: a key with more parts than this is refused.
    if cols.len() > MAX_KEY_PARTS {
        return None;
    }
    if matches!(plan.dialect, Kind::Postgres) {
        let whole: Option<u64> = cols.iter().map(|(_, k)| k.full_bytes()).sum();
        if whole? > plan.budget {
            return None;
        }
        return Some(
            cols.iter()
                .map(|(c, _)| plan.quote(&c.name))
                .collect::<Vec<_>>()
                .join(", "),
        );
    }
    // (Length bytes of variable-length strings do not count.)
    let fixed: u64 = cols
        .iter()
        .map(|(_, k)| match k {
            KeyPart::Fixed(b) => *b,
            _ => 0,
        })
        .sum();
    let mut left = plan.budget.checked_sub(fixed)?;
    let mut strings: Vec<usize> = (0..cols.len())
        .filter(|&i| matches!(cols[i].1, KeyPart::Str { .. }))
        .collect();
    strings.sort_by_key(|&i| match cols[i].1 {
        KeyPart::Str { len, per_char, .. } => len * per_char,
        _ => 0,
    });
    // Smallest first, so that what short strings leave over goes to the longer ones.
    let mut chars = vec![0u64; cols.len()];
    for (k, &i) in strings.iter().enumerate() {
        let KeyPart::Str { len, per_char, .. } = cols[i].1 else {
            continue;
        };
        let share = left / (strings.len() - k) as u64;
        chars[i] = len.min(share / per_char);
        if chars[i] == 0 {
            return None;
        }
        left -= chars[i] * per_char;
    }
    let parts: Vec<String> = cols
        .iter()
        .zip(chars)
        .map(|((c, k), n)| match *k {
            KeyPart::Str {
                len, must_prefix, ..
            } if must_prefix || n < len => format!("{}({n})", plan.quote(&c.name)),
            _ => plan.quote(&c.name),
        })
        .collect();
    Some(parts.join(", "))
}

/// One non-unique `(_lv_branch, branch-unit...)` index per UNION ALL branch. The common layout
/// has no single unit list, so the ordinary `unit_index` is not used for this shape.
pub(crate) fn union_unit_indexes(layout: &Layout, plan: &KeyPlan) -> Vec<(String, String)> {
    let Some(branch_col) = crate::mv::union_branch_col(layout) else {
        return Vec::new();
    };
    crate::mv::union_branches(layout)
        .into_iter()
        .filter_map(|branch| {
            let mut parts = vec![(
                &layout.cols[branch_col],
                plan.part(&layout.cols[branch_col]),
            )];
            for p in crate::mv::union_unit_positions(layout, branch) {
                if parts.len() >= MAX_KEY_PARTS {
                    break;
                }
                let part = plan.part(&layout.cols[p]);
                if part == KeyPart::None {
                    break;
                }
                parts.push((&layout.cols[p], part));
            }
            // A JSON or over-wide unit must not remove the branch index itself. Try the longest
            // indexable prefix first, then the `_lv_branch`-only fallback.
            (1..=parts.len()).rev().find_map(|n| {
                fit_key_prefixed(&parts[..n], plan)
                    .map(|parts| (format!("_lv_unit_b{branch}"), parts))
            })
        })
        .collect()
}

/// The unit index as `(primary, key parts)`: the PRIMARY KEY when the unit is unique and its
/// columns fit the plan, otherwise a non-unique index over as many leading unit columns as fit
/// (long strings as prefixes, which only the MySQL family has). None when not even the first unit
/// column can be indexed; unit DELETEs and INSERTs stay correct without an index.
///
/// The order the PRIMARY KEY is written in is the view's when its definition declares one:
/// [`Layout::key_cols`] is the declared order then, the unit order otherwise. Same columns either
/// way, so this stays the one seam that decides whether the table has a primary key at all, and
/// everything that renders the key — [`row_index`] here, `row_index_name` and the inline
/// `PRIMARY KEY (...)` of both families' `create_table_sql` — follows it.
pub(crate) fn unit_index(layout: &Layout, plan: &KeyPlan) -> Option<(bool, String)> {
    if crate::mv::union_branch_col(layout).is_some() {
        return None;
    }
    let parts: Vec<(&MvCol, KeyPart)> = layout
        .unit_pos
        .iter()
        .map(|&p| (&layout.cols[p], plan.part(&layout.cols[p])))
        .collect();
    if layout.primary && parts.len() <= MAX_KEY_PARTS {
        let full: Option<u64> = parts.iter().map(|(_, k)| k.full_bytes()).sum();
        if full.is_some_and(|b| b <= plan.budget) {
            let cols = layout
                .key_cols()
                .iter()
                .map(|&p| plan.quote(&layout.cols[p].name))
                .collect::<Vec<_>>()
                .join(", ");
            return Some((true, cols));
        }
    }
    let lead: Vec<(&MvCol, KeyPart)> = parts
        .into_iter()
        .take_while(|(_, k)| *k != KeyPart::None)
        .take(MAX_KEY_PARTS)
        .collect();
    (1..=lead.len())
        .rev()
        .find_map(|n| fit_key_prefixed(&lead[..n], plan))
        .map(|k| (false, k))
}

/// The unique index over [`crate::mv::Layout::identity`]: the PRIMARY KEY when the identity is
/// the unit and that is the primary key, else `_lv_row` over the whole identity columns (a prefix
/// would let distinct rows collide). None when the rows have no identity, a column cannot be
/// indexed whole, the key exceeds the plan, or a TIMESTAMP column is read in the session's time
/// zone (the two instants of a DST fall-back hour read as one value).
pub(crate) fn row_index(layout: &Layout, plan: &KeyPlan) -> Option<RowIndex> {
    if layout.identity.is_empty()
        || (!layout.epoch_timestamps()
            && layout
                .identity
                .iter()
                .any(|&p| layout.cols[p].data_type == "timestamp"))
    {
        return None;
    }
    if layout.identity == layout.unit_pos && matches!(unit_index(layout, plan), Some((true, _))) {
        return Some(RowIndex::Primary);
    }
    if layout.identity.len() > MAX_KEY_PARTS {
        return None;
    }
    let bytes: Option<u64> = layout
        .identity
        .iter()
        .map(|&p| plan.part(&layout.cols[p]).full_bytes())
        .sum();
    if !bytes.is_some_and(|b| b <= plan.budget) {
        return None;
    }
    Some(RowIndex::Unique(
        layout
            .identity
            .iter()
            .map(|&p| plan.quote(&layout.cols[p].name))
            .collect::<Vec<_>>()
            .join(", "),
    ))
}

/// One non-unique index per lineage key, `(name, key parts)` (none for a key that does not fit
/// the plan).
pub(crate) fn lineage_indexes(layout: &Layout, plan: &KeyPlan) -> Vec<(String, String)> {
    layout
        .lineage
        .iter()
        .filter_map(|key| {
            let alias = crate::mv::lineage_alias(&layout.cols[*key.first()?].name)?;
            let parts: Vec<(&MvCol, KeyPart)> = key
                .iter()
                .map(|&p| (&layout.cols[p], plan.part(&layout.cols[p])))
                .collect();
            if parts.len() > MAX_KEY_PARTS || parts.iter().any(|(_, k)| *k == KeyPart::None) {
                return None;
            }
            Some((format!("_lv_a{alias}"), fit_key_prefixed(&parts, plan)?))
        })
        .collect()
}

/// One non-unique index `_lv_p<k>` per set of partial unit positions the unit index does not
/// start with: a partial refresh reads and replaces the rows matching those columns alone (an
/// index range instead of a scan).
///
/// "Starts with" is asked of the key as the table actually writes it ([`Layout::key_cols`]), which
/// a declared PRIMARY KEY reorders: a set the primary key leads is served by it and needs no index
/// of its own, and a set it does not lead must have one even when the unit order leads it.
pub(crate) fn partial_indexes(layout: &Layout, plan: &KeyPlan) -> Vec<(String, String)> {
    let unit_index = unit_index(layout, plan).is_some();
    let key = layout.key_cols();
    layout
        .partial
        .iter()
        .enumerate()
        .filter(|(_, at)| {
            !(unit_index
                && at.len() <= key.len()
                && at
                    .iter()
                    .map(|&u| layout.unit_pos[u])
                    .eq(key[..at.len()].iter().copied()))
        })
        .filter_map(|(k, at)| {
            let parts: Vec<(&MvCol, KeyPart)> = at
                .iter()
                .map(|&u| {
                    (
                        &layout.cols[layout.unit_pos[u]],
                        plan.part(&layout.cols[layout.unit_pos[u]]),
                    )
                })
                .take_while(|(_, k)| *k != KeyPart::None)
                .take(MAX_KEY_PARTS)
                .collect();
            if parts.is_empty() {
                return None;
            }
            Some((format!("_lv_p{k}"), fit_key(&parts, plan)?))
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The discriminator is the dialect's own: `Kind` is [`crate::dialect::Family`] itself, not
    /// a parallel enum — the direction the copyable seam needs (a byte-for-byte copy of the
    /// dialect must not lean on this host module). Fails to compile if `target::Kind` is ever
    /// redefined apart from the dialect again.
    #[test]
    fn kind_is_the_dialect_family() {
        fn family_is_kind(f: crate::dialect::Family) -> Kind {
            f
        }
        assert_eq!(
            family_is_kind(crate::dialect::Family::Postgres),
            Kind::Postgres
        );
        assert_eq!(family_is_kind(crate::dialect::Family::Mysql), Kind::Mysql);
    }

    /// Part B (lv-super ruling 2026-11-22): the one line of the down crossing names the link
    /// condition in the words an operator (and the chaos suite's needles) searches for, without
    /// moving the class `classify` gave the same error. The PostgreSQL driver's `early eof` on a
    /// connect the peer cut is still a `Connect` on the counter and still reads as a closed
    /// connection in the log; a refusal belongs to none of the three families and keeps its own
    /// words rather than borrowing a phrase it cannot claim.
    #[test]
    fn link_words_names_the_edge_without_moving_the_class() {
        let eof =
            anyhow::anyhow!("target pg: the write could not connect: connecting to pg: early eof");
        assert_eq!(WriteErr::classify(&eof), WriteErr::Connect);
        assert_eq!(WriteErr::link_words(&eof), "connection closed");

        let reset = anyhow::anyhow!("target t1: io error: connection reset by peer (os error 104)");
        assert_eq!(WriteErr::classify(&reset), WriteErr::Reset);
        assert_eq!(WriteErr::link_words(&reset), "connection reset by peer");

        let term = anyhow::anyhow!("db error: terminating connection due to administrator command");
        assert_eq!(WriteErr::classify(&term), WriteErr::Terminated);
        assert_eq!(
            WriteErr::link_words(&term),
            "server closed the connection unexpectedly"
        );

        let refused = anyhow::anyhow!("the write could not connect: connection refused");
        assert_eq!(WriteErr::classify(&refused), WriteErr::Connect);
        assert_eq!(WriteErr::link_words(&refused), "");
    }

    /// The quoting seam dispatches each family to its own renderer: MySQL answers backticks
    /// with a doubled backtick inside, PostgreSQL double quotes with a doubled double quote
    /// inside (embedded quote characters pin both answers; a swapped or drifted match arm
    /// fails one of the four asserts).
    #[test]
    fn quote_ident_dispatches_per_family() {
        assert_eq!(quote_ident(Kind::Mysql, "a`b"), "`a``b`");
        assert_eq!(quote_ident(Kind::Mysql, "plain"), "`plain`");
        assert_eq!(quote_ident(Kind::Postgres, "a\"b"), "\"a\"\"b\"");
        assert_eq!(quote_ident(Kind::Postgres, "plain"), "\"plain\"");
    }

    /// T3.1: the key budget is the tightest of a view's targets and the family the index choice
    /// is made for follows it, so a MySQL-only view keeps exactly the bytes it always used.
    #[test]
    fn key_budget_is_the_minimum_over_targets() {
        let none: [Kind; 0] = [];
        let mysql_only = [Kind::Mysql, Kind::Mysql];
        let both = [Kind::Mysql, Kind::Postgres];
        assert_eq!(min_key_budget(none), MY_KEY_BYTES);
        assert_eq!(min_key_budget([Kind::Mysql]), MY_KEY_BYTES);
        assert_eq!(min_key_budget(mysql_only), MY_KEY_BYTES, "unchanged today");
        assert_eq!(min_key_budget([Kind::Postgres]), PG_KEY_BYTES);
        assert_eq!(min_key_budget(both), PG_KEY_BYTES, "the tightest wins");
        assert_eq!(MY_KEY_BYTES, 3072);
        assert_eq!(PG_KEY_BYTES, 2704);
        assert_eq!(Kind::from_key_budget(MY_KEY_BYTES), Kind::Mysql);
        assert_eq!(Kind::from_key_budget(PG_KEY_BYTES), Kind::Postgres);
        // A MySQL table of a view that also has a PostgreSQL target is planned with the
        // PostgreSQL widths (one index set for the whole view) and the MySQL quoting.
        let layout = Layout {
            cols: Vec::new(),
            n_visible: 0,
            hidden: Vec::new(),
            unit_pos: Vec::new(),
            primary: false,
            lineage: Vec::new(),
            epoch: Vec::new(),
            reads: Default::default(),
            identity: Vec::new(),
            partial: Vec::new(),
            key_budget: PG_KEY_BYTES,
            declared_unique: Vec::new(),
            unique_proof: Default::default(),
            decl_pk: None,
            union: None,
        };
        let plan = KeyPlan::for_layout(&layout, Kind::Mysql);
        assert_eq!(plan.widths, Kind::Postgres);
        assert_eq!(plan.dialect, Kind::Mysql);
        assert_eq!(plan.budget, PG_KEY_BYTES);
    }

    #[test]
    fn union_branches_have_scoped_indexes_and_a_non_null_branch_column() {
        let col = |name: &str, column_type: &str| crate::mv::MvCol {
            name: name.into(),
            src_name: name.into(),
            column_type: column_type.into(),
            data_type: column_type.split('(').next().unwrap().into(),
            charset: None,
            collation: None,
            nullable: false,
        };
        let mut branch = col("_lv_branch", "tinyint unsigned");
        branch.data_type = "tinyint".into();
        let layout = Layout {
            cols: vec![col("id", "int"), branch],
            n_visible: 1,
            hidden: Vec::new(),
            unit_pos: Vec::new(),
            primary: false,
            lineage: Vec::new(),
            epoch: Vec::new(),
            reads: Default::default(),
            identity: Vec::new(),
            unique_proof: Default::default(),
            partial: Vec::new(),
            key_budget: MY_KEY_BYTES,
            declared_unique: Vec::new(),
            decl_pk: None,
            union: Some(crate::mv::UnionLayout {
                branch_col: 1,
                branch_count: 2,
                columns: Vec::new(),
            }),
        };
        let indexes = union_unit_indexes(&layout, &KeyPlan::for_layout(&layout, Kind::Mysql));
        assert_eq!(
            indexes.len(),
            2,
            "every branch needs an index, even without units"
        );
        assert!(indexes.iter().all(|(_, parts)| parts == "`_lv_branch`"));
        let mysql = layout.create_sql(Kind::Mysql, "db", "v");
        assert!(
            mysql.contains("`_lv_branch` tinyint unsigned NOT NULL DEFAULT 0 INVISIBLE"),
            "{mysql}"
        );
        let pg = layout.create_sql(Kind::Postgres, "db", "v");
        assert!(pg.contains("\"_lv_branch\" smallint NOT NULL"), "{pg}");
    }

    /// E11 (c): a declared key the engine's own key budget cannot hold is refused *before* anything is
    /// rendered, with the budget (`MY_KEY_BYTES` 3072 / `PG_KEY_BYTES` 2704 / `MAX_KEY_PARTS` 16,
    /// src/target/mod.rs:575-596) quoted and the tightest target named (the integration half of this
    /// row is `idx_over_budget_errors_with_reason`); a declared column is never silently truncated,
    /// because E8 refuses a prefix length in the user grammar.
    ///
    /// It pins what the decision is COMPUTED from as well, per family: the width and signedness of
    /// each part (`bigint unsigned` is the 8 bytes of a `bigint` on the MySQL family and the 160-byte
    /// exact decimal on the PostgreSQL one, `tinyint` the 1 and the 2), and the point where one
    /// composite declared key — the target id, a `BIGINT UNSIGNED`, a `TINYINT` and a `VARCHAR(K)` —
    /// flips from accepted to refused on each flavor (764/765 characters on the MySQL widths, 16/17
    /// parts on the PostgreSQL ones). A plan that sizes `BIGINT UNSIGNED` like `TINYINT` moves the
    /// MySQL boundary to 766/767 and fails the pinned pair.
    ///
    /// The seam that answers it now: `fit_key` (src/target/mod.rs) is the DECLARED key's seam — its
    /// `None` is the named budget error the integration row asserts — while the engine's own keys
    /// keep prefixing under `fit_key_prefixed`, so a declared key over the budget is refused rather
    /// than rendered with a prefix the user never wrote (E8 refuses that spelling outright).
    #[test]
    fn index_key_budget_refused_before_render() {
        use crate::mv::MvCol;
        let col = |name: &str, column_type: &str| MvCol {
            name: name.to_string(),
            src_name: name.to_string(),
            column_type: column_type.to_string(),
            data_type: column_type
                .split('(')
                .next()
                .unwrap_or(column_type)
                .to_string(),
            charset: None,
            collation: None,
            nullable: false,
        };
        let plan_for = |cols: &[MvCol], budget: u64| {
            let layout = crate::mv::Layout {
                cols: cols.to_vec(),
                n_visible: cols.len(),
                hidden: Vec::new(),
                unit_pos: Vec::new(),
                primary: false,
                lineage: Vec::new(),
                epoch: Vec::new(),
                reads: Default::default(),
                identity: Vec::new(),
                partial: Vec::new(),
                key_budget: budget,
                declared_unique: Vec::new(),
                unique_proof: Default::default(),
                decl_pk: None,
                union: None,
            };
            (KeyPlan::for_layout(&layout, Kind::Mysql), layout)
        };

        // The refusals are asserted LAST in this test: everything that holds today — the budget
        // constants, the per-part widths and the accepted sides of each flip — is asserted first, so
        // a run checks them before the first RED assert stops it.
        // The seam the error must quote (E11 (c) "quotes the budget and the offending index", and
        // names the target whose budget was the tightest — asserted end-to-end by the integration row).
        assert_eq!(
            (MY_KEY_BYTES, PG_KEY_BYTES, MAX_KEY_PARTS),
            (3072, 2704, 16)
        );
        assert_eq!(min_key_budget([Kind::Mysql, Kind::Postgres]), PG_KEY_BYTES);

        // What that decision is made FROM: the width and signedness of every part, per family.
        // `data_type` / `column_type` are the two spellings information_schema reports, so an
        // unsigned 64-bit integer arrives as DATA_TYPE `bigint` with COLUMN_TYPE `bigint unsigned`
        // and a 1-byte one as DATA_TYPE `tinyint`.
        let typed = |name: &str, data_type: &str, column_type: &str| MvCol {
            name: name.to_string(),
            src_name: name.to_string(),
            column_type: column_type.to_string(),
            data_type: data_type.to_string(),
            charset: None,
            collation: None,
            nullable: false,
        };
        // The MySQL family keys an integer by its width, and signedness changes nothing: the
        // `BIGINT UNSIGNED` part is the 8 bytes of a `bigint`, never the 1 of a `TINYINT`.
        assert_eq!(
            mysql::key_part(&typed("b", "bigint", "bigint unsigned")),
            KeyPart::Fixed(8)
        );
        assert_eq!(
            mysql::key_part(&typed("b", "bigint", "bigint")),
            KeyPart::Fixed(8)
        );
        assert_eq!(
            mysql::key_part(&typed("s", "tinyint", "tinyint")),
            KeyPart::Fixed(1)
        );
        assert_eq!(
            mysql::key_part(&typed("i", "int", "int")),
            KeyPart::Fixed(4)
        );
        // On the PostgreSQL widths the same three are 8 / 8 / 2 — `tinyint` becomes the `smallint`
        // (2 bytes) and `bigint unsigned`, which no PostgreSQL type holds, the exact decimal whose
        // digits travel in the key (src/target/postgres.rs:640-647, 806-810), never the 2 bytes of
        // that smallint. Sizing the unsigned 64-bit part like the 1-byte one is the plan this pins
        // out, and the integration pair `idx_e11_width_fit` / `idx_e11_width_over` is its end-to-end
        // half.
        assert_eq!(
            postgres::key_part(&typed("b", "bigint", "bigint unsigned")).full_bytes(),
            Some(160)
        );
        assert_eq!(
            postgres::key_part(&typed("b", "bigint", "bigint")),
            KeyPart::Fixed(8)
        );
        assert_eq!(
            postgres::key_part(&typed("s", "tinyint", "tinyint")),
            KeyPart::Fixed(2)
        );
        assert_eq!(
            postgres::key_part(&typed("i", "int", "int")),
            KeyPart::Fixed(4)
        );

        // One composite declared key — the target id, a `BIGINT UNSIGNED`, a `TINYINT` and a
        // `VARCHAR(K)` — at the point where it flips from accepted to refused on each flavor. Its
        // fixed bytes are 4 + 8 + 1 = 13 and `wide` costs 4 bytes a character (unknown charset =
        // utf8mb4), so on the MySQL widths the WHOLE key goes up to (3072 - 13) / 4 = 764 characters;
        // at 765 the honest answer is the refusal, not `wide(764)`, because E8 refuses a prefix the
        // user never wrote. Both spellings of the 64-bit part answer the same way.
        let mixed = |k: u32, unsigned: bool| -> Vec<MvCol> {
            vec![
                typed("id", "int", "int"),
                typed(
                    "big",
                    "bigint",
                    if unsigned {
                        "bigint unsigned"
                    } else {
                        "bigint"
                    },
                ),
                typed("small", "tinyint", "tinyint"),
                typed("wide", "varchar", &format!("varchar({k})")),
            ]
        };
        let rendered_my = |k: u32, unsigned: bool| {
            let cols = mixed(k, unsigned);
            let (plan, layout) = plan_for(&cols, MY_KEY_BYTES);
            let parts: Vec<(&MvCol, KeyPart)> =
                layout.cols.iter().map(|c| (c, plan.part(c))).collect();
            fit_key(&parts, &plan)
        };
        // The ACCEPTED sides, both flavors: 13 fixed bytes (4 + 8 + 1) plus 764 characters at 4
        // bytes is 3069 bytes, inside MY_KEY_BYTES, so the whole key is accepted exactly as
        // declared — no part carries a prefix the user never wrote (E8). Signed and unsigned answer
        // the same way, which is what stops a plan from treating the two differently.
        for unsigned in [true, false] {
            let how = if unsigned { "unsigned" } else { "signed" };
            let whole = rendered_my(764, unsigned);
            assert!(
                whole.is_some(),
                "E11 (c) {how}: (id INT, big BIGINT{how}, small TINYINT, wide VARCHAR(764)) is \
                 13 + 764*4 = 3069 bytes inside MY_KEY_BYTES {MY_KEY_BYTES}, so the declared key \
                 must be accepted; fit_key answered {whole:?}",
            );
            assert!(
                !whole.unwrap().contains('('),
                "E11 (c) {how}: at 764 characters the key is inside the budget, so no part may \
                 carry a prefix the user never wrote (E8)",
            );
        }
        // On the PostgreSQL widths the same mix of signed and unsigned parts flips at the part cap:
        // a whole PostgreSQL key of at most MAX_KEY_PARTS indexable parts costs no more than
        // 16 * 160 = 2560 bytes, inside PG_KEY_BYTES 2704, so the 17th part — not the bytes — is
        // what must refuse it. (A `varchar` part cannot stand in a PostgreSQL key at all: it is
        // `must_prefix`, so `fit_key` has no whole size for it at any K. That is why the byte
        // boundary above belongs to the MySQL flavor and its legs there are myf-only.)
        let mixed_pg = |n: usize| -> Vec<MvCol> {
            let mut cols = vec![
                typed("id", "int", "int"),
                typed("big", "bigint", "bigint unsigned"),
                typed("small", "tinyint", "tinyint"),
            ];
            for i in 3..n {
                // both signed and unsigned, and two more integer widths, so no arm of the width
                // table goes unpinned.
                cols.push(if i % 2 == 0 {
                    typed(&format!("c{i}"), "smallint", "smallint unsigned")
                } else {
                    typed(&format!("c{i}"), "mediumint", "mediumint")
                });
            }
            cols
        };
        // The PostgreSQL widths, which is what `min_key_budget` hands a view that has a PostgreSQL
        // target at all (T3.1): the widths AND the quoting of the decision follow the tightest budget.
        let decided_pg = |n: usize| {
            let cols = mixed_pg(n);
            let layout = crate::mv::Layout {
                cols: cols.to_vec(),
                n_visible: cols.len(),
                hidden: Vec::new(),
                unit_pos: Vec::new(),
                primary: false,
                lineage: Vec::new(),
                epoch: Vec::new(),
                reads: Default::default(),
                identity: Vec::new(),
                partial: Vec::new(),
                key_budget: PG_KEY_BYTES,
                declared_unique: Vec::new(),
                unique_proof: Default::default(),
                decl_pk: None,
                union: None,
            };
            let plan = KeyPlan::for_layout(&layout, Kind::Postgres);
            let parts: Vec<(&MvCol, KeyPart)> =
                layout.cols.iter().map(|c| (c, plan.part(c))).collect();
            fit_key(&parts, &plan)
        };
        assert!(
            decided_pg(MAX_KEY_PARTS).is_some(),
            "E11 (c): a declared PG key of exactly MAX_KEY_PARTS ({MAX_KEY_PARTS}) mixed \
             signed/unsigned integer parts is 4 + 160 + 2 + 13*4 bytes, inside PG_KEY_BYTES \
             {PG_KEY_BYTES}, so it must be accepted; fit_key answered {:?}",
            decided_pg(MAX_KEY_PARTS),
        );

        // ---- the REFUSALS. These are what `fit_key`'s `None` means for a DECLARED key: the named
        // budget error, never a rendered prefix (the engine's own keys prefix under
        // `fit_key_prefixed`, and no user wrote those names). ----
        //
        // E11 (a), second half: "separately a 17-column index" — over MAX_KEY_PARTS.
        let wide17: Vec<MvCol> = (0..MAX_KEY_PARTS + 1)
            .map(|i| col(&format!("c{i}"), "int"))
            .collect();
        let (plan, layout) = plan_for(&wide17, MY_KEY_BYTES);
        let parts: Vec<(&MvCol, KeyPart)> = layout.cols.iter().map(|c| (c, plan.part(c))).collect();
        assert!(
            parts.len() > MAX_KEY_PARTS,
            "E11 (a): the case must declare more parts than MAX_KEY_PARTS ({MAX_KEY_PARTS})"
        );
        assert!(
            fit_key(&parts, &plan).is_none(),
            "E11 (c): a declared key of {} parts must be refused by the budget seam (MAX_KEY_PARTS \
             is {MAX_KEY_PARTS}) instead of being rendered; fit_key answered {:?}",
            parts.len(),
            fit_key(&parts, &plan),
        );
        // E11 (a), first half: `name VARCHAR(2000)` in the key, so `(3072|2704) * 4` bytes overflow.
        // A declared key may not be shortened by the engine: E8 refuses `name(4)`, so the only honest
        // answer is the named budget error, not a silently-prefixed `name(768)`.
        let over: Vec<MvCol> = vec![col("name", "varchar(2000)"), col("total", "decimal(10,2)")];
        let (plan, layout) = plan_for(&over, MY_KEY_BYTES);
        let parts: Vec<(&MvCol, KeyPart)> = layout.cols.iter().map(|c| (c, plan.part(c))).collect();
        assert!(
            fit_key(&parts, &plan).is_none(),
            "E11 (c): a declared key over the budget must be refused, not rendered with a prefix the \
             user never wrote; fit_key answered {:?}",
            fit_key(&parts, &plan),
        );
        // The mixed key one character over its boundary: refused, not rendered as `wide(764)`.
        for unsigned in [true, false] {
            let how = if unsigned { "unsigned" } else { "signed" };
            assert!(
                rendered_my(765, unsigned).is_none(),
                "E11 (c) {how}: one character more overflows MY_KEY_BYTES {MY_KEY_BYTES} \
                 (13 + 765*4 = 3073), so the key must be refused by the budget seam rather than \
                 rendered as `wide(764)`",
            );
        }
        // And on the PostgreSQL widths the same mixed key one part over the cap.
        assert!(
            decided_pg(MAX_KEY_PARTS + 1).is_none(),
            "E11 (c): one part more than MAX_KEY_PARTS ({MAX_KEY_PARTS}) must be refused by the \
             budget seam on the PostgreSQL widths too; fit_key answered {:?}",
            decided_pg(MAX_KEY_PARTS + 1),
        );
    }

    /// #332, the resolution the red case `tests/indexes.rs::index_kind_supported_per_flavor` asserts
    /// from outside and this pins from inside: a DSN **declares** a product, the server's `VERSION()`
    /// at connect is authoritative, and the two meet only in [`ServerInfo::disagreement`] — one INFO line
    /// naming both, never a second opinion (lv-super, 2026-12-02, §5 ruling 3 of
    /// `tmp/out/lvsuper/idx-rungs-plan.md`).
    #[test]
    fn the_product_answer_is_the_servers_and_the_dsn_only_claims() {
        // (a) the two schemes name two products, which is exactly what `Kind` cannot say: both are
        // one SQL family, and the gate that decides FULLTEXT needs more than that family.
        assert_eq!(Product::from_dsn("mysql://u@h/db").unwrap(), Product::Mysql);
        assert_eq!(
            Product::from_dsn("mariadb://u@h/db").unwrap(),
            Product::MariaDb,
            "D5: MariaDB is IN as a target, so its scheme must name a product"
        );
        for dsn in ["mysql://u@h/db", "mariadb://u@h/db"] {
            assert_eq!(
                server_of_dsn(dsn).unwrap().family(),
                Kind::Mysql,
                "{dsn}: both products write the family's SQL — the product sits below `Kind`, \
                 beside nothing"
            );
        }
        // (b) the server's word decides, in both directions. The pinned MariaDB 10.11 carries the
        // MySQL it is compatible with in its version text; MySQL's never says MariaDB; Percona
        // Server answers with the MySQL version it forked from (`Product`'s note), so it is gated
        // as MySQL with its version — no `Percona` variant, lv-super's ruling.
        let mislabelled = ServerInfo::mysql(
            Some(Product::Mysql),
            "10.11.14-MariaDB-1:10.11.14+maria~ubu2204",
        );
        assert_eq!(
            mislabelled.product(),
            Some(Product::MariaDb),
            "a `mysql://` endpoint running MariaDB is gated as MariaDB: the DSN is a claim"
        );
        assert_eq!(
            mislabelled.disagreement(),
            Some((Product::Mysql, Product::MariaDb)),
            "the one INFO line this connection makes names the claim and the answer"
        );
        assert_eq!(
            ServerInfo::mysql(Some(Product::Mysql), "8.4.13").disagreement(),
            None
        );
        assert_eq!(
            ServerInfo::mysql(Some(Product::Mysql), "8.0.36-37").product(),
            Some(Product::Mysql)
        );
        let flipped = ServerInfo::mysql(Some(Product::MariaDb), "8.4.13");
        assert_eq!(
            flipped.product(),
            Some(Product::Mysql),
            "and the same rule the other way: the server's answer wins, never the scheme's"
        );
        assert_eq!(
            flipped.disagreement(),
            Some((Product::MariaDb, Product::Mysql))
        );
        // (c) an answer no server has given yet contradicts nothing, and gates as its claim: this is
        // what `build_task` validates its declarations against before any connect.
        let declared = ServerInfo::declared(Kind::Mysql, Some(Product::MariaDb));
        assert_eq!(
            declared.product(),
            Some(Product::MariaDb),
            "before the connect, the claim IS the answer — `mariadb://` is never pre-gated as MySQL"
        );
        assert_eq!(
            declared.disagreement(),
            None,
            "nothing has been contradicted: a claim nobody tested says nothing in a log"
        );
        // (d) the refused schemes: PostgreSQL names no MySQL-family product (`Kind` is that seam),
        // and ClickHouse stays refused while no target module exists for it (D2).
        assert!(Product::from_dsn("postgres://u@h/db").is_err());
        assert!(Product::from_dsn("clickhouse://u@h/db").is_err());
        let pg = server_of_dsn("postgres://u@h/db").unwrap();
        assert_eq!(
            pg.product(),
            None,
            "the family answers every kind gate there"
        );
        assert_eq!(pg.family(), Kind::Postgres);
    }
}
