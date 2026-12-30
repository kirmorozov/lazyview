//! What a PostgreSQL source table must look like, checked at connect (issue #57, PR S2e).
//!
//! Five queries on the source's ordinary session, once per connection — the pattern
//! [`crate::source::Flavor::detect`] is for the MySQL family — and nothing on the event path:
//! the server settings, the connected role, the publication, the tables it publishes, and the
//! replication identity of every table the run plans to stream. Each probe refuses rather than
//! warns, because what it refuses is a source whose stream would leave a view stale with nothing
//! in the stream to say so (never degrade silently, D2 #6).
//!
//! Lazyview creates and alters nothing here (owner ruling 2026-12-04 #4, RDS-standard: the
//! source's role is not a superuser, tables and publications belong to the DBA's role). Every
//! refusal therefore prints the exact statement the DBA runs, in the words a managed service
//! uses: `rds.logical_replication = 1` in a parameter group plus a reboot, `GRANT
//! rds_replication`, `CREATE PUBLICATION … FOR TABLE`, `ALTER TABLE … REPLICA IDENTITY FULL`.
//!
//! The one capability flag the server actually answers (`old_image`) comes from these probes and
//! nowhere else; [`caps`] is its home beside the family's fixed answers, [`crate::pgsrc::catalog`]'s
//! `Column` construction reaches it through [`pg_caps`], and the reader holds the one
//! [`SourceCaps`] value the probes filled — set at connect, never re-read per event. What the
//! publication publishes is NOT a flag: `pg_publication.pubtruncate` is a pre-flight fact, and
//! [`check_publication`] refuses a publication that leaves `truncate` out (a view of such a table
//! goes stale with nothing in the stream to say so), which is why [`caps`] answers
//! `truncate_logged` itself — that flag asks a statement question, and this family's statements
//! never name a `TRUNCATE`.
//!
//! The pure half takes captured rows (the tests below are its live proof until the harness pins a
//! PostgreSQL source, `S(pg16)` deferred per Q1); the async half is the same SQL over
//! `tokio_postgres`, on the [`crate::pgsrc::slot::Slot`] session.

// Every item here has a caller the lint can see: `preflight` is what the gated integration test
// (`tests/pgsrc_preflight.rs`) drives against the live servers of the CI source grid, and the rest
// is reachable from it. What stops being reachable when a row moves is an item-level
// `allow(dead_code)` on that item, naming the row that wires it (S5d-2 is the reader that calls
// these probes at connect) — never a module-wide one, which hides a probe nobody calls.

use anyhow::{anyhow, bail, Result};
use tokio_postgres::{GenericClient, Row};

use crate::pgsrc::catalog;
use crate::pgsrc::row::{flag_at, opt_text_at, text_at};
use crate::source::SourceCaps;
use crate::target::postgres::quote_ident;

/// One table the run plans to stream, as much of it as the caller knows before connecting.
#[derive(Debug, Clone)]
pub struct Planned {
    /// The schema `pg_publication_tables` names for it.
    pub(crate) schema: String,
    /// The table itself.
    pub(crate) table: String,
    /// The view that reads it, when the caller knows it. A refusal is the view's, never the
    /// instance's (owner ruling 2026-12-04 #3), and it names this so the operator sees which
    /// view needs the `ALTER TABLE`.
    pub(crate) view: Option<String>,
    /// Whether that view's plan reads an old row of the table — a route that answers an `UPDATE`
    /// or a `DELETE` from the image's unit keys.
    pub(crate) needs_before_image: bool,
}

impl Planned {
    /// A table one view streams.
    pub fn new(schema: &str, table: &str, view: Option<&str>, needs_before_image: bool) -> Self {
        Self {
            schema: schema.to_string(),
            table: table.to_string(),
            view: view.map(str::to_string),
            needs_before_image,
        }
    }

    /// The tables `plan` streams, one entry each ([`crate::analyze::ViewPlan::watched_tables`]),
    /// named as the loaded `catalog` names them (the server's names: a PostgreSQL catalog holds
    /// them as `pg_catalog` answered, quoted names exact, unquoted ones folded), with the view's
    /// name and whether its plan answers a change of the table from the old row
    /// ([`crate::analyze::ViewPlan::reads_old_row`], the plan's route facts). No I/O: the catalog
    /// is the one the plan was made over. `Err`: a table the catalog does not hold, or a route the
    /// plan does not name, with the view's name.
    pub fn from_view(
        plan: &crate::analyze::ViewPlan,
        catalog: &std::collections::HashMap<
            crate::catalog::TableRef,
            std::sync::Arc<crate::catalog::TableInfo>,
        >,
    ) -> Result<Vec<Self>> {
        let mut out = Vec::new();
        for t in plan.watched_tables() {
            // (A map lookup, `HashMap::get_key_value`: this module's code names no row `get`.)
            let Some((_, info)) = catalog.get_key_value(&t) else {
                bail!(
                    "view `{}`: the catalog holds no table `{}`.`{}` of its plan",
                    plan.name,
                    t.0,
                    t.1
                );
            };
            let needs = plan
                .reads_old_row(&t)
                .map_err(|why| anyhow!("view `{}`: {why}", plan.name))?;
            out.push(Self::new(&info.schema, &info.name, Some(&plan.name), needs));
        }
        Ok(out)
    }

    /// `"schema"."table"`: the spelling the printed statement carries, quoted by the target's one
    /// quoting function (source plan §0.2: no second one). Public with [`TableProbe`], because that
    /// is how a caller — the gated live test among them — matches a probe's row back to the table it
    /// planned: the same spelling its own refusals print, so no second name form exists.
    pub fn qualified(&self) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(&self.table))
    }
}

/// One planned table as the identity probe answered it. Public, with its two columns, for the gated
/// live test, which reads the `None` of both off a table the server has no row for
/// ([`identity_probe`]); a caller of [`preflight`] never holds one.
#[derive(Debug, Clone)]
pub struct TableProbe {
    /// The table this row is about, as the caller planned it.
    pub planned: Planned,
    /// `pg_class.relkind` (cast to `text` by the statement, which is what makes `String` the exact
    /// Rust type: the column itself is the one-byte `"char"`, `i8` to `tokio_postgres`). `None` means
    /// nothing answered, so the table is not there.
    pub relkind: Option<String>,
    /// `pg_class.relreplident` (`d`, `n`, `i`, `f`), `text`-cast like `relkind`; `None` with no
    /// `relkind` is a missing table.
    pub relreplident: Option<String>,
}

/// What the connected role may do, as `pg_roles` and the role's own membership answered.
#[derive(Debug, Clone, Default)]
pub(crate) struct RoleAccess {
    /// `pg_roles.rolsuper`.
    pub(crate) superuser: bool,
    /// `pg_roles.rolreplication`: the attribute a walsender connection needs.
    pub(crate) replication: bool,
    /// A member (directly or through a role it holds) of RDS's `rds_replication`: the managed
    /// service's way to allow a slot without the attribute (owner ruling 2026-12-04, RDS list).
    pub(crate) rds_replication: bool,
}

/// What the one settings probe answered. `wal_level` refuses; the rest are the note the docs and
/// the metrics carry (breakdown S2e): this run costs one slot and one walsender, and
/// `max_slot_wal_keep_size` is what decides when a lost resume point is gone for good.
#[derive(Debug, Clone, Default)]
pub(crate) struct ServerSettings {
    /// `wal_level`: `logical` is the only answer a logical slot reads.
    pub(crate) wal_level: Option<String>,
    /// `max_slot_wal_keep_size` as the server prints it (`-1` = unbounded): how much WAL a slot
    /// may hold before PostgreSQL invalidates it — the number the docs and metrics note names.
    ///
    /// Kept as the server's own text, and read separately from the same setting's byte form in
    /// [`super::slot::read_keep_size`]: a preflight report is for a human reading a refusal (the
    /// text is what the operator compares with what `postgresql.conf` says), while that reader is
    /// what the slot's lag gauge is compared against on every flush. Neither is derivable from the
    /// other — one prints `1GB`, the other needs `1073741824` — and neither runs on the other's path.
    pub(crate) max_slot_wal_keep_size: Option<String>,
    /// `max_replication_slots`: this run costs one of these.
    pub(crate) max_replication_slots: Option<i64>,
    /// `max_wal_senders`: this run costs one of these too.
    pub(crate) max_wal_senders: Option<i64>,
    /// RDS's own switch (`rds.logical_replication`, `1` once the parameter group turned it on).
    /// Its answer decides which of the two fixes the refusal prints; `None` on a server that is
    /// not RDS, where the variable does not exist.
    pub(crate) rds_logical_replication: Option<String>,
}

/// One `pg_publication` row: what the publication is and which row kinds it publishes. Lazyview
/// reads it and never creates or alters one (owner ruling 2026-12-04 #4).
#[derive(Debug, Clone)]
pub(crate) struct PublicationInfo {
    /// `pg_publication.pubname`: the name the server knows it by, in its own spelling.
    pub(crate) name: String,
    /// `pubinsert`.
    pub(crate) publishes_insert: bool,
    /// `pubupdate`.
    pub(crate) publishes_update: bool,
    /// `pubdelete`.
    pub(crate) publishes_delete: bool,
    /// `pubtruncate`: whether the publication publishes `TRUNCATE` at all. This is the pre-flight's
    /// fact, not a capability: [`check_publication`] refuses `false`, naming the publication and the
    /// `ALTER PUBLICATION` that adds the keyword, because a `TRUNCATE` the publication leaves out
    /// never arrives and the view of that table goes stale with nothing in the stream to say so.
    /// It is deliberately NOT what `SourceCaps::truncate_logged` answers — that flag asks whether a
    /// *statement* of this source's stream can name the keyword, and pgoutput sends a `TRUNCATE` as
    /// a message of its own ([`crate::pgsrc::stream::PgItem::Truncate`]), never a statement.
    pub(crate) publishes_truncate: bool,
    /// `pg_publication.pubviaroot`: a leaf partition's rows then arrive under its root's identity
    /// and shape, so the tables the plan named are not the tables the stream carries. The catalog
    /// column and the option a DBA sets are NOT the same word — `CREATE`/`ALTER PUBLICATION` take
    /// `publish_via_partition_root`, and a refusal that printed the column name would hand the DBA
    /// a statement the server refuses with `unrecognized parameter` (the live source test of
    /// 2026-12-09 is what caught that).
    pub(crate) publishes_via_root: bool,
}

/// One table the publication covers, from `pg_publication_tables` joined to its
/// `pg_publication_rel` entry: the two 15+ ways a table can be published only partly — a row
/// filter or a column list — each of which loses rows from the view silently (lv-super
/// 2026-12-03: refuse at connect).
#[derive(Debug, Clone)]
pub(crate) struct CoveredTable {
    /// `pg_publication_tables.schemaname`.
    pub(crate) schema: String,
    /// `pg_publication_tables.tablename`.
    pub(crate) table: String,
    /// `pg_publication_rel.prqual` is set: only the rows the expression admits ever arrive.
    pub(crate) row_filter: bool,
    /// `pg_publication_rel.prattrs` is set: the stream carries those columns only.
    pub(crate) column_list: bool,
}

/// The one answer the connect probes read from the server for the flags of [`caps`]. Every other
/// flag a PostgreSQL source has is the family's own and is stated there, so no flag is guessed from
/// a product name. Whether the publication publishes `TRUNCATE` is not one of them: that is a
/// pre-flight finding ([`check_publication`]), not a capability — see [`PublicationInfo`]'s field.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Observed {
    /// Every streamed table logs the whole old row (`relreplident = 'f'`, [`old_image_from`]).
    pub(crate) old_image: bool,
}

/// What one pass of the probes found: the flags the reader holds, and the headroom the docs and
/// the metrics note.
#[derive(Debug, Clone)]
pub struct Report {
    /// The capabilities to hold for this source, from [`caps`].
    pub caps: SourceCaps,
    /// `max_slot_wal_keep_size` as the server prints it.
    pub max_slot_wal_keep_size: Option<String>,
    /// `max_replication_slots` (this run costs one).
    pub max_replication_slots: Option<i64>,
    /// `max_wal_senders` (this run costs one).
    pub max_wal_senders: Option<i64>,
}

/// The PostgreSQL family's [`SourceCaps`], with the one probed flag out of `observed`. This is the
/// one home of that answer: the reader holds the copy the probes filled, and
/// [`crate::pgsrc::catalog`]'s `Column` construction reaches the same function through
/// [`pg_caps`]. Set once at connect — nothing here is asked again on the event path.
pub(crate) fn caps(observed: &Observed) -> SourceCaps {
    SourceCaps {
        // A prepared statement is fine here: nothing like MariaDB's plan cache outlives a DDL on
        // this server, and the per-flush catalog re-check (S3d) is what notices a new shape.
        fresh_snapshot: false,
        // The PostgreSQL rendering of a JSON parameter is the dialect's, not the source's (A5).
        json_cast: false,
        sql_generation_expressions: false,
        // A slot loses WAL past its retain window, so a resume point the server no longer has is
        // an expected event here; `Config::on_missing_binlog` decides what it costs (D2 #5: one
        // knob for both families, and for PostgreSQL only the clean stop is valid).
        cursor_purgeable: true,
        // PostgreSQL has no MySQL-family GTIDs; nothing here resumes by a GTID set.
        gtid: false,
        // The whole old row, which the identity check refused anything else than. The guard's
        // reason (on #486): a source answering `false` here would put every alias feed's unit
        // keys on the whole-view refresh — so the refusal is what keeps this `true`.
        old_image: observed.old_image,
        // A cascade runs on the server and its child rows arrive as rows of their own, so the
        // engine never preloads a cascade parent (issue #57).
        cascades_logged: true,
        // A `TRUNCATE` reaches this stream as a message of its own (`pgoutput`'s `Truncate`
        // record), never as a statement, so the engine's statement arm is never asked the keyword
        // for a source of this family — see `SourceCaps::truncate_logged` for the flag's one
        // meaning and its one reader. That the message arrives at all is the publication's doing,
        // and the pre-flight is where that is settled: [`check_publication`] refuses a publication
        // whose `publish` list leaves `truncate` out, with the `ALTER PUBLICATION` the DBA runs.
        truncate_logged: false,
        // Logical decoding sends no DDL at all: the per-flush catalog re-check (S3d) is the only
        // detector, which is why S2f makes an unknown relation an error rather than a skip.
        ddl_in_stream: false,
        // No two-phase in v1 (D2.9, owner ruling 2026-12-04 #5): the slot is created without
        // `two_phase`, so a prepared transaction simply arrives as an ordinary one on commit.
        two_phase: false,
        // An image carries no generated column: pgoutput published none before 18, and after 18
        // (which made `VIRTUAL` the default) only `STORED` ones on request. This is the answer
        // lv-super recorded 2026-12-03, correcting S2d's placeholder `true`.
        generated_in_image: false,
        // A CTE name is compared like every other name, after the parser's folding.
        cte_names_fold_case: false,
    }
}

/// The family's answers for a source that passed the probes — what
/// [`crate::pgsrc::catalog`]'s `Column` construction takes. The one probed flag holds of a source
/// the probes let through ([`check_tables`]), so this is [`caps`] with the observation those checks
/// proved.
///
/// The engine makes it a fact of the connect path (E3a): [`server`] runs at connect and [`view`]
/// when each view is planned, so a view whose table logs no whole old row is refused before
/// anything reads it — the guard's note on #668 (2026-12-09), closed by the row that wires the call.
pub(crate) fn pg_caps() -> SourceCaps {
    caps(&Observed { old_image: true })
}

/// The `wal_level` a logical slot reads. Not a settable knob: the refusal names the restart it
/// costs, in the words of the platform the server runs on (RDS's parameter group and reboot for
/// RDS, `postgresql.conf` and a restart everywhere else).
pub(crate) fn check_wal_level(settings: &ServerSettings) -> Result<()> {
    if settings.wal_level.as_deref() == Some("logical") {
        return Ok(());
    }
    let on = settings.wal_level.as_deref().unwrap_or("(unset)");
    let fix = match settings.rds_logical_replication.as_deref() {
        Some(rds) => format!(
            "on RDS that is `rds.logical_replication = 1` in the parameter group (it answers \
             `{rds}` now) and a reboot of the instance"
        ),
        None => {
            "it is `wal_level = logical` in postgresql.conf and a restart of the server".to_string()
        }
    };
    bail!(
        "the PostgreSQL source runs wal_level `{on}`: logical decoding needs `logical`, and the \
         change is never a SET — {fix}. No slot can be read until then, and Lazyview creates no \
         slot on a server that cannot fill one."
    )
}

/// Whether the connected role may read a logical slot: the `REPLICATION` attribute, or membership
/// of RDS's `rds_replication` (directly or through a role it holds). Refused with both grants
/// printed, because on a managed source the role itself cannot write either of them.
pub(crate) fn check_replication_role(role: &RoleAccess) -> Result<()> {
    if role.superuser || role.replication || role.rds_replication {
        return Ok(());
    }
    bail!(
        "the role connected to the PostgreSQL source may not read a logical replication slot: it \
         is neither a superuser, nor a REPLICATION role, nor a member of `rds_replication`. The \
         DBA runs one of: ALTER ROLE <role> REPLICATION;  GRANT rds_replication TO <role>;"
    )
}

/// The publication's own gate: it exists, it publishes every row kind a view can see (a row kind
/// left out of the `publish` list empties nothing in the stream and leaves the view quietly
/// stale), it does not publish a partition tree by its root, and it covers every planned table
/// whole. Every refusal prints the statement the DBA runs (owner ruling 2026-12-04 #4: lazyview
/// checks, never creates).
pub(crate) fn check_publication(
    publication: &str,
    info: Option<&PublicationInfo>,
    covered: &[CoveredTable],
    planned: &[Planned],
) -> Result<()> {
    let Some(info) = info else {
        let tables = publish_list(planned);
        let name = quote_ident(publication);
        bail!(
            "the publication `{publication}` does not exist on the PostgreSQL source. Lazyview \
             never creates a publication; the DBA runs: CREATE PUBLICATION {name} FOR TABLE \
             {tables};"
        )
    };
    let name = quote_ident(&info.name);
    if info.publishes_via_root {
        bail!(
            "the publication `{}` publishes a partition tree by its root \
             (`publish_via_partition_root = true`): a leaf partition's rows arrive under the \
             root's shape, so the tables the plan names are never the tables the stream carries. \
             The DBA runs: ALTER PUBLICATION {name} SET (publish_via_partition_root = false); — \
             a subscriber already reading this publication must then refresh it without copying \
             data, which is what the server's own caution about that option is for.",
            info.name
        )
    }
    let missing = missing_publish_words(info);
    if !missing.is_empty() {
        bail!(
            "the publication `{}` does not publish {missing}: a watched table whose {} are never \
             published leaves the view stale with nothing in the stream to say so. The DBA runs: \
             ALTER PUBLICATION {name} SET (publish = 'insert, update, delete, truncate');",
            info.name,
            "rows, updates, deletions or truncations"
        )
    }
    for table in planned {
        let qualified = table.qualified();
        let Some(row) = covered
            .iter()
            .find(|c| c.schema == table.schema && c.table == table.table)
        else {
            bail!(
                "the publication `{}` does not publish {qualified}: the stream would never carry \
                 a row of it. The DBA runs: ALTER PUBLICATION {name} ADD TABLE {qualified};",
                info.name
            )
        };
        let partial = match (row.row_filter, row.column_list) {
            (true, true) => "a row filter and a column list",
            (true, false) => "a row filter",
            (false, true) => "a column list",
            (false, false) => continue,
        };
        bail!(
            "the publication `{}` publishes {qualified} with {partial}: only the admitted rows or \
             the listed columns ever reach the stream, and a view that counts the rest would be \
             quietly wrong. The DBA re-adds the table whole: ALTER PUBLICATION {name} DROP TABLE \
             {qualified};  ALTER PUBLICATION {name} ADD TABLE {qualified};",
            info.name
        );
    }
    Ok(())
}

/// The publication's tables, comma-separated, as `CREATE PUBLICATION … FOR TABLE` wants them.
fn publish_list(planned: &[Planned]) -> String {
    planned
        .iter()
        .map(|t| t.qualified())
        .collect::<Vec<_>>()
        .join(", ")
}

/// The row kinds the `publish` list leaves out, in the words of that list; empty means it covers
/// everything a view can see.
fn missing_publish_words(info: &PublicationInfo) -> String {
    let mut missing = Vec::new();
    if !info.publishes_insert {
        missing.push("inserts");
    }
    if !info.publishes_update {
        missing.push("updates");
    }
    if !info.publishes_delete {
        missing.push("deletions");
    }
    if !info.publishes_truncate {
        missing.push("truncations");
    }
    missing.join(", ")
}

/// Every way a planned table fails the look it must have, one error per table. This is the
/// per-view half of the connect gate (owner ruling 2026-12-04 #3): a caller that prepares one
/// view at a time calls it with that view's tables, errors that view with the ONE line the
/// refusal is, and lets every other view run.
pub(crate) fn table_refusals(probes: &[TableProbe]) -> Vec<anyhow::Error> {
    let mut refusals = Vec::new();
    for probe in probes {
        let shape = match probe.relkind.as_deref() {
            None => Some(missing_table_error(probe)),
            // A view has no WAL of its own: the same refusal the loader gives it at the door.
            Some("v") => Some(catalog::view_refusal(
                &probe.planned.schema,
                &probe.planned.table,
            )),
            Some("r") => None,
            Some(kind) => Some(kind_refusal(probe, kind)),
        };
        match shape {
            Some(error) => refusals.push(error),
            // `f` is the only identity that logs a whole old row; anything else is refused, never
            // degraded (D2 #6, and the guard's reason on #486).
            None if probe.relreplident.as_deref() != Some("f") => {
                let code = probe.relreplident.as_deref().unwrap_or("(unset)");
                refusals.push(identity_refusal(probe, code));
            }
            None => {}
        }
    }
    refusals
}

/// The connect gate on the planned tables: the first refusal, or `Ok` when every one of them is a
/// plain table that logs the whole old row.
pub(crate) fn check_tables(probes: &[TableProbe]) -> Result<()> {
    match table_refusals(probes).into_iter().next() {
        Some(error) => Err(error),
        None => Ok(()),
    }
}

/// Whether every table a plan reads old rows from logs them: where `SourceCaps::old_image` comes
/// from, read off the server's own rows rather than off the family. Past [`check_tables`] this
/// holds of every table, the strict reading the reader needs while the engine's old-image gate is
/// the source's own (`engine/routes.rs` asks `SourceCaps::old_image`, not a table's).
pub(crate) fn old_image_from(probes: &[TableProbe]) -> bool {
    probes
        .iter()
        .all(|p| !p.planned.needs_before_image || p.relreplident.as_deref() == Some("f"))
}

/// The ONE error line a table below `REPLICA IDENTITY FULL` gets: it names the view that reads the
/// table and prints the exact statement, in the words the DBA pastes (D2 #6: no degraded mode in
/// v1, so never a whole-view-refresh fallback for a missing image).
fn identity_refusal(probe: &TableProbe, relreplident: &str) -> anyhow::Error {
    let table = probe.planned.qualified();
    let identity = identity_name(relreplident);
    let reads = match (
        probe.planned.view.as_deref(),
        probe.planned.needs_before_image,
    ) {
        (Some(v), true) => format!(
            " The view `{v}` reads this table, and its plan answers a change of it from the old \
             row."
        ),
        (Some(v), false) => format!(
            " The view `{v}` reads this table, and the reader answers every streamed table from \
             its old row."
        ),
        (None, true) => " This plan answers a change of it from the old row.".to_string(),
        (None, false) => " The reader answers every streamed table from its old row.".to_string(),
    };
    anyhow!(
        "{table} is not REPLICA IDENTITY FULL (its identity is {identity}): the stream carries no \
         whole old row of it, and Lazyview never substitutes a full rebuild for a missing \
         image.{reads} The DBA runs: ALTER TABLE {table} REPLICA IDENTITY FULL;"
    )
}

/// `relreplident` in the words an operator reads: the four codes `pg_class` holds.
fn identity_name(code: &str) -> String {
    match code {
        "f" => "full (the whole old row)",
        "d" => "default (only the key columns of a primary key or a unique NOT NULL index)",
        "n" => "nothing (no old row is logged at all)",
        "i" => "an index (only the columns of one named index)",
        other => other,
    }
    .to_string()
}

/// The refusal of a planned table `pg_class` has no row for.
fn missing_table_error(probe: &TableProbe) -> anyhow::Error {
    let table = probe.planned.qualified();
    anyhow!(
        "{table} does not exist on the PostgreSQL source: nothing streams from it, and no \
         publication can publish a table that is not there"
    )
}

/// The refusal of a planned table that is not a plain table. A partitioned table gets its own
/// sentence because the fix is not an `ALTER` on that table: the rows arrive under the leaves.
fn kind_refusal(probe: &TableProbe, relkind: &str) -> anyhow::Error {
    let table = probe.planned.qualified();
    if relkind == "p" {
        return anyhow!(
            "{table} is a partitioned table: logical decoding sends the rows of the leaf \
             partitions, under their own names and shapes, so the plan must name those, not the \
             root (and a leaf whose publication publishes by that root is the by-root refusal of \
             [`check_publication`])"
        );
    }
    anyhow!(
        "{table} (relkind `{relkind}`) is not a plain table: a logical replication slot streams \
         rows of plain tables only"
    )
}

/// The connect-time probes, once per connection (never per event), on the source's ordinary
/// session: the same [`GenericClient`] seam [`crate::pgsrc::catalog`] loads the catalog through,
/// so a caller already holding a [`crate::pgsrc::slot::Slot`] needs no second connection.
///
/// Five queries, in the order that fails cheapest first: the settings, the role, the publication,
/// the tables it covers, the planned tables' identities. The result is the one [`Report`] the
/// reader holds for the life of the connection.
pub async fn preflight<C: GenericClient>(
    client: &C,
    publication: &str,
    planned: &[Planned],
) -> Result<Report> {
    let settings = read_settings(client).await?;
    check_wal_level(&settings)?;
    check_replication_role(&read_role(client).await?)?;
    let probes = view_probes(client, publication, planned).await?;
    // One flag comes off the server. `pubtruncate` does not: it decided nothing here, because a
    // publication that leaves `truncate` out never reached this line — [`check_publication`]
    // refused it above, naming the publication and the `ALTER PUBLICATION` that adds the keyword.
    let observed = Observed {
        old_image: old_image_from(&probes),
    };
    Ok(report(settings, caps(&observed)))
}

/// The server's half of the connect gate (E3a), once per connection: the settings, the role and the
/// publication itself (that it exists, publishes all four row kinds and not by a partition root).
/// What it refuses is the whole run — no view of this source can stream without it — so the engine
/// runs it at connect, before a definition is planned, and stops on its error.
///
/// The tables are not asked here: which tables a run streams is the views' question, and a table a
/// view cannot stream is that view's refusal ([`view`], owner ruling 2026-12-04 #3), never the
/// instance's. So the one probed flag is stated for the views [`view`] admits: it refuses every view
/// a watched table of which logs no whole old row, which makes `old_image` true of every view that
/// runs — the observation this report's caps carry, and the reason the engine may hold them before
/// a single view is planned.
pub async fn server<C: GenericClient>(client: &C, publication: &str) -> Result<Report> {
    let settings = read_settings(client).await?;
    check_wal_level(&settings)?;
    check_replication_role(&read_role(client).await?)?;
    let info = read_publication(client, publication).await?;
    check_publication(publication, info.as_ref(), &[], &[])?;
    Ok(report(settings, caps(&Observed { old_image: true })))
}

/// Whether the publication carries the definitions table `defs_schema`.`_lazyview` whole (E3d): a
/// running engine sees a new or edited definition through the rows of that table in its stream,
/// the way a MySQL-family source's binlog carries them. `Err` is the publication's answer in
/// [`check_publication`]'s words, with the `ALTER PUBLICATION` the DBA runs; the caller warns with
/// it and runs (a definition is then noticed at the next start), as a binlog filter that drops the
/// definitions schema is warned on a MySQL-family source. No old row is asked of it: its rows only
/// say that the definitions changed. Once per start, two statements.
pub async fn defs<C: GenericClient>(
    client: &C,
    publication: &str,
    defs_schema: &str,
) -> Result<()> {
    let info = read_publication(client, publication).await?;
    let covered = read_covered(client, publication).await?;
    let table = Planned::new(defs_schema, crate::meta::DEFS, None, false);
    check_publication(publication, info.as_ref(), &covered, &[table])
}

/// The view's half of the connect gate (E3a): the publication covers each table `planned` names,
/// whole, and each is a plain table that logs its whole old row. `planned` is ONE view's tables
/// ([`Planned::from_view`]); an `Err` is that view's refusal, the one line the operator reads on it,
/// and every other view runs. Asked when the view is planned (never per event): three statements.
pub async fn view<C: GenericClient>(
    client: &C,
    publication: &str,
    planned: &[Planned],
) -> Result<()> {
    view_probes(client, publication, planned).await.map(drop)
}

/// The publication's coverage of `planned`, then their identities: [`view`]'s statements, and the
/// probes [`preflight`] reads its flag from.
async fn view_probes<C: GenericClient>(
    client: &C,
    publication: &str,
    planned: &[Planned],
) -> Result<Vec<TableProbe>> {
    let info = read_publication(client, publication).await?;
    let covered = read_covered(client, publication).await?;
    check_publication(publication, info.as_ref(), &covered, planned)?;
    let probes = identity_probe(client, planned).await?;
    check_tables(&probes)?;
    Ok(probes)
}

/// The [`Report`] of `settings`, with the capabilities the gate established.
fn report(settings: ServerSettings, caps: SourceCaps) -> Report {
    Report {
        caps,
        max_slot_wal_keep_size: settings.max_slot_wal_keep_size,
        max_replication_slots: settings.max_replication_slots,
        max_wal_senders: settings.max_wal_senders,
    }
}

/// The one settings statement the probes share: the breakdown's `SHOW wal_level` plus the three
/// headroom numbers and RDS's own switch, in a single read of `pg_settings` (which answers any
/// role). A name the server does not have — `rds.logical_replication` off RDS — answers `NULL`.
///
/// Every catalog object in the five probes is spelled `pg_catalog.`, and not for style: a probe
/// runs on a connection whose `search_path` lazyview never sets, so the role's own setting decides
/// which `pg_settings` or `pg_class` a query answers from. The S2e live leg proved that
/// redirection is reachable by placing a schema with a `pg_settings` view ahead of `pg_catalog`,
/// which made the probe answer `wal_level = replica` on a server that runs `logical`; the leg now
/// proves the opposite, that the probes ignore such a shadow: all five still pass through a schema
/// that shadows every object these statements name with an empty copy of it, so a probe that dropped
/// the qualification turns that case red (PostgreSQL's own secure-programming guidance for catalog
/// reads).
const SETTINGS_SQL: &str = "SELECT (SELECT setting FROM pg_catalog.pg_settings \
                              WHERE name = 'wal_level'), \
                            (SELECT setting FROM pg_catalog.pg_settings \
                              WHERE name = 'max_slot_wal_keep_size'), \
                            (SELECT setting FROM pg_catalog.pg_settings \
                              WHERE name = 'max_replication_slots'), \
                            (SELECT setting FROM pg_catalog.pg_settings \
                              WHERE name = 'max_wal_senders'), \
                            (SELECT setting FROM pg_catalog.pg_settings \
                              WHERE name = 'rds.logical_replication')";

async fn read_settings<C: GenericClient>(client: &C) -> Result<ServerSettings> {
    let Some(row) = client.query_opt(SETTINGS_SQL, &[]).await? else {
        return Ok(ServerSettings::default());
    };
    // Read as text and parsed here: a managed service can print a setting in a shape no cast
    // agrees with, and a refusal about `wal_level` is worth more than a cast error. All five columns
    // are `pg_settings.setting`, a nullable `text`, and each is its own scalar subquery — so the
    // answer to a name the server does not have is SQL `NULL` and every one of them is read as
    // `Option<String>`. `rds.logical_replication` is the case that is NULL on every server that is
    // not RDS, and it decides which of the two `wal_level` wordings the refusal prints.
    Ok(ServerSettings {
        wal_level: opt_text_at(
            &row,
            0,
            "the settings probe's pg_settings.setting (`wal_level`)",
        )?,
        max_slot_wal_keep_size: opt_text_at(
            &row,
            1,
            "the settings probe's pg_settings.setting (`max_slot_wal_keep_size`)",
        )?,
        max_replication_slots: headroom(
            &row,
            2,
            "the settings probe's pg_settings.setting (`max_replication_slots`)",
        )?,
        max_wal_senders: headroom(
            &row,
            3,
            "the settings probe's pg_settings.setting (`max_wal_senders`)",
        )?,
        rds_logical_replication: opt_text_at(
            &row,
            4,
            "the settings probe's pg_settings.setting (`rds.logical_replication`)",
        )?,
    })
}

/// One headroom number, read as the text `pg_settings` prints and parsed here. No answer, or one
/// that is not a number, is `None`: the three of them only decorate the note the docs and the
/// metrics carry, so a server that prints `max_slot_wal_keep_size` in its own spelling must not
/// cost the connect an error — `wal_level` is the one setting of the five anything refuses on.
fn headroom(row: &Row, index: usize, what: &str) -> Result<Option<i64>> {
    Ok(opt_text_at(row, index, what)?
        .as_deref()
        .and_then(parse_headroom))
}

/// The parse [`headroom`] uses, on its own because it is the half a test can reach without a server:
/// `-1` (unbounded) and a plain number are the answers a server gives; the rest is a value this
/// reader does not understand, which is the same `None` as no answer at all.
fn parse_headroom(printed: &str) -> Option<i64> {
    printed.trim().parse().ok()
}

/// The role probe. The membership walk is a recursive `pg_auth_members` join rather than
/// `pg_has_role(…, 'rds_replication', …)`: that function raises an error when the role does not
/// exist, which is every PostgreSQL that is not RDS.
const ROLE_SQL: &str = "WITH RECURSIVE groups_of(rid) AS ( \
         SELECT r.oid FROM pg_catalog.pg_roles r \
          WHERE r.rolname::pg_catalog.text = current_user::pg_catalog.text \
         UNION \
         SELECT m.roleid FROM pg_catalog.pg_auth_members m \
           JOIN groups_of g ON m.member = g.rid) \
       SELECT COALESCE(pg_catalog.bool_or(r.rolsuper), false), \
              COALESCE(pg_catalog.bool_or(r.rolreplication), false), \
              EXISTS (SELECT 1 FROM groups_of g \
                        JOIN pg_catalog.pg_roles gr ON gr.oid = g.rid \
                       WHERE gr.rolname::pg_catalog.text = 'rds_replication') \
         FROM pg_catalog.pg_roles r \
        WHERE r.rolname::pg_catalog.text = current_user::pg_catalog.text";

async fn read_role<C: GenericClient>(client: &C) -> Result<RoleAccess> {
    let Some(row) = client.query_opt(ROLE_SQL, &[]).await? else {
        // No `pg_roles` row for the current user: no attribute to read, so no privilege.
        return Ok(RoleAccess::default());
    };
    // The three columns are `COALESCE(bool_or(…), false)` and `EXISTS (…)`: aggregate over zero rows
    // still answers one row, and the `COALESCE` is exactly what keeps the aggregate's `NULL` from
    // reaching a `bool` read. A `NULL` here would mean the statement is not the one this reads, so
    // it comes back as an error rather than as a quiet `false` that would refuse a good source.
    Ok(RoleAccess {
        superuser: flag_at(
            &row,
            0,
            "the role probe's COALESCE(bool_or(pg_roles.rolsuper), false)",
        )?,
        replication: flag_at(
            &row,
            1,
            "the role probe's COALESCE(bool_or(pg_roles.rolreplication), false)",
        )?,
        rds_replication: flag_at(&row, 2, "the role probe's `rds_replication` EXISTS")?,
    })
}

/// The publication's own row.
const PUBLICATION_SQL: &str = "SELECT pubname::pg_catalog.text, pubinsert, pubupdate, pubdelete, \
     pubtruncate, pubviaroot \
   FROM pg_catalog.pg_publication \
  WHERE pubname::pg_catalog.text = $1";

async fn read_publication<C: GenericClient>(
    client: &C,
    publication: &str,
) -> Result<Option<PublicationInfo>> {
    let Some(row) = client.query_opt(PUBLICATION_SQL, &[&publication]).await? else {
        return Ok(None);
    };
    // The six columns are `NOT NULL` in `pg_catalog.pg_publication`: a `pubname` (cast to `text`, so
    // `String` is exact) and five `bool`s. No `Option` belongs on any of them — a `NULL` in a catalog
    // column that cannot hold one is the statement answering something else, and that is an error.
    Ok(Some(PublicationInfo {
        name: text_at(&row, 0, "the publication probe's pg_publication.pubname")?,
        publishes_insert: flag_at(&row, 1, "the publication probe's pg_publication.pubinsert")?,
        publishes_update: flag_at(&row, 2, "the publication probe's pg_publication.pubupdate")?,
        publishes_delete: flag_at(&row, 3, "the publication probe's pg_publication.pubdelete")?,
        publishes_truncate: flag_at(
            &row,
            4,
            "the publication probe's pg_publication.pubtruncate",
        )?,
        publishes_via_root: flag_at(&row, 5, "the publication probe's pg_publication.pubviaroot")?,
    }))
}

/// The tables the publication covers, and the two 15+ ways it can cover one only partly. The
/// `pg_publication_tables` view expands `FOR ALL TABLES` and `FOR TABLES IN SCHEMA`, so coverage is
/// read there; the filter and the column list live on that table's own `pg_publication_rel` entry,
/// which is where PostgreSQL keeps them (`NULL` means the table is published whole).
///
/// The relation is resolved by its namespace AND name, in that order: one publication can publish
/// the same table name in two schemas (`FOR ALL TABLES`, `FOR TABLES IN SCHEMA` over two schemas, or
/// two `FOR TABLE` entries), and joining `pg_class` on `relname` alone made each view row match both
/// relations — the second row then carried the OTHER table's `prqual`/`prattrs` under this table's
/// name, and `check_publication`'s `find()` took a match from rows the query never ordered. A planned
/// table would be accepted with a row filter it has (the silent staleness this module exists to
/// refuse) or refused for one its name-twin has. The live leg has that pair: `twin` in `public` with
/// a row filter and in this run's schema published whole, planned both ways (and the same pair again
/// for a column list). The `ORDER BY` is for the record, not the answer: one row per
/// (schema, table) leaves nothing for `find()` to choose between.
const COVERED_SQL: &str = "SELECT t.schemaname::pg_catalog.text, t.tablename::pg_catalog.text, \
     (pr.prqual IS NOT NULL AND pr.prqual::pg_catalog.text <> ''), \
     (pr.prattrs IS NOT NULL AND pr.prattrs::pg_catalog.text <> '') \
   FROM pg_catalog.pg_publication_tables t \
   JOIN pg_catalog.pg_publication p ON p.pubname = t.pubname \
   JOIN pg_catalog.pg_namespace n ON n.nspname = t.schemaname \
   JOIN pg_catalog.pg_class c ON c.relnamespace = n.oid AND c.relname = t.tablename \
   LEFT JOIN pg_catalog.pg_publication_rel pr ON pr.prpubid = p.oid AND pr.prrelid = c.oid \
  WHERE t.pubname::pg_catalog.text = $1 \
  ORDER BY t.schemaname, t.tablename";

async fn read_covered<C: GenericClient>(
    client: &C,
    publication: &str,
) -> Result<Vec<CoveredTable>> {
    let rows = client.query(COVERED_SQL, &[&publication]).await?;
    rows.iter()
        .map(|r| {
            // The two names are `pg_publication_tables`' own `name` columns, cast to `text`, and a
            // published row always has both. The two flags are the expressions the statement spells
            // out, and they are NOT NULL even through the `LEFT JOIN` that finds no
            // `pg_publication_rel` entry: `prqual IS NOT NULL` is a `false`, and `false AND …` is a
            // `false` rather than the `NULL` a bare comparison would answer — which is the whole
            // meaning of that row (the table is published whole).
            Ok(CoveredTable {
                schema: text_at(r, 0, "the covered-table probe's schemaname")?,
                table: text_at(r, 1, "the covered-table probe's tablename")?,
                row_filter: flag_at(r, 2, "the covered-table probe's `prqual` test")?,
                column_list: flag_at(r, 3, "the covered-table probe's `prattrs` test")?,
            })
        })
        .collect()
}

/// The identity probe: one statement for every planned table, so the count of the probes does not
/// grow with the size of the plan. The outer row survives a table `pg_class` has no row for — which
/// is the missing table the caller has to hear about.
///
/// The plan arrives as two name arrays and is expanded by `ROWS FROM` over two ONE-argument
/// `pg_catalog.unnest` calls, and that is correctness, not taste: the multi-array form of `unnest`
/// is a special case of the FROM-clause grammar for that NAME, not a registered function (`pg_proc`
/// holds only `unnest(anyarray)`), so spelling it `pg_catalog.unnest(a, b)` is an ordinary lookup
/// that finds nothing — `function ... does not exist`, which this leg found on pg17 the day the
/// qualification went in. Two single-argument calls in `ROWS FROM` ARE ordinary table functions, so
/// they resolve in the catalog by name, and they pair the rows the same way (the two arrays always
/// come from one plan, so neither is shorter and nothing is padded).
const PROBES_SQL: &str = "SELECT p.schemaname, p.tablename, c.relkind::pg_catalog.text, \
     c.relreplident::pg_catalog.text \
   FROM ROWS FROM (pg_catalog.unnest($1::pg_catalog.text[]), \
                   pg_catalog.unnest($2::pg_catalog.text[])) AS p(schemaname, tablename) \
   LEFT JOIN (pg_catalog.pg_class c JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace) \
          ON c.relname::pg_catalog.text = p.tablename \
         AND n.nspname::pg_catalog.text = p.schemaname";

/// The identity probe on its own: one statement for every planned table, so the count of the probes
/// does not grow with the size of the plan.
///
/// Public for the gated live test, and for a reason a caller has to see: the `None` half of
/// [`TableProbe`]'s two columns is NOT reachable through [`preflight`] on a server that is otherwise
/// sound. A table `pg_class` has no row for is never listed by `pg_publication_tables` either, so
/// `check_publication` refuses it first, with the publication's own line; the probe meets a missing
/// table only when it goes away between the two statements (READ COMMITTED gives each of the five
/// probes its own snapshot, and the DBA's `DROP TABLE` lands between them). The live leg therefore
/// reads this probe's rows directly for the table that is not there, and what `preflight` proves
/// live is the refusal that reaches a missing table first.
pub async fn identity_probe<C: GenericClient>(
    client: &C,
    planned: &[Planned],
) -> Result<Vec<TableProbe>> {
    let schemas: Vec<String> = planned.iter().map(|p| p.schema.clone()).collect();
    let tables: Vec<String> = planned.iter().map(|p| p.table.clone()).collect();
    let rows = client.query(PROBES_SQL, &[&schemas, &tables]).await?;
    rows.iter()
        .map(|r| {
            // The two names come back from the probe's own `ROWS FROM` over the plan's two `text[]`
            // parameters, so they always carry a value (a plan whose table has no name is this
            // crate's own bug, and an error is what it gets). The identity of the table is the
            // `LEFT JOIN`'s: `pg_class` answering nothing for it is the missing table the caller has
            // to hear about, so both columns are read as `Option<String>` and `None` is the finding.
            let schema = text_at(r, 0, "the identity probe's `p.schemaname`")?;
            let table = text_at(r, 1, "the identity probe's `p.tablename`")?;
            let found = planned
                .iter()
                .find(|p| p.schema == schema && p.table == table);
            Ok(TableProbe {
                planned: found
                    .cloned()
                    .unwrap_or_else(|| Planned::new(&schema, &table, None, true)),
                relkind: opt_text_at(r, 2, "the identity probe's pg_class.relkind")?,
                relreplident: opt_text_at(r, 3, "the identity probe's pg_class.relreplident")?,
            })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn planned(table: &str, needs_before_image: bool) -> Planned {
        Planned::new("public", table, Some("items_view"), needs_before_image)
    }

    fn probe(table: &str, relkind: Option<&str>, relreplident: Option<&str>) -> TableProbe {
        TableProbe {
            planned: planned(table, true),
            relkind: relkind.map(str::to_string),
            relreplident: relreplident.map(str::to_string),
        }
    }

    fn publication(name: &str, truncate: bool) -> PublicationInfo {
        PublicationInfo {
            name: name.into(),
            publishes_insert: true,
            publishes_update: true,
            publishes_delete: true,
            publishes_truncate: truncate,
            publishes_via_root: false,
        }
    }

    fn covered(schema: &str, table: &str) -> CoveredTable {
        CoveredTable {
            schema: schema.into(),
            table: table.into(),
            row_filter: false,
            column_list: false,
        }
    }

    /// The gate on the table itself: only `relreplident = 'f'` answers a whole old row, and every
    /// other identity is refused with the ONE line that prints the exact `ALTER TABLE` (D2 #6,
    /// owner ruling 2026-12-04 #3). A table that is not there, a view and a partitioned table are
    /// refused too, each naming its own fix, so nothing streams a shape it cannot key.
    #[test]
    fn preflight_refuses_a_table_without_full_identity() {
        // The identity that passes, and the flags it answers.
        let full = vec![probe("items", Some("r"), Some("f"))];
        assert!(check_tables(&full).is_ok());
        assert!(old_image_from(&full));

        // Every other identity is refused, with the statement and the view named.
        for code in ["d", "n", "i", ""] {
            let probes = vec![probe("items", Some("r"), Some(code))];
            let error = check_tables(&probes).unwrap_err().to_string();
            assert!(
                error.contains("ALTER TABLE \"public\".\"items\" REPLICA IDENTITY FULL;"),
                "{code}: {error}"
            );
            assert!(error.contains("items_view"), "{code}: {error}");
            assert!(
                !old_image_from(&probes),
                "{code}: a partial identity is no old image"
            );
        }
        // A table whose identity the server never answered is not a full one either.
        let unset = vec![probe("items", Some("r"), None)];
        assert!(check_tables(&unset).is_err());

        // One line per table, so a caller preparing one view reports every table it must fix.
        let two = vec![
            probe("items", Some("r"), Some("f")),
            probe("links", Some("r"), Some("d")),
            probe("entities", Some("r"), Some("n")),
        ];
        assert_eq!(table_refusals(&two).len(), 2);
        // The other refusals of the same probe: a table that is not there, a view, a partitioned
        // table, a foreign table.
        let missing = vec![probe("items", None, None)];
        assert!(check_tables(&missing)
            .unwrap_err()
            .to_string()
            .contains("does not exist"));
        let view = vec![probe("items", Some("v"), Some("n"))];
        assert!(check_tables(&view)
            .unwrap_err()
            .to_string()
            .contains("REPLICA IDENTITY"));
        let root = vec![probe("items", Some("p"), Some("f"))];
        assert!(check_tables(&root)
            .unwrap_err()
            .to_string()
            .contains("leaf"));
        let foreign = vec![probe("items", Some("f"), Some("f"))];
        assert!(check_tables(&foreign)
            .unwrap_err()
            .to_string()
            .contains("relkind"));
    }

    /// The gate on the server, from the two queries that read no plan: `wal_level` must be
    /// `logical`, and the role must be allowed to read a slot. Both refusals name the fix and the
    /// cost of it — a parameter group and a reboot on RDS, where nothing is settable — because a
    /// source that cannot stream is the one thing a connect must not let through quietly.
    #[test]
    fn preflight_needs_logical_wal() {
        let logical = ServerSettings {
            wal_level: Some("logical".into()),
            ..Default::default()
        };
        assert!(check_wal_level(&logical).is_ok());

        for level in ["replica", "minimal"] {
            let plain = ServerSettings {
                wal_level: Some(level.into()),
                ..Default::default()
            };
            let error = check_wal_level(&plain).unwrap_err().to_string();
            assert!(error.contains(level), "{level}: {error}");
            // The restart cost, never a suggestion to `SET` it.
            assert!(error.contains("restart"), "{level}: {error}");
            assert!(
                !error.contains("rds.logical_replication"),
                "{level}: {error}"
            );
        }
        // No answer at all is not `logical` either.
        assert!(check_wal_level(&ServerSettings::default()).is_err());

        // On RDS the same refusal points at the parameter group and the reboot.
        let rds = ServerSettings {
            wal_level: Some("replica".into()),
            rds_logical_replication: Some("0".into()),
            ..Default::default()
        };
        let error = check_wal_level(&rds).unwrap_err().to_string();
        assert!(error.contains("rds.logical_replication"), "{error}");
        assert!(error.contains("parameter group"), "{error}");
        assert!(error.contains("reboot"), "{error}");

        // The role gate of the same pass: any one of the three answers lets it through, nothing
        // at all is refused with both grants printed.
        let none = RoleAccess::default();
        let error = check_replication_role(&none).unwrap_err().to_string();
        assert!(error.contains("ALTER ROLE <role> REPLICATION"), "{error}");
        assert!(error.contains("GRANT rds_replication TO <role>"), "{error}");
        for role in [
            RoleAccess {
                superuser: true,
                ..Default::default()
            },
            RoleAccess {
                replication: true,
                ..Default::default()
            },
            RoleAccess {
                rds_replication: true,
                ..Default::default()
            },
        ] {
            assert!(check_replication_role(&role).is_ok(), "{role:?}");
        }
    }

    /// The flag's ONE meaning and where the other fact lives. `SourceCaps::truncate_logged` answers
    /// whether a **statement** of this source's stream can name `TRUNCATE` — the one question the
    /// engine's statement arm asks it (`SourceCaps::truncate_logged`, its only reader). A PostgreSQL
    /// `TRUNCATE` is a message of the stream (`crate::pgsrc::stream::PgItem::Truncate`), never a
    /// statement, so the answer is the family's `false` and no publication moves it. What the
    /// publication decides is whether that message arrives at all, and that is a pre-flight finding,
    /// not a capability: [`check_publication`] refuses a publication whose `publish` list leaves
    /// `truncate` out, naming the publication and the `ALTER PUBLICATION` that adds the keyword,
    /// rather than let the view go stale with nothing in the stream to say so (never degrade
    /// silently, D2 #6). The live half of both: `tests/pgsrc_preflight.rs` refuses the publication
    /// on a real server, and `tests/pgsrc_items.rs` shows the message arriving with the keyword and
    /// not arriving without it.
    #[test]
    fn truncate_logged_answers_the_statement_and_the_publication_is_the_gate() {
        let items = vec![planned("items", true)];
        let covers = vec![covered("public", "items")];

        // The flag is the family's answer to the statement question, so the observation moves
        // nothing in it: whatever the identity probe answered, a source of this family has no
        // statement that names a `TRUNCATE` for the engine to read.
        for old_image in [true, false] {
            assert!(
                !caps(&Observed { old_image }).truncate_logged,
                "a PostgreSQL TRUNCATE is a message (PgItem::Truncate), never a statement, so the \
                 engine's statement arm is never asked the keyword (old_image = {old_image})"
            );
        }
        assert!(
            !pg_caps().truncate_logged,
            "the copy of the flags the catalog builds from answers the same, whatever the probes \
             would have found"
        );

        // The publication's publish list is where `TRUNCATE` is settled, and it is settled by
        // refusing: a publication without it is refused, naming the statement that adds it.
        let no_truncate = publication("lv_pub", false);
        let error = check_publication("lv_pub", Some(&no_truncate), &covers, &items)
            .unwrap_err()
            .to_string();
        assert!(error.contains("truncations"), "{error}");
        assert!(
            error.contains(
                "ALTER PUBLICATION \"lv_pub\" SET (publish = 'insert, update, delete, truncate');"
            ),
            "{error}"
        );
        // With it, the same publication passes.
        assert!(check_publication(
            "lv_pub",
            Some(&publication("lv_pub", true)),
            &covers,
            &items
        )
        .is_ok());

        // The other publication refusals, each printing the statement the DBA runs.
        let error = check_publication("lv_pub", None, &covers, &items)
            .unwrap_err()
            .to_string();
        assert!(
            error.contains("CREATE PUBLICATION \"lv_pub\" FOR TABLE \"public\".\"items\";"),
            "{error}"
        );
        let uncovered = vec![covered("public", "entities")];
        let error = check_publication(
            "lv_pub",
            Some(&publication("lv_pub", true)),
            &uncovered,
            &items,
        )
        .unwrap_err()
        .to_string();
        assert!(
            error.contains("ALTER PUBLICATION \"lv_pub\" ADD TABLE \"public\".\"items\";"),
            "{error}"
        );
        let mut filtered = covered("public", "items");
        filtered.row_filter = true;
        let error = check_publication(
            "lv_pub",
            Some(&publication("lv_pub", true)),
            &[filtered],
            &items,
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("a row filter"), "{error}");
        assert!(
            error.contains("ALTER PUBLICATION \"lv_pub\" DROP TABLE \"public\".\"items\";"),
            "{error}"
        );
        let mut listed = covered("public", "items");
        listed.column_list = true;
        let error = check_publication(
            "lv_pub",
            Some(&publication("lv_pub", true)),
            &[listed],
            &items,
        )
        .unwrap_err()
        .to_string();
        assert!(error.contains("a column list"), "{error}");
        let by_root = PublicationInfo {
            publishes_via_root: true,
            ..publication("lv_pub", true)
        };
        let error = check_publication("lv_pub", Some(&by_root), &covers, &items)
            .unwrap_err()
            .to_string();
        // The option's name, not the catalog column's: a DBA pastes this line into psql, and
        // `SET (pubviaroot = …)` is an `unrecognized parameter` error there. The live leg names the
        // same string on a publication created that way (tests/pgsrc_preflight.rs), so the two
        // proves meet on the exact text the operator runs.
        assert!(
            error
                .contains("ALTER PUBLICATION \"lv_pub\" SET (publish_via_partition_root = false);"),
            "{error}"
        );
        assert!(!error.contains("(pubviaroot ="), "{error}");
    }

    /// The flags are set once, at connect, from one observation: what the server was asked for
    /// arrives through [`Observed`], the rest is the family's fixed answer, and a second call with
    /// the same observation answers the same — nothing on the event path re-reads a flag.
    #[test]
    fn caps_are_set_once_at_connect() {
        let probed = Observed { old_image: true };
        // Same observation, same flags: a `Copy` value the reader holds, not a query per event.
        assert_eq!(caps(&probed), caps(&probed));
        assert_eq!(caps(&probed), pg_caps());
        // The observation moves the one flag the probe read, and nothing else: in particular no
        // observation moves `truncate_logged`, which is the family's answer to the statement
        // question (see `truncate_logged_answers_the_statement_and_the_publication_is_the_gate`).
        let other = Observed { old_image: false };
        let a = caps(&probed);
        let b = caps(&other);
        assert_ne!(a.old_image, b.old_image);
        assert!(!a.truncate_logged && !b.truncate_logged);
        let mut moved = b;
        moved.old_image = true;
        assert_eq!(moved, a, "the probe is the only input");

        // The family's fixed answers, as #57 and the lead decisions record them.
        assert!(!a.fresh_snapshot);
        assert!(!a.json_cast);
        assert!(!a.sql_generation_expressions);
        assert!(
            a.cursor_purgeable,
            "a slot loses WAL past its retain window"
        );
        assert!(!a.gtid, "PostgreSQL has no MySQL-family GTIDs");
        assert!(a.cascades_logged, "a cascade arrives as rows of its own");
        assert!(
            !a.truncate_logged,
            "a TRUNCATE is a message of the stream (PgItem::Truncate), never a statement, so the \
             engine's statement arm has no keyword to ask this family"
        );
        assert!(!a.ddl_in_stream, "logical decoding sends no DDL");
        assert!(!a.two_phase, "the slot is created without two_phase (D2.9)");
        assert!(
            !a.generated_in_image,
            "pgoutput publishes no generated column before 18, only STORED ones after (18 made \
             VIRTUAL the default)"
        );
    }

    /// The two homes of the family's eleven flags answer the same. This module's [`pg_caps`] is the
    /// probed copy — what [`crate::pgsrc::catalog`]'s `Column` construction takes and the reader
    /// holds — and [`crate::source::Flavor::detect`]'s PostgreSQL arm answers from the flavor's
    /// own [`crate::source::postgres::caps`], the half of the flavor a host-neutral module can
    /// carry. They are written twice because that module may not read the host (D5: `std` +
    /// `anyhow`, no `crate::` beyond itself), so this equality is the thing that keeps them ONE
    /// answer — the shape of `slot::tests::the_copy_set_and_the_slot_agree_on_one_lsn`, which pins
    /// that module's LSN grammar to this module's parser. A flag that moves in one home and not
    /// the other is red here, and the two `Debug` values name it; the three asserts under the
    /// equality name the flags a correction is likeliest to reach one home only, each with the
    /// reason it holds.
    #[test]
    fn the_copy_set_and_the_preflight_agree_on_one_caps() {
        use crate::source::Flavor;
        let probed = pg_caps();
        let flavor = Flavor::Postgres.detect();
        assert_eq!(
            flavor, probed,
            "the flavor's own answers (`Flavor::detect` → `source::postgres::caps`) drifted from \
             the probed copy the catalog builds from (`preflight::pg_caps`)"
        );
        assert_eq!(
            flavor.generated_in_image, probed.generated_in_image,
            "an image carries no generated column (lv-super 2026-12-03: pgoutput published none \
             before 18, and after 18, which made VIRTUAL the default, only STORED ones on request)"
        );
        assert_eq!(
            flavor.truncate_logged, probed.truncate_logged,
            "both homes answer the statement question `false` (lv-super's ruling of 2026-12-11 on \
             #702, for #668's follow-up): a PostgreSQL TRUNCATE is a message of the stream \
             (PgItem::Truncate), never a statement, so the engine's statement arm has no keyword to \
             ask this family. Whether that message arrives at all is the publication's fact — a \
             pre-flight finding, refused by check_publication — and never this flag's"
        );
        assert_eq!(
            flavor.old_image, probed.old_image,
            "a source that connected passed the identity probe, so the whole old row is what its \
             images carry"
        );
    }

    /// Every catalog object the five probes touch is named as `pg_catalog`'s, and the probes are
    /// five reads. An unqualified `pg_settings` is a question put to whichever schema the
    /// connection's `search_path` lists first — and the S2e live leg proved that is reachable, by
    /// putting a schema there; the leg now asserts the opposite, that a shadowed catalog changes no
    /// probe's answer. Mechanical, so the qualification cannot regress one word at a time: strip the
    /// catalog objects the probes are known to read and NOTHING catalog-shaped may be left, which
    /// also pins WHICH catalog dependencies the module has — a probe that starts reading another
    /// catalog table fails here until that table is named, so a reviewer sees the new dependency.
    #[test]
    fn probes_name_the_catalog_and_read_only() {
        const READS: &[&str] = &[
            "pg_catalog.pg_settings",
            "pg_catalog.pg_roles",
            "pg_catalog.pg_auth_members",
            "pg_catalog.pg_publication_tables",
            "pg_catalog.pg_publication_rel",
            "pg_catalog.pg_publication",
            "pg_catalog.pg_class",
            "pg_catalog.pg_namespace",
            "pg_catalog.bool_or",
            "pg_catalog.unnest",
            "pg_catalog.text",
        ];
        for (probe, sql) in [
            ("the settings probe", SETTINGS_SQL),
            ("the role probe", ROLE_SQL),
            ("the publication probe", PUBLICATION_SQL),
            ("the covered-table probe", COVERED_SQL),
            ("the identity probe", PROBES_SQL),
        ] {
            let mut stripped = sql.to_string();
            for read in READS {
                stripped = stripped.replace(read, " ");
            }
            assert!(
                !stripped.contains("pg_"),
                "{probe} reads a catalog object through the search_path, or one these five do not \
                 depend on: {stripped}"
            );
            assert!(
                !sql.contains(';'),
                "{probe} is more than one statement: {sql}"
            );
            let opened = sql.trim_start().to_ascii_uppercase();
            assert!(
                opened.starts_with("SELECT") || opened.starts_with("WITH"),
                "{probe} is not a read: {sql}"
            );
        }

        // Which relation a published row describes is resolved by namespace AND name: one
        // publication can publish the same table name in two schemas, and joining `pg_class` on
        // `relname` alone lets a table's row filter or column list come from the name-twin's
        // `pg_publication_rel` entry (the guard's finding; the twin pair in
        // `tests/pgsrc_preflight.rs` is the live half). Pinned as a query shape because the property
        // is "one row per (schema, table)", not any word of the text.
        let covered = COVERED_SQL.replace(['\n', ' '], "");
        assert!(
            covered.contains("n.nspname=t.schemaname") && covered.contains("c.relnamespace=n.oid"),
            "the covered-table probe resolves a relation by its name alone: {COVERED_SQL}"
        );

        // The identity probe expands its two name arrays as two ONE-argument `unnest` table functions
        // inside a `ROWS FROM`, never as the multi-array `unnest(a, b)`. The multi-array form is a
        // special case of the FROM-clause GRAMMAR for that unqualified NAME — `pg_proc` registers only
        // `unnest(anyarray)` — so qualifying it makes it an ordinary lookup that finds nothing: pg17
        // answered `function pg_catalog.unnest(text[], text[]) does not exist` the day the
        // qualification went in, and the live leg caught it. Arity is pinned here because a future
        // edit that "simplifies" the FROM item back to one call would compile and pass every lib test
        // while making the probe fail on every real server.
        let (before_rows_from, after) = PROBES_SQL
            .split_once("ROWS FROM")
            .expect("the identity probe expands its two arrays with ROWS FROM");
        assert!(
            !before_rows_from.contains("unnest"),
            "the identity probe calls unnest outside the ROWS FROM: {PROBES_SQL}"
        );
        assert_eq!(
            after.matches("pg_catalog.unnest(").count(),
            2,
            "the plan's two arrays are two table functions: {PROBES_SQL}"
        );
        for call in after.split("pg_catalog.unnest(").skip(1) {
            let args = call.split(')').next().unwrap_or(call);
            assert!(
                !args.contains(','),
                "an unnest call takes more than its one array, and only the unqualified name of a \
                 two-argument unnest would resolve: {PROBES_SQL}"
            );
        }

        // The two catalog columns the guard named (2026-12-09): `relkind` and `relreplident` are the
        // one-byte `"char"` type, which `tokio_postgres` maps to `i8` and never to a `String`, so the
        // statement has to cast them for the `String` these readers ask for to be exact. Drop either
        // cast and the read answers `Err` rather than panicking (`pgsrc::row`) — this says which cast
        // that `Err` would be complaining about, and keeps the trap from coming back one column at a
        // time.
        assert!(
            PROBES_SQL.contains("c.relkind::pg_catalog.text")
                && PROBES_SQL.contains("c.relreplident::pg_catalog.text"),
            "the identity probe asks a `\"char\"` column for a String: {PROBES_SQL}"
        );
    }

    /// The rule lv-super set for this family on 2026-12-09, after two `tokio_postgres` panics in
    /// #667: no read of a source row may panic. Mechanical, because the property is about every read
    /// the module has now and will have later: this file's code half names neither `Row::get` nor
    /// `Row::try_get`, it takes every column through one of the four readers of `pgsrc::row`, which
    /// hold the crate's only `try_get` and name the column they read in the `Err` they return. The
    /// counts are the nullability map of the five probes, so a read that changes which helper it uses
    /// — a `LEFT JOIN`'s column read as a plain `String`, the case this rule exists for — fails here.
    #[test]
    fn no_probe_row_read_can_panic() {
        let source = include_str!("preflight.rs");
        let code = source
            .split_once("#[cfg(test)]")
            .map(|(code, _)| code)
            .expect("the module's own tests come last");
        for forbidden in [".get(", "try_get"] {
            assert!(
                !code.contains(forbidden),
                "a probe reads a row through `{forbidden}` instead of through `pgsrc::row`, which is \
                 where the crate's one `try_get` lives"
            );
        }

        // One slice per reader, so the counts say WHICH column of WHICH probe is read how.
        let used =
            |reader: &str, helper: &str| crate::pgsrc::row::reads_through(source, reader, helper);
        // The settings probe: five `pg_settings.setting` columns, each a scalar subquery over a
        // nullable `text`, so all five answer an `Option` — three directly, two through the headroom
        // parse (which is itself one `opt_text_at`).
        assert_eq!(used("read_settings", "opt_text_at"), 3, "SETTINGS_SQL");
        assert_eq!(used("read_settings", "headroom"), 2, "SETTINGS_SQL");
        // The role probe: three `bool`s the statement's `COALESCE` and `EXISTS` keep non-null.
        assert_eq!(used("read_role", "flag_at"), 3, "ROLE_SQL");
        // The publication probe: one `text` name and five catalog `bool`s, none of them nullable.
        assert_eq!(used("read_publication", "text_at"), 1, "PUBLICATION_SQL");
        assert_eq!(used("read_publication", "flag_at"), 5, "PUBLICATION_SQL");
        // The covered-table probe: two names, and two flags the `LEFT JOIN` cannot null — the
        // reader's note says why.
        assert_eq!(used("read_covered", "text_at"), 2, "COVERED_SQL");
        assert_eq!(used("read_covered", "flag_at"), 2, "COVERED_SQL");
        // The identity probe: the plan's own two names always carry a value, and the two `pg_class`
        // columns a `LEFT JOIN` can leave `NULL` are the pair the rule is named for.
        assert_eq!(used("identity_probe", "text_at"), 2, "PROBES_SQL");
        assert_eq!(used("identity_probe", "opt_text_at"), 2, "PROBES_SQL");
    }

    /// What each nullable read of the five probes means when the server answers `NULL` — the half
    /// the CI source servers cannot be made to answer for three of them (the live leg states which,
    /// and why), and the half that decides whether a misread source is refused or crashes.
    #[test]
    fn a_null_answer_is_a_finding_and_never_a_panic() {
        // `pg_settings` answering no row for `wal_level`: refused as an unset setting, in the words of
        // the platform that is not RDS (whose `rds.logical_replication` answered `NULL` too).
        let error = check_wal_level(&ServerSettings::default())
            .unwrap_err()
            .to_string();
        assert!(error.contains("(unset)"), "{error}");
        assert!(error.contains("postgresql.conf"), "{error}");
        assert!(!error.contains("rds.logical_replication"), "{error}");

        // A headroom number that is missing, or is a size in the server's own spelling, or is too big
        // for the number this note carries, is `None` and costs nothing: only `wal_level` refuses.
        for printed in ["", "   ", "unbounded", "1GB", "-1MB", "9223372036854775808"] {
            assert_eq!(parse_headroom(printed), None, "{printed:?}");
        }
        for (printed, want) in [("-1", -1), ("10", 10), ("  64 ", 64)] {
            assert_eq!(parse_headroom(printed), Some(want), "{printed:?}");
        }

        // The identity probe's two `None`s: a table `pg_class` has no row for is refused as MISSING —
        // whether its sibling column answered or not, so a table that is not there is never reported
        // as one with the wrong identity.
        let gone = TableProbe {
            planned: planned("items", true),
            relkind: None,
            relreplident: None,
        };
        let error = check_tables(std::slice::from_ref(&gone))
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not exist"), "{error}");
        assert!(!error.contains("REPLICA IDENTITY"), "{error}");
        let half = TableProbe {
            relreplident: Some("f".into()),
            ..gone.clone()
        };
        let error = check_tables(std::slice::from_ref(&half))
            .unwrap_err()
            .to_string();
        assert!(error.contains("does not exist"), "{error}");
        // A table with no `relkind` and the identity of a good one is where `old_image_from`'s own
        // reading of `relreplident` alone would answer `old_image = true` for a table that is not
        // there: `preflight` calls `check_tables` BEFORE it, and that order is the guard. Pinned on
        // both halves so the order cannot be swapped while both tests stay green.
        assert!(
            !old_image_from(&[gone]),
            "a table with no identity is no old image"
        );
        assert!(
            old_image_from(&[half]),
            "the refusal of the missing table is what keeps this `true` out of a Report"
        );
    }

    /// A catalog as the source loader assembles it (`catalog::columns_from_pg_rows`), schema
    /// `public`: the mixed-case table `"MixedCase"` and its folded twin `mixedcase`, and `items`
    /// with `item_values`, whose rows go with their item (`ON DELETE CASCADE`).
    fn from_view_catalog() -> std::collections::HashMap<
        crate::catalog::TableRef,
        std::sync::Arc<crate::catalog::TableInfo>,
    > {
        use crate::catalog::{FkAction, ForeignKey, TableInfo};
        let table = |name: &str, cols: &[(&str, bool)], pk: Vec<usize>, cascades| {
            let rows = cols
                .iter()
                .map(|&(n, key)| catalog::attribute_row(n, "integer", key, "", "", None))
                .collect();
            TableInfo {
                schema: "public".into(),
                name: name.into(),
                columns: catalog::columns_from_pg_rows(rows),
                pk,
                unique_keys: Vec::new(),
                cascades,
                is_view: false,
                view_bases: Vec::new(),
            }
        };
        let cascade = ForeignKey {
            parent: ("public".into(), "items".into()),
            child_cols: vec![0],
            parent_cols: vec!["id".into()],
            on_delete: FkAction::Cascade,
            on_update: FkAction::Restrict,
        };
        [
            table(
                "MixedCase",
                &[("Id", true), ("Label", false)],
                vec![0],
                vec![],
            ),
            table(
                "mixedcase",
                &[("id", true), ("label", false)],
                vec![0],
                vec![],
            ),
            table(
                "items",
                &[("id", true), ("kind_id", false)],
                vec![0],
                vec![],
            ),
            table(
                "item_values",
                &[("item_id", true), ("key_id", true), ("val", false)],
                vec![0, 1],
                vec![cascade],
            ),
        ]
        .into_iter()
        .map(|t| {
            (
                ("public".to_string(), t.name.clone()),
                std::sync::Arc::new(t),
            )
        })
        .collect()
    }

    fn planned_of(def: &str) -> Result<Vec<Planned>> {
        let cat = from_view_catalog();
        let d = crate::analyze::parse_definition_in(crate::dialect::Family::Postgres, def)?;
        let plan = crate::analyzer::plan(&d, "public", &cat)?;
        Planned::from_view(&plan, &cat)
    }

    /// A quoted mixed-case name stays exact and an unquoted one arrives folded, as the catalog
    /// holds them (no second fold), each table once, with the view's name and the route fact of
    /// its plan: a select view answers a change from the old row, a full one does not.
    #[test]
    fn from_view_names_the_tables_as_the_catalog_does() {
        let quoted =
            planned_of("CREATE VIEW v AS SELECT \"Id\", \"Label\" FROM \"MixedCase\"").unwrap();
        let shown: Vec<_> = quoted
            .iter()
            .map(|p| (p.qualified(), p.view.clone(), p.needs_before_image))
            .collect();
        assert_eq!(
            shown,
            vec![(
                "\"public\".\"MixedCase\"".to_string(),
                Some("v".to_string()),
                true
            )]
        );
        let folded = planned_of("CREATE VIEW w AS SELECT ID, Label FROM MixedCase").unwrap();
        assert_eq!(folded.len(), 1);
        assert_eq!(folded[0].qualified(), "\"public\".\"mixedcase\"");
        let full =
            planned_of("CREATE VIEW f AS SELECT id FROM mixedcase ORDER BY random() LIMIT 2")
                .unwrap();
        assert_eq!(full.len(), 1);
        assert_eq!(
            (full[0].table.as_str(), full[0].needs_before_image),
            ("mixedcase", false)
        );
    }

    /// The watched set is the plan's tables and the tables its routes read, each once: a join of
    /// a parent and the child that cascades from it names both, once, and each answers a change
    /// from the old row (its alias's route).
    #[test]
    fn from_view_covers_the_routes_and_dedups() {
        let got = planned_of(
            "CREATE VIEW g AS SELECT i.kind_id, COUNT(*) AS n FROM items i \
             JOIN item_values iv ON iv.item_id = i.id GROUP BY i.kind_id",
        )
        .unwrap();
        let mut tables: Vec<(&str, bool)> = got
            .iter()
            .map(|p| (p.table.as_str(), p.needs_before_image))
            .collect();
        tables.sort();
        assert_eq!(tables, vec![("item_values", true), ("items", true)]);
    }

    /// A table the catalog does not hold is the view's refusal, named, never a guess.
    #[test]
    fn from_view_refuses_a_table_the_catalog_lacks() {
        let mut cat = from_view_catalog();
        let d = crate::analyze::parse_definition_in(
            crate::dialect::Family::Postgres,
            "CREATE VIEW v AS SELECT id FROM mixedcase",
        )
        .unwrap();
        let plan = crate::analyzer::plan(&d, "public", &cat).unwrap();
        cat.remove(&("public".to_string(), "mixedcase".to_string()));
        let e = Planned::from_view(&plan, &cat).unwrap_err().to_string();
        assert!(
            e.contains("view `v`") && e.contains("`public`.`mixedcase`"),
            "{e}"
        );
    }
}
