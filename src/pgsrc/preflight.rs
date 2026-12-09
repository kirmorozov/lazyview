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
//! The capability flags the server actually answers (`old_image`, `truncate_logged`) come from
//! these probes and nowhere else; [`caps`] is their one home, [`crate::pgsrc::catalog`]'s `Column`
//! construction reaches it through [`pg_caps`], and the reader holds the one [`SourceCaps`] value
//! the probes filled — set at connect, never re-read per event.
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
use tokio_postgres::GenericClient;

use crate::pgsrc::catalog;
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

    /// `"schema"."table"`: the spelling the printed statement carries, quoted by the target's one
    /// quoting function (source plan §0.2: no second one).
    pub(crate) fn qualified(&self) -> String {
        format!("{}.{}", quote_ident(&self.schema), quote_ident(&self.table))
    }
}

/// One planned table as the identity probe answered it.
#[derive(Debug, Clone)]
pub(crate) struct TableProbe {
    /// The table this row is about, as the caller planned it.
    pub(crate) planned: Planned,
    /// `pg_class.relkind`; `None` means nothing answered, so the table is not there.
    pub(crate) relkind: Option<String>,
    /// `pg_class.relreplident` (`d`, `n`, `i`, `f`); `None` with no `relkind` is a missing table.
    pub(crate) relreplident: Option<String>,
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
    /// `pubtruncate`: what `SourceCaps::truncate_logged` follows (see [`caps`]).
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

/// The two answers the connect probes read from the server. Every other flag a PostgreSQL source
/// has is the family's own and is stated in [`caps`], so no flag is guessed from a product name.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Observed {
    /// Every streamed table logs the whole old row (`relreplident = 'f'`, [`old_image_from`]).
    pub(crate) old_image: bool,
    /// The publication publishes `TRUNCATE` (`pg_publication.pubtruncate`).
    pub(crate) truncate_logged: bool,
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

/// The PostgreSQL family's [`SourceCaps`], with the two probed flags out of `observed`. This is
/// the one home of those answers: the reader holds the copy the probes filled, and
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
        // `TRUNCATE` arrives as a message of the stream, never as a statement — and only when the
        // publication publishes it, which is what the probe read.
        truncate_logged: observed.truncate_logged,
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
    }
}

/// The family's answers for a source that passed the probes — what
/// [`crate::pgsrc::catalog`]'s `Column` construction takes. Both probed flags hold of a source the
/// probes let through ([`check_tables`], [`check_publication`]), so this is [`caps`] with the
/// observation those checks proved.
///
/// WHICH is a promise about the connect path, not yet a fact of it: nothing under `src/` calls
/// [`preflight`] today — the reader that does is S5d-2 — so until that row lands `catalog.rs` asks
/// this for a source nobody probed, and the two flags are the invariant the checks WILL enforce,
/// stated early. The guard's note on #668 (2026-12-09) records it as S5d-2's to close: the row that
/// wires the call is the row that makes this true rather than intended.
pub(crate) fn pg_caps() -> SourceCaps {
    caps(&Observed {
        old_image: true,
        truncate_logged: true,
    })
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
    let info = read_publication(client, publication).await?;
    let covered = read_covered(client, publication).await?;
    check_publication(publication, info.as_ref(), &covered, planned)?;
    let probes = read_probes(client, planned).await?;
    check_tables(&probes)?;
    let observed = Observed {
        old_image: old_image_from(&probes),
        truncate_logged: info.is_some_and(|i| i.publishes_truncate),
    };
    Ok(Report {
        caps: caps(&observed),
        max_slot_wal_keep_size: settings.max_slot_wal_keep_size,
        max_replication_slots: settings.max_replication_slots,
        max_wal_senders: settings.max_wal_senders,
    })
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
    // agrees with, and a refusal about `wal_level` is worth more than a cast error.
    let number = |i: usize| -> Option<i64> {
        row.get::<_, Option<String>>(i)
            .and_then(|text| text.trim().parse().ok())
    };
    Ok(ServerSettings {
        wal_level: row.get(0),
        max_slot_wal_keep_size: row.get(1),
        max_replication_slots: number(2),
        max_wal_senders: number(3),
        rds_logical_replication: row.get(4),
    })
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
    Ok(RoleAccess {
        superuser: row.get(0),
        replication: row.get(1),
        rds_replication: row.get(2),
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
    Ok(Some(PublicationInfo {
        name: row.get(0),
        publishes_insert: row.get(1),
        publishes_update: row.get(2),
        publishes_delete: row.get(3),
        publishes_truncate: row.get(4),
        publishes_via_root: row.get(5),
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
    Ok(rows
        .iter()
        .map(|r| CoveredTable {
            schema: r.get(0),
            table: r.get(1),
            row_filter: r.get(2),
            column_list: r.get(3),
        })
        .collect())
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

async fn read_probes<C: GenericClient>(client: &C, planned: &[Planned]) -> Result<Vec<TableProbe>> {
    let schemas: Vec<String> = planned.iter().map(|p| p.schema.clone()).collect();
    let tables: Vec<String> = planned.iter().map(|p| p.table.clone()).collect();
    let rows = client.query(PROBES_SQL, &[&schemas, &tables]).await?;
    Ok(rows
        .iter()
        .map(|r| {
            let schema: String = r.get(0);
            let table: String = r.get(1);
            let found = planned
                .iter()
                .find(|p| p.schema == schema && p.table == table);
            TableProbe {
                planned: found
                    .cloned()
                    .unwrap_or_else(|| Planned::new(&schema, &table, None, true)),
                relkind: r.get(2),
                relreplident: r.get(3),
            }
        })
        .collect())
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

    /// `SourceCaps::truncate_logged` follows the publication's `publish` list and nothing else:
    /// the flag is the server's answer, so a publication that publishes no `TRUNCATE` answers
    /// `false` here — and is refused at connect with the `ALTER PUBLICATION` that adds it, rather
    /// than left to empty the view in silence (never degrade silently, D2 #6).
    #[test]
    fn caps_truncate_follows_the_publication() {
        let items = vec![planned("items", true)];
        let covers = vec![covered("public", "items")];

        // The flag is the publication's, read straight through.
        for truncate in [true, false] {
            let observed = Observed {
                old_image: true,
                truncate_logged: truncate,
            };
            assert_eq!(caps(&observed).truncate_logged, truncate);
        }

        // A publication without it is refused, naming the statement that adds it.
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

    /// The flags are set once, at connect, from one observation: everything the server was asked
    /// for arrives through [`Observed`], the rest is the family's fixed answer, and a second call
    /// with the same observation answers the same — nothing on the event path re-reads a flag.
    #[test]
    fn caps_are_set_once_at_connect() {
        let probed = Observed {
            old_image: true,
            truncate_logged: true,
        };
        // Same observation, same flags: a `Copy` value the reader holds, not a query per event.
        assert_eq!(caps(&probed), caps(&probed));
        assert_eq!(caps(&probed), pg_caps());
        // The observation moves exactly the two flags the probes read.
        let other = Observed {
            old_image: false,
            truncate_logged: false,
        };
        let a = caps(&probed);
        let b = caps(&other);
        assert_ne!(a.old_image, b.old_image);
        assert_ne!(a.truncate_logged, b.truncate_logged);
        let mut moved = b;
        moved.old_image = true;
        moved.truncate_logged = true;
        assert_eq!(moved, a, "the two probes are the only input");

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
        assert!(!a.ddl_in_stream, "logical decoding sends no DDL");
        assert!(!a.two_phase, "the slot is created without two_phase (D2.9)");
        assert!(
            !a.generated_in_image,
            "pgoutput publishes no generated column before 18, only STORED ones after (18 made \
             VIRTUAL the default)"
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
    }
}
