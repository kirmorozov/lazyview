//! The failover slot recipe and the one readiness verdict (issue #57, PR H2).
//!
//! # What this answers
//!
//! [`readiness`] answers the operator's one question in one line, the line plan §5.5 says an
//! operator and a test can both grep: **"promote now and this consumer continues"** — is the
//! PostgreSQL source configured so that a failover right now loses neither a change nor a
//! duplicate? `ready`, `degraded (names what)`, or `unsupported (major/platform, names the stop
//! path)`. It is the verdict [`lazyview check`] will print and every stream start logs as one line
//! ([`log_at_connect`]: once per connection, never per event), built from exactly the §5 query set:
//! `pg_replication_slots` once, `SELECT setting FROM pg_settings` for the GUCs,
//! `pg_control_system()`, `pg_publication_tables`, and one catalog probe for the platform
//! (about five one-shot reads per invocation, zero per replication event, zero allocation on the
//! hot path).
//!
//! # Reads only — the operator's fixes are printed, never run
//!
//! The owner's no-new-writes rule (2026-11-15) makes this absolute: every fix — the
//! `ALTER_REPLICATION_SLOT … (FAILOVER true)` of [`super::slot::failover_fix`], the
//! `ALTER SYSTEM` pair for slot sync, the `CREATE PUBLICATION`, the parameter-group gate — is
//! returned as text for the operator to run. Run it must be able to: a publication name the
//! operator chose is free-form PostgreSQL, so it reaches that text as a quoted identifier
//! ([`quoted`]); the slot names need no such care because [`check_slot_name`] has already refused
//! every name an unquoted identifier could not be. *Why not the control store:* there is nothing to
//! store; this is a query, and the rows it reads are the server's own. The test
//! `readiness_writes_nothing` pins that every statement this module builds is a `SELECT`; the
//! live case runs the printed recreate fix and flips its own verdict, so "names the real
//! statement" is proven by executing it, not by prose.
//!
//! # The two facts a naive port of the plan gets wrong (both docs-confirmed)
//!
//! - **`synced` is recorded, never gated.** The PG 17 docs (§52.19) say the column "has no
//!   meaning on the primary server; the column value on the primary is default false for all
//!   slots but may (if leftover from a promoted standby) also be true". This session reaches the
//!   primary — gating on `synced = true` would make every healthy primary permanently degraded
//!   and let a leftover promoted-standby slot claim false readiness. Plan §5.3 already says the
//!   standby side is "checked where reachable": the printed fixes name the exact `ALTER SYSTEM`
//!   statements to verify on the standby.
//! - **`failover` is always false for physical slots** (same table): the physical slot the
//!   standby streams through is checked for existence only, and its printed create statement
//!   does not ask for `failover`.
//!
//! [`lazyview check`]: https://github.com/kirmorozov/lazyview/issues/57

use std::collections::BTreeMap;

use anyhow::{Context, Result};
use tokio_postgres::GenericClient;
use tracing::{error, info, warn};

use super::slot::{failover_fix, parse_cursor};
use super::transport::{check_slot_name, MIN_SOURCE_MAJOR};

/// What [`readiness`] decided. The words are the §5.5 verdict line's words; they are a contract
/// for the operator's grep and for the H5/H6 tests that assert the prediction matched the outcome.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Verdict {
    /// "promote now and this consumer continues" is proven by the server's own rows.
    Ready,
    /// lazyview runs today, but a promote now would lose the consumer — and every reason is
    /// fixable by the operator with the statements this verdict prints.
    Degraded,
    /// No configuration reaches "promote now continues" on this major or platform; the line
    /// names the stop path instead of pretending a fix exists.
    Unsupported,
}

/// Who owns the answers this verdict can expect. The platform decides which §5 checks are even
/// asked: Aurora keeps its slots with the cluster's shared storage and does not expose the
/// slot-sync GUCs as modifiable parameters (plan §2, AWS docs), so gating Aurora on them would
/// demand the impossible; Cloud SQL's standby is not user-reachable and its 17 slot-sync
/// exposure is unverified (V-GCP-1), so plan §2 rules it is treated as pre-17 until the cloud
/// lane proves otherwise.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum Platform {
    /// Plain PostgreSQL: the whole §2/§5 recipe is the operator's to satisfy.
    #[default]
    SelfManaged,
    /// Amazon RDS PostgreSQL (Multi-AZ): as self-managed, plus the parameter-group gate.
    Rds,
    /// Amazon Aurora PostgreSQL: the slot lives with the cluster's shared storage; a writer
    /// failover normally preserves a *usable* slot, and an invalidated one is the unsupported
    /// case (plan §5.6).
    Aurora,
    /// Google Cloud SQL PostgreSQL: stop path until the lane verifies V-GCP-1.
    CloudSql,
}

/// One row of `pg_catalog.pg_replication_slots` as this module read it. Every field the floor
/// guarantees is required; the 17-only columns are `Option` because the column list is gated on
/// the major (`slots_sql`): below 17 the server has no such column, and asking for one there is
/// the error `column "failover" does not exist` that would kill a diagnostic before it diagnosed
/// anything (`pre_17_asks_no_17_columns`). `None` also covers the real nullability: `plugin`,
/// `database` and `confirmed_flush_lsn` are null for physical slots, `wal_status` and the
/// promote margin are null before the server has a `restart_lsn`, `safe_wal_size` is null while
/// `max_slot_wal_keep_size = -1` (docs 17 §52.19).
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct SlotRow {
    /// `slot_name` as the server stores it.
    pub name: String,
    /// `slot_type`: `physical` or `logical`.
    pub slot_type: String,
    /// The output plugin — `pgoutput` for the slot lazyview streams, null for physical rows.
    pub plugin: Option<String>,
    /// The database a logical slot belongs to, null for physical rows.
    pub database: Option<String>,
    /// Whether a walsender holds it open right now.
    pub active: bool,
    /// Oldest WAL the slot still needs, as the integer the [`parse_cursor`] text form holds.
    pub restart_lsn: Option<u64>,
    /// The position the server believes is durable on our side (logical slots only).
    pub confirmed_flush_lsn: Option<u64>,
    /// The catalog horizon the slot pins (`catalog_xmin::text`, loud if it ever is not text).
    pub catalog_xmin: Option<String>,
    /// `reserved` / `extended` / `unreserved` / `lost` (14+); null before a restart point exists.
    pub wal_status: Option<String>,
    /// Bytes writable before this slot risks `lost`; null while `max_slot_wal_keep_size = -1`.
    pub safe_wal_size: Option<i64>,
    /// The failover flag (17+): the slot is synced to standbys, so a promotion does not lose it.
    /// Always false for physical slots — which is why this verdict never gates a physical row on
    /// it (docs 17 §52.19).
    pub failover: Option<bool>,
    /// Whether the slot was synced FROM a primary — meaningful on a standby, NOT on the primary
    /// (module header), so this is a printed fact and never a gate.
    pub synced: Option<bool>,
    /// `wal_removed` / `rows_removed` / `wal_level_insufficient` when the slot was invalidated
    /// (17+), `None` while it is usable.
    pub invalidation_reason: Option<String>,
    /// When the slot went inactive (17+), as text — printed for the promote-readiness margin.
    pub inactive_since: Option<String>,
    /// `pg_wal_lsn_diff(pg_current_wal_lsn(), restart_lsn)` as the server rendered it: the WAL
    /// this slot pins behind the current write point (§5.5's promote-readiness margin).
    pub promote_margin: Option<String>,
}

/// Everything the §5 query set read, separated from what it means: the fixture tests build this
/// and call [`judge`] without a server, and [`readiness`] fills it with one query batch.
#[derive(Debug, Clone, PartialEq, Eq, Default)]
pub struct Facts {
    /// Who answered (the platform decides which checks are asked).
    pub platform: Platform,
    /// The rows of the named slot and of every physical slot `synchronized_standby_slots`
    /// names, read in the one §5 slots query.
    pub slots: Vec<SlotRow>,
    /// `pg_settings.name → setting` for [`GUCS`] only; a name the server hides (a restricted
    /// GUC from a non-privileged role) is simply absent, and the judge treats absent as
    /// unknown, never as a failure.
    pub gucs: BTreeMap<String, String>,
    /// `system_identifier` from `pg_control_system()` — the cluster identity H3's resume guard
    /// compares. `None` together with [`Facts::system_identifier_error` reads as "could not ask"
    /// (privileges), not "the server said nothing".
    pub system_identifier: Option<String>,
    /// Why `pg_control_system()` could not be read, for the verdict to name the grant.
    pub system_identifier_error: Option<String>,
    /// How many tables the publication publishes (0 covers both "empty" and "no such
    /// publication": one §5 query either way).
    pub publication_tables: i64,
}

impl Facts {
    /// The named logical slot's row, if the server has one.
    pub fn logical(&self, name: &str) -> Option<&SlotRow> {
        self.slots
            .iter()
            .find(|r| r.name == name && r.slot_type == "logical")
    }

    /// A physical slot by name — the ones `synchronized_standby_slots` is required to name.
    pub fn physical(&self, name: &str) -> Option<&SlotRow> {
        self.slots
            .iter()
            .find(|r| r.name == name && r.slot_type == "physical")
    }

    /// One GUC as the server answered it, `None` when this role could not see it.
    pub fn guc(&self, name: &str) -> Option<&str> {
        self.gucs.get(name).map(String::as_str)
    }

    /// The `synchronized_standby_slots` list parsed (comma-separated, spaces tolerated): the
    /// physical slots the standby streams through, whose existence the verdict checks.
    pub fn synchronized_slots(&self) -> Vec<&str> {
        self.guc("synchronized_standby_slots")
            .into_iter()
            .flat_map(|v| v.split(','))
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .collect()
    }
}

/// The verdict and everything an operator needs with it: the one line §5.5 specifies, then the
/// named reasons and the named fixes behind it. `facts` stays visible because the promote-
/// readiness margin (`promote_margin`, `inactive_since`, `safe_wal_size`) is printed detail, not
/// a gate, and because the §6 tests assert the prediction against the outcome.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Readiness {
    /// The three-way decision.
    pub verdict: Verdict,
    /// The greppable line: `failover: ready | degraded (names what) | unsupported (…, names the
    /// stop path)`. Built only from this call's `reasons` in code order, so the same facts
    /// always render the same text (`verdict_line_is_stable_text`).
    pub line: String,
    /// What is wrong, short-form for the line.
    pub reasons: Vec<String>,
    /// The operator's statements, verbatim, runnable as printed — printed and never run
    /// (module header).
    pub fixes: Vec<String>,
    /// The raw reads the verdict rests on.
    pub facts: Facts,
}

/// The GUCs of the §5 query set. The first six are the primary's own answers and gate the
/// verdict; the three standby-side ones (`sync_replication_slots`, `primary_slot_name`,
/// `hot_standby_feedback`) are read where reachable (plan §5.3) and never gate a primary-side
/// verdict — a standby's setting is invisible from here, and the printed fixes name the exact
/// `ALTER SYSTEM` to run there. The last two are the managed gates (§5.6): their *presence*
/// also says which managed platform answered, and an absent restricted GUC (a role that cannot
/// see it) reads as unknown, never as a failure.
const GUCS: &[&str] = &[
    "wal_level",
    "max_replication_slots",
    "max_wal_senders",
    "max_slot_wal_keep_size",
    "synchronized_standby_slots",
    "sync_replication_slots",
    "primary_slot_name",
    "hot_standby_feedback",
    "rds.logical_replication",
    "cloudsql.logical_decoding",
];

/// What lazyview needs the slots/senders budget to hold on the primary: the named logical slot
/// plus the physical slot the standby streams through. (The slot-sync worker's sender lives on
/// the standby, where this read cannot reach; the printed fix says so.)
const NEEDED: i64 = 2;

/// The §5 `pg_settings` read: the GUCs in one round trip. `setting` is text and nullable;
/// nullable cells arrive as `None` and stay out of [`Facts::gucs`] (absent = unseen, never =
/// "answered off").
const GUC_SQL: &str = "SELECT name, setting FROM pg_catalog.pg_settings WHERE name = ANY($1)";
/// The platform probe. `aurora_version()` exists only on Aurora (AWS docs: it is *the*
/// Aurora tell, where `version()` and `server_version` render plain `PostgreSQL 16.6`), and it
/// is probed through `pg_proc` rather than called, so a self-managed server answers `false`
/// instead of raising — a diagnostic must not poison its own session, whose every statement the
/// live leg runs under `default_transaction_read_only = on` (tests/pgsrc_ha.rs).
const AURORA_SQL: &str =
    "SELECT EXISTS (SELECT 1 FROM pg_catalog.pg_proc WHERE proname = 'aurora_version')";
/// The §5 identity read. Restricted to superuser / `pg_read_all_stats` / `pg_monitor`, so its
/// failure is a recorded fact with a named grant, not an error out of a diagnostic.
const IDENTITY_SQL: &str = "SELECT system_identifier::text FROM pg_catalog.pg_control_system()";
/// The §5 publication read: one count answers both "does it exist" and "does it publish
/// anything" (plan §5.4's table-by-table coverage stays S2e's preflight subject).
const PUBLICATION_SQL: &str =
    "SELECT COUNT(*) FROM pg_catalog.pg_publication_tables WHERE pubname::text = $1";

/// The fixed statements [`readiness`] issues, all reads; the slots read is built per major by
/// [`slots_sql`]. [`read_statement_count`] is their total: what one verdict costs a primary in
/// statements, which an operator reading their own `log_statement` output can count, and which the
/// `readiness_writes_nothing` lib test pins so that adding a read is a decision rather than a slip.
const READONLY_STATEMENTS: &[&str] = &[GUC_SQL, AURORA_SQL, IDENTITY_SQL, PUBLICATION_SQL];

/// How many statements one [`readiness`] call executes: the fixed reads plus the one slots
/// query. The count is the module's own claim about itself — the runtime proof that none of them
/// writes is the live leg's, which runs every verdict on a session the server keeps read-only and
/// refuses a write on (tests/pgsrc_ha.rs), while `readiness_writes_nothing` pins the text of each
/// read and this number.
pub const fn read_statement_count() -> usize {
    READONLY_STATEMENTS.len() + 1
}

/// The §5 `pg_replication_slots` read, **gated on the major** — H2's whole trick. The named
/// slot and every slot `synchronized_standby_slots` names arrive in this one query;
/// `::text` casts on every `name`/`pg_lsn`/numeric cell are the [`super::catalog`] convention
/// (a `name = text` comparison has no operator under the extended protocol), and the promote
/// margin rides along in the same round trip (§5.5 prints it).
///
/// The gates are catalog facts, not taste: `wal_status` and `safe_wal_size` exist from 14, and
/// `failover`, `synced`, `inactive_since` and `invalidation_reason` are the 17 additions
/// (`#RELEASE-17-LOGICAL`/`#RELEASE-17-REPLICATION`). Asking a 16 for `failover` answers
/// `column "failover" does not exist` and kills the diagnostic that exists to explain 14-16 to
/// an operator — the floor (17, [`MIN_SOURCE_MAJOR`]) refuses to *stream* below it, but
/// `readiness` is also what `lazyview check` prints for an arbitrary server, and for a below-
/// floor server the honest product is `unsupported (…, names the stop path)`, which needs the
/// pre-17 column list to get that far. `pre_17_asks_no_17_columns` pins both sides.
fn slots_sql(major: u32) -> String {
    let mut cols = vec![
        "slot_name::text",
        "slot_type::text",
        "plugin::text",
        "database::text",
        "active",
        "restart_lsn::text",
        "confirmed_flush_lsn::text",
        "catalog_xmin::text",
        "safe_wal_size",
    ];
    if major >= 14 {
        cols.push("wal_status");
    }
    if major >= 17 {
        cols.extend_from_slice(&[
            "failover",
            "synced",
            "inactive_since::text",
            "invalidation_reason",
        ]);
    }
    format!(
        "SELECT {}, pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), restart_lsn)::text \
         FROM pg_catalog.pg_replication_slots WHERE slot_name::text = ANY($1) \
         ORDER BY slot_name::text",
        cols.join(", ")
    )
}

/// The one §5 query set, then [`judge`]: the failover verdict for `slot`/`publication` on a
/// server of `major`, read on an ordinary (non-walsender) session — the [`super::catalog`]
/// seam, [`GenericClient`] so a `Transaction` works for tests too.
///
/// One slot-name guard first ([`check_slot_name`], the transport's own rule): the name is bound
/// in every statement, but it also lands verbatim in the fixes an operator is told to run, and
/// a name that cannot be a slot is a caller error, not something to print advice about.
pub async fn readiness<C: GenericClient>(
    client: &C,
    slot: &str,
    publication: &str,
    major: u32,
) -> Result<Readiness> {
    check_slot_name(slot).with_context(|| format!("readiness of the replication slot `{slot}`"))?;

    let mut gucs = BTreeMap::new();
    for row in client
        .query(GUC_SQL, &[&GUCS])
        .await
        .context("reading the failover GUCs from pg_settings")?
    {
        let name: String = row
            .try_get(0)
            .context("pg_settings.name came back as something unexpected")?;
        let setting: Option<String> = row
            .try_get(1)
            .with_context(|| format!("pg_settings.setting for `{name}`"))?;
        if let Some(setting) = setting {
            gucs.insert(name, setting);
        }
    }

    let platform = detect_platform(client, &gucs).await?;

    // The §5 slots query reads the named slot and the physical slots the synchronized set
    // names — one round trip for every slot the verdict judges.
    let mut wanted: Vec<String> = vec![slot.to_string()];
    for p in gucs
        .get("synchronized_standby_slots")
        .map(|v| v.as_str())
        .unwrap_or("")
        .split(',')
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if !wanted.iter().any(|w| w == p) {
            wanted.push(p.to_string());
        }
    }
    let mut slots = Vec::new();
    for row in client
        .query(&slots_sql(major), &[&wanted])
        .await
        .with_context(|| format!("reading pg_replication_slots for {wanted:?}"))?
    {
        slots.push(read_slot(&row, major)?);
    }

    // The identity read is allowed to fail its way into the facts (privileges), and the
    // publication count cannot fail at all — a missing publication is the answer 0, not an
    // error.
    let (system_identifier, system_identifier_error) =
        match client.query_opt(IDENTITY_SQL, &[]).await {
            Ok(Some(row)) => (
                row.try_get(0)
                    .context("pg_control_system().system_identifier")?,
                None,
            ),
            Ok(None) => (
                None,
                Some("pg_control_system() answered no row".to_string()),
            ),
            Err(e) => (None, Some(format!("{e:#}"))),
        };
    let publication_tables: i64 = client
        .query_one(PUBLICATION_SQL, &[&publication])
        .await
        .with_context(|| format!("counting the tables publication `{publication}` publishes"))?
        .try_get(0)
        .context("the publication count came back as something unexpected")?;

    let facts = Facts {
        platform,
        slots,
        gucs,
        system_identifier,
        system_identifier_error,
        publication_tables,
    };
    Ok(judge(&facts, slot, publication, major))
}

/// Which platform answered, by its own server-side signals: the Aurora probe first (an Aurora
/// cluster also exposes the whole `rds.*` namespace, so the more specific signal has to win —
/// the same probe order the managed-PostgreSQL auditors converged on), then the presence of
/// each managed family's gate GUC.
async fn detect_platform<C: GenericClient>(
    client: &C,
    gucs: &BTreeMap<String, String>,
) -> Result<Platform> {
    let aurora: bool = client
        .query_one(AURORA_SQL, &[])
        .await
        .context("probing for Aurora through pg_proc")?
        .try_get(0)
        .context("the Aurora probe answered as something unexpected")?;
    Ok(if aurora {
        Platform::Aurora
    } else if gucs.contains_key("rds.logical_replication") {
        Platform::Rds
    } else if gucs.contains_key("cloudsql.logical_decoding") {
        Platform::CloudSql
    } else {
        Platform::SelfManaged
    })
}

/// One `pg_replication_slots` row, read column by column with `try_get` (never a panicking
/// `get`): a cell that is not the type this module asked its own SQL for is a loud, located
/// error. The `pg_lsn` cells pass through the one LSN codec the crate has ([`parse_cursor`]),
/// so a malformed position fails here rather than becoming a silent `0`.
///
/// The column cursor walks [`slots_sql`]'s list from the left — the nine base columns, then
/// the major-gated tail — so the same reader serves every major, and a gated column is never
/// even indexed on a major whose query never selected it (reading past a column the SQL did not
/// select is an out-of-range error, not a `None`).
fn read_slot(row: &tokio_postgres::Row, major: u32) -> Result<SlotRow> {
    let lsn = |i: usize, what: &str| -> Result<Option<u64>> {
        let cell: Option<String> = row
            .try_get(i)
            .with_context(|| format!("the slot row's {what}"))?;
        cell.as_deref().map(parse_cursor).transpose()
    };
    let text = |i: usize, what: &str| -> Result<Option<String>> {
        row.try_get(i)
            .with_context(|| format!("the slot row's {what}"))
    };
    let mut next = 9usize; // the base columns end at index 8 (`safe_wal_size`)
    let wal_status = if major >= 14 {
        let v = text(next, "wal_status")?;
        next += 1;
        v
    } else {
        None // pre-14 has no such column: absent is honest, not zero
    };
    let (failover, synced, inactive_since, invalidation_reason) = if major >= 17 {
        let failover = row
            .try_get::<_, Option<bool>>(next)
            .context("the slot row's `failover` is not a boolean")?;
        next += 1;
        let synced = row
            .try_get::<_, Option<bool>>(next)
            .context("the slot row's `synced` is not a boolean")?;
        next += 1;
        let inactive_since = text(next, "inactive_since")?;
        next += 1;
        let invalidation_reason = text(next, "invalidation_reason")?;
        next += 1;
        (failover, synced, inactive_since, invalidation_reason)
    } else {
        // Below the floor the query was not allowed to ask for them: absent, never guessed.
        (None, None, None, None)
    };
    Ok(SlotRow {
        name: row
            .try_get(0)
            .context("the slot row's `slot_name` is not text")?,
        slot_type: row
            .try_get(1)
            .context("the slot row's `slot_type` is not text")?,
        plugin: text(2, "plugin")?,
        database: text(3, "database")?,
        active: row
            .try_get(4)
            .context("the slot row's `active` is not a boolean")?,
        restart_lsn: lsn(5, "restart_lsn")?,
        confirmed_flush_lsn: lsn(6, "confirmed_flush_lsn")?,
        catalog_xmin: text(7, "catalog_xmin")?,
        safe_wal_size: row
            .try_get(8)
            .context("the slot row's `safe_wal_size` is not an integer")?,
        wal_status,
        failover,
        synced,
        invalidation_reason,
        inactive_since,
        promote_margin: text(next, "promote margin")?,
    })
}

/// The verdict itself: the §5 checklist as data over [`Facts`]. Pure and total — the fixture
/// tests hand it rows shaped like majors no local server can show, and the line it builds is
/// byte-stable for identical facts (`verdict_line_is_stable_text`).
///
/// Check order is code order and code order is the line's order: the recipe's own headline
/// first (the failover flag, §5.2's "headline finding"), then the synchronized set, WAL
/// availability, then the server-wide gates.
pub fn judge(facts: &Facts, slot: &str, publication: &str, major: u32) -> Readiness {
    let mut reasons: Vec<String> = Vec::new();
    let mut fixes: Vec<String> = Vec::new();

    // §5.5's unsupported arms decide alone: below the floor the very columns the recipe reads
    // do not exist, and Cloud SQL's standby is unverified, so plan §2 rules it as pre-17. The
    // line must name the stop path (plan §3.5: a clean stop, or H3's bounded resync — never
    // "recreate and continue", which silently skips the gap).
    let stop = "treat every promote as a gap: stop cleanly before it (H3's `fail` policy) and \
                resync the affected tables from a fresh snapshot — recreating the slot on the \
                new primary starts at that primary's current point and silently skips every \
                commit between the saved cursor and the promote";
    if major < MIN_SOURCE_MAJOR {
        let who = format!(
            "major {major}: the failover slot option and the slot-sync pair exist only from 17 \
             ({MIN_SOURCE_MAJOR} is the source floor)"
        );
        return unsupported(who, stop, facts);
    }
    if facts.platform == Platform::CloudSql {
        let who = "Cloud SQL: the HA standby is not user-reachable and its 17 slot-sync \
                   exposure is unverified (V-GCP-1): treated as pre-17 until the cloud lane \
                   proves otherwise"
            .to_string();
        return unsupported(who, stop, facts);
    }

    let named = facts.logical(slot);
    match facts.platform {
        // Aurora (plan §2/§5.6): the slot lives with the cluster's shared storage, so a writer
        // failover normally preserves a USABLE slot, and the recipe's GUC pair is not even a
        // modifiable parameter there. What Aurora cannot survive is an invalidated slot — the
        // WAL past the retention horizon is gone, and a slot recreated on the promoted writer
        // starts at the current point: the unsupported case the acceptance names.
        Platform::Aurora => {
            let Some(named) = named else {
                reasons.push(format!("the named slot `{slot}` is not on this server"));
                fixes.push(create_fix(slot));
                fixes.push(aurora_note());
                return degraded(reasons, fixes, facts);
            };
            if unusable(named) {
                let who = format!(
                    "Amazon Aurora: slot `{slot}` is unusable ({}) — a shared-storage cluster \
                     preserves a slot, not WAL the cluster has stopped retaining",
                    invalidation(named)
                );
                let mut r = unsupported(who, stop, facts);
                r.fixes.push(recreate_fix(slot, &invalidation(named)));
                r.fixes.push(aurora_note());
                return r;
            }
            wal_status_checks(facts, named, &mut reasons, &mut fixes);
            managed_gate(facts, &mut reasons, &mut fixes, true);
            fixes.push(aurora_note());
        }
        // Self-managed and RDS: the whole §2 recipe is the operator's to satisfy, and every
        // piece of it is fixable by the operator with statements printed verbatim.
        Platform::SelfManaged | Platform::Rds => {
            let Some(named) = named else {
                reasons.push(format!("the named slot `{slot}` is not on this server"));
                fixes.push(create_fix(slot));
                fixes.push(recipe_fix());
                standby_fixes(&mut fixes);
                return degraded(reasons, fixes, facts);
            };
            if named.slot_type != "logical" || named.plugin.as_deref() != Some("pgoutput") {
                reasons.push(format!("`{slot}` is not a logical pgoutput slot"));
                fixes.push(recreate_fix(slot, "wrong kind or plugin"));
            }
            if unusable(named) {
                reasons.push(format!(
                    "slot `{slot}` is unusable ({})",
                    invalidation(named)
                ));
                fixes.push(recreate_fix(slot, &invalidation(named)));
            }
            if named.failover != Some(true) {
                reasons.push(format!("slot `{slot}` is not failover-ready"));
                // The protocol command's own spelling (the view cannot be written), plus the
                // SQL function for the operator who would rather recreate. Both real, and the
                // live case executes the second one to flip this verdict.
                fixes.push(failover_fix(slot));
                fixes.push(create_fix(slot));
            }
            let wanted = facts.synchronized_slots();
            if wanted.is_empty() {
                reasons.push(
                    "synchronized_standby_slots is empty: the standby will not have the slot \
                     when it is promoted"
                        .to_string(),
                );
                fixes.push(recipe_fix());
                standby_fixes(&mut fixes);
            } else {
                for p in &wanted {
                    if facts.physical(p).is_none() {
                        reasons.push(format!(
                            "the physical slot `{p}` named by synchronized_standby_slots is \
                             absent"
                        ));
                        fixes.push(physical_fix(p));
                    }
                }
                standby_fixes(&mut fixes);
            }
            // The synced fact, recorded never gated (module header, docs 17 §52.19): printed so
            // the operator knows what still has to be confirmed on the standby.
            fixes.push(synced_note());
            wal_status_checks(facts, named, &mut reasons, &mut fixes);
            managed_gate(facts, &mut reasons, &mut fixes, false);
        }
        Platform::CloudSql => unreachable!("decided above as unsupported"),
    }

    // Server-wide gates every platform owes (the two `return`s above already decided theirs).
    if facts.guc("wal_level").is_some_and(|v| v != "logical") {
        reasons.push("wal_level is not logical".to_string());
        fixes.push(
            "ALTER SYSTEM SET wal_level = 'logical'; then restart the server (a reload is not \
             enough: wal_level is a postmaster setting)"
                .to_string(),
        );
    }
    for guc in ["max_replication_slots", "max_wal_senders"] {
        if facts
            .guc(guc)
            .is_some_and(|v| v.parse::<i64>().is_ok_and(|n| n < NEEDED))
        {
            reasons.push(format!("{guc} cannot hold what lazyview needs"));
            fixes.push(format!(
                "ALTER SYSTEM SET {guc} = {NEEDED} (the named logical slot plus the physical \
                 slot the standby streams through); then restart"
            ));
        }
    }
    if facts
        .guc("max_slot_wal_keep_size")
        .is_some_and(|v| v != "-1")
    {
        // §5.1: printed, never assumed — a cap turns a slow consumer into an invalidated slot,
        // the failover-relevant failure.
        fixes.push(
            "max_slot_wal_keep_size is set: a cap turns a lagging consumer into an invalidated \
             slot (docs 17 §26.2.6) — keep it large enough for the longest planned outage, or -1"
                .to_string(),
        );
    }
    if facts.publication_tables == 0 {
        reasons.push(format!(
            "publication `{publication}` does not exist or publishes no table"
        ));
        fixes.push(format!(
            "CREATE PUBLICATION {} FOR TABLE … — lazyview streams only the tables the \
             publication publishes",
            quoted(publication)
        ));
    }
    if facts.system_identifier_error.is_some() {
        reasons.push("system_identifier is unreadable from this role".to_string());
        fixes.push(
            "grant the connecting role pg_read_all_stats (or pg_monitor): H3's resume guard \
             compares system_identifier from pg_catalog.pg_control_system(), and this session \
             cannot read it"
                .to_string(),
        );
    }

    if reasons.is_empty() {
        Readiness {
            verdict: Verdict::Ready,
            line: "failover: ready".to_string(),
            reasons,
            fixes,
            facts: facts.clone(),
        }
    } else {
        degraded(reasons, fixes, facts)
    }
}

/// The one line a stream connect logs about failover: `ready` at INFO, `degraded` at ERROR with its
/// fixes, `unsupported` at WARN with its stop path, and a verdict that could not be read at WARN.
/// A line, never a stop: the stream goes on whatever it says.
pub fn log_at_connect(answer: &Result<Readiness>, slot: &str) {
    match answer {
        Ok(r) => match r.verdict {
            Verdict::Ready => info!(slot, "{}", r.line),
            Verdict::Degraded => error!(slot, "{}; fixes: {}", r.line, r.fixes.join(" | ")),
            Verdict::Unsupported => warn!(slot, "{}", r.line),
        },
        Err(e) => warn!(
            slot,
            "failover: not judged (the readiness reads failed: {e:#})"
        ),
    }
}

fn unsupported(who: String, stop: &str, facts: &Facts) -> Readiness {
    Readiness {
        verdict: Verdict::Unsupported,
        line: format!("failover: unsupported ({who}; stop path: {stop})"),
        reasons: vec![who],
        fixes: vec![format!("stop path: {stop}")],
        facts: facts.clone(),
    }
}

fn degraded(reasons: Vec<String>, fixes: Vec<String>, facts: &Facts) -> Readiness {
    Readiness {
        verdict: Verdict::Degraded,
        line: format!("failover: degraded ({})", reasons.join("; ")),
        reasons,
        fixes,
        facts: facts.clone(),
    }
}

/// A row the server itself says is done for: an invalidation reason (17+), or `lost` WAL (the
/// 14+ shape of the same fact, and what a pre-17 row can show at all).
fn unusable(row: &SlotRow) -> bool {
    row.invalidation_reason.is_some() || row.wal_status.as_deref() == Some("lost")
}

fn invalidation(row: &SlotRow) -> String {
    row.invalidation_reason
        .clone()
        .or_else(|| row.wal_status.clone())
        .unwrap_or_else(|| "unusable".to_string())
}

/// §5.2/§5.3's WAL availability over the rows the verdict reads: `reserved`/`extended` pass,
/// `unreserved` is a warning the operator must see (it can return, and a promote is exactly the
/// outage that makes it not return), null passes with the note that no restart point exists yet.
fn wal_status_checks(
    facts: &Facts,
    named: &SlotRow,
    reasons: &mut Vec<String>,
    fixes: &mut Vec<String>,
) {
    let mut bad = Vec::new();
    for row in std::iter::once(named).chain(
        facts
            .synchronized_slots()
            .into_iter()
            .filter_map(|p| facts.physical(p)),
    ) {
        if let Some(status) = row.wal_status.as_deref() {
            if status != "reserved" && status != "extended" && !unusable(row) {
                bad.push(format!("the WAL `{}` claims is `{status}`", row.name));
            }
        }
    }
    if !bad.is_empty() {
        reasons.extend(bad);
        fixes.push(
            "the WAL a slot claims is not guaranteed: keep max_slot_wal_keep_size = -1 (or a \
             cap above what the longest planned outage writes) — a promote cannot replay WAL \
             the primary has already removed"
                .to_string(),
        );
    }
}

/// A name as it has to appear in a statement an operator copy-pastes: a quoted PostgreSQL
/// identifier, an embedded `"` doubled (the server's own rule for a quoted identifier, docs 4.1.3).
/// The reads of this module bind every name as a parameter, so they are safe whatever the name
/// holds; a *printed* fix is a different thing — an operator runs it, and an unquoted
/// `Lv Items "Pub"` is not the publication the operator configured (a syntax error at best, and at
/// worse it parses and names something else, or takes the rest of the line with it). The slot name
/// needs no such helper because [`check_slot_name`] refuses, at the entry of [`readiness`], every
/// name an unquoted identifier could not be; a publication name is free-form by design (`CREATE
/// PUBLICATION "Any Name"` is legal PostgreSQL), so the printing quotes rather than refusing. One
/// call per printed fix, per verdict, next to the `format!` that already allocated.
fn quoted(name: &str) -> String {
    format!("\"{}\"", name.replace('"', "\"\""))
}

/// The named create statement the operator (or the managed console's DBA) runs — the same SQL
/// [`super::slot::Slot::create`] runs, spelled for a session that is not lazyview's. `failover`
/// is bound by name for the reason slot.rs states: positional it is the 5th parameter, and a
/// positional `…, false, true` would set `two_phase` and silently drop the HA flag.
fn create_fix(slot: &str) -> String {
    format!(
        "on the primary: SELECT pg_create_logical_replication_slot('{slot}', 'pgoutput', \
         temporary => false, failover => true)"
    )
}

fn recreate_fix(slot: &str, why: &str) -> String {
    format!(
        "the slot is past use ({why}): on the primary SELECT pg_drop_replication_slot('{slot}'); \
         then {}",
        create_fix(slot)
    )
}

/// The physical half of the recipe. No `failover` option is asked for: physical slots always
/// report `failover = false` (docs 17 §52.19), and the function's real parameters are
/// `(slot_name, temporary, restart_lsn)`.
fn physical_fix(name: &str) -> String {
    format!(
        "on the primary: SELECT pg_create_physical_replication_slot('{name}') — the standby \
         streams through it; the failover flag is not a physical-slot option (docs 17 §52.19)"
    )
}

/// The slot-sync pair (§2's 17+ row), exactly the statements with their reload, split by the
/// server each one runs on: `synchronized_standby_slots` is the primary's own, and the
/// printed value names where it comes from because lazyview cannot know the standby's slot name.
fn recipe_fix() -> String {
    "the slot-sync pair: on the standby ALTER SYSTEM SET sync_replication_slots = 'on'; on the \
     primary ALTER SYSTEM SET synchronized_standby_slots = '<the physical slot the standby \
     streams through>'; SELECT pg_reload_conf() on both (both GUCs are sighup: no restart)"
        .to_string()
}

/// The standby-side settings §2 lists as required for slot sync to work at all — printed, never
/// read, because this session reaches the primary (plan §5.3: "checked where reachable").
fn standby_fixes(fixes: &mut Vec<String>) {
    fixes.push(
        "on the standby: ALTER SYSTEM SET primary_slot_name = '<the physical slot on the \
         primary>'; ALTER SYSTEM SET hot_standby_feedback = 'on'; and its primary_conninfo must \
         name dbname (the slot-sync worker ignores a conninfo without one)"
            .to_string(),
    );
}

fn synced_note() -> String {
    "synced is recorded, not gated: the column has no meaning on the primary (docs 17 §52.19) — \
     run this check on the standby to see the copy the promotion will have"
        .to_string()
}

fn aurora_note() -> String {
    "Amazon Aurora keeps the slot with the cluster's shared storage, so a writer failover \
     normally preserves a usable slot; sync_replication_slots and synchronized_standby_slots \
     are not modifiable parameters there (AWS docs), so this verdict does not gate on them"
        .to_string()
}

/// §5.6's managed gate: the engine-level logical-replication switch, off means the server
/// refuses to decode at all. The statement names the parameter group (a reboot applies it — it
/// is static), which is the only place it can be set: lazyview never writes, and there is no
/// SQL for a parameter group anyway.
fn managed_gate(facts: &Facts, reasons: &mut Vec<String>, fixes: &mut Vec<String>, aurora: bool) {
    if (facts.platform == Platform::Rds || aurora)
        && facts
            .guc("rds.logical_replication")
            .is_some_and(|v| v != "on")
    {
        reasons.push("the managed gate rds.logical_replication is not on".to_string());
        fixes.push(format!(
            "set rds.logical_replication = 1 in the {} parameter group — static: a reboot \
                 applies it",
            if aurora { "cluster" } else { "DB" }
        ));
    }
    if facts
        .guc("cloudsql.logical_decoding")
        .is_some_and(|v| v != "on")
    {
        reasons.push("the managed gate cloudsql.logical_decoding is not on".to_string());
        fixes.push(
            "set cloudsql.logical_decoding = on among the instance's database flags, together \
             with wal_level=logical"
                .to_string(),
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The fixture slot and publication: neutral names, as every test in this repo uses.
    const SLOT: &str = "lv_items_eu_1";
    const PUB: &str = "lv_items_pub";
    const PHYS: &str = "lvsrc_physical";

    fn logical_row(failover: Option<bool>) -> SlotRow {
        SlotRow {
            name: SLOT.to_string(),
            slot_type: "logical".to_string(),
            plugin: Some("pgoutput".to_string()),
            database: Some("lvtest".to_string()),
            active: false,
            restart_lsn: Some(0x0500),
            confirmed_flush_lsn: Some(0x0400),
            catalog_xmin: Some("700".to_string()),
            wal_status: Some("reserved".to_string()),
            safe_wal_size: None,
            failover,
            synced: Some(true),
            invalidation_reason: None,
            inactive_since: Some("2026-12-01 10:00:00+00".to_string()),
            promote_margin: Some("10240".to_string()),
        }
    }

    fn physical_row() -> SlotRow {
        SlotRow {
            name: PHYS.to_string(),
            slot_type: "physical".to_string(),
            plugin: None,
            database: None,
            active: false,
            restart_lsn: Some(0x0500),
            confirmed_flush_lsn: None,
            catalog_xmin: None,
            wal_status: Some("reserved".to_string()),
            safe_wal_size: None,
            // Physical slots always read failover = false (docs 17 §52.19): the judge must
            // never gate on it, and the fixture proves the shape the server really has.
            failover: Some(false),
            synced: Some(false),
            invalidation_reason: None,
            inactive_since: None,
            promote_margin: Some("10240".to_string()),
        }
    }

    /// The fully-configured self-managed 17+ primary from plan §2's recipe: everything the
    /// verdict can ask is satisfied.
    fn ready_facts() -> Facts {
        let mut gucs = BTreeMap::new();
        for (k, v) in [
            ("wal_level", "logical"),
            ("max_replication_slots", "10"),
            ("max_wal_senders", "10"),
            ("max_slot_wal_keep_size", "-1"),
            ("synchronized_standby_slots", PHYS),
            ("sync_replication_slots", "on"),
            ("primary_slot_name", PHYS),
            ("hot_standby_feedback", "on"),
        ] {
            gucs.insert(k.to_string(), v.to_string());
        }
        Facts {
            platform: Platform::SelfManaged,
            slots: vec![physical_row(), logical_row(Some(true))],
            gucs,
            system_identifier: Some("7234567890123456789".to_string()),
            system_identifier_error: None,
            publication_tables: 1,
        }
    }

    fn judge_ready(f: &Facts) -> Readiness {
        judge(f, SLOT, PUB, 18)
    }

    /// The headline finding of §5.2: the operator's configured slot without the flag is
    /// degraded, and the fix lazyview prints is the protocol command for the existing slot
    /// plus the recreate through the SQL function — never a write to the view.
    #[test]
    fn verdict_degraded_when_not_failover() {
        let mut f = ready_facts();
        f.slots = vec![physical_row(), logical_row(Some(false))];
        let r = judge_ready(&f);
        assert_eq!(r.verdict, Verdict::Degraded);
        assert!(
            r.reasons
                .iter()
                .any(|x| x.contains(SLOT) && x.contains("not failover-ready")),
            "{:?}",
            r.reasons
        );
        assert!(r
            .line
            .starts_with("failover: degraded (slot `lv_items_eu_1` is not failover-ready"));
        let fixes = r.fixes.join("\n");
        assert!(
            fixes.contains(&format!("ALTER_REPLICATION_SLOT {SLOT} (FAILOVER true)")),
            "{fixes}"
        );
        assert!(fixes.contains("on a replication connection"), "{fixes}");
        assert!(
            fixes.contains(&format!(
                "pg_create_logical_replication_slot('{SLOT}', 'pgoutput', temporary => false, \
                 failover => true)"
            )),
            "{fixes}"
        );
        // The fold slot.rs pins: `pg_replication_slots` is a view, so no fix may ever name a
        // write through it.
        assert!(!fixes.contains("UPDATE pg_replication_slots"), "{fixes}");
    }

    /// Ready needs the configuration, not a wish: the `failover` flag, and the §2 GUC/physical
    /// set — drop any of them and the verdict says what and prints the exact `ALTER SYSTEM`
    /// statements. `synced` is the fixture's to prove recorded-not-gated: the primary renders it
    /// false even for a perfect configuration (docs 17 §52.19), and a healthy primary must
    /// still read ready.
    #[test]
    fn verdict_ready_needs_synced_and_gucs() {
        let r = judge_ready(&ready_facts());
        assert_eq!(r.verdict, Verdict::Ready);
        assert_eq!(r.line, "failover: ready");

        // The GUC pair: empty `synchronized_standby_slots` is degraded, and the fix names the
        // exact ALTER SYSTEM SET statements (primary and standby sides).
        let mut f = ready_facts();
        f.gucs
            .insert("synchronized_standby_slots".to_string(), "".to_string());
        let r = judge_ready(&f);
        assert_eq!(r.verdict, Verdict::Degraded);
        assert!(
            r.reasons
                .iter()
                .any(|x| x.contains("synchronized_standby_slots")),
            "{:?}",
            r.reasons
        );
        let fixes = r.fixes.join("\n");
        assert!(
            fixes.contains("ALTER SYSTEM SET sync_replication_slots = 'on'"),
            "{fixes}"
        );
        assert!(
            fixes.contains("ALTER SYSTEM SET synchronized_standby_slots = '<the physical slot the standby streams through>'"),
            "{fixes}"
        );
        assert!(
            fixes.contains("ALTER SYSTEM SET primary_slot_name")
                && fixes.contains("hot_standby_feedback"),
            "the standby side, printed because the primary cannot see it: {fixes}"
        );

        // The physical slot the GUC names must exist…
        let mut f = ready_facts();
        f.slots.retain(|r| r.slot_type != "physical");
        let r = judge_ready(&f);
        assert_eq!(r.verdict, Verdict::Degraded);
        assert!(
            r.reasons
                .iter()
                .any(|x| x.contains(PHYS) && x.contains("absent")),
            "{:?}",
            r.reasons
        );
        assert!(
            r.fixes
                .iter()
                .any(|x| x.contains(&format!("pg_create_physical_replication_slot('{PHYS}')"))),
            "{:?}",
            r.fixes
        );

        // …and `synced` never gates: the primary's own rendering is false even when the standby
        // has the copy (and true would be a leftover from a promoted standby). Both shapes of
        // a healthy configuration read ready.
        for synced in [Some(false), Some(true), None] {
            let mut f = ready_facts();
            for row in &mut f.slots {
                row.synced = synced;
            }
            assert_eq!(judge_ready(&f).verdict, Verdict::Ready, "synced={synced:?}");
        }
    }

    /// The column list is the H2 trick: below 17 the server has no `failover`/`synced`/
    /// `inactive_since`/`invalidation_reason` columns, and asking kills the diagnostic (§5.5
    /// still owes that operator an `unsupported` line with a stop path). Above it, everything
    /// the verdict reads must be in the one query. The floor's majors are 17/18 — the pre-17
    /// arms are what `lazyview check` runs against a server the floor refuses to stream.
    #[test]
    fn pre_17_asks_no_17_columns() {
        for major in [14u32, 15, 16] {
            let sql = slots_sql(major);
            for banned in [
                "failover",
                "synced",
                "inactive_since",
                "invalidation_reason",
            ] {
                assert!(
                    !sql.contains(banned),
                    "major {major} asked for the 17-only column `{banned}`: {sql}"
                );
            }
            assert!(sql.contains("wal_status"), "14+ WAL availability: {sql}");
            assert!(sql.contains("safe_wal_size"), "14+ headroom: {sql}");
            // And the pre-17 verdict is the honest one: unsupported, with the stop path named.
            let r = judge(&ready_facts(), SLOT, PUB, major);
            assert_eq!(r.verdict, Verdict::Unsupported, "major {major}");
            assert!(
                r.line.starts_with("failover: unsupported (major") && r.line.contains("stop path"),
                "{}",
                r.line
            );
        }
        for major in [17u32, 18, 19] {
            let sql = slots_sql(major);
            for needed in [
                "failover",
                "synced",
                "inactive_since::text",
                "invalidation_reason",
                "wal_status",
                "pg_catalog.pg_wal_lsn_diff(pg_catalog.pg_current_wal_lsn(), restart_lsn)::text",
            ] {
                assert!(
                    sql.contains(needed),
                    "major {major} must ask `{needed}`: {sql}"
                );
            }
        }
    }

    /// The managed arm the acceptance names (plan §5.6): on Aurora an invalidated slot is the
    /// unsupported case — shared storage preserves the slot, not WAL the cluster stopped
    /// retaining — and its line still names the stop path. The healthy Aurora shapes show why
    /// the GUC pair is NOT asked there: `sync_replication_slots` is not a modifiable parameter.
    #[test]
    fn aurora_invalidated_is_unsupported() {
        let mut f = ready_facts();
        f.platform = Platform::Aurora;
        let mut row = logical_row(Some(true));
        row.invalidation_reason = Some("wal_removed".to_string());
        row.wal_status = Some("lost".to_string());
        f.slots = vec![row];
        let r = judge(&f, SLOT, PUB, 17);
        assert_eq!(r.verdict, Verdict::Unsupported);
        assert!(r.line.contains("unsupported"), "{}", r.line);
        assert!(r.line.contains("Amazon Aurora"), "{}", r.line);
        assert!(r.line.contains("wal_removed"), "{}", r.line);
        assert!(r.line.contains("stop"), "{}", r.line);
        assert!(
            r.fixes
                .iter()
                .any(|x| x.contains("pg_drop_replication_slot")),
            "{:?}",
            r.fixes
        );

        // The same facts on a self-managed server are degraded, not unsupported: there the
        // operator CAN make a new slot (and is told it starts at the current point).
        let mut f = ready_facts();
        let mut row = logical_row(Some(true));
        row.invalidation_reason = Some("wal_removed".to_string());
        row.wal_status = Some("lost".to_string());
        f.slots = vec![physical_row(), row];
        assert_eq!(judge(&f, SLOT, PUB, 17).verdict, Verdict::Degraded);

        // A healthy Aurora slot reads ready without the GUC pair, and without the failover
        // flag (§2: the storage preserves the slot), and the verdict says why it asked none.
        let mut f = ready_facts();
        f.platform = Platform::Aurora;
        f.slots = vec![logical_row(Some(false))];
        for g in [
            "synchronized_standby_slots",
            "sync_replication_slots",
            "primary_slot_name",
            "hot_standby_feedback",
        ] {
            f.gucs.remove(g);
        }
        let r = judge(&f, SLOT, PUB, 17);
        assert_eq!(r.verdict, Verdict::Ready, "{}", r.line);
        assert!(
            r.fixes
                .iter()
                .any(|x| x.contains("shared storage") && x.contains("not modifiable")),
            "{:?}",
            r.fixes
        );
    }

    /// The line is the operator's grep and the §6 tests' prediction, so it must be a pure
    /// function of the facts: same fixture in, byte-identical line out, and the pinned shapes
    /// below are the exact text CI's assertions will match.
    #[test]
    fn verdict_line_is_stable_text() {
        let a = judge_ready(&ready_facts());
        let b = judge_ready(&ready_facts());
        assert_eq!(a.line, b.line);
        assert_eq!(a.line, "failover: ready");

        let mut degraded = ready_facts();
        degraded.slots = vec![physical_row(), logical_row(Some(false))];
        let r1 = judge_ready(&degraded);
        let r2 = judge_ready(&degraded);
        assert_eq!(r1.line, r2.line, "same facts, same bytes");
        assert_eq!(
            r1.line,
            "failover: degraded (slot `lv_items_eu_1` is not failover-ready)"
        );

        let unsupported = judge(&ready_facts(), SLOT, PUB, 16);
        assert_eq!(unsupported.line, judge(&ready_facts(), SLOT, PUB, 16).line);
        assert!(
            unsupported
                .line
                .starts_with("failover: unsupported (major 16: the failover slot option"),
            "{}",
            unsupported.line
        );
    }

    /// The no-new-writes rule as a machine check: every statement this module can put on the
    /// wire is a read — every fixed statement and every per-major column list starts with
    /// `SELECT` and carries no write keyword, and no printed fix ever names a write through the
    /// `pg_replication_slots` view (it is a view; the fold in slot.rs states it, and the same
    /// lie is not allowed to be reborn in the verdict text). This is the text check; the live leg
    /// is the runtime one, and it does not count anything either: every verdict runs on a session
    /// the server keeps read-only and refuses a write on, so a write `readiness` ever grew would
    /// fail the call itself (tests/pgsrc_ha.rs's `read_only_proof`).
    #[test]
    fn readiness_writes_nothing() {
        let write_keywords = [
            "UPDATE ",
            "DELETE ",
            "INSERT ",
            "ALTER ",
            "CREATE ",
            "DROP ",
            "TRUNCATE ",
            "GRANT ",
            "REVOKE ",
            "COPY ",
            "CALL ",
            "MERGE ",
            " SET ",
            "VACUUM ",
            "ANALYZE ",
            "REINDEX ",
            "COMMENT ",
            "LOCK ",
            "pg_create_",
            "pg_drop_",
            "pg_switch_",
        ];
        let mut all: Vec<String> = READONLY_STATEMENTS.iter().map(|s| s.to_string()).collect();
        for major in 11..=19 {
            all.push(slots_sql(major));
        }
        for sql in &all {
            let up = sql.to_uppercase();
            assert!(up.starts_with("SELECT"), "{sql}");
            for kw in write_keywords {
                assert!(!up.contains(kw), "`{kw}` in a read: {sql}");
            }
        }
        assert_eq!(
            read_statement_count(),
            5,
            "one verdict is five reads on the primary; growing that is a decision about what \
             lazyview asks a source server, not a slip (the live leg's proof that none of them \
             writes is that every verdict answers on a session the server keeps read-only)"
        );

        // And the printed fixes stay honest about the view (every degraded shape's fixes, the
        // pre-17 line included).
        for (f, major) in [
            (ready_facts(), 18u32),
            (
                {
                    let mut f = ready_facts();
                    f.slots = vec![physical_row(), logical_row(Some(false))];
                    f
                },
                17u32,
            ),
            (ready_facts(), 14u32),
        ] {
            let r = judge(&f, SLOT, PUB, major);
            let fixes = r.fixes.join("\n");
            assert!(
                !fixes.contains("UPDATE pg_replication_slots"),
                "the view cannot be written: {fixes}"
            );
        }
    }

    /// The `CREATE PUBLICATION` fix is the one printed statement whose name the operator chose, so
    /// the name has to survive the trip through the text: quoted the way the server reads an
    /// identifier, an embedded `"` doubled. The names in every other fix of this verdict are the
    /// slot's, and those [`readiness`] guards with [`check_slot_name`] precisely because they are
    /// printed unquoted; a publication name is free-form PostgreSQL, so here the printing quotes
    /// instead of refusing. The head of the fix is asserted as a whole rather than searched in,
    /// because the bug this pins is a name sitting *outside* the quotes: unquoted, a space is a
    /// syntax error and a `"` ends the identifier and lets the rest of the line go where it likes.
    /// The live leg (`tests/pgsrc_ha.rs`) runs what this prints.
    #[test]
    fn the_printed_create_publication_quotes_its_name() {
        for name in [
            "lv_items_pub",
            "Lv Items Pub",
            "lv\"quote",
            "x\"; DROP TABLE items; --",
        ] {
            let mut f = ready_facts();
            f.publication_tables = 0;
            let r = judge(&f, SLOT, name, 18);
            assert_eq!(r.verdict, Verdict::Degraded, "{name} is not there");
            let fix = r
                .fixes
                .iter()
                .find(|x| x.starts_with("CREATE PUBLICATION "))
                .expect("the missing publication prints its own create");
            let want = format!("CREATE PUBLICATION \"{}\"", name.replace('"', "\"\""));
            assert_eq!(
                fix.split(" FOR TABLE ").next().unwrap(),
                want,
                "`{name}` did not come back as one quoted identifier"
            );
        }
    }

    /// Each event one call logged: its level and its message.
    #[derive(Clone, Default)]
    struct Logged(std::sync::Arc<std::sync::Mutex<Vec<(tracing::Level, String)>>>);

    struct Message<'a>(&'a mut String);

    impl tracing::field::Visit for Message<'_> {
        fn record_debug(&mut self, f: &tracing::field::Field, v: &dyn std::fmt::Debug) {
            if f.name() == "message" {
                self.0.push_str(&format!("{v:?}"));
            }
        }
    }

    impl<S: tracing::Subscriber> tracing_subscriber::Layer<S> for Logged {
        fn on_event(
            &self,
            event: &tracing::Event<'_>,
            _ctx: tracing_subscriber::layer::Context<'_, S>,
        ) {
            let mut text = String::new();
            event.record(&mut Message(&mut text));
            self.0
                .lock()
                .unwrap()
                .push((*event.metadata().level(), text));
        }
    }

    fn logged_at_connect(answer: &Result<Readiness>) -> Vec<(tracing::Level, String)> {
        use tracing_subscriber::layer::SubscriberExt;
        let logged = Logged::default();
        let _anchor = tracing::Dispatch::new(
            tracing_subscriber::fmt::Subscriber::builder()
                .with_max_level(tracing::Level::INFO)
                .with_writer(std::io::sink)
                .finish(),
        );
        tracing::subscriber::with_default(
            tracing_subscriber::registry::Registry::default().with(logged.clone()),
            || {
                // A callsite first seen with no subscriber may have cached "never".
                tracing::callsite::rebuild_interest_cache();
                log_at_connect(answer, SLOT);
            },
        );
        let lines = logged.0.lock().unwrap().clone();
        lines
    }

    /// One line per connect, at the verdict's level: ready at INFO, degraded at ERROR with its
    /// fixes (here the stale guard a promoted node keeps), unsupported at WARN with its stop path,
    /// and a verdict that could not be read at WARN.
    #[test]
    fn connect_logs_one_readiness_line_per_verdict() {
        use tracing::Level;
        let mut stale_guard = ready_facts();
        stale_guard.slots = vec![logical_row(Some(true))];
        let mut cloud = ready_facts();
        cloud.platform = Platform::CloudSql;
        let cases: [(Result<Readiness>, Level, &[&str]); 4] = [
            (
                Ok(judge_ready(&ready_facts())),
                Level::INFO,
                &["failover: ready"],
            ),
            (
                Ok(judge_ready(&stale_guard)),
                Level::ERROR,
                &[
                    "failover: degraded (the physical slot `lvsrc_physical` named by \
                     synchronized_standby_slots is absent); fixes: ",
                    "pg_create_physical_replication_slot('lvsrc_physical')",
                ],
            ),
            (
                Ok(judge_ready(&cloud)),
                Level::WARN,
                &["failover: unsupported (Cloud SQL", "stop path: "],
            ),
            (
                Err(anyhow::anyhow!("connection reset")),
                Level::WARN,
                &["failover: not judged", "connection reset"],
            ),
        ];
        for (answer, level, needles) in &cases {
            let lines = logged_at_connect(answer);
            assert_eq!(lines.len(), 1, "one line per connect: {lines:?}");
            let (got, text) = &lines[0];
            assert_eq!(got, level, "{text}");
            for needle in *needles {
                assert!(text.contains(needle), "`{needle}` is not in: {text}");
            }
        }
    }
}
