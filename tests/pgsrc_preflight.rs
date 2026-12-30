//! PostgreSQL as a SOURCE, the connect-preflight leg (issue #57, PR S2e): the five probes against
//! the live servers CI boots for the source, on every major the floor keeps (pg17 + pg18 + pg19).
//!
//! Why this test and not only the lib tests: `src/pgsrc/preflight.rs` decides what a source must
//! look like by reading that source's catalog, and only a server can answer whether those five
//! statements are the right SQL — that `pg_settings` really answers `wal_level` and the two
//! headroom numbers, that `pg_roles` plus the `pg_auth_members` walk separates a `REPLICATION`
//! role from one that is not, that `pg_publication`'s five columns are the row kinds and the
//! partition-root switch, that `pg_publication_tables` joined to `pg_publication_rel` is what
//! "this table, whole" means, and that `pg_class.relreplident` is the letter our refusal names.
//! The lib tests pin the WORDS of every refusal; the server is what pins the READ those words
//! follow from, which is why the module's "the harness pins this later" line (Q1, `S(pg16)`
//! deferred) is discharged here instead: the CI source grid boots pg17 + pg18 + pg19.
//!
//! What runs live, in this one test:
//!
//!  * a correctly configured source passes all five probes — as a role that is NOT a superuser and
//!    does hold `REPLICATION`, so the pass is the attribute the probe accepted and not `rolsuper`
//!    (the harness's own `lv` is a superuser, which would answer every role probe);
//!  * every misconfiguration the harness can create on a live server is refused, with the ONE line
//!    and the exact statement the DBA runs: a role that may not read a slot, a publication that
//!    does not exist, one that omits a row kind (no `delete`, and no `truncate` — the last of these
//!    is the operator's own deviation, and the one that leaves a view sitting on rows the source
//!    emptied with nothing in the stream to say so), one that does not cover a planned
//!    table, one that publishes a partition tree by its root (`publish_via_partition_root`), two
//!    that publish a table only partly (a row filter, a column list), and a planned table whose
//!    `relreplident` cannot carry the key — `DEFAULT` on a table with no primary key, and `NOTHING`;
//!  * the two things only a live catalog can say about those five statements. **One publication,
//!    one table name in two schemas**: `twin` in `public` published with a row filter (then the same
//!    pair for a column list) and `twin` in this run's schema published whole — each planned table
//!    has to be answered from its OWN `pg_publication_rel` entry, the fact a `pg_class` join on
//!    `relname` alone gets wrong (a planned table is then accepted with a filter it has, or refused
//!    for one its name-twin has — the silent staleness this module exists to refuse). And a
//!    **`search_path` that shadows the catalog**: a schema of empty copies of `pg_settings`,
//!    `pg_roles`, `pg_auth_members`, `pg_publication`, `pg_publication_tables`,
//!    `pg_publication_rel`, `pg_class` and `pg_namespace`, placed AHEAD of `pg_catalog`, changes no
//!    probe's answer, because every probe names `pg_catalog`. The mechanism is reachable — this leg
//!    used to make a server answer `wal_level = replica` through exactly such a schema;
//!  * the `None` of every nullable read the five probes make, on the server that can produce it.
//!    `pg_class.relkind` and `relreplident` come from a `LEFT JOIN`, so the leg reads the identity
//!    probe's own rows for a planned table the server has no row for: both `None`, while the same
//!    call answers `r` and `f` for the table that is there (reading either as a plain `String` would
//!    have panicked the leg — the rule lv-super set on 2026-12-09 after two `tokio_postgres` panics
//!    in #667, and this is its live case). `rds.logical_replication` is `NULL` on every server that
//!    is not RDS, which the leg states as a premise of the passing case: the five probes read that
//!    `NULL` on the way to passing. What a CI source server CANNOT be is the other four `NULL`s —
//!    `wal_level` and the three headroom numbers are rows `pg_settings` always has — so those are
//!    stated here and proven in the lib tests (`a_null_answer_is_a_finding_and_never_a_panic`), and
//!    `preflight` itself never reaches the identity probe's missing table at all: a table `pg_class`
//!    has no row for is never listed by `pg_publication_tables` either, so case (17) is the refusal
//!    that comes first, and the probe's own `None` (case 16) is the drop-between-statements case that
//!    [`preflight::identity_probe`] exists to make readable.
//!  * `wal_level` is **n.a. live, and here is its reason**: every PostgreSQL service of
//!    `docker-compose.test.yml` boots `-c wal_level=logical` (`x-pg-common`), which the test asserts
//!    of the server in front of it so the premise cannot rot quietly, and `wal_level` is a postmaster
//!    setting — a real refusal would cost a restart the harness must never take. The refusal is
//!    therefore the unit test on the probe's answer, `preflight_needs_logical_wal`, which pins both
//!    platform wordings (`postgresql.conf`, and RDS's parameter group and the reboot). Faking the
//!    setting through `search_path` is no longer part of the proof: it pinned the wording against a
//!    value no server had. The PR body records the n.a. and the reason.
//!
//! Gated like every other PostgreSQL-source leg: the server comes from `LAZYVIEW_TEST_PG_DSNS`
//! (first entry) and `LAZYVIEW_TEST_REQUIRE_PG=1` (which the CI `integration-pgsrc` job always
//! sets) turns a missing server into a failure instead of a printed SKIP, with
//! `LAZYVIEW_TEST_STRICT=pgsrc_` turning this test's own SKIP red. Objects are named per run and
//! dropped before the asserts, so the server the smoke, the transport and the slot legs share
//! keeps nothing this run made.

mod common;

use std::time::Duration;

use common::pg;
use lazyview::pgsrc::preflight::{self, Planned, Report, TableProbe};
use tokio_postgres::{Client, Row};

/// The bound on every server round trip this leg makes: slack, not work — each probe is five
/// queries and each statement of the source's setup is one, once the server answers.
const SERVER_DEADLINE: Duration = Duration::from_secs(30);

/// The schema every planned table lives in, and the view that reads them: a refusal is the view's,
/// never the instance's (owner ruling 2026-12-04 #3), so one needle proves the refusal names it.
const SCHEMA: &str = "public";
const VIEW: &str = "lvpf_orders_view";

/// The row kinds a publication has to publish for a view to see every change (the DBA's spelling,
/// which is what the refusal prints).
const PUBLISH_ALL: &str = "insert,update,delete,truncate";

/// One object name this run owns: lowercase, unique (the server is shared with the smoke, the
/// transport and the slot legs of the same job), and short enough for the 63-byte limit.
fn name(kind: &str, sfx: u32) -> String {
    let n = format!("lvpf_{kind}_{sfx}");
    assert!(n.len() <= 63, "{n}");
    assert!(
        n.bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'_'),
        "{n}"
    );
    n
}

/// The same server and database, reached as another role. The harness's role is a superuser and a
/// superuser answers every role probe, so the refusals this leg proves need a role that is not one.
fn dsn_as(base: &str, role: &str, password: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("a postgres:// DSN");
    let host_and_db = rest
        .rsplit_once('@')
        .map(|(_, after)| after)
        .unwrap_or(rest);
    format!("{scheme}://{role}:{password}@{host_and_db}")
}

/// The plan of one case, in the shape the reader hands the probes: every table it streams, with
/// the view that reads it and the old row that plan answers a change of it from.
fn plan(tables: &[&str]) -> Vec<Planned> {
    plan_in(SCHEMA, tables)
}

/// The same, in another schema: the twin cases need the SAME table name in two schemas of one
/// publication, which is how the covered-table probe is made to prove it reads a table's own
/// `pg_publication_rel` entry and not a name-twin's.
fn plan_in(schema: &str, tables: &[&str]) -> Vec<Planned> {
    tables
        .iter()
        .map(|t| Planned::new(schema, t, Some(VIEW), true))
        .collect()
}

/// The quoted `"schema"."table"` the probes key their rows by — the same spelling every refusal
/// prints. Case (16) matches a probe's row back to its own plan with it.
fn quoted(schema: &str, table: &str) -> String {
    format!("\"{schema}\".\"{table}\"")
}

/// One statement, on the admin session, bounded: the source's setup and its teardown are as much
/// part of the proof as the probes are, so each is its own round trip and its own failure line.
async fn exec(admin: &Client, statement: &str) -> Result<(), String> {
    match tokio::time::timeout(SERVER_DEADLINE, admin.batch_execute(statement)).await {
        Ok(Ok(())) => Ok(()),
        // A server that refuses a setup statement IS the finding, so print what it said: this
        // crate's Error Display is the bare "db error" and keeps the server's own message, detail
        // and hint in the DbError (seen 2026-12-09: a wrong publication option cost a run whose log
        // said nothing but "db error").
        Ok(Err(e)) => Err(match e.as_db_error() {
            Some(db) => {
                let mut said = db.message().to_string();
                if let Some(detail) = db.detail() {
                    said.push_str(&format!(" — detail: {detail}"));
                }
                if let Some(hint) = db.hint() {
                    said.push_str(&format!(" — hint: {hint}"));
                }
                said
            }
            None => format!("{e}"),
        }),
        Err(_) => Err("the server did not answer within the deadline".to_string()),
    }
}

/// What the role of this run may do, as `pg_roles` answered it: the pass case has to prove it was
/// the `REPLICATION` attribute the probe accepted, and nothing else about the role.
async fn attributes(admin: &Client, role: &str) -> Option<(String, String)> {
    admin
        .query_opt(
            "SELECT rolsuper::pg_catalog.text, rolreplication::pg_catalog.text \
               FROM pg_catalog.pg_roles WHERE rolname::pg_catalog.text = $1",
            &[&role],
        )
        .await
        .expect("pg_roles is readable")
        .map(|r| {
            (
                column(&r, 0, "pg_roles.rolsuper of this run's REPLICATION role"),
                column(&r, 1, "pg_roles.rolreplication of that same role"),
            )
        })
}

/// One probe call, exactly as the reader will make it: a session as `role`, its `search_path` when
/// a case answers a probe out of this run's own schema, then [`preflight::preflight`] with the
/// publication and the plan. A refusal comes back as the one line the operator would read.
async fn probe(
    base_dsn: &str,
    role: &str,
    password: &str,
    search_path: Option<&str>,
    publication: &str,
    planned: &[Planned],
) -> Result<Report, String> {
    let client = session(base_dsn, role, password, search_path).await?;
    match tokio::time::timeout(
        SERVER_DEADLINE,
        preflight::preflight(&client, publication, planned),
    )
    .await
    {
        Ok(Ok(report)) => Ok(report),
        Ok(Err(e)) => Err(format!("{e:#}")),
        Err(_) => Err("preflight did not answer within the deadline".to_string()),
    }
}

/// The identity probe on its own, on a session as `role`: the seam for the two `pg_class` columns the
/// statement `LEFT JOIN`s, whose `None` [`preflight`] cannot be made to reach on a server that is
/// otherwise sound (its `check_publication` refuses a table `pg_class` has no row for first — see
/// [`preflight::identity_probe`]'s doc, and case (16) for the refusal that does come).
async fn probe_rows(
    base_dsn: &str,
    role: &str,
    password: &str,
    planned: &[Planned],
) -> Result<Vec<TableProbe>, String> {
    let client = session(base_dsn, role, password, None).await?;
    match tokio::time::timeout(SERVER_DEADLINE, preflight::identity_probe(&client, planned)).await {
        Ok(Ok(rows)) => Ok(rows),
        Ok(Err(e)) => Err(format!("{e:#}")),
        Err(_) => Err("the identity probe did not answer within the deadline".to_string()),
    }
}

/// The same server as `role`, with the deadline every round trip of this leg carries.
async fn session(
    base_dsn: &str,
    role: &str,
    password: &str,
    search_path: Option<&str>,
) -> Result<Client, String> {
    let dsn = dsn_as(base_dsn, role, password);
    let client = match tokio::time::timeout(SERVER_DEADLINE, pg::connect(&dsn)).await {
        Ok(Ok(c)) => c,
        Ok(Err(e)) => return Err(format!("connecting to the source as `{role}`: {e:#}")),
        Err(_) => {
            return Err(format!(
                "connecting to the source as `{role}` took the deadline"
            ));
        }
    };
    if let Some(schema) = search_path {
        // `pg_catalog` spelled SECOND: that is what lets `schema` answer an unqualified catalog
        // name, which is the whole of the wal_level leg.
        let statement = format!("SET search_path TO {schema}, pg_catalog");
        exec(&client, &statement).await?;
    }
    Ok(client)
}

/// One column of a row this leg reads for its own record, through `try_get`. The crate's rule for a
/// source row (lv-super 2026-12-09: an `Err`, never a panic) applies to the leg's own reads too, and
/// here it is what makes a wrong column answer a line that names the column and quotes what the
/// server said instead of `tokio_postgres`'s bare `error retrieving column`. A test failing IS this
/// leg's error path — there is no source to refuse and nothing to continue past — so the `Err` ends
/// the run with that message.
fn column<'a, T>(row: &'a Row, index: usize, what: &str) -> T
where
    T: tokio_postgres::types::FromSql<'a>,
{
    row.try_get(index).unwrap_or_else(|e| {
        panic!("the leg's read of {what} answered something the leg did not expect: {e}")
    })
}

/// What the run found: every case counts, so the record the PR body quotes says what was proven,
/// and every problem is collected rather than panic-ing at the first one — one red run then names
/// every case the server disagrees with, instead of one at a time.
#[derive(Default)]
struct Ledger {
    problems: Vec<String>,
    passed: usize,
    refused: usize,
    /// One nullable column of a probe's own row, read off the server and checked against what the
    /// statement promises (`rows_checked`).
    rows_checked: usize,
}

impl Ledger {
    /// A source that must pass: its report, or the problem that it did not.
    fn pass(&mut self, case: &str, got: Result<Report, String>) -> Option<Report> {
        match got {
            Ok(report) => {
                self.passed += 1;
                Some(report)
            }
            Err(text) => {
                self.problems.push(format!(
                    "{case}: a correctly configured source was refused: {text}"
                ));
                None
            }
        }
    }

    /// A refusal that must come: it must be the ONE line the ruling asks for, and carry every
    /// needle — above all the statement the DBA pastes (owner ruling 2026-12-04 #4: lazyview
    /// checks, it never creates).
    fn refusal(&mut self, case: &str, got: &Result<Report, String>, needles: &[&str]) {
        self.refusal_speaking_of(case, got, needles, &[]);
    }

    /// As [`Ledger::refusal`], and additionally that the line does NOT say any of `absent`: the
    /// twin cases prove the refusal is about the planned table and not about the name-twin another
    /// schema has, which the same words would not tell apart.
    fn refusal_speaking_of(
        &mut self,
        case: &str,
        got: &Result<Report, String>,
        needles: &[&str],
        absent: &[&str],
    ) {
        match got {
            Ok(_) => self.problems.push(format!(
                "{case}: the source was accepted; the refusal this case exists to prove never came"
            )),
            Err(text) => {
                self.refused += 1;
                if text.contains('\n') {
                    // A refusal is one line (owner ruling 2026-12-04 #3), so a refusal that arrives
                    // as a paragraph is a defect even when all its words are there.
                    self.problems
                        .push(format!("{case}: the refusal is not one line: {text:?}"));
                }
                for needle in needles {
                    if !text.contains(needle) {
                        self.problems.push(format!(
                            "{case}: the refusal does not say `{needle}`: {text}"
                        ));
                    }
                }
                for not_said in absent {
                    if text.contains(not_said) {
                        self.problems.push(format!(
                            "{case}: the refusal speaks of `{not_said}`, which is not the table \
                             the plan named: {text}"
                        ));
                    }
                }
            }
        }
    }

    /// A premise the leg rests on, read off the server rather than from a probe: the shape of the
    /// server the leg was written for. Checked, not just printed — a premise that quietly stopped
    /// holding makes the leg's claim false while the leg stays green, and the record would be
    /// worthless. (The wal_level leg's whole reason for existing is that no CI source server is
    /// `replica`; the pass cases would fail too, but with a message that says nothing about that.)
    fn premise(&mut self, what: &str, holds: bool, because: impl Into<String>) {
        if !holds {
            self.problems.push(format!("{what}: {}", because.into()));
        }
    }

    /// One nullable column of a probe's own row, read off the live server and checked against what
    /// the statement promises. This is the live half of the rule lv-super set on 2026-12-09: a
    /// `LEFT JOIN`'s missing row is a value the reader has to expect, and reading it as a non-`Option`
    /// would have panicked the leg where it should report what the server answered.
    fn read(&mut self, case: &str, column: &str, got: Option<&str>, promised: Option<&str>) {
        self.rows_checked += 1;
        if got != promised {
            self.problems.push(format!(
                "{case}: {column} answered {got:?}; the statement promises {promised:?}"
            ));
        }
    }

    /// A statement of this run's own setup or teardown: a source the harness could not build is no
    // proof, and an object left on a shared server is a leak worth naming.
    fn setup(&mut self, what: &str, statement: &str, got: Result<(), String>) {
        if let Err(e) = got {
            self.problems.push(format!("{what}: `{statement}`: {e}"));
        }
    }
}

#[tokio::test]
async fn pgsrc_preflight_probes_pass_and_refuse_on_a_real_server() {
    const TEST: &str = "pgsrc_preflight_probes_pass_and_refuse_on_a_real_server";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let server = servers[0].clone();
    let base_dsn = server.base_dsn.clone();
    let admin = pg::connect(&base_dsn)
        .await
        .expect("admin connection to the PostgreSQL source");

    let sfx = rand::random::<u32>();
    let good = name("good", sfx);
    let nodelete = name("nodelete", sfx);
    let notruncate = name("notrunc", sfx);
    let covered = name("covered", sfx);
    let uncovered = name("uncovered", sfx);
    let root = name("root", sfx);
    let leaf = name("leaf", sfx);
    let filtered = name("filtered", sfx);
    let listed = name("listed", sfx);
    let dflt = name("dflt", sfx);
    let nothing = name("nothing", sfx);
    let pub_good = name("pub_good", sfx);
    let pub_nodelete = name("pub_nodelete", sfx);
    let pub_notruncate = name("pub_notrunc", sfx);
    let pub_other = name("pub_other", sfx);
    let pub_root = name("pub_root", sfx);
    let pub_filter = name("pub_filter", sfx);
    let pub_cols = name("pub_cols", sfx);
    let pub_dflt = name("pub_dflt", sfx);
    let pub_nothing = name("pub_nothing", sfx);
    let pub_absent = name("pub_absent", sfx);
    // The planned table the server has no row for at all: nothing of this run creates it, and the two
    // cases that read it (16, 17) are the probe's `None` and the refusal that reaches it first.
    let absent = name("absent", sfx);
    let shadow = name("shadow", sfx);
    let other = name("s2", sfx);
    let twin = name("twin", sfx);
    let twin_cols = name("twincols", sfx);
    let pub_twin = name("pub_twin", sfx);
    let pub_twin_cols = name("pub_twincols", sfx);
    let role_rep = name("rep", sfx);
    let role_plain = name("plain", sfx);
    let password = format!("lvpf-{}-{}", rand::random::<u32>(), rand::random::<u32>());

    let mut ledger = Ledger::default();

    // --- the source as a DBA leaves it, and each misconfiguration beside it ---------------------
    // Every table starts at `REPLICA IDENTITY FULL` so `CREATE PUBLICATION` admits it, and the two
    // identity cases change it back afterwards: that is how a source really gets into that state,
    // and the DBA's `ALTER` is what the refusal has to print. One statement per round trip, so a
    // server that disagrees says which one.
    let setup = [
        format!("CREATE TABLE {good}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {good} REPLICA IDENTITY FULL"),
        format!("CREATE PUBLICATION {pub_good} FOR TABLE {good} WITH (publish = '{PUBLISH_ALL}')"),
        format!("CREATE TABLE {nodelete}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {nodelete} REPLICA IDENTITY FULL"),
        format!(
            "CREATE PUBLICATION {pub_nodelete} FOR TABLE {nodelete} \
             WITH (publish = 'insert,update,truncate')"
        ),
        // The `truncate` case, the operator deviation this leg's operator rule is about: every row
        // kind the publication publishes EXCEPT `truncate`. A `TRUNCATE` of that table then never
        // reaches the stream at all — the view goes stale with nothing in the stream to say so — so
        // the pre-flight refuses it rather than warn (the stream's own half of that is the live leg
        // in `tests/pgsrc_items.rs`, which reads a real TRUNCATE with and without the keyword).
        format!("CREATE TABLE {notruncate}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {notruncate} REPLICA IDENTITY FULL"),
        format!(
            "CREATE PUBLICATION {pub_notruncate} FOR TABLE {notruncate} \
             WITH (publish = 'insert,update,delete')"
        ),
        format!("CREATE TABLE {covered}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {covered} REPLICA IDENTITY FULL"),
        format!("CREATE TABLE {uncovered}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {uncovered} REPLICA IDENTITY FULL"),
        format!(
            "CREATE PUBLICATION {pub_other} FOR TABLE {covered} WITH (publish = '{PUBLISH_ALL}')"
        ),
        format!("CREATE TABLE {root}(id int, v text) PARTITION BY LIST (v)"),
        format!("CREATE TABLE {leaf} PARTITION OF {root} FOR VALUES IN ('a')"),
        format!("ALTER TABLE {leaf} REPLICA IDENTITY FULL"),
        // The option is `publish_via_partition_root`; `pubviaroot` is only the catalog column the
        // probe reads. A publication created with the column's name is a server error, which is how
        // the first live run of this test found the refusal printing the wrong word.
        format!(
            "CREATE PUBLICATION {pub_root} FOR TABLE {root} WITH (publish_via_partition_root = true)"
        ),
        format!("CREATE TABLE {filtered}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {filtered} REPLICA IDENTITY FULL"),
        format!("CREATE PUBLICATION {pub_filter} FOR TABLE {filtered} WHERE (id > 0)"),
        format!("CREATE TABLE {listed}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {listed} REPLICA IDENTITY FULL"),
        format!("CREATE PUBLICATION {pub_cols} FOR TABLE {listed} (id)"),
        format!("CREATE TABLE {dflt}(id int, v text)"),
        format!("ALTER TABLE {dflt} REPLICA IDENTITY FULL"),
        format!("CREATE PUBLICATION {pub_dflt} FOR TABLE {dflt} WITH (publish = '{PUBLISH_ALL}')"),
        format!("CREATE TABLE {nothing}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {nothing} REPLICA IDENTITY FULL"),
        format!(
            "CREATE PUBLICATION {pub_nothing} FOR TABLE {nothing} WITH (publish = '{PUBLISH_ALL}')"
        ),
        // (12)-(15) The twin pair, the case the covered-table probe exists to get right: the SAME
        // table name in two schemas of ONE publication, one entry carrying the row filter (then the
        // column list) and the other published whole. A published row resolved by its NAME alone
        // takes its flags from the other relation, and the plan cannot tell that from the wording —
        // a filter the planned table does not have is refused, and the one it does have is missed.
        format!("CREATE SCHEMA {other}"),
        format!("CREATE TABLE {twin}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {twin} REPLICA IDENTITY FULL"),
        format!("CREATE TABLE {other}.{twin}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {other}.{twin} REPLICA IDENTITY FULL"),
        format!("CREATE TABLE {twin_cols}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {twin_cols} REPLICA IDENTITY FULL"),
        format!("CREATE TABLE {other}.{twin_cols}(id int PRIMARY KEY, v text)"),
        format!("ALTER TABLE {other}.{twin_cols} REPLICA IDENTITY FULL"),
        format!(
            "CREATE PUBLICATION {pub_twin} FOR TABLE {twin} WHERE (id > 0), \
             TABLE {other}.{twin} WITH (publish = '{PUBLISH_ALL}')"
        ),
        format!(
            "CREATE PUBLICATION {pub_twin_cols} FOR TABLE {twin_cols} (id), \
             TABLE {other}.{twin_cols} WITH (publish = '{PUBLISH_ALL}')"
        ),
        format!("ALTER TABLE {dflt} REPLICA IDENTITY DEFAULT"),
        format!("ALTER TABLE {nothing} REPLICA IDENTITY NOTHING"),
        format!("CREATE ROLE {role_rep} WITH LOGIN REPLICATION PASSWORD '{password}'"),
        format!("CREATE ROLE {role_plain} WITH LOGIN PASSWORD '{password}'"),
        // The search_path leg's prop: a schema that will shadow every catalog object the probes
        // read. Its one view comes after this list, and its grants after that view.
        format!("CREATE SCHEMA {shadow}"),
    ];
    for statement in &setup {
        let got = exec(&admin, statement).await;
        ledger.setup("the source's setup", statement, got);
    }

    // The search_path leg's prop, one empty copy per catalog object the five probes read. Placed
    // FIRST in the probe session's `search_path`, an unqualified read of any of them answers nothing
    // at all, and the probe that read it that way would refuse a source that is configured correctly
    // — which is what makes case (11) a proof rather than a formality. The probes name `pg_catalog`,
    // so these are never consulted; the grants are what keeps a regression answering "no rows" (the
    // flip this case is about) rather than a permission error.
    for catalog_object in [
        "pg_settings",
        "pg_roles",
        "pg_auth_members",
        "pg_publication",
        "pg_publication_tables",
        "pg_publication_rel",
        "pg_class",
        "pg_namespace",
    ] {
        let statement = format!(
            "CREATE VIEW {shadow}.{catalog_object} AS SELECT * FROM \
             pg_catalog.{catalog_object} WHERE false"
        );
        let got = exec(&admin, &statement).await;
        ledger.setup("the search_path shadow", &statement, got);
    }
    for statement in [
        format!("GRANT USAGE ON SCHEMA {shadow} TO PUBLIC"),
        format!("GRANT SELECT ON ALL TABLES IN SCHEMA {shadow} TO PUBLIC"),
    ] {
        let got = exec(&admin, &statement).await;
        ledger.setup("the search_path shadow's grants", &statement, got);
    }

    // What the server itself says, read on the admin session: the premise of the wal_level half (no
    // CI source server is `replica`), the numbers the headroom note is made of, and the answer the
    // settings probe's fifth column gives here (a server that is not RDS has no such setting, so the
    // probe reads SQL `NULL` out of it on every pass case — the premise that makes that the NULL path
    // and not a column the probe never looked at).
    let said = admin
        .query_one(
            "SELECT (SELECT setting FROM pg_catalog.pg_settings WHERE name = 'wal_level'), \
                    (SELECT setting FROM pg_catalog.pg_settings WHERE name = 'max_replication_slots'), \
                    (SELECT setting FROM pg_catalog.pg_settings WHERE name = 'max_wal_senders'), \
                    (SELECT setting FROM pg_catalog.pg_settings WHERE name = 'max_slot_wal_keep_size'), \
                    (SELECT setting FROM pg_catalog.pg_settings WHERE name = 'rds.logical_replication')",
            &[],
        )
        .await
        .expect("pg_settings answers the admin session");
    let real_wal_level: String = column(&said, 0, "pg_settings' `wal_level`");
    let real_slots: String = column(&said, 1, "pg_settings' `max_replication_slots`");
    let real_senders: String = column(&said, 2, "pg_settings' `max_wal_senders`");
    let real_keep_size: String = column(&said, 3, "pg_settings' `max_slot_wal_keep_size`");
    let real_rds_switch: Option<String> =
        column(&said, 4, "pg_settings' `rds.logical_replication`");
    ledger.premise(
        "the wal_level leg's premise",
        real_wal_level == "logical",
        format!(
            "this server answers `wal_level = {real_wal_level}`, not `logical`, so the leg's prop \
             is answering a question this server does not ask — every PostgreSQL service of \
             docker-compose.test.yml boots -c wal_level=logical (x-pg-common), which is why the \
             refusal is proven through the probe's own pg_settings read instead of a restart"
        ),
    );
    ledger.premise(
        "the nullable settings read's premise",
        real_rds_switch.is_none(),
        format!(
            "this server answers `rds.logical_replication = {real_rds_switch:?}`, not `NULL`, so the \
             passing case is not the NULL half of the probe's fifth column: that column is what \
             decides which of the two `wal_level` wordings a refusal prints, and the CI source \
             servers are not RDS (the RDS wording is pinned by the lib test \
             `preflight_needs_logical_wal`)"
        ),
    );
    let version: String = admin
        .query_one("SELECT pg_catalog.version()", &[])
        .await
        .map(|r| column(&r, 0, "pg_catalog.version()"))
        .unwrap_or_else(|_| "(unknown)".to_string());
    let rep_attributes = attributes(&admin, &role_rep).await;
    let plain_attributes = attributes(&admin, &role_plain).await;

    // (1) The correctly configured source, as a role that is not a superuser: all five probes pass.
    let report = ledger.pass(
        "a configured source",
        probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_good,
            &plan(&[good.as_str()]),
        )
        .await,
    );
    if let Some(report) = &report {
        // The one probed flag is the server's answer read off the row the probe took: the table is
        // at `REPLICA IDENTITY FULL`. The refusal of anything below FULL is what keeps `old_image`
        // honest (the guard's note on #486), so a source that got this far is the only shape in
        // which the flag is ever `true`.
        if !report.caps.old_image {
            ledger
                .problems
                .push("a configured source answers old_image = false".to_string());
        }
        // `truncate_logged` is the family's answer to the STATEMENT question, not this publication's
        // answer to the message question: the passing publication publishes `TRUNCATE` (case (4b) is
        // the one that does not, and it is refused), yet pgoutput still sends the emptying as a
        // message of its own and never as a statement — so the engine's statement arm, the flag's
        // only reader, must not be asked to read a keyword a PostgreSQL stream never writes. The
        // live proof of the two behaviours is `tests/pgsrc_items.rs`, which reads a real `TRUNCATE`
        // through the reader with the publication's keyword and without it.
        if report.caps.truncate_logged {
            ledger.problems.push(
                "a PostgreSQL source answers truncate_logged = true: the flag asks whether a \
                 statement of the stream names TRUNCATE, and pgoutput sends the emptying as a \
                 message (PgItem::Truncate) — whether that message arrives at all is the \
                 publication's fact, settled by the pre-flight's refusal of a publication that \
                 leaves truncate out of its publish list (case (4b)), not by this flag"
                    .to_string(),
            );
        }
        // The family's fixed answers come with it: this is the one `SourceCaps` value the reader
        // holds for the life of the connection, so it is what S2f's decoder and S3d's re-check see.
        if report.caps.ddl_in_stream || report.caps.two_phase || report.caps.generated_in_image {
            ledger.problems.push(format!(
                "the report carries a family answer the decisions do not: {:?}",
                report.caps
            ));
        }
        // The headroom note is what the server printed, not a constant the module carries.
        if report.max_replication_slots != real_slots.parse().ok() {
            ledger.problems.push(format!(
                "max_replication_slots: the probe says {:?}, pg_settings says {real_slots:?}",
                report.max_replication_slots
            ));
        }
        if report.max_wal_senders != real_senders.parse().ok() {
            ledger.problems.push(format!(
                "max_wal_senders: the probe says {:?}, pg_settings says {real_senders:?}",
                report.max_wal_senders
            ));
        }
        if report.max_slot_wal_keep_size.as_deref() != Some(real_keep_size.as_str()) {
            ledger.problems.push(format!(
                "max_slot_wal_keep_size: the probe says {:?}, pg_settings says {real_keep_size:?}",
                report.max_slot_wal_keep_size
            ));
        }
    }

    // (2) A role with no right to read a slot, on an otherwise perfect source: both grants printed,
    // because on a managed source the role cannot write either of them itself.
    ledger.refusal(
        "a role without REPLICATION",
        &probe(
            &base_dsn,
            &role_plain,
            &password,
            None,
            &pub_good,
            &plan(&[good.as_str()]),
        )
        .await,
        &[
            "may not read a logical replication slot",
            "ALTER ROLE <role> REPLICATION;",
            "GRANT rds_replication TO <role>;",
        ],
    );

    // (3) A publication that is not there: the whole `CREATE PUBLICATION`, with the tables the plan
    // needs in it — lazyview creates nothing, so the DBA is the one who does.
    ledger.refusal(
        "a missing publication",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_absent,
            &plan(&[good.as_str()]),
        )
        .await,
        &[
            "does not exist on the PostgreSQL source",
            &format!("CREATE PUBLICATION \"{pub_absent}\" FOR TABLE"),
            &format!("\"{SCHEMA}\".\"{good}\";"),
        ],
    );

    // (4) A publication missing a row kind — no `delete`: the emptiest of empties, a view that never
    // hears about a deletion and says nothing (the emptiness is why this is refused, not warned).
    ledger.refusal(
        "a publication without delete",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_nodelete,
            &plan(&[nodelete.as_str()]),
        )
        .await,
        &[
            "does not publish deletions",
            &format!(
                "ALTER PUBLICATION \"{pub_nodelete}\" SET \
                 (publish = 'insert, update, delete, truncate');"
            ),
        ],
    );

    // (4b) A publication that publishes every row kind but `truncate` — the deviation an operator
    // introduces by hand (`CREATE PUBLICATION … WITH (publish = 'insert,update,delete')`). It is
    // refused with the same one line, naming THIS publication and the `ALTER PUBLICATION` that adds
    // the keyword, because a `TRUNCATE` of a table it publishes never arrives: the view of that
    // table stays full of rows the source emptied and reports itself fresh while it does (what
    // arrives and what does not is the live leg in `tests/pgsrc_items.rs`).
    ledger.refusal(
        "a publication without truncate",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_notruncate,
            &plan(&[notruncate.as_str()]),
        )
        .await,
        &[
            "does not publish truncations",
            &pub_notruncate,
            &format!(
                "ALTER PUBLICATION \"{pub_notruncate}\" SET \
                 (publish = 'insert, update, delete, truncate');"
            ),
        ],
    );

    // (5) A publication that does not cover a planned table — and it is `pg_publication_tables`
    // that says so: the other table of the same schema, published whole, is not this one.
    ledger.refusal(
        "a planned table the publication does not cover",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_other,
            &plan(&[uncovered.as_str()]),
        )
        .await,
        &[
            &format!("does not publish \"{SCHEMA}\".\"{uncovered}\""),
            &format!("ALTER PUBLICATION \"{pub_other}\" ADD TABLE \"{SCHEMA}\".\"{uncovered}\";"),
        ],
    );

    // (6) A publication that publishes a partition tree by its root: the leaf's rows arrive under
    // the root's name and shape, so the table the plan named is never the table the stream carries.
    ledger.refusal(
        "a publication that publishes via the partition root",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_root,
            &plan(&[leaf.as_str()]),
        )
        .await,
        &[
            "publishes a partition tree by its root",
            // The server's option name, which is NOT the catalog column's name: the lib test
            // `truncate_logged_answers_the_statement_and_the_publication_is_the_gate` pins this same
            // text, and this is the case where pasting a wrong word into psql would have failed the
            // DBA.
            &format!("ALTER PUBLICATION \"{pub_root}\" SET (publish_via_partition_root = false);"),
        ],
    );

    // (7, 8) The two 15+ ways to publish a table only partly, both read off its
    // `pg_publication_rel` entry: `prqual` and `prattrs`. Each loses rows from the view with
    // nothing in the stream to say so (lv-super 2026-12-03: refuse at connect).
    ledger.refusal(
        "a table published with a row filter",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_filter,
            &plan(&[filtered.as_str()]),
        )
        .await,
        &[
            "with a row filter",
            &format!("ALTER PUBLICATION \"{pub_filter}\" DROP TABLE \"{SCHEMA}\".\"{filtered}\";"),
            &format!("ALTER PUBLICATION \"{pub_filter}\" ADD TABLE \"{SCHEMA}\".\"{filtered}\";"),
        ],
    );
    ledger.refusal(
        "a table published with a column list",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_cols,
            &plan(&[listed.as_str()]),
        )
        .await,
        &[
            "with a column list",
            &format!("ALTER PUBLICATION \"{pub_cols}\" DROP TABLE \"{SCHEMA}\".\"{listed}\";"),
        ],
    );

    // (9, 10) The identity gate on the live `pg_class` row: `DEFAULT` on a table with no primary
    // key carries no key, and `NOTHING` logs no old row at all. Both name the view that reads the
    // table and print the one `ALTER TABLE` (D2 #6: never a whole-view-refresh fallback).
    ledger.refusal(
        "a planned table at REPLICA IDENTITY DEFAULT with no primary key",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_dflt,
            &plan(&[dflt.as_str()]),
        )
        .await,
        &[
            &format!("\"{SCHEMA}\".\"{dflt}\" is not REPLICA IDENTITY FULL"),
            "its identity is default",
            &format!("ALTER TABLE \"{SCHEMA}\".\"{dflt}\" REPLICA IDENTITY FULL;"),
            &format!("The view `{VIEW}` reads this table"),
        ],
    );
    ledger.refusal(
        "a planned table at REPLICA IDENTITY NOTHING",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_nothing,
            &plan(&[nothing.as_str()]),
        )
        .await,
        &[
            &format!("\"{SCHEMA}\".\"{nothing}\" is not REPLICA IDENTITY FULL"),
            "its identity is nothing (no old row is logged at all)",
            &format!("ALTER TABLE \"{SCHEMA}\".\"{nothing}\" REPLICA IDENTITY FULL;"),
        ],
    );

    // (11) The same correctly configured source, through a `search_path` that puts this run's schema
    // — an empty copy of `pg_settings`, `pg_roles`, `pg_auth_members`, `pg_publication`,
    // `pg_publication_tables`, `pg_publication_rel`, `pg_class` and `pg_namespace` — AHEAD of
    // `pg_catalog`. The probes name the catalog, so the answer is case (1)'s answer and the source
    // still passes; a probe that read the path instead would find no rows and refuse a source that is
    // configured correctly. That this is reachable is what the head before this round proved by
    // faking `wal_level = replica` through exactly this mechanism, which is why the refusal is a unit
    // test on the probe's answer (`preflight_needs_logical_wal`) and no longer a live prop.
    ledger.pass(
        "a configured source, read through a schema that shadows the whole catalog",
        probe(
            &base_dsn,
            &role_rep,
            &password,
            Some(&shadow),
            &pub_good,
            &plan(&[good.as_str()]),
        )
        .await,
    );

    // (12)-(15) The twin pair, both directions: one publication, the same table name in `public` and
    // in this run's schema, and the flags on one of the two entries. Each planned table is answered
    // from its OWN `pg_publication_rel` entry — the whole one passes while its name-twin carries a
    // filter, and the filtered one is refused for the table the plan named, with the other schema's
    // qualified name kept out of the line.
    ledger.refusal_speaking_of(
        "a planned table that is published with a row filter while its name-twin is whole",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_twin,
            &plan(&[twin.as_str()]),
        )
        .await,
        &[
            "with a row filter",
            &format!("ALTER PUBLICATION \"{pub_twin}\" DROP TABLE \"{SCHEMA}\".\"{twin}\";"),
            &format!("ALTER PUBLICATION \"{pub_twin}\" ADD TABLE \"{SCHEMA}\".\"{twin}\";"),
        ],
        &[&format!("\"{other}\".\"{twin}\"")],
    );
    ledger.pass(
        "the whole twin: the row filter belongs to the same-named table in `public`",
        probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_twin,
            &plan_in(&other, &[twin.as_str()]),
        )
        .await,
    );
    ledger.refusal_speaking_of(
        "a planned table that is published with a column list while its name-twin is whole",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_twin_cols,
            &plan(&[twin_cols.as_str()]),
        )
        .await,
        &[
            "with a column list",
            &format!(
                "ALTER PUBLICATION \"{pub_twin_cols}\" DROP TABLE \"{SCHEMA}\".\"{twin_cols}\";"
            ),
            &format!(
                "ALTER PUBLICATION \"{pub_twin_cols}\" ADD TABLE \"{SCHEMA}\".\"{twin_cols}\";"
            ),
        ],
        &[&format!("\"{other}\".\"{twin_cols}\"")],
    );
    ledger.pass(
        "the whole twin again: the column list belongs to the same-named table in `public`",
        probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_twin_cols,
            &plan_in(&other, &[twin_cols.as_str()]),
        )
        .await,
    );

    // (16) The identity probe's own rows, for the two `pg_class` columns the statement `LEFT JOIN`s.
    // The table that is there answers `r` and `f`; the one the server has no row for answers `NULL`
    // in both, and reading either as a plain `String` would have panicked this leg right here — the
    // defect lv-super's rule of 2026-12-09 (after two `tokio_postgres` panics in #667) exists for.
    let rows = probe_rows(
        &base_dsn,
        &role_rep,
        &password,
        &plan(&[good.as_str(), absent.as_str()]),
    )
    .await;
    match &rows {
        Ok(rows) => {
            for (table, kind, ident) in [
                (good.as_str(), Some("r"), Some("f")),
                (absent.as_str(), None, None),
            ] {
                let want = quoted(SCHEMA, table);
                match rows.iter().find(|p| p.planned.qualified() == want) {
                    Some(row) => {
                        ledger.read(
                            "the identity probe's rows",
                            &format!("pg_class.relkind of `{table}`"),
                            row.relkind.as_deref(),
                            kind,
                        );
                        ledger.read(
                            "the identity probe's rows",
                            &format!("pg_class.relreplident of `{table}`"),
                            row.relreplident.as_deref(),
                            ident,
                        );
                    }
                    None => ledger.problems.push(format!(
                        "the identity probe's rows: the plan named `{table}` and the probe answered \
                         no row for it — the outer side of its LEFT JOIN has to survive a table \
                         pg_class has no row for, or the caller never hears that it is missing"
                    )),
                }
            }
        }
        Err(e) => ledger
            .problems
            .push(format!("the identity probe's rows: {e}")),
    }

    // (17) The same absent table through `preflight` itself, which is what a caller sees: the refusal
    // that reaches a planned table `pg_class` has no row for is the PUBLICATION's, because
    // `pg_publication_tables` cannot list a table that is not there either. The ordering is both why
    // case (16) reads the probe directly and what it means for an operator: a table never created is
    // refused as not published, and one dropped between two of the five statements is refused as
    // missing (the lib test `preflight_refuses_a_table_without_full_identity` pins that line).
    let not_published = format!("does not publish {}", quoted(SCHEMA, &absent));
    let dba_adds_it = format!(
        "ALTER PUBLICATION \"{pub_good}\" ADD TABLE {};",
        quoted(SCHEMA, &absent)
    );
    ledger.refusal(
        "a planned table the server has no row for",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            None,
            &pub_good,
            &plan(&[absent.as_str()]),
        )
        .await,
        &[not_published.as_str(), dba_adds_it.as_str()],
    );

    // --- teardown, before the asserts: nothing of this run stays on a shared server --------------
    let mut drops = vec![
        format!("DROP SCHEMA IF EXISTS {shadow} CASCADE"),
        format!("DROP SCHEMA IF EXISTS {other} CASCADE"),
    ];
    drops.extend(
        [
            &pub_good,
            &pub_nodelete,
            &pub_notruncate,
            &pub_other,
            &pub_root,
            &pub_filter,
            &pub_cols,
            &pub_dflt,
            &pub_nothing,
            &pub_twin,
            &pub_twin_cols,
        ]
        .map(|p| format!("DROP PUBLICATION IF EXISTS {p}")),
    );
    drops.extend(
        [
            &good,
            &nodelete,
            &notruncate,
            &covered,
            &uncovered,
            &leaf,
            &root,
            &filtered,
            &listed,
            &dflt,
            &nothing,
            &twin,
            &twin_cols,
        ]
        .map(|t| format!("DROP TABLE IF EXISTS {t}")),
    );
    drops.extend([
        format!("DROP ROLE IF EXISTS {role_rep}"),
        format!("DROP ROLE IF EXISTS {role_plain}"),
    ]);
    for statement in drops {
        let got = exec(&admin, &statement).await;
        ledger.setup("the teardown", &statement, got);
    }

    // --- the record the PR body quotes, then the verdict ---------------------------------------
    eprintln!(
        "lvpf {}: {version}, wal_level={real_wal_level}, max_replication_slots={real_slots}, \
         max_wal_senders={real_senders}, max_slot_wal_keep_size={real_keep_size}",
        server.flavor
    );
    eprintln!(
        "lvpf {}: all five probes ran as `{role_rep}` (rolsuper={:?}, rolreplication={:?}), so the \
         pass is the REPLICATION attribute and not a superuser; `{role_plain}` \
         (rolsuper={:?}, rolreplication={:?}) is the refused role",
        server.flavor,
        rep_attributes.as_ref().map(|(s, _)| s.as_str()),
        rep_attributes.as_ref().map(|(_, r)| r.as_str()),
        plain_attributes.as_ref().map(|(s, _)| s.as_str()),
        plain_attributes.as_ref().map(|(_, r)| r.as_str()),
    );
    eprintln!(
        "lvpf {}: wal_level is n.a. live — this server answers `wal_level = {real_wal_level}`, and \
         a running server changes it only with a restart the harness must never take, so the \
         refusal lives in the unit test on the probe's answer (preflight_needs_logical_wal, plain \
         and RDS wordings). What the live leg proves instead is the inverted case: a schema placing \
         empty copies of pg_settings, pg_roles, pg_auth_members, pg_publication*, pg_class and \
         pg_namespace AHEAD of pg_catalog changes no probe's answer, because every probe names \
         pg_catalog",
        server.flavor
    );
    eprintln!(
        "lvpf {}: the twin pair — `{SCHEMA}`.`{twin}` published with a row filter and \
         `{other}`.`{twin}` whole in one publication (`{pub_twin}`), and the same pair for a column \
         list in `{pub_twin_cols}` — answered from each table's own pg_publication_rel entry: the \
         whole twin passed, the partial one was refused for the table the plan named",
        server.flavor
    );
    let nullable_rows = rows.as_ref().ok().and_then(|rows| {
        let (good_want, absent_want) = (quoted(SCHEMA, &good), quoted(SCHEMA, &absent));
        let there = rows.iter().find(|p| p.planned.qualified() == good_want)?;
        let gone = rows.iter().find(|p| p.planned.qualified() == absent_want)?;
        Some((
            there.relkind.clone(),
            there.relreplident.clone(),
            gone.relkind.clone(),
            gone.relreplident.clone(),
        ))
    });
    let (good_kind, good_ident, absent_kind, absent_ident) =
        nullable_rows.unwrap_or((None, None, None, None));
    eprintln!(
        "lvpf {}: the identity probe's two nullable pg_class columns, read live — `{good}` answered \
         relkind={good_kind:?} relreplident={good_ident:?}, and the planned table the server has no \
         row for (`{absent}`) answered relkind={absent_kind:?} relreplident={absent_ident:?} (the \
         LEFT JOIN's `None`, which `preflight` itself refuses earlier as not published); \
         `rds.logical_replication` answered {real_rds_switch:?}, so the passing case is the probe's \
         NULL read of its fifth column",
        server.flavor,
    );
    eprintln!(
        "lvpf {}: {} probes — {} passed, {} refused, {} nullable reads checked",
        server.flavor,
        ledger.passed + ledger.refused,
        ledger.passed,
        ledger.refused,
        ledger.rows_checked
    );
    assert!(
        ledger.problems.is_empty(),
        "{} problem(s) with the PostgreSQL source preflight on {}:\n{}",
        ledger.problems.len(),
        server.flavor,
        ledger.problems.join("\n"),
    );
}

/// `Planned::from_view` (clean AST B2) on the catalog a real server gives: a PostgreSQL view over the
/// quoted mixed-case table `"MixedCase"` and one over its unquoted, folded twin `mixedcase` plan
/// against the tables the source loader reads from `pg_catalog`, and the planned tables are the ones
/// the identity probe finds, by the exact names the server keeps (`"MixedCase"` at `REPLICA IDENTITY
/// FULL`, `mixedcase` at its default), each with the view's name and its plan's route fact.
#[tokio::test]
async fn pgsrc_preflight_plans_the_tables_a_view_names() {
    const TEST: &str = "pgsrc_preflight_plans_the_tables_a_view_names";
    let Some(servers) = pg::servers_or_skip(TEST) else {
        return;
    };
    let db = pg::new_pg_db(&servers[0], "pfview").await.unwrap();
    let client = db
        .client()
        .await
        .expect("a connection to the source schema");
    client
        .batch_execute(
            "CREATE TABLE \"MixedCase\" (\"Id\" integer PRIMARY KEY, \"Label\" text); \
             ALTER TABLE \"MixedCase\" REPLICA IDENTITY FULL; \
             CREATE TABLE mixedcase (id integer PRIMARY KEY, label text);",
        )
        .await
        .expect("the two tables");
    let mut cat = std::collections::HashMap::new();
    for name in ["MixedCase", "mixedcase"] {
        let t = lazyview::pgsrc::load_table(&client, &db.schema, name)
            .await
            .unwrap_or_else(|e| panic!("{TEST}: catalog of {name}: {e:#}"));
        cat.insert((t.schema.clone(), t.name.clone()), std::sync::Arc::new(t));
    }
    for (def, table, identity) in [
        (
            "CREATE VIEW quoted AS SELECT \"Id\", \"Label\" FROM \"MixedCase\"",
            "MixedCase",
            "f",
        ),
        (
            "CREATE VIEW folded AS SELECT ID, Label FROM MixedCase",
            "mixedcase",
            "d",
        ),
    ] {
        let d = lazyview::analyze::parse_definition_in(lazyview::dialect::Family::Postgres, def)
            .unwrap();
        let plan = lazyview::analyzer::plan(&d, &db.schema, &cat)
            .unwrap_or_else(|e| panic!("{TEST}: {def}: {e:#}"));
        let planned = Planned::from_view(&plan, &cat).unwrap();
        assert_eq!(planned.len(), 1, "{TEST}: {def}: {planned:?}");
        let want = format!("\"{}\".\"{table}\"", db.schema);
        assert_eq!(planned[0].qualified(), want, "{TEST}: {def}");
        let probes = preflight::identity_probe(&client, &planned)
            .await
            .unwrap_or_else(|e| panic!("{TEST}: {def}: {e:#}"));
        let got: Vec<_> = probes
            .iter()
            .map(|p| (p.relkind.as_deref(), p.relreplident.as_deref()))
            .collect();
        assert_eq!(got, vec![(Some("r"), Some(identity))], "{TEST}: {def}");
    }
}
