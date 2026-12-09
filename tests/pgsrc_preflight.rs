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
//!    does not exist, one that omits a row kind (no `delete`), one that does not cover a planned
//!    table, one that publishes a partition tree by its root (`publish_via_partition_root`), two
//!    that publish a table only partly (a row filter, a column list), and a planned table whose
//!    `relreplident` cannot carry the key — `DEFAULT` on a table with no primary key, and `NOTHING`;
//!  * `wal_level`. No CI source server runs `replica`: every PostgreSQL service of
//!    `docker-compose.test.yml` boots `-c wal_level=logical` (`x-pg-common`), which this test reads
//!    off the live `pg_settings` and records, and a running server's `wal_level` is a postmaster
//!    setting — refusing it live would cost a restart the harness must never take. What the test
//!    proves live is the refusal at the seam that matters: the probe's OWN
//!    `SELECT setting FROM pg_settings WHERE name = 'wal_level'` answers `replica`, from a schema
//!    placed ahead of `pg_catalog` in the probe session's `search_path`, on the same role and the
//!    same objects that pass in the control case (so the answered value is the only difference).
//!    Both platform wordings — plain `postgresql.conf`, and RDS's parameter group and reboot — come
//!    out of that one probe. What stays unproved live is a server whose `postgresql.conf` itself
//!    says `replica`: the lib test `preflight_needs_logical_wal` pins that half, and the PR body
//!    records the rest as the n.a. with its reason.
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
use lazyview::pgsrc::preflight::{self, Planned, Report};
use tokio_postgres::Client;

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
    tables
        .iter()
        .map(|t| Planned::new(SCHEMA, t, Some(VIEW), true))
        .collect()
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
            "SELECT rolsuper::text, rolreplication::text FROM pg_roles WHERE rolname::text = $1",
            &[&role],
        )
        .await
        .expect("pg_roles is readable")
        .map(|r| (r.get::<_, String>(0), r.get::<_, String>(1)))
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
    let dsn = dsn_as(base_dsn, role, password);
    let client = match tokio::time::timeout(SERVER_DEADLINE, pg::connect(&dsn)).await {
        Ok(Ok(c)) => c,
        Ok(Err(e)) => return Err(format!("connecting to the source as `{role}`: {e:#}")),
        Err(_) => {
            return Err(format!(
                "connecting to the source as `{role}` took the deadline"
            ))
        }
    };
    if let Some(schema) = search_path {
        // `pg_catalog` spelled SECOND: that is what lets `schema` answer an unqualified catalog
        // name, which is the whole of the wal_level leg.
        let statement = format!("SET search_path TO {schema}, pg_catalog");
        exec(&client, &statement).await?;
    }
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

/// What the run found: every case counts, so the record the PR body quotes says what was proven,
/// and every problem is collected rather than panic-ing at the first one — one red run then names
/// every case the server disagrees with, instead of one at a time.
#[derive(Default)]
struct Ledger {
    problems: Vec<String>,
    passed: usize,
    refused: usize,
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
            }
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
    let pub_other = name("pub_other", sfx);
    let pub_root = name("pub_root", sfx);
    let pub_filter = name("pub_filter", sfx);
    let pub_cols = name("pub_cols", sfx);
    let pub_dflt = name("pub_dflt", sfx);
    let pub_nothing = name("pub_nothing", sfx);
    let pub_absent = name("pub_absent", sfx);
    let shadow = name("shadow", sfx);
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
        format!("ALTER TABLE {dflt} REPLICA IDENTITY DEFAULT"),
        format!("ALTER TABLE {nothing} REPLICA IDENTITY NOTHING"),
        format!("CREATE ROLE {role_rep} WITH LOGIN REPLICATION PASSWORD '{password}'"),
        format!("CREATE ROLE {role_plain} WITH LOGIN PASSWORD '{password}'"),
        // The wal_level leg's one prop: a schema that answers the probe's own unqualified
        // `pg_settings` read. One view, replaced between the two platform wordings below.
        format!("CREATE SCHEMA {shadow}"),
        format!(
            "CREATE VIEW {shadow}.pg_settings AS SELECT * FROM \
             (VALUES ('wal_level', 'replica')) v(name, setting)"
        ),
        format!("GRANT USAGE ON SCHEMA {shadow} TO PUBLIC"),
        format!("GRANT SELECT ON {shadow}.pg_settings TO PUBLIC"),
    ];
    for statement in &setup {
        let got = exec(&admin, statement).await;
        ledger.setup("the source's setup", statement, got);
    }

    // What the server itself says, read on the admin session: the premise of the wal_level half (no
    // CI source server is `replica`), and the numbers the headroom note is made of.
    let said = admin
        .query_one(
            "SELECT (SELECT setting FROM pg_settings WHERE name = 'wal_level'), \
                    (SELECT setting FROM pg_settings WHERE name = 'max_replication_slots'), \
                    (SELECT setting FROM pg_settings WHERE name = 'max_wal_senders'), \
                    (SELECT setting FROM pg_settings WHERE name = 'max_slot_wal_keep_size')",
            &[],
        )
        .await
        .expect("pg_settings answers the admin session");
    let real_wal_level: String = said.get(0);
    let real_slots: String = said.get(1);
    let real_senders: String = said.get(2);
    let real_keep_size: String = said.get(3);
    let version: String = admin
        .query_one("SELECT version()", &[])
        .await
        .map(|r| r.get(0))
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
        // The two probed flags are the server's answer read off the rows the probes took: a table at
        // `REPLICA IDENTITY FULL`, a publication that publishes `TRUNCATE`. The refusal of anything
        // below FULL is what keeps `old_image` honest (the guard's note on #486), so a source that
        // got this far is the only shape in which the flag is ever `true`.
        if !report.caps.old_image {
            ledger
                .problems
                .push("a configured source answers old_image = false".to_string());
        }
        if !report.caps.truncate_logged {
            ledger.problems.push(
                "a publication that publishes TRUNCATE answers truncate_logged = false".to_string(),
            );
        }
        // The family's fixed answers come with them: this is the one `SourceCaps` value the reader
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
            // `caps_truncate_follows_the_publication` pins this same text, and this is the case where
            // pasting a wrong word into psql would have failed the DBA.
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

    // (11) `wal_level`, the one refusal this harness cannot create by configuration: see the module
    // doc. The probe's own `pg_settings` read answers `replica`, so the refusal comes out of the
    // same statement, the same role and the same objects that pass in (13) below.
    ledger.refusal(
        "a source whose settings answer wal_level = replica",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            Some(&shadow),
            &pub_good,
            &plan(&[good.as_str()]),
        )
        .await,
        &[
            "runs wal_level `replica`",
            "`wal_level = logical` in postgresql.conf",
            "a restart of the server",
        ],
    );
    // The same refusal on a server that answers RDS's own switch too: the parameter group and the
    // reboot, never `postgresql.conf`, because on RDS nothing there is settable.
    let rds_prop = format!(
        "CREATE OR REPLACE VIEW {shadow}.pg_settings AS SELECT * FROM \
         (VALUES ('wal_level', 'replica'), ('rds.logical_replication', '0')) v(name, setting)"
    );
    let replaced = exec(&admin, &rds_prop).await;
    ledger.setup("the RDS half of the wal_level prop", &rds_prop, replaced);
    ledger.refusal(
        "a RDS source whose settings answer wal_level = replica",
        &probe(
            &base_dsn,
            &role_rep,
            &password,
            Some(&shadow),
            &pub_good,
            &plan(&[good.as_str()]),
        )
        .await,
        &[
            "runs wal_level `replica`",
            "rds.logical_replication = 1",
            "parameter group",
            "reboot of the instance",
        ],
    );
    // (12) The control for both: the same role, the same publication, the same plan, without the
    // prop's `search_path` — so the two refusals above are the answered value, and nothing else.
    ledger.pass(
        "the same source, back on the server's own pg_settings",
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

    // --- teardown, before the asserts: nothing of this run stays on a shared server --------------
    let mut drops = vec![format!("DROP SCHEMA IF EXISTS {shadow} CASCADE")];
    drops.extend(
        [
            &pub_good,
            &pub_nodelete,
            &pub_other,
            &pub_root,
            &pub_filter,
            &pub_cols,
            &pub_dflt,
            &pub_nothing,
        ]
        .map(|p| format!("DROP PUBLICATION IF EXISTS {p}")),
    );
    drops.extend(
        [
            &good, &nodelete, &covered, &uncovered, &leaf, &root, &filtered, &listed, &dflt,
            &nothing,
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
        "lvpf {}: the wal_level refusal came from the probe's own pg_settings read answering \
         `replica` (plain and RDS wordings); a live wal_level change needs a restart, so no CI \
         source server is one, and the same objects pass without that prop",
        server.flavor
    );
    eprintln!(
        "lvpf {}: {} probes — {} passed, {} refused",
        server.flavor,
        ledger.passed + ledger.refused,
        ledger.passed,
        ledger.refused
    );
    assert!(
        ledger.problems.is_empty(),
        "{} problem(s) with the PostgreSQL source preflight on {}:\n{}",
        ledger.problems.len(),
        server.flavor,
        ledger.problems.join("\n"),
    );
}
