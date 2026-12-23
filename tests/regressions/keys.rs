use super::*;
use common::recovery;
use rand::RngExt as _;

/// The switch that lets the scenario below change the servers' GLOBAL key rules: CI sets it where it
/// runs one test binary at a time (any other suite's keyless table would be refused meanwhile).
const OPT_IN: &str = "LAZYVIEW_TEST_GLOBAL_REQUIRE_PK";

/// The start of the engine's WARN about a view without a key (`src/engine/build.rs`, `NO_KEY_WARN`).
const NO_KEY_WARN: &str = "the view's table gets no primary key";

/// #570, #945 (owner ruling of 2026-12-22): a target that requires a primary key, and a view whose
/// table has none of its own (`v_join`: items × entities × links, its rows kept apart by `_lv_row`
/// over nullable lineage columns), beside two that have one (`v_items` keyed by its source key,
/// `v_agg` by its GROUP BY).
///
/// * MySQL family (`sql_require_primary_key = ON`, what Percona XtraDB Cluster's ENFORCING mode
///   sets and many managed services do): the server refused the `CREATE` with ERROR 3750 and the
///   view went to `error`, retried for ever. Now the table gets the server's generated invisible
///   primary key (`my_row_id`): an engine account that may not turn it on for its session is told
///   the GRANT in ONE ERROR line and the view is refused, the others carry on; with the grant the
///   view is built, kept exact, and resumed after a restart without a rebuild.
/// * MariaDB (`innodb_force_primary_key = ON`, which refused the `CREATE` with ERROR 1173): the
///   server has no key of its own to give, so the view is refused in ONE ERROR line naming the
///   setting, and the others carry on.
///
/// Every view without a key says so in ONE WARN per engine process, whatever the target requires.
#[test]
fn reg_required_primary_key_server_key_or_one_refusal() {
    scenario("reg_required_pk", |ctx| async move {
        if !opted_in(OPT_IN) {
            ctx.skip(&format!(
                "changes GLOBAL sql_require_primary_key / innodb_force_primary_key; set {OPT_IN}=1 \
                 to run it"
            ));
            return Ok(());
        }
        let db = ctx.new_db("reg_req_pk").await?;
        let mut admin = db.conn().await?;
        let vars: Vec<(String, String)> = typed_rows(
            &mut admin,
            "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('sql_require_primary_key', \
             'sql_generate_invisible_primary_key', 'innodb_force_primary_key')",
        )
        .await?;
        let has = |n: &str| vars.iter().any(|(v, _)| v.eq_ignore_ascii_case(n));
        let setting = if has("sql_require_primary_key") && has("sql_generate_invisible_primary_key")
        {
            "sql_require_primary_key"
        } else if has("innodb_force_primary_key") && !has("sql_generate_invisible_primary_key") {
            "innodb_force_primary_key"
        } else {
            ctx.skip(
                "the server has neither sql_require_primary_key with \
                 sql_generate_invisible_primary_key (MySQL 8.0.30+) nor MariaDB's \
                 innodb_force_primary_key",
            );
            return Ok(());
        };
        let views = recovery::neutral_views();
        let specs = recovery::specs(&views);
        exec_all(&mut admin, &recovery::neutral_ddl()).await?;
        let seed = recovery::seed_statements(ctx.sub_seed("seed"), 40);
        exec_all(&mut admin, &seed).await?;
        ensure_lazyview_table(&mut admin).await?;
        add_views(&mut admin, &specs).await?;
        let mut globals = Globals::set(&mut admin, &db.dsn, &[(setting, "ON")]).await?;
        let r = if setting == "sql_require_primary_key" {
            server_key_legs(&ctx, &db, &views).await
        } else {
            refusal_leg(&ctx, &db, setting).await
        };
        let restored = globals.restore(&mut admin).await;
        r.and(restored)
    });
}

/// On a server with GIPK, a keyless view whose own column is aliased `my_row_id` is refused by
/// the server's GIPK rule, not by a name check in lazyview. The other keyless view in the same
/// configuration gets the server key and converges; the refused view says one ERROR and is not
/// retried while the engine carries on. Where GIPK is absent, the column is ordinary: a key-
/// requiring target refuses the keyless view once, and a target that does not require a key builds
/// it exactly. Capability probes, not flavor names, choose the leg.
#[test]
fn reg_gipk_name_collision_is_one_server_refusal() {
    scenario(
        "reg_gipk_name_collision_is_one_server_refusal",
        |ctx| async move {
            if !opted_in(OPT_IN) {
                ctx.skip(&format!(
                    "changes GLOBAL key requirements; set {OPT_IN}=1 to run it"
                ));
                return Ok(());
            }
            let db = ctx.new_db("reg_gipk_collision").await?;
            let mut admin = db.conn().await?;
            let vars: Vec<(String, String)> = typed_rows(
                &mut admin,
                "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('sql_require_primary_key', \
             'sql_generate_invisible_primary_key', 'innodb_force_primary_key')",
            )
            .await?;
            let has = |n: &str| vars.iter().any(|(v, _)| v.eq_ignore_ascii_case(n));
            if !has("sql_require_primary_key") || !has("sql_generate_invisible_primary_key") {
                let setting = if has("innodb_force_primary_key") {
                    Some("innodb_force_primary_key")
                } else if has("sql_require_primary_key") {
                    Some("sql_require_primary_key")
                } else {
                    None
                };
                return without_gipk_leg(&ctx, &db, &mut admin, setting).await;
            }
            let mut globals = Globals::set(
                &mut admin,
                &db.dsn,
                &[
                    ("sql_require_primary_key", "ON"),
                    ("sql_generate_invisible_primary_key", "ON"),
                ],
            )
            .await?;
            let outcome = async {
            let collision = named_collision_view();
            let other = recovery::View {
                spec: ViewSpec::new(
                    "v_join",
                    Kind::Incremental,
                    "SELECT i.id AS id, e.name AS name, l.tag AS tag, i.price AS price \
                     FROM items i JOIN entities e ON e.id = i.entity_id \
                     JOIN links l ON l.item_id = i.id",
                ),
                cols: vec!["id", "name", "tag", "price"],
            };
            prepare_views(&ctx, &mut admin, &[collision.clone(), other.clone()]).await?;

            let mut eng = ctx.start_engine(&db, &[])?;
            let mut c = db.conn().await?;
            let row = wait_state(&mut c, &mut eng, "v_gipk_name", "error", t_ready()).await?;
            wait_ready(&mut c, &mut eng, &["v_join"], t_ready()).await?;
            let why = row.last_error.unwrap_or_default();
            ensure!(
                why.contains("`v_gipk_name`"),
                "the server refusal does not name the view: {why}"
            );
            ensure!(
                carries_server_error(&why, "3750") || carries_server_error(&why, "4108"),
                "the refusal is not the server's key-requirement error: {why}"
            );
            let said = lines(&eng.log_path, "ERROR", "v_gipk_name", "")?;
            ensure!(
                said.len() == 1,
                "want one server refusal ERROR for v_gipk_name, got {said:#?}"
            );

            // A later write must not cause another build or another ERROR; the healthy view still
            // catches up and remains exact.
            let mut sc = db.conn().await?;
            exec_all(
                &mut sc,
                &[
                    "INSERT INTO items (id, entity_id, qty, price) VALUES (11000, 1, 20, '1.00')",
                    "INSERT INTO links (id, item_id, tag) VALUES (11000, 11000, 'tx')",
                ],
            )
            .await?;
            eng.wait_caught_up(&mut sc, t_catchup()).await?;
            recovery::assert_views_exact(&db, std::slice::from_ref(&other)).await?;
            let said = lines(&eng.log_path, "ERROR", "v_gipk_name", "")?;
            ensure!(
                said.len() == 1,
                "the refused view was retried: {said:#?}"
            );
            let states: Vec<(String, String)> = typed_rows(
                &mut c,
                "SELECT CAST(`name` AS CHAR), CAST(`state` AS CHAR) FROM _lazyview_state ORDER BY 1",
            )
            .await?;
            ensure!(
                states
                    == [
                        ("v_gipk_name".to_string(), "error".to_string()),
                        ("v_join".to_string(), "ready".to_string()),
                    ],
                "the collision did not stay isolated: {states:?}"
            );
            eng.stop().await?;
            Ok(())
        }
        .await;
            let restored = globals.restore(&mut admin).await;
            outcome.and(restored)
        },
    );
}

/// The keyless view whose first output column has the name MySQL reserves for its generated key.
fn named_collision_view() -> recovery::View {
    recovery::View {
        spec: ViewSpec::new(
            "v_gipk_name",
            Kind::Incremental,
            "SELECT i.id AS my_row_id, e.name AS name, l.tag AS tag, i.price AS price \
             FROM items i JOIN entities e ON e.id = i.entity_id \
             JOIN links l ON l.item_id = i.id",
        ),
        cols: vec!["my_row_id", "name", "tag", "price"],
    }
}

/// The neutral source and one or more definitions, in the same shape as the GIPK leg above.
async fn prepare_views(
    ctx: &Ctx,
    admin: &mut mysql_async::Conn,
    views: &[recovery::View],
) -> Result<()> {
    exec_all(admin, &recovery::neutral_ddl()).await?;
    let seed = recovery::seed_statements(ctx.sub_seed("seed"), 8);
    exec_all(admin, &seed).await?;
    ensure_lazyview_table(admin).await?;
    let specs = recovery::specs(views);
    add_views(admin, &specs).await?;
    Ok(())
}

/// Build the name-only view where no key is required and check its rows against its definition.
async fn build_named_collision(ctx: &Ctx, db: &Db, view: &recovery::View) -> Result<()> {
    let mut eng = ctx.start_engine(db, &[])?;
    let mut c = db.conn().await?;
    wait_ready(&mut c, &mut eng, &["v_gipk_name"], t_ready()).await?;
    recovery::assert_views_exact(db, std::slice::from_ref(view)).await?;
    eng.stop().await
}

/// Without GIPK the aliased column has no special meaning. Prove both sides of that on the same
/// capability: a key-requiring target refuses the keyless view once, then a fresh target with the
/// requirement off builds the very same definition and keeps it exact.
async fn without_gipk_leg(
    ctx: &Ctx,
    db: &Db,
    admin: &mut mysql_async::Conn,
    setting: Option<&str>,
) -> Result<()> {
    let view = named_collision_view();
    let Some(setting) = setting else {
        prepare_views(ctx, admin, std::slice::from_ref(&view)).await?;
        return build_named_collision(ctx, db, &view).await;
    };
    let mut globals = Globals::set(admin, &db.dsn, &[(setting, "ON")]).await?;
    let outcome = async {
        prepare_views(ctx, admin, std::slice::from_ref(&view)).await?;
        let mut eng = ctx.start_engine(db, &[])?;
        let mut c = db.conn().await?;
        let row = wait_state(&mut c, &mut eng, "v_gipk_name", "error", t_ready()).await?;
        let why = row.last_error.unwrap_or_default();
        ensure!(
            why.contains("`v_gipk_name`") && why.contains(setting),
            "the keyless view was not refused with its requirement: {why}"
        );
        let said = lines(&eng.log_path, "ERROR", "v_gipk_name", setting)?;
        ensure!(
            said.len() == 1,
            "want one key-requirement ERROR for v_gipk_name, got {said:#?}"
        );

        // A later write must not cause another build or another ERROR.
        let mut sc = db.conn().await?;
        exec_all(
            &mut sc,
            &[
                "INSERT INTO items (id, entity_id, qty, price) VALUES (11000, 1, 20, '1.00')",
                "INSERT INTO links (id, item_id, tag) VALUES (11000, 11000, 'tx')",
            ],
        )
        .await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        let said = lines(&eng.log_path, "ERROR", "v_gipk_name", setting)?;
        ensure!(said.len() == 1, "the refused view was retried: {said:#?}");
        eng.stop().await?;

        // The name is ordinary once the target does not require a key. Use a fresh schema so the
        // refused table's state cannot make this a resume rather than a real build.
        exec(admin, &format!("SET GLOBAL {setting} = OFF")).await?;
        let free_db = ctx.new_db("reg_gipk_collision_free").await?;
        let mut free_admin = free_db.conn().await?;
        prepare_views(ctx, &mut free_admin, std::slice::from_ref(&view)).await?;
        build_named_collision(ctx, &free_db, &view).await
    }
    .await;
    let restored = globals.restore(admin).await;
    outcome.and(restored)
}

/// An existing keyless table is not a reason to rebuild an incremental view at startup. Build the
/// neutral set with the key requirement off, then turn it on and restart: v_join must be refused
/// with the operator's explicit migration, the keyed views must resume, and no build may start.
#[test]
fn reg_existing_keyless_table_is_refused_without_rebuild() {
    scenario("reg_existing_keyless", |ctx| async move {
        if !opted_in(OPT_IN) {
            ctx.skip(&format!(
                "changes GLOBAL key requirements; set {OPT_IN}=1 to run it"
            ));
            return Ok(());
        }
        let db = ctx.new_db("reg_keyless_resume").await?;
        let mut admin = db.conn().await?;
        let vars: Vec<(String, String)> = typed_rows(
            &mut admin,
            "SHOW GLOBAL VARIABLES WHERE Variable_name IN ('sql_require_primary_key', \
             'sql_generate_invisible_primary_key', 'innodb_force_primary_key')",
        )
        .await?;
        let has = |n: &str| vars.iter().any(|(v, _)| v.eq_ignore_ascii_case(n));
        let setting = if has("sql_require_primary_key") && has("sql_generate_invisible_primary_key")
        {
            "sql_require_primary_key"
        } else if has("innodb_force_primary_key") && !has("sql_generate_invisible_primary_key") {
            "innodb_force_primary_key"
        } else {
            ctx.skip("the server has no supported key requirement to test");
            return Ok(());
        };
        // Make the first build genuinely keyless on MySQL as well as MariaDB. The guard restores
        // every changed global on both the normal and the early-error paths.
        let mut changes = vec![(setting, "OFF")];
        if setting == "sql_require_primary_key" {
            changes.push(("sql_generate_invisible_primary_key", "OFF"));
        }
        let mut globals = Globals::set(&mut admin, &db.dsn, &changes).await?;
        let outcome = async {
            let views = recovery::neutral_views();
            let specs = recovery::specs(&views);
            exec_all(&mut admin, &recovery::neutral_ddl()).await?;
            let seed = recovery::seed_statements(ctx.sub_seed("seed"), 20);
            exec_all(&mut admin, &seed).await?;
            ensure_lazyview_table(&mut admin).await?;
            add_views(&mut admin, &specs).await?;

            let mut first = ctx.start_engine(&db, &[])?;
            let mut c = db.conn().await?;
            wait_ready(&mut c, &mut first, &names(&specs), t_ready()).await?;
            first.stop().await?;

            exec(&mut admin, &format!("SET GLOBAL {setting} = ON")).await?;
            let mut eng = ctx.start_engine(&db, &[])?;
            let row = wait_state(&mut c, &mut eng, "v_join", "error", t_ready()).await?;
            let keyed = ["v_items", "v_agg"];
            wait_ready(&mut c, &mut eng, &keyed, t_ready()).await?;
            let why = row.last_error.unwrap_or_default();
            let fix = if setting == "sql_require_primary_key" {
                "ALTER TABLE v_join ADD COLUMN my_row_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT INVISIBLE PRIMARY KEY FIRST"
            } else {
                setting
            };
            ensure!(
                why.contains(fix) && why.contains("`v_join`"),
                "the existing keyless table was not refused with its operator fix: {why}"
            );
            if setting != "sql_require_primary_key" {
                ensure!(
                    why.contains("DROP TABLE v_join"),
                    "the MariaDB refusal does not name the explicit alternative: {why}"
                );
            }
            let said = lines(&eng.log_path, "ERROR", "v_join", fix)?;
            ensure!(said.len() == 1, "want one refusal ERROR, got {said:#?}");
            assert_one_no_key_warn(&eng.log_path, "existing keyless resume")?;

            // The restart must not announce even a failed build of v_join. The other incremental
            // views are expected to resume as well, so the whole build list is empty.
            let built = recovery::build_log(&eng.log_path)?;
            ensure!(
                built.builds.is_empty(),
                "startup started a build instead of refusing the existing table: {:?}",
                built.builds
            );
            ensure!(
                !built
                    .rebuilt
                    .iter()
                    .any(|line| line.contains("view=v_join")),
                "startup took the rebuild path for v_join: {:?}",
                built.rebuilt
            );
            let states: Vec<(String, String)> = typed_rows(
                &mut c,
                "SELECT CAST(`name` AS CHAR), CAST(`state` AS CHAR) FROM _lazyview_state ORDER BY 1",
            )
            .await?;
            ensure!(
                states
                    == [
                        ("v_agg".to_string(), "ready".to_string()),
                        ("v_items".to_string(), "ready".to_string()),
                        ("v_join".to_string(), "error".to_string()),
                    ],
                "the other views did not carry on: {states:?}"
            );
            eng.stop().await?;
            Ok(())
        }
        .await;
        let restored = globals.restore(&mut admin).await;
        outcome.and(restored)
    });
}

/// The lines of an engine log at `level` that name `view` and contain `needle`.
fn lines(log: &std::path::Path, level: &str, view: &str, needle: &str) -> Result<Vec<String>> {
    Ok(std::fs::read_to_string(log)?
        .lines()
        .filter(|l| {
            let (head, _) = l.split_once(": ").unwrap_or((l, ""));
            common::soakcheck::word(head, level)
                && l.contains(&format!("view={view}"))
                && l.contains(needle)
        })
        .map(str::to_string)
        .collect())
}

/// The no-key WARN: once for `v_join`, never for the two views that have a key.
fn assert_one_no_key_warn(log: &std::path::Path, who: &str) -> Result<()> {
    let warned = lines(log, "WARN", "v_join", NO_KEY_WARN)?;
    ensure!(
        warned.len() == 1,
        "{who}: want ONE WARN that v_join has no primary key, got {}: {warned:#?}",
        warned.len()
    );
    for keyed in ["v_items", "v_agg"] {
        let w = lines(log, "WARN", keyed, NO_KEY_WARN)?;
        ensure!(w.is_empty(), "{who}: {keyed} has a key, yet: {w:#?}");
    }
    Ok(())
}

/// The refusal: `v_join` in `error` naming `needle`, the other views ready and exact, and ONE ERROR
/// line for it — still one after the engine applied two rounds of writes (a retry would have said
/// it again: the backoff of a failed build is 1 s, then 2 s).
async fn assert_refused(
    db: &Db,
    eng: &mut Engine,
    c: &mut mysql_async::Conn,
    needle: &str,
    who: &str,
) -> Result<()> {
    let keyed = ["v_items", "v_agg"];
    wait_ready(c, eng, &keyed, t_ready()).await?;
    let row = wait_state(c, eng, "v_join", "error", t_ready()).await?;
    let why = row.last_error.unwrap_or_default();
    ensure!(
        why.contains(needle) && why.contains("`v_join`"),
        "{who}: v_join's error does not name `{needle}`: {why}"
    );
    let mut sc = db.conn().await?;
    for round in 0..2i64 {
        let id = 10_000 + round;
        exec_all(
            c,
            &[
                format!(
                    "INSERT INTO items (id, entity_id, qty, price) VALUES ({id}, 1, 20, '1.00')"
                ),
                format!("INSERT INTO links (id, item_id, tag) VALUES ({id}, {id}, 'tx')"),
            ],
        )
        .await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
    }
    let views: Vec<recovery::View> = recovery::neutral_views()
        .into_iter()
        .filter(|v| keyed.contains(&v.spec.name.as_str()))
        .collect();
    recovery::assert_views_exact(db, &views).await?;
    let said = lines(&eng.log_path, "ERROR", "v_join", needle)?;
    ensure!(
        said.len() == 1,
        "{who}: want ONE ERROR line refusing v_join, got {}: {said:#?}",
        said.len()
    );
    assert_one_no_key_warn(&eng.log_path, who)?;
    let state: Vec<(String, String)> = typed_rows(
        c,
        "SELECT CAST(`name` AS CHAR), CAST(`state` AS CHAR) FROM _lazyview_state ORDER BY 1",
    )
    .await?;
    ensure!(
        state
            == [
                ("v_agg".to_string(), "ready".to_string()),
                ("v_items".to_string(), "ready".to_string()),
                ("v_join".to_string(), "error".to_string()),
            ],
        "{who}: state rows {state:?}"
    );
    Ok(())
}

/// MariaDB: no key of the server's own, so the view is refused.
async fn refusal_leg(ctx: &Ctx, db: &Db, setting: &str) -> Result<()> {
    let mut c = db.conn().await?;
    let mut eng = ctx.start_engine(db, &[])?;
    assert_refused(db, &mut eng, &mut c, setting, "forced key").await?;
    eng.stop().await?;
    ctx.log(format!(
        "{setting} = ON: v_join refused in one ERROR, the others exact"
    ));
    Ok(())
}

/// MySQL: the server's generated invisible key where the account may turn it on, one refusal
/// naming the GRANT where it may not, and a resume of the keyed table without a rebuild.
async fn server_key_legs(ctx: &Ctx, db: &Db, views: &[recovery::View]) -> Result<()> {
    let mut c = db.conn().await?;
    // Two engine accounts of this run (neutral names, dropped below on every path): the same rights
    // on this schema and the binlog, and one of them may also set restricted session variables.
    let tag = rand::rng().random_range(0..0xFFFF_FFFF_u32);
    let plain = format!("lvpk{tag:x}");
    let admin = format!("lvpka{tag:x}");
    let d = format!("`{}`", db.name);
    let mut acct = account_conn(db).await?;
    let outcome = async {
        for user in [&plain, &admin] {
            for sql in [
                format!("DROP USER IF EXISTS '{user}'@'%'"),
                format!("CREATE USER '{user}'@'%' IDENTIFIED BY 'pw'"),
                format!("GRANT ALL PRIVILEGES ON {d}.* TO '{user}'@'%'"),
                format!("GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO '{user}'@'%'"),
            ] {
                account_stmt(&mut acct, &sql).await?;
            }
        }
        account_stmt(
            &mut acct,
            &format!("GRANT SESSION_VARIABLES_ADMIN ON *.* TO '{admin}'@'%'"),
        )
        .await?;

        // 1. An account that may not turn the server's key on: one ERROR naming the GRANT.
        let dsn = dsn_with_user(&db.dsn, &format!("{plain}:pw"));
        let mut eng = ctx.start_engine(db, &[("LAZYVIEW_DSN", dsn.as_str())])?;
        assert_refused(
            db,
            &mut eng,
            &mut c,
            "GRANT SESSION_VARIABLES_ADMIN",
            "no grant",
        )
        .await?;
        eng.stop().await?;

        // 2. The account that may: the table gets the server's key, and the views are exact.
        let dsn = dsn_with_user(&db.dsn, &format!("{admin}:pw"));
        let mut eng = ctx.start_engine(db, &[("LAZYVIEW_DSN", dsn.as_str())])?;
        // Tolerant: v_join's row reads `error` from the run before until this engine builds it.
        wait_ready_tolerant(&mut c, &mut eng, &names(&recovery::specs(views)), t_ready()).await?;
        let key: Vec<(String, String)> = typed_rows(
            &mut c,
            "SELECT CAST(INDEX_NAME AS CHAR), CAST(COLUMN_NAME AS CHAR) \
             FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = DATABASE() \
             AND TABLE_NAME = 'v_join' AND INDEX_NAME = 'PRIMARY'",
        )
        .await?;
        ensure!(
            key == [("PRIMARY".to_string(), "my_row_id".to_string())],
            "v_join's primary key is not the server's generated one: {key:?}"
        );
        recovery::assert_views_exact(db, views).await?;
        let mut sc = db.conn().await?;
        exec_all(
            &mut c,
            &[
                "INSERT INTO items (id, entity_id, qty, price) VALUES (20000, 2, 30, '2.50')",
                "INSERT INTO links (id, item_id, tag) VALUES (20000, 20000, 'ty')",
                "INSERT INTO links (id, item_id, tag) VALUES (20001, 20000, 'tz')",
                "UPDATE entities SET name = 'renamed' WHERE id = 2",
                "DELETE FROM links WHERE id = 20001",
            ],
        )
        .await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        recovery::assert_views_exact(db, views).await?;
        assert_one_no_key_warn(&eng.log_path, "server key")?;
        eng.stop().await?;

        // 3. A restart resumes the table with the server's key: no build of any view.
        let mut eng = ctx.start_engine(db, &[("LAZYVIEW_DSN", dsn.as_str())])?;
        wait_ready(&mut c, &mut eng, &names(&recovery::specs(views)), t_ready()).await?;
        exec(
            &mut c,
            "INSERT INTO links (id, item_id, tag) VALUES (20002, 20000, 'tw')",
        )
        .await?;
        eng.wait_caught_up(&mut sc, t_catchup()).await?;
        recovery::assert_views_exact(db, views).await?;
        let built = recovery::build_log(&eng.log_path)?;
        ensure!(
            built.builds.is_empty(),
            "the restart rebuilt instead of resuming: {:?}",
            built.builds
        );
        // The resume knows the view's layout too: its process says the WARN once as well.
        assert_one_no_key_warn(&eng.log_path, "resume")?;
        eng.stop().await
    }
    .await;
    let mut cleanup = account_conn(db).await?;
    for user in [&plain, &admin] {
        account_stmt(&mut cleanup, &format!("DROP USER IF EXISTS '{user}'@'%'"))
            .await
            .ok();
    }
    cleanup.disconnect().await.ok();
    acct.disconnect().await.ok();
    outcome?;
    ctx.log("sql_require_primary_key = ON: one refusal without the grant; with it the server's key, exact, resumed");
    Ok(())
}
