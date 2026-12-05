use super::statement_effects;

fn t(q: &str) -> Vec<(String, String)> {
    statement_effects(q, "d").tables
}

fn names(v: &[(&str, &str)]) -> Vec<(String, String)> {
    v.iter()
        .map(|(a, b)| (a.to_string(), b.to_string()))
        .collect()
}

/// Only `DROP TABLE[S]` removes a base table; `DROP INDEX … ON t`, `DROP VIEW`, `DROP TEMPORARY
/// TABLE` and `ALTER TABLE … DROP …` name a table without removing it.
#[test]
fn dropped_tables() {
    let dropped = |q: &str| statement_effects(q, "d").dropped;
    assert_eq!(
        dropped("DROP TABLE a, s.b"),
        names(&[("d", "a"), ("s", "b")])
    );
    assert_eq!(dropped("drop tables if exists `a`"), names(&[("d", "a")]));
    assert_eq!(dropped("/*!40000 DROP TABLE a */"), names(&[("d", "a")]));
    assert_eq!(
        dropped("DROP TABLE a; DROP TABLE b, a"),
        names(&[("d", "a"), ("d", "b")])
    );
    for q in [
        "DROP INDEX i ON a",
        "DROP INDEX `i` ON s.a ALGORITHM = INPLACE",
        "ALTER TABLE a DROP INDEX i",
        "ALTER TABLE a DROP COLUMN x",
        "DROP VIEW a",
        "DROP TEMPORARY TABLE IF EXISTS a",
        "DROP /*!40005 TEMPORARY */ TABLE IF EXISTS a",
        "TRUNCATE TABLE a",
        "DROP DATABASE d",
    ] {
        assert!(dropped(q).is_empty(), "{q}");
        assert!(!statement_effects(q, "d").tables.is_empty(), "{q}");
    }
}

/// Only statements that keep every row of their tables (ALTER TABLE without a RENAME or a
/// partition / tablespace change, CREATE INDEX, DROP INDEX) leave `rows_kept` set.
#[test]
fn rows_kept() {
    let kept = |q: &str| statement_effects(q, "d").rows_kept;
    for q in [
        "ALTER TABLE t ADD INDEX i (a)",
        "ALTER TABLE t ADD COLUMN c INT NULL",
        "CREATE INDEX i ON t (a)",
        "DROP INDEX i ON t",
        "ALTER TABLE t RENAME COLUMN a TO b",
        "ALTER TABLE t ADD INDEX i (a); ALTER TABLE u DROP COLUMN x",
    ] {
        assert!(kept(q), "{q}");
    }
    for q in [
        "RENAME TABLE a TO a_old, a_new TO a",
        "ALTER TABLE t RENAME TO u",
        "ALTER TABLE t RENAME AS u",
        "ALTER TABLE t EXCHANGE PARTITION p WITH TABLE u",
        "ALTER TABLE t DROP PARTITION p",
        "ALTER TABLE t TRUNCATE PARTITION p",
        "ALTER TABLE t DISCARD TABLESPACE",
        "TRUNCATE TABLE t",
        "REPAIR TABLE t",
        "CREATE TABLE t2 LIKE t",
        "CREATE TABLE t (a INT)",
        "DROP TABLE t",
        "DROP VIEW v",
        "CREATE VIEW v AS SELECT 1",
        "ALTER TABLE t ADD INDEX i (a); TRUNCATE TABLE t",
        "ALTER TABLE t ADD INDEX i (a); DROP TABLE u",
        "INSERT INTO t VALUES (1)",
        "",
    ] {
        assert!(!kept(q), "{q:?}");
    }
}

#[test]
fn alter_table() {
    assert_eq!(t("ALTER TABLE t ADD COLUMN x INT"), names(&[("d", "t")]));
    assert_eq!(
        t("alter table `s`.`my t` drop column x"),
        names(&[("s", "my t")])
    );
    assert_eq!(
        t("ALTER ONLINE IGNORE TABLE IF EXISTS s.t ENGINE=InnoDB"),
        names(&[("s", "t")])
    );
    assert_eq!(
        t("ALTER TABLE t RENAME TO s2.t2"),
        names(&[("d", "t"), ("s2", "t2")])
    );
    assert_eq!(
        t("ALTER TABLE t RENAME AS t2"),
        names(&[("d", "t"), ("d", "t2")])
    );
    assert_eq!(
        t("ALTER TABLE t RENAME t2"),
        names(&[("d", "t"), ("d", "t2")])
    );
    assert_eq!(
        t("ALTER TABLE t ADD x INT, RENAME TO t2"),
        names(&[("d", "t"), ("d", "t2")])
    );
    assert_eq!(
        t("ALTER TABLE t RENAME COLUMN a TO b"),
        names(&[("d", "t")])
    );
    assert_eq!(
        t("ALTER TABLE t RENAME INDEX a TO b, RENAME KEY c TO e"),
        names(&[("d", "t")])
    );
    assert_eq!(
        t("ALTER TABLE t EXCHANGE PARTITION p0 WITH TABLE `x`.`t2` WITHOUT VALIDATION"),
        names(&[("d", "t"), ("x", "t2")])
    );
    assert_eq!(
        t("ALTER TABLE t CONVERT TABLE t2 TO PARTITION p2 VALUES LESS THAN (10)"),
        names(&[("d", "t"), ("d", "t2")])
    );
    assert_eq!(
        t("ALTER TABLE t CONVERT PARTITION p1 TO TABLE t3"),
        names(&[("d", "t"), ("d", "t3")])
    );
    assert_eq!(
        t("ALTER TABLE t CONVERT TO CHARACTER SET utf8mb4"),
        names(&[("d", "t")])
    );
    assert_eq!(
        t("ALTER TABLE t ADD CONSTRAINT fk FOREIGN KEY (a) REFERENCES p (id)"),
        names(&[("d", "t")])
    );
    assert_eq!(
        t("ALTER TABLE t COMMENT 'rename to x'"),
        names(&[("d", "t")])
    );
    assert_eq!(
        t("ALTER TABLE t ADD c INT DEFAULT (1), ALGORITHM=INPLACE, LOCK=NONE"),
        names(&[("d", "t")])
    );
    assert_eq!(
        t("ALTER TABLE t TRUNCATE PARTITION p0"),
        names(&[("d", "t")])
    );
    assert_eq!(
        t("ALTER TABLE `select`.`from` ADD x INT"),
        names(&[("select", "from")])
    );
    assert_eq!(t("ALTER TABLE t1 ADD x INT"), names(&[("d", "t1")]));
    assert_eq!(t("ALTER TABLE 1t ADD x INT"), names(&[("d", "1t")]));
}

#[test]
fn drop_table() {
    assert_eq!(t("DROP TABLE a"), names(&[("d", "a")]));
    assert_eq!(
        t("DROP TABLE IF EXISTS a, s.b, `c` RESTRICT"),
        names(&[("d", "a"), ("s", "b"), ("d", "c")])
    );
    assert_eq!(
        t("DROP TABLE `a`,`b` /* generated by server */"),
        names(&[("d", "a"), ("d", "b")])
    );
    assert_eq!(
        t("DROP TEMPORARY TABLE IF EXISTS `tmp`"),
        names(&[("d", "tmp")])
    );
    assert_eq!(
        t("DROP /*!40005 TEMPORARY */ TABLE IF EXISTS `tmp`"),
        names(&[("d", "tmp")])
    );
    assert_eq!(t("drop table a, a"), names(&[("d", "a")]));
}

#[test]
fn rename_table() {
    assert_eq!(t("RENAME TABLE a TO b"), names(&[("d", "a"), ("d", "b")]));
    assert_eq!(
        t("RENAME TABLE a TO b, s.c TO `s2`.`d`"),
        names(&[("d", "a"), ("d", "b"), ("s", "c"), ("s2", "d")])
    );
    assert_eq!(
        t("RENAME TABLES IF EXISTS a WAIT 5 TO b, c NOWAIT TO e"),
        names(&[("d", "a"), ("d", "b"), ("d", "c"), ("d", "e")])
    );
    assert_eq!(
        t("RENAME TABLE mv TO mv_old, mv_new TO mv"),
        names(&[("d", "mv"), ("d", "mv_old"), ("d", "mv_new")])
    );
    assert!(t("RENAME USER a TO b").is_empty());
}

#[test]
fn truncate_repair_optimize() {
    assert_eq!(t("TRUNCATE TABLE s.t"), names(&[("s", "t")]));
    assert_eq!(t("truncate t"), names(&[("d", "t")]));
    assert_eq!(t("TRUNCATE TABLE t WAIT 3"), names(&[("d", "t")]));
    assert_eq!(
        t("REPAIR NO_WRITE_TO_BINLOG TABLE a, s.b QUICK"),
        names(&[("d", "a"), ("s", "b")])
    );
    assert_eq!(t("REPAIR LOCAL TABLE a"), names(&[("d", "a")]));
    assert!(t("OPTIMIZE TABLE a, b").is_empty());
    assert!(t("ANALYZE TABLE a").is_empty());
    assert!(t("CHECK TABLE a").is_empty());
}

#[test]
fn create_table() {
    assert_eq!(
        t("CREATE TABLE t (id INT PRIMARY KEY)"),
        names(&[("d", "t")])
    );
    assert_eq!(
        t("CREATE TABLE IF NOT EXISTS s.t (id INT)"),
        names(&[("s", "t")])
    );
    assert_eq!(t("CREATE TEMPORARY TABLE t (id INT)"), names(&[("d", "t")]));
    assert_eq!(
        t("CREATE OR REPLACE TABLE t (id INT)"),
        names(&[("d", "t")])
    );
    assert_eq!(t("CREATE TABLE t2 LIKE s.t1"), names(&[("d", "t2")]));
    assert_eq!(t("CREATE TABLE t2 (LIKE t1)"), names(&[("d", "t2")]));
    assert_eq!(
        t("CREATE TABLE t2 AS SELECT * FROM t1 JOIN t3"),
        names(&[("d", "t2")])
    );
    assert_eq!(t("CREATE TABLE t2 SELECT a FROM t1"), names(&[("d", "t2")]));
    assert_eq!(
        t("CREATE TABLE `t2` (\n  `a` int DEFAULT NULL\n) START TRANSACTION"),
        names(&[("d", "t2")])
    );
    assert_eq!(t("CREATE TABLE \"q\".\"t\" (a INT)"), names(&[("q", "t")]));
}

#[test]
fn indexes() {
    assert_eq!(t("CREATE INDEX i ON t (a)"), names(&[("d", "t")]));
    assert_eq!(
        t("CREATE UNIQUE INDEX i USING BTREE ON s.t (a, b)"),
        names(&[("s", "t")])
    );
    assert_eq!(
        t("CREATE OR REPLACE ONLINE INDEX IF NOT EXISTS i ON t (a)"),
        names(&[("d", "t")])
    );
    assert_eq!(
        t("CREATE FULLTEXT INDEX ft ON `t` (body)"),
        names(&[("d", "t")])
    );
    assert_eq!(t("DROP INDEX i ON s.t"), names(&[("s", "t")]));
    assert_eq!(
        t("DROP INDEX IF EXISTS `i` ON `t` ALGORITHM=INPLACE"),
        names(&[("d", "t")])
    );
    assert_eq!(t("DROP INDEX `PRIMARY` ON t"), names(&[("d", "t")]));
}

#[test]
fn views() {
    assert_eq!(t("CREATE VIEW v AS SELECT * FROM t"), names(&[("d", "v")]));
    assert_eq!(
        t("CREATE ALGORITHM=UNDEFINED DEFINER=`root`@`localhost` SQL SECURITY DEFINER VIEW `s`.`v` AS select 1 AS `1`"),
        names(&[("s", "v")])
    );
    assert_eq!(
        t("CREATE OR REPLACE DEFINER='u'@'%' VIEW v (a) AS SELECT 1"),
        names(&[("d", "v")])
    );
    assert_eq!(
        t("CREATE DEFINER=root@localhost VIEW v AS SELECT 1"),
        names(&[("d", "v")])
    );
    assert_eq!(
        t("CREATE DEFINER=CURRENT_USER() VIEW v AS SELECT 1"),
        names(&[("d", "v")])
    );
    assert_eq!(
        t("CREATE DEFINER=CURRENT_USER VIEW v AS SELECT 1"),
        names(&[("d", "v")])
    );
    assert_eq!(
        t("ALTER ALGORITHM=MERGE SQL SECURITY INVOKER VIEW v AS SELECT 2"),
        names(&[("d", "v")])
    );
    assert_eq!(
        t("DROP VIEW IF EXISTS v1, s.v2"),
        names(&[("d", "v1"), ("s", "v2")])
    );
    assert_eq!(
        t("/*!50001 CREATE ALGORITHM=UNDEFINED */\n/*!50013 DEFINER=`root`@`localhost` SQL SECURITY DEFINER */\n/*!50001 VIEW `v` AS select 1 */"),
        names(&[("d", "v")])
    );
}

#[test]
fn databases() {
    assert_eq!(t("DROP DATABASE x"), names(&[("x", "*")]));
    assert_eq!(t("DROP SCHEMA IF EXISTS `x y`"), names(&[("x y", "*")]));
    assert_eq!(t("CREATE OR REPLACE DATABASE x"), names(&[("x", "*")]));
    assert!(t("CREATE DATABASE x").is_empty());
    assert!(t("CREATE DATABASE IF NOT EXISTS x CHARACTER SET utf8mb4").is_empty());
    assert!(t("ALTER DATABASE x CHARACTER SET utf8mb4").is_empty());
}

#[test]
fn comments() {
    assert_eq!(
        t("/* app=x */ ALTER TABLE t ADD x INT"),
        names(&[("d", "t")])
    );
    assert_eq!(t("-- note\nDROP TABLE a"), names(&[("d", "a")]));
    assert_eq!(t("# note\nDROP TABLE a"), names(&[("d", "a")]));
    assert_eq!(
        t("ALTER TABLE /* old */ t /* RENAME TO x */ ADD y INT"),
        names(&[("d", "t")])
    );
    assert_eq!(t("/*!50001 DROP TABLE t2 */"), names(&[("d", "t2")]));
    assert_eq!(t("/*!DROP TABLE t2*/"), names(&[("d", "t2")]));
    assert_eq!(t("/*M!100100 DROP TABLE t3 */"), names(&[("d", "t3")]));
    assert_eq!(t("/*M! DROP TABLE t3 */"), names(&[("d", "t3")]));
    assert_eq!(
        t("ALTER TABLE t /*!50100 RENAME TO t5 */"),
        names(&[("d", "t"), ("d", "t5")])
    );
    assert!(t("/* DROP TABLE t */ SELECT 1").is_empty());
}

#[test]
fn not_ddl() {
    for q in [
        "",
        "   ",
        "BEGIN",
        "COMMIT",
        "GRANT SELECT ON d.t TO 'u'@'%'",
        "REVOKE ALL ON *.* FROM u",
        "CREATE USER 'u'@'%' IDENTIFIED BY 'p'",
        "ALTER USER u IDENTIFIED BY 'x'",
        "DROP USER IF EXISTS u",
        "SET PASSWORD FOR u = 'x'",
        "SET GLOBAL read_only = 1",
        "FLUSH TABLES",
        "FLUSH PRIVILEGES",
        "INSERT INTO t VALUES (1)",
        "UPDATE t SET a = 1",
        "DELETE FROM t",
        "REPLACE INTO t VALUES (1)",
        "SELECT * FROM t",
        "CREATE TRIGGER tr BEFORE INSERT ON t FOR EACH ROW SET NEW.a = 1",
        "CREATE DEFINER=`root`@`localhost` TRIGGER tr AFTER DELETE ON t FOR EACH ROW BEGIN DELETE FROM t2; DROP TABLE x; END",
        "CREATE PROCEDURE p() BEGIN DROP TABLE x; END",
        "CREATE DEFINER=`root`@`%` FUNCTION f() RETURNS INT RETURN 1",
        "CREATE EVENT e ON SCHEDULE EVERY 1 DAY DO TRUNCATE t",
        "DROP PROCEDURE IF EXISTS p",
        "DROP TRIGGER tr",
        "DROP EVENT e",
        "ALTER EVENT e DISABLE",
        "INSTALL PLUGIN x SONAME 'x.so'",
        "CREATE SEQUENCE s",
        "XA START X'31'",
        "ANALYZE TABLE t",
    ] {
        assert!(t(q).is_empty(), "{q:?} -> {:?}", t(q));
    }
}

#[test]
fn multiple_statements_and_odd_input() {
    assert_eq!(
        t("DROP TABLE a; DROP TABLE b"),
        names(&[("d", "a"), ("d", "b")])
    );
    assert_eq!(t("ALTER TABLE"), names(&[]));
    assert_eq!(t("DROP TABLE"), names(&[]));
    assert_eq!(t("RENAME TABLE a"), names(&[("d", "a")]));
    assert_eq!(t("RENAME TABLE a TO"), names(&[("d", "a")]));
    assert_eq!(t("TRUNCATE"), names(&[]));
    assert_eq!(t("CREATE INDEX i"), names(&[]));
    // Tokenizer failure: DDL-looking statements report the whole default schema.
    assert_eq!(
        t("ALTER TABLE t COMMENT 'unterminated"),
        names(&[("d", "*")])
    );
    assert_eq!(t("/* x */ DROP TABLE `unterminated"), names(&[("d", "*")]));
    assert!(t("SELECT 'unterminated").is_empty());
    // Unqualified names with an empty default schema.
    assert_eq!(
        statement_effects("DROP TABLE a", "").tables,
        names(&[("", "a")])
    );
}

// ---------------------------------------------------------------------------------------------
// #278 — user-declared secondary indexes: the RED-TEST list's grammar half
// (tmp/out/lvs-indexes/plan/expectations.md → RED-TEST LIST → Unit; owner rulings D1, D4, D8).
//
// These cases were written RED (owner ruling D8: expectations → plan → failing tests →
// implementation) and lived on the red-test branch #305 until the declaration grammar landed.
// lv-super's ruling on #305 (msg on 2026-11-27, applied in `2c4a183`) moved them off that PR and
// here, "against the real public API", because `lib is every worker's gate` and the lib suite is
// never red: they test the grammar of `src/analyze/decls.rs` through the public
// `crate::analyze::parse_definition`, and none of them pub-ified a private item. Nothing was
// weakened, skipped or deleted in the move; each case keeps its own assertions. The one row of the
// list that is NOT this implementation's — E9's per-flavor `Kind` split — left for
// `index_kind_supported_per_flavor` in `tests/indexes.rs` (declared red, cites #332).
//
// Every case keeps the (a)/(b)/(c) labels of its expectations.md row: (a) the definition/statement
// table as the user writes it, (b) the original db (pinned corpora `A`/`B` — nothing invented),
// (c) the resulting view-table DDL, asserted here at the grammar level (the integration half is
// tests/indexes.rs).
// ---------------------------------------------------------------------------------------------

/// (a) of a #278 case: the `definition` cell as the user writes it (form S) — the `CREATE VIEW`
/// plus its free-standing follow-up statements (D1: "follow up statements, as if someone would
/// write them manually"), split at top-level `;`.
fn script(view: &str, select: &str, decls: &[&str]) -> String {
    let mut s = format!("CREATE VIEW {view} AS {select}");
    for d in decls {
        s.push_str("; ");
        s.push_str(d);
    }
    s.push(';');
    s
}

/// The pinned corpora of expectations.md ("Corpora (pinned, existing only)"): `B`'s `items` is
/// what H1/H4 aggregate, `A`'s `entities` what H2/H8 project. Only their column names appear in
/// the (a) scripts below; the data itself belongs to the integration half (tests/indexes.rs).
const SEL_TOTALS: &str = "SELECT owner_id, SUM(amount) AS total, COUNT(*) AS n \
                          FROM items GROUP BY owner_id";
const SEL_STATUS: &str = "SELECT id, grp, status FROM entities";
const SEL_NAMES: &str = "SELECT id, name FROM entities";

/// (c) probe for the parse cases: everything the definition parse keeps of `def`. A correct
/// implementation must expose the declared index — its name, its kind and its columns in order —
/// on the parse result it hands the planner, so the parse result's own rendering is the honest
/// probe of "the parse kept the declaration". This is the whole surface the grammar half of the
/// list has: `parse_definition` (src/analyze/parse.rs) hands the planner a `ParsedDef`, and
/// #278 put the declaration AST on it (`decls`, src/analyze/decls.rs) beside the byte-unchanged
/// `definition_hash`, so the rendering of that parse result is what a declaration survives in.
fn kept(def: &str) -> String {
    match crate::analyze::parse_definition(def) {
        Ok(p) => format!("{p:?}"),
        Err(e) => format!("PARSE ERROR: {e:#}"),
    }
}

/// The error text of a refused definition or of its refused follow-up statements, or `""` when
/// everything parses. A refused declaration is that statement's refusal alone (owner 2026-12-01:
/// the view is maintained without it), so it is read off `ParsedDef::refused`, not off an error.
fn refusal(def: &str) -> String {
    match crate::analyze::parse_definition(def) {
        Ok(p) => p
            .refused
            .iter()
            .map(|r| r.reason.as_str())
            .collect::<Vec<_>>()
            .join("; "),
        Err(e) => format!("{e:#}"),
    }
}

/// (c) probe for the clauses lazyview reads and ignores (owner 2026-12-03): the WARN each of them
/// earns, one line each, in the order the script writes them. A clause that is not in
/// `ParsedDef::ignored` — because it is a declaration, or because the parser refused it — is not
/// here, which is what makes "ignored, with one warning" distinguishable from "applied" and from
/// "refused".
fn warnings(def: &str) -> Vec<String> {
    match crate::analyze::parse_definition(def) {
        Ok(p) => p.ignored.iter().map(|i| i.warning()).collect(),
        Err(e) => panic!("the definition must parse: {def}\n  {e:#}"),
    }
}

/// (c) probe: the declared index set the parse kept, rendered `name|cols|unique|fulltext` so a
/// test can compare two spellings of the same index and say plainly that they are the same. The
/// ACCEPTED set — `ParsedDef::decls`, what the engine converges the table to — not the raw grammar
/// output: a declaration the cross-checks refuse (E3, E10) declares nothing.
fn declared(def: &str) -> Vec<String> {
    match crate::analyze::parse_definition(def) {
        Ok(p) => p
            .decls
            .iter()
            .map(|d| {
                format!(
                    "{}|{}|{}|{}",
                    d.name,
                    d.cols.join(","),
                    d.unique,
                    d.fulltext
                )
            })
            .collect(),
        Err(e) => panic!("the definition must parse: {def}\n  {e:#}"),
    }
}

/// (c) probe: the PRIMARY KEY the parse kept, rendered `name|cols` (`name` empty when the statement
/// left it unnamed), or `""` when the definition declares none. The ACCEPTED declaration —
/// `ParsedDef::pk`, the one key per view the engine resolves against the layout — so a key the
/// cross-checks refuse (the grammar's own column checks, and the column-set rule of
/// [`crate::target::decls::plan_pk`]) declares nothing here; a refused one shows up in [`refusal`]
/// instead.
fn declared_pk(def: &str) -> String {
    match crate::analyze::parse_definition(def) {
        Ok(p) => match p.pk {
            Some(k) => format!("{}|{}", k.name.unwrap_or_default(), k.cols.join(",")),
            None => String::new(),
        },
        Err(e) => panic!("the definition must parse: {def}\n  {e:#}"),
    }
}

/// `hay` mentions `needle` (case-insensitively).
fn mentions(hay: &str, needle: &str) -> bool {
    hay.to_ascii_lowercase()
        .contains(&needle.to_ascii_lowercase())
}

/// H1, H2, H3, H4 (a)→(c): `CREATE [UNIQUE|FULLTEXT] INDEX <name> ON <view>(cols)` as a
/// follow-up statement is recognized into `{ name, unique/fulltext, table, cols in order }`.
///
/// GREEN with the grammar: `parse_decl` (src/analyze/decls.rs) recognizes the statement into an
/// `IndexDecl { name, unique, fulltext, table, cols }` and `ParsedDef::decls` carries it to the
/// planner, so all of it survives the parse.
#[test]
fn parses_index_declarations() {
    for (case, view, select, decl, name, cols, kind) in [
        (
            "H1",
            "item_totals",
            SEL_TOTALS,
            "CREATE INDEX i_total ON item_totals (total)",
            "i_total",
            vec!["total"],
            "",
        ),
        (
            "H2",
            "entity_status",
            SEL_STATUS,
            "CREATE UNIQUE INDEX u_status_grp ON entity_status (status, grp)",
            "u_status_grp",
            vec!["status", "grp"],
            "unique",
        ),
        (
            "H3",
            "entity_names",
            SEL_NAMES,
            "CREATE FULLTEXT INDEX ft_name ON entity_names (name)",
            "ft_name",
            vec!["name"],
            "fulltext",
        ),
        (
            "H4",
            "item_totals",
            SEL_TOTALS,
            "CREATE INDEX i_tot_ent ON item_totals (total, owner_id)",
            "i_tot_ent",
            vec!["total", "owner_id"],
            "",
        ),
    ] {
        let def = script(view, select, &[decl]);
        let kept = kept(&def);
        assert!(
            !kept.starts_with("PARSE ERROR"),
            "{case} (a) is refused outright: {kept}\n  (a): {def}\n  (c): the view table carries \
             {name} over ({}) — impossible while the declaration does not parse",
            cols.join(", "),
        );
        assert!(
            mentions(&kept, name),
            "{case} (c): the parse does not keep the declared index name `{name}`: {kept}"
        );
        assert!(
            mentions(&kept, "CREATE INDEX")
                || mentions(&kept, "CREATE UNIQUE INDEX")
                || mentions(&kept, "CREATE FULLTEXT INDEX"),
            "{case} (a): the follow-up statement itself is gone from the parse result: {kept}"
        );
        if !kind.is_empty() {
            assert!(
                mentions(&kept, kind),
                "{case} (c): the declared kind `{kind}` is not recorded: {kept}"
            );
        }
        // (c) asserts the column set in SEQ_IN_INDEX order, so a parse that keeps them in another
        // order (or only one of them) is a failure — H4: "(owner_id, total) fails the test".
        let mut at = 0usize;
        for c in &cols {
            let found = kept.to_ascii_lowercase()[at..]
                .find(&c.to_ascii_lowercase())
                .map(|i| at + i);
            assert!(
                found.is_some(),
                "{case} (c): column `{c}` of the declared key is missing, or out of order, in {kept}"
            );
            at = found.unwrap() + 1;
        }
    }
}

/// H1-H4, E2 (a): one `CREATE VIEW` and its follow-up `CREATE INDEX` statements are ONE script —
/// split at top-level `;`, with comments and `;` whitespace ignored (D1, form S of
/// expectations.md).
///
/// The seam that answers it now: `split_statements` (src/analyze/decls.rs) splits a definition at
/// top-level `;`, so `parse_definition` takes the `CREATE VIEW` and its follow-up statements as
/// one script instead of refusing anything but one statement.
#[test]
fn index_declaration_after_create_view_is_one_script() {
    let cases = [
        (
            "H1",
            script(
                "item_totals",
                SEL_TOTALS,
                &["CREATE INDEX i_total ON item_totals (total)"],
            ),
        ),
        (
            "H4",
            script(
                "item_totals",
                SEL_TOTALS,
                &["CREATE INDEX i_tot_ent ON item_totals (total, owner_id)"],
            ),
        ),
        // E2 (a): "the follow-up statement written twice".
        (
            "E2",
            script(
                "item_totals",
                SEL_TOTALS,
                &[
                    "CREATE INDEX i_total ON item_totals (total)",
                    "CREATE INDEX i_total ON item_totals (total)",
                ],
            ),
        ),
    ];
    for (case, def) in cases {
        let kept = kept(&def);
        assert!(
            !kept.starts_with("PARSE ERROR"),
            "{case} (a): a CREATE VIEW with its follow-up CREATE INDEX statements is one script \
             (D1), it is refused: {kept}"
        );
        assert!(
            mentions(&kept, "i_total") || mentions(&kept, "i_tot_ent"),
            "{case} (c): the declaration of the second statement is not kept: {kept}"
        );
    }
    // (a) with the comments and whitespace a hand-written cell has: `-- note`, `/* */`, `#`,
    // and blank lines between the statements (the same G2 handling of src/analyze/parse.rs:216-231).
    let commented =
        "CREATE VIEW item_totals AS SELECT owner_id, SUM(amount) AS total, COUNT(*) AS n \
                     FROM items GROUP BY owner_id;\n  -- declared later, by hand\n \
                     /* a block comment */\nCREATE INDEX i_total ON item_totals (total);\n#\n";
    let kept = kept(commented);
    assert!(
        !kept.starts_with("PARSE ERROR"),
        "H1 (a): comments and whitespace between the statements of the script break it: {kept}"
    );
    assert!(mentions(&kept, "i_total"), "H1 (c): {kept}");
}

/// An engine never dies on a bad definition row. `lc_live` (run 46445989492, base seed
/// 449713546835) killed the engine on every flavor with its empty definition: `decls_hash` sliced
/// `statements[1..]` of a script that has no statement at all. Every entry point that splits a
/// script answers such a definition with the parse's own error (or `None`, or nothing declared),
/// and the other negative rows of that test (`garbage`, `invalid SQL`) are one statement that
/// declares nothing.
#[test]
fn a_definition_without_a_statement_is_an_error_not_a_panic() {
    use crate::analyze::{
        body_hash, decls_hash, definition_hash, definition_name, parse_definition, parsed_decls,
    };
    for def in [
        "",
        " \n\t ",
        ";",
        " ; ;; ",
        "-- only a comment",
        "/* a block */ ; # and a hash comment\n",
    ] {
        for (what, r) in [
            ("decls_hash", decls_hash(def)),
            ("body_hash", body_hash(def)),
        ] {
            let e = format!("{:#}", r.expect_err(&format!("{what}({def:?})")));
            assert!(
                e.starts_with("the definition is empty"),
                "{what}({def:?}): {e}"
            );
        }
        assert!(parse_definition(def).is_err(), "{def:?}");
        assert_eq!(definition_name(def), None, "{def:?}");
        assert!(parsed_decls(def).is_empty(), "{def:?}");
    }
    for def in [
        "this is not sql at all",
        "CREATE VIEW v_bad_sql AS SELEC id FRM orders WHERE",
    ] {
        assert_eq!(decls_hash(def).unwrap(), definition_hash(""), "{def}");
        assert_eq!(body_hash(def).unwrap(), definition_hash(def), "{def}");
        assert!(parse_definition(def).is_err(), "{def}");
        assert_eq!(definition_name(def), None, "{def}");
        assert!(parsed_decls(def).is_empty(), "{def}");
    }
}

/// #471: a declaration appended to (or taken from) a definition is not a change of the view, also
/// when the one-statement definition ends in `;`, which [`body_hash`] keeps in its hash. The
/// reload compares the own statements (`same_body`), and a restart accepts every form the same
/// statement is saved under (`body_hashes`); a different statement matches neither.
#[test]
fn a_declaration_after_a_semicolon_keeps_the_view() {
    use crate::analyze::{body_hash, body_hashes, same_body};
    let view = "CREATE VIEW v AS SELECT id, s FROM t";
    let idx = "CREATE INDEX i ON v (s)";
    for one in [view.to_string(), format!("{view};"), format!("{view} ;\n")] {
        let saved = body_hash(&one).unwrap();
        let mut appended = vec![format!("{one}; {idx}")];
        if one.trim_end().ends_with(';') {
            appended.push(format!("{one}\n{idx};"));
        }
        for with in appended {
            assert!(same_body(&one, &with), "{one:?} -> {with:?}");
            assert!(same_body(&with, &one), "{with:?} -> {one:?}");
            assert!(body_hashes(&with).contains(&saved), "{one:?} -> {with:?}");
            assert!(
                body_hashes(&one).contains(&body_hash(&with).unwrap()),
                "{with:?} -> {one:?}"
            );
        }
    }
    let other = "CREATE VIEW v AS SELECT id, s FROM t WHERE id > 1";
    assert!(!same_body(view, &format!("{other}; {idx}")));
    assert!(
        !body_hashes(&format!("{other}; {idx}")).contains(&body_hash(&format!("{view};")).unwrap())
    );
    assert!(
        !same_body("", ""),
        "a definition that does not split is never the same"
    );
}

/// E8 (a)→(c) as the owner re-ruled it on 2026-12-03 ("allow syntax … warnings"; "then we should
/// support reading alter table statement"): an index OPTION lazyview does not implement is read
/// and ignored, and the index IS built from its name, its kind and its columns — one WARN per
/// option, no failed record. The old behavior (refuse the whole statement at parse) made a dump
/// that MySQL wrote lose its index for nothing.
///
/// What is left of E8's (c) for these forms: the statement still has to *mean* one index, so the
/// three constructs that change which index it is are handled by
/// [`skips_an_index_lazyview_cannot_mean`] and the text the parser cannot read at all by
/// [`rejects_unterminated_or_trailing_garbage_index`].
///
/// The seam that answers it now: `index_body`/`index_options` (src/analyze/decls.rs) collect each
/// of these as one [`crate::analyze::IgnoredClause`] and keep the declaration.
#[test]
fn ignores_unimplemented_index_options() {
    for (what, decl, needle) in [
        (
            "prefix length",
            "CREATE INDEX i_pre ON item_totals (total(4))",
            "a prefix length total(4)",
        ),
        (
            "USING method clause",
            "CREATE INDEX i_h ON item_totals (total) USING HASH",
            "USING HASH",
        ),
        (
            "WITH storage options",
            "CREATE INDEX i_o ON item_totals (total) WITH (fillfactor=70)",
            "WITH storage options",
        ),
        (
            "index COMMENT",
            "CREATE INDEX i_c ON item_totals (total) COMMENT 'by hand'",
            "an index COMMENT",
        ),
        (
            "ALGORITHM clause",
            "CREATE INDEX i_a ON item_totals (total) ALGORITHM=INPLACE",
            "ALGORITHM=INPLACE",
        ),
        (
            "LOCK clause",
            "CREATE INDEX i_l ON item_totals (total) LOCK=NONE",
            "LOCK=NONE",
        ),
        (
            "INVISIBLE index",
            "CREATE INDEX i_i ON item_totals (total) INVISIBLE",
            "INVISIBLE",
        ),
        (
            "KEY_BLOCK_SIZE",
            "CREATE INDEX i_k ON item_totals (total) KEY_BLOCK_SIZE=16",
            "KEY_BLOCK_SIZE",
        ),
        (
            "per-column sort order",
            "CREATE INDEX i_d ON item_totals (total DESC, owner_id)",
            "a DESC sort order",
        ),
        // The same option on the `ALTER TABLE … ADD INDEX` spelling, which reads one grammar.
        (
            "USING on the ALTER spelling",
            "ALTER TABLE item_totals ADD INDEX i_h (total) USING BTREE",
            "USING BTREE",
        ),
    ] {
        let def = script("item_totals", SEL_TOTALS, &[decl]);
        assert!(
            refusal(&def).is_empty(),
            "E8 (c) as re-ruled: `{decl}` must be accepted and ignored, it was refused: {}",
            refusal(&def)
        );
        // The index itself survives, name, kind and columns intact: `i_d` still indexes both
        // columns, `i_pre` still indexes `total` (whole, which is what the budget check of the
        // target then answers for — #469's record).
        // The index's own name: the word after the INDEX/KEY keyword of the clause.
        let name = decl
            .split_whitespace()
            .skip_while(|w| !(w.eq_ignore_ascii_case("INDEX") || w.eq_ignore_ascii_case("KEY")))
            .nth(1)
            .unwrap_or_default();
        assert!(
            mentions(&declared(&def).join(" "), name),
            "E8 (c): the option of `{decl}` must not cost the index itself: {:?}",
            declared(&def)
        );
        let w = warnings(&def);
        assert!(
            w.iter().any(|x| mentions(x, needle)),
            "E8 (c): `{decl}` must warn about {what} (`{needle}`); it says {w:?}"
        );
        assert!(
            w.iter()
                .all(|x| mentions(x, "not implemented yet") && mentions(x, "is ignored")),
            "E8 (c): every ignored option is a `not implemented yet … is ignored` WARN: {w:?}"
        );
        assert!(
            w.iter().any(|x| mentions(x, name)),
            "E8 (c): the option's WARN must name the index it was ignored on (`{name}`): {w:?}"
        );
    }
    // One WARN per option, not one per statement: this statement carries five of them.
    let five = script(
        "item_totals",
        SEL_TOTALS,
        &["CREATE INDEX i_all ON item_totals (total(4) DESC) USING HASH COMMENT 'x' INVISIBLE"],
    );
    assert_eq!(
        warnings(&five).len(),
        5,
        "one WARN per ignored option of `{five}`"
    );
    assert_eq!(
        declared(&five),
        vec!["i_all|total|false|false"],
        "the options change nothing of the index lazyview builds"
    );
}

/// E8 (c) with the owner's ruling of 2026-12-03 applied: an index lazyview *cannot mean* — a
/// functional index, a partial index, a SPATIAL one — is not built under a different meaning. The
/// one index is skipped with one WARN, and a skip is not a failure: no refused declaration, so no
/// failed record and no ERROR (owner 2026-12-03: "skip that one index with one WARN (no failed
/// record)"). The rest of the script is untouched.
#[test]
fn skips_an_index_lazyview_cannot_mean() {
    for (what, decl, needle) in [
        (
            "expression (functional) index",
            "CREATE INDEX i_up ON item_totals ((UPPER(total)))",
            "functional",
        ),
        (
            "partial-index WHERE clause",
            "CREATE INDEX i_e ON item_totals (total) WHERE total > 0",
            "WHERE",
        ),
        (
            "SPATIAL index",
            "CREATE SPATIAL INDEX i_sp ON item_totals (total)",
            "SPATIAL",
        ),
        (
            "functional part on the ALTER spelling",
            "ALTER TABLE item_totals ADD INDEX i_up ((UPPER(total)))",
            "functional",
        ),
    ] {
        let def = script("item_totals", SEL_TOTALS, &[decl]);
        assert!(
            refusal(&def).is_empty(),
            "E8 (c): `{decl}` names an index lazyview cannot mean: it is skipped with a WARN, not \
             refused ({})",
            refusal(&def)
        );
        assert!(
            declared(&def).is_empty(),
            "E8 (c): `{decl}` must build no index: {:?}",
            declared(&def)
        );
        let w = warnings(&def);
        assert_eq!(
            w.len(),
            1,
            "E8 (c): the skipped index of `{decl}` says exactly one WARN"
        );
        assert!(
            mentions(&w[0], "not implemented yet") && mentions(&w[0], needle),
            "E8 (c): the WARN of {what} must say `not implemented yet` and name it ({needle}): {}",
            w[0]
        );
    }
    // Only THAT index is skipped: the plain one of the same statement is declared as always, and
    // the skipped one says one WARN.
    let def = script(
        "item_totals",
        SEL_TOTALS,
        &["ALTER TABLE item_totals ADD INDEX i_up ((UPPER(total))), ADD INDEX i_total (total)"],
    );
    assert_eq!(
        declared(&def),
        vec!["i_total|total|false|false"],
        "a skipped index never takes the clause beside it down"
    );
    assert_eq!(
        warnings(&def).len(),
        1,
        "one WARN for the one skipped index"
    );
}

/// The owner's ruling of 2026-12-03 ("then we should support reading alter table statement", with
/// lv-super's binding: READING is an accepted input spelling, what lazyview RUNS on the target is
/// unchanged): `ALTER TABLE <view> ADD [UNIQUE|FULLTEXT] {INDEX|KEY} <name> (cols)` declares the
/// same index as the `CREATE … INDEX` spelling — same name, same kind, same columns in order.
///
/// The seam that answers it now: `parse_alter_clause` (src/analyze/decls.rs) reads every MySQL
/// spelling of the ADD-index clause through the same `index_body` as `parse_index`, into the same
/// [`crate::analyze::IndexDecl`].
#[test]
fn parses_alter_table_add_index_declarations() {
    for (what, view, select, decl, name, cols, unique, fulltext) in [
        (
            "ADD INDEX",
            "item_totals",
            SEL_TOTALS,
            "ALTER TABLE item_totals ADD INDEX i_total (total)",
            "i_total",
            vec!["total"],
            false,
            false,
        ),
        (
            "ADD KEY (the synonym a dump uses)",
            "item_totals",
            SEL_TOTALS,
            "ALTER TABLE item_totals ADD KEY i_tot_ent (total, owner_id)",
            "i_tot_ent",
            vec!["total", "owner_id"],
            false,
            false,
        ),
        (
            "ADD INDEX with no name keyword before the columns",
            "item_totals",
            SEL_TOTALS,
            "ALTER TABLE item_totals ADD INDEX i_owner (owner_id)",
            "i_owner",
            vec!["owner_id"],
            false,
            false,
        ),
        (
            "ADD UNIQUE INDEX",
            "entity_status",
            SEL_STATUS,
            "ALTER TABLE entity_status ADD UNIQUE INDEX u_status_grp (status, grp)",
            "u_status_grp",
            vec!["status", "grp"],
            true,
            false,
        ),
        (
            "ADD UNIQUE (no INDEX keyword at all)",
            "entity_status",
            SEL_STATUS,
            "ALTER TABLE entity_status ADD UNIQUE u_status_grp (status, grp)",
            "u_status_grp",
            vec!["status", "grp"],
            true,
            false,
        ),
        (
            "ADD CONSTRAINT name UNIQUE INDEX",
            "entity_status",
            SEL_STATUS,
            "ALTER TABLE entity_status ADD CONSTRAINT u_status_grp UNIQUE INDEX (status, grp)",
            "u_status_grp",
            vec!["status", "grp"],
            true,
            false,
        ),
        (
            "ADD FULLTEXT",
            "entity_names",
            SEL_NAMES,
            "ALTER TABLE entity_names ADD FULLTEXT INDEX ft_name (name)",
            "ft_name",
            vec!["name"],
            false,
            true,
        ),
        (
            "quoted names",
            "item_totals",
            SEL_TOTALS,
            "ALTER TABLE item_totals ADD INDEX `i_total` (`total`)",
            "i_total",
            vec!["total"],
            false,
            false,
        ),
    ] {
        let def = script(view, select, &[decl]);
        let want = format!("{name}|{}|{unique}|{fulltext}", cols.join(","));
        assert!(
            refusal(&def).is_empty(),
            "{what}: `{decl}` is a declaration this grammar applies: {}",
            refusal(&def)
        );
        assert_eq!(declared(&def), vec![want], "{what}: `{decl}`");
    }
    // One statement, several comma-separated ADD-index clauses — what `mysqldump` writes, and
    // each of them is a declaration of its own.
    let def = script(
        "entity_status",
        SEL_STATUS,
        &["ALTER TABLE entity_status ADD INDEX i_grp (grp), ADD UNIQUE i_id_status (id, status), \
           ADD KEY i_status (status)"],
    );
    assert_eq!(
        declared(&def),
        vec![
            "i_grp|grp|false|false",
            "i_id_status|id,status|true|false",
            "i_status|status|false|false",
        ],
        "the clauses of one ALTER TABLE are declared in the order written"
    );
    assert!(
        warnings(&def).is_empty(),
        "a script that asks for nothing lazyview lacks says nothing: {:?}",
        warnings(&def)
    );
}

/// The unit test the owner's ruling asks for (2026-12-03, binding 1): the two spellings of the
/// same index give EQUAL declarations, so switching a definition from one to the other is not a
/// change of the index set and re-creates nothing.
#[test]
fn the_two_spellings_of_one_index_are_one_declaration() {
    for (view, select, create, alter, want) in [
        (
            "item_totals",
            SEL_TOTALS,
            "CREATE INDEX i_total ON item_totals (total)",
            "ALTER TABLE item_totals ADD INDEX i_total (total)",
            "i_total|total|false|false",
        ),
        (
            "item_totals",
            SEL_TOTALS,
            "CREATE INDEX i_tot_ent ON item_totals (total, owner_id)",
            "ALTER TABLE item_totals ADD KEY i_tot_ent (total, owner_id)",
            "i_tot_ent|total,owner_id|false|false",
        ),
        (
            "entity_status",
            SEL_STATUS,
            "CREATE UNIQUE INDEX u_status_grp ON entity_status (status, grp)",
            "ALTER TABLE entity_status ADD UNIQUE INDEX u_status_grp (status, grp)",
            "u_status_grp|status,grp|true|false",
        ),
        (
            "entity_names",
            SEL_NAMES,
            "CREATE FULLTEXT INDEX ft_name ON entity_names (name)",
            "ALTER TABLE entity_names ADD FULLTEXT KEY ft_name (name)",
            "ft_name|name|false|true",
        ),
    ] {
        let a = crate::analyze::parse_definition(&script(view, select, &[create]))
            .expect("the CREATE spelling parses")
            .decls;
        let b = crate::analyze::parse_definition(&script(view, select, &[alter]))
            .expect("the ALTER spelling parses")
            .decls;
        assert_eq!(a.len(), 1, "{create}");
        assert_eq!(b.len(), 1, "{alter}");
        assert_eq!(a, b, "{create} vs {alter} must be ONE declaration");
        // The rendering the other probes read agrees with the equality.
        assert_eq!(declared(&script(view, select, &[create])), vec![want]);
        assert_eq!(declared(&script(view, select, &[alter])), vec![want]);
    }
}

/// The name is required in both spellings (the binding of 2026-12-03: "DROP + CREATE
/// reconciliation keys on it"), so an unnamed `ADD INDEX` is refused — refused with a message
/// that says why, and as its own clause: the named clauses of the same statement are still
/// declared.
#[test]
fn an_unnamed_add_index_is_refused_by_name() {
    for decl in [
        "ALTER TABLE item_totals ADD INDEX (total)",
        "ALTER TABLE item_totals ADD KEY (total)",
        "ALTER TABLE item_totals ADD UNIQUE (total)",
    ] {
        let def = script("item_totals", SEL_TOTALS, &[decl]);
        let err = refusal(&def);
        assert!(
            mentions(&err, "name"),
            "`{decl}` must be refused for the name it does not carry: {err}"
        );
        assert!(
            declared(&def).is_empty(),
            "`{decl}` builds no index: {:?}",
            declared(&def)
        );
        assert!(
            warnings(&def).is_empty(),
            "an unnamed index is a refusal the user must see, not a WARN that hides it: {:?}",
            warnings(&def)
        );
    }
    // Only that clause is refused: the named one beside it is declared as always.
    let def = script(
        "item_totals",
        SEL_TOTALS,
        &["ALTER TABLE item_totals ADD INDEX (n), ADD INDEX i_total (total)"],
    );
    assert_eq!(
        declared(&def),
        vec!["i_total|total|false|false"],
        "an unnamed clause never takes the named clause beside it down"
    );
    assert!(
        mentions(&refusal(&def), "name"),
        "the unnamed clause is still refused: {}",
        refusal(&def)
    );
}

/// Owner 2026-12-03, binding 2: "every OTHER clause the parser can read in an ALTER TABLE on the
/// view is ACCEPTED and IGNORED with ONE WARN per clause". Each of these is a clause lazyview has
/// a plan for elsewhere (`idx-pk-plan.md`, phase 4 / #470, the CHECK and FOREIGN KEY of the
/// source reader) or does not implement at all: none of them is a declaration, none of them is a
/// failure, each says one WARN naming the view and quoting itself.
#[test]
fn ignores_every_other_alter_clause() {
    for (what, clause, kind) in [
        // The `ADD [CONSTRAINT n] PRIMARY KEY (…)` clause is NOT here any more: the owner's ruling of
        // 2026-12-03 made it a declaration of the view, not a clause to ignore (see the key tests
        // below, and `src/analyze/decls.rs`). `DROP PRIMARY KEY` stays: a managed table always
        // carries the key the layout derives, so dropping it is nothing lazyview can do — one WARN.
        (
            "ADD COLUMN (phase 4, #470)",
            "ADD COLUMN sig VARCHAR(32) AS (CONCAT(status, '-', grp)) VIRTUAL",
            "ADD COLUMN",
        ),
        (
            "ADD a column without the keyword",
            "ADD sig INT",
            "ADD COLUMN",
        ),
        (
            "ADD FOREIGN KEY",
            "ADD CONSTRAINT fk FOREIGN KEY (grp) REFERENCES other (id)",
            "ADD FOREIGN KEY",
        ),
        (
            "ADD CHECK",
            "ADD CONSTRAINT chk CHECK (id > 0)",
            "ADD CHECK",
        ),
        ("DROP COLUMN", "DROP COLUMN grp", "DROP COLUMN"),
        ("DROP INDEX", "DROP INDEX i_grp", "DROP INDEX"),
        ("DROP PRIMARY KEY", "DROP PRIMARY KEY", "DROP PRIMARY KEY"),
        (
            "MODIFY COLUMN",
            "MODIFY COLUMN grp VARCHAR(8) NOT NULL",
            "MODIFY COLUMN",
        ),
        (
            "CHANGE COLUMN",
            "CHANGE COLUMN grp grp2 VARCHAR(8) NULL",
            "CHANGE COLUMN",
        ),
        (
            "RENAME COLUMN",
            "RENAME COLUMN grp TO grp2",
            "RENAME COLUMN",
        ),
        (
            "ALTER COLUMN",
            "ALTER COLUMN grp SET DEFAULT 'x'",
            "ALTER COLUMN",
        ),
        (
            "table option ENGINE",
            "ENGINE=InnoDB",
            "table option ENGINE",
        ),
        (
            "table option COMMENT",
            "COMMENT='from a dump'",
            "table option COMMENT",
        ),
        (
            "table option DEFAULT CHARSET",
            "DEFAULT CHARSET=utf8mb4",
            "table option DEFAULT CHARSET",
        ),
        (
            "table option ROW_FORMAT",
            "ROW_FORMAT=DYNAMIC",
            "table option ROW_FORMAT",
        ),
        (
            "table option ALGORITHM",
            "ALGORITHM=INPLACE",
            "table option ALGORITHM",
        ),
        ("table option LOCK", "LOCK=NONE", "table option LOCK"),
        (
            "table option STATS_PERSISTENT",
            "STATS_PERSISTENT=0",
            "table option STATS_PERSISTENT",
        ),
    ] {
        let decl = format!("ALTER TABLE item_totals {clause}");
        let def = script("item_totals", SEL_TOTALS, &[&decl]);
        assert!(
            refusal(&def).is_empty(),
            "{what}: `{decl}` is text the parser reads, so it is never a parse failure: {}",
            refusal(&def)
        );
        assert!(
            declared(&def).is_empty(),
            "{what}: an ignored clause is not part of the view's index set: {:?}",
            declared(&def)
        );
        let w = warnings(&def);
        assert_eq!(
            w.len(),
            1,
            "{what}: one WARN for the one clause of `{decl}`"
        );
        assert_eq!(
            w[0],
            format!(
                "item_totals: not implemented yet: {kind} ({}) is ignored",
                clause.split_whitespace().collect::<Vec<_>>().join(" ")
            ),
            "{what}: the WARN is the shape the owner ruled"
        );
    }
}

/// Owner 2026-12-03, binding 2 (with lv-super's): "the index clauses in the same statement ARE
/// applied (no whole-statement refusal). Ignored clauses are NOT part of the index declaration
/// set (changing them re-creates nothing) and write no failed record". A dump's one statement,
/// with the index it names and the primary key it names.
#[test]
fn a_multi_clause_alter_applies_its_index_clauses() {
    let def = script(
        "entity_status",
        SEL_STATUS,
        &[
            "ALTER TABLE entity_status ADD INDEX i_grp (grp), ADD PRIMARY KEY (id), \
             ADD UNIQUE KEY u_status (status), ADD COLUMN sig INT",
        ],
    );
    assert!(
        refusal(&def).is_empty(),
        "nothing of this statement is a failure: {}",
        refusal(&def)
    );
    assert_eq!(
        declared(&def),
        vec!["i_grp|grp|false|false", "u_status|status|true|false"],
        "the two index clauses are declared, in the order written"
    );
    let w = warnings(&def);
    assert_eq!(
        w,
        vec!["entity_status: not implemented yet: ADD COLUMN (ADD COLUMN sig INT) is ignored"],
        "one WARN per ignored clause, and only the clauses lazyview does not implement: the key \
         clause is a declaration now (owner ruling of 2026-12-03), so it earns no WARN"
    );
    assert_eq!(
        declared_pk(&def),
        "|id",
        "the key clause of the same statement is kept as the view's key, unnamed as written"
    );
    // A change of the ignored half is not a change of the index set: same declarations, and the
    // reconciler has nothing to re-create. The key rides beside them as its own declaration: this
    // one changes with the clause, and the index set does not follow it.
    let other = script(
        "entity_status",
        SEL_STATUS,
        &[
            "ALTER TABLE entity_status ADD INDEX i_grp (grp), ADD PRIMARY KEY (id, grp), \
             ADD UNIQUE KEY u_status (status), ADD COLUMN other INT",
        ],
    );
    assert_eq!(
        declared(&def),
        declared(&other),
        "an ignored clause carries no index: changing it re-creates nothing"
    );
    assert_eq!(
        declared_pk(&other),
        "|id,grp",
        "and the key keeps the order it was written in"
    );
}

/// E8 (a) tail (c): trailing garbage after the closing `)` is refused the way `parse_sql` refuses
/// anything that does not end at EOF (src/analyze.rs:52-58).
///
/// The seam that answers it now: the same parser requires the statement to end at EOF, so the
/// trailing garbage is looked at and refused the way `parse_sql` refuses it (src/analyze.rs:52-58).
#[test]
fn rejects_unterminated_or_trailing_garbage_index() {
    for (what, decl) in [
        (
            "trailing garbage",
            "CREATE INDEX i_total ON item_totals (total) GARBAGE",
        ),
        (
            "trailing comma",
            "CREATE INDEX i_total ON item_totals (total,)",
        ),
        (
            "unclosed column list",
            "CREATE INDEX i_total ON item_totals (total",
        ),
        ("missing ON", "CREATE INDEX i_total (total)"),
        ("missing column list", "CREATE INDEX i_total ON item_totals"),
    ] {
        let def = script("item_totals", SEL_TOTALS, &[decl]);
        let err = refusal(&def);
        assert!(
            !err.is_empty(),
            "E8 (c): `{decl}` must be refused, it was accepted"
        );
        assert!(
            mentions(&err, "CREATE INDEX") || mentions(&err, "index"),
            "E8 (c): the {what} error must say which statement it refuses; it says: {err}"
        );
    }
}

/// E3 (a)→(c), and E10: an index over a column the view does not define — and, for E3, one whose
/// generated-column declaration is missing — is refused where the error names the column. The
/// engine must not invent the column (D4 requires the explicit column statement).
///
/// The seam that answers it now: `decls::check` (src/analyze/decls.rs) cross-checks every declared
/// index against the columns the view actually projects (`view_columns`), and its error names the
/// column it could not resolve.
#[test]
fn rejects_index_on_undeclared_column() {
    for (case, view, select, decl, column) in [
        // E10 (a): `nope` is not a column of the view at all.
        (
            "E10",
            "item_totals",
            SEL_TOTALS,
            "CREATE INDEX i_nope ON item_totals (nope)",
            "nope",
        ),
        // E3 (a): H8's script with the `ADD COLUMN sig …` statement removed.
        (
            "E3",
            "entity_status",
            SEL_STATUS,
            "CREATE INDEX i_sig ON entity_status (sig)",
            "sig",
        ),
    ] {
        let def = script(view, select, &[decl]);
        let err = refusal(&def);
        assert!(
            !err.is_empty(),
            "{case} (c): `{decl}` must be refused, it was accepted"
        );
        assert!(
            mentions(&err, column),
            "{case} (c): the error must name the column `{column}` it refuses; it says: {err}"
        );
    }
    // The view's own columns must stay acceptable (so the refusal above cannot be earned by
    // refusing everything): H1's declaration over `total` is legal.
    assert!(
        refusal(&script(
            "item_totals",
            SEL_TOTALS,
            &["CREATE INDEX i_total ON item_totals (total)"]
        ))
        .is_empty(),
        "H1 (c): a declaration over a real view column must parse"
    );
}

/// A declared index in the engine's own namespace, or over one of its columns, is refused: the
/// `_lv_*` set is the engine's (`unit_index`/`row_index`/`lineage_indexes`/`partial_indexes`,
/// src/target/mod.rs:754-873) and the `_lv_`-invisible columns stay invisible
/// (src/target/mysql.rs:107-109). Part of H6's (c) "dropping or renaming any `_lv_*` index is a
/// test failure".
///
/// The seam that answers it now: `decls::check` refuses a declared name in the `_lv_*` namespace
/// and a declared column of the engine, so the engine's own key set stays the engine's.
#[test]
fn rejects_index_over_engine_namespace() {
    for (what, decl) in [
        (
            "an index name in the engine's namespace",
            "CREATE INDEX _lv_row ON item_totals (total)",
        ),
        (
            "an index name in the engine's namespace",
            "CREATE INDEX _lv_sneaky ON item_totals (total)",
        ),
        (
            "a column of the engine",
            "CREATE INDEX i_lv ON item_totals (_lv_row)",
        ),
    ] {
        let def = script("item_totals", SEL_TOTALS, &[decl]);
        let err = refusal(&def);
        assert!(
            !err.is_empty(),
            "(c): {what} (`{decl}`) must be refused, it was accepted"
        );
        assert!(
            mentions(&err, "_lv"),
            "(c): the error must name the reserved `{what}` namespace `_lv_*`; it says: {err}"
        );
    }
}

/// D4's generated column, as the owner ruled it on 2026-12-03 ("add column put in Phase 4",
/// #470): the statement is READ — it is text a dump writes, and refusing it cost the whole
/// script its indexes before #469 learned to refuse one statement at a time — and IGNORED, with
/// one WARN. The parser keeps no `ColumnDecl`: nothing in `src/` renders a generated column on a
/// view table (`src/target/mysql.rs:100-111`), so a declaration of one would be a promise the
/// engine cannot keep, and an index over the column it seems to define is refused by name
/// ([`rejects_index_on_undeclared_column`], E3).
///
/// What the analyzer does with a generated column of the SOURCE (`src/analyze/columns.rs`, the
/// #7 ladder) is untouched: this is about a column a definition asks lazyview to ADD.
#[test]
fn a_generated_column_clause_is_read_and_ignored() {
    for (kind, verb) in [("virtual", "VIRTUAL"), ("stored", "STORED")] {
        let decl = format!(
            "ALTER TABLE entity_status ADD COLUMN sig VARCHAR(32) AS (CONCAT(status, '-', grp)) {verb}"
        );
        let def = script("entity_status", SEL_STATUS, &[&decl]);
        assert!(
            refusal(&def).is_empty(),
            "the generated-column clause `{decl}` is read, not refused: {}",
            refusal(&def)
        );
        assert!(
            declared(&def).is_empty(),
            "H8/D4 (#470): ADD COLUMN declares no index and no column of the view: {:?}",
            declared(&def)
        );
        let w = warnings(&def);
        assert_eq!(
            w.len(),
            1,
            "one WARN for the one ignored clause of `{decl}`"
        );
        assert!(
            mentions(&w[0], "not implemented yet")
                && mentions(&w[0], "ADD COLUMN")
                && mentions(&w[0], "entity_status")
                && mentions(&w[0], "is ignored"),
            "the WARN says what was ignored, on which view, that it is ignored ({kind}): {}",
            w[0]
        );
        // The clause's own text is quoted, so the user can find it in their dump.
        assert!(
            mentions(&w[0], "sig"),
            "the WARN of an ignored clause quotes the clause: {}",
            w[0]
        );
    }
    // The shape D4's H8 script wrote: the column clause beside an index over the column it does
    // not define. The clause is ignored, and the index is refused by name — the same answer the
    // script gives without the clause, which is what "ignored" has to mean.
    let def = script(
        "entity_status",
        SEL_STATUS,
        &[
            "ALTER TABLE entity_status ADD COLUMN sig VARCHAR(32) AS (CONCAT(status, '-', grp)) VIRTUAL",
            "CREATE INDEX i_sig ON entity_status (sig)",
        ],
    );
    let err = refusal(&def);
    assert!(
        mentions(&err, "sig") && mentions(&err, "does not define"),
        "an index over a column only an ignored ADD COLUMN spoke of must be refused by name: {err}"
    );
    assert!(
        declared(&def).is_empty(),
        "and it builds nothing: {:?}",
        declared(&def)
    );
    assert_eq!(
        warnings(&def).len(),
        1,
        "the ignored clause says its one WARN even beside a refused statement"
    );
}

// ---------------------------------------------------------------------------------------------
// The declared PRIMARY KEY (owner ruling of 2026-12-03): the grammar's half of it. One spelling —
// `ALTER TABLE <view> ADD [CONSTRAINT n] PRIMARY KEY (col, …)`, at most one per view — and exactly
// one outcome per shape of it: a declaration (`ParsedDef::pk`), one WARN (the clause asks for a key
// lazyview does not build), or one refused statement (text it cannot read, or a key that cannot
// belong to this view). What a declaration is WORTH against the view's derived unit key, the one
// rebuild a reordered key costs, and what the table's own key already serves are the engine's rule:
// `src/target/decls.rs` (plan_pk / pk_state / covered_by_pk) and the integration half in
// tests/indexes.rs.
// ---------------------------------------------------------------------------------------------

/// The one spelling a key has, kept in the order the operator wrote it, with the name `ADD
/// CONSTRAINT` gives it — and it is NOT part of the index set: the key is the table's key, not one
/// index among others (owner ruling of 2026-12-03).
#[test]
fn declares_a_primary_key_in_either_spelling() {
    for (what, decl, key) in [
        (
            "the plain clause",
            "ALTER TABLE item_totals ADD PRIMARY KEY (owner_id)",
            "|owner_id",
        ),
        (
            "the named clause",
            "ALTER TABLE item_totals ADD CONSTRAINT pk_items PRIMARY KEY (owner_id)",
            "pk_items|owner_id",
        ),
        (
            "quoted identifiers",
            "ALTER TABLE item_totals ADD PRIMARY KEY (`owner_id`)",
            "|owner_id",
        ),
        (
            "lower case keywords",
            "alter table item_totals add primary key (owner_id)",
            "|owner_id",
        ),
        (
            "two parts, in the order written",
            "ALTER TABLE entity_status ADD PRIMARY KEY (grp, id)",
            "|grp,id",
        ),
        (
            "the same two parts in the other order (the order is the declaration)",
            "ALTER TABLE entity_status ADD PRIMARY KEY (id, grp)",
            "|id,grp",
        ),
        (
            "the clause of a multi-clause statement",
            "ALTER TABLE entity_status ADD INDEX i_grp (grp), ADD CONSTRAINT pk PRIMARY KEY (id), \
             ADD UNIQUE KEY u_status (status)",
            "pk|id",
        ),
    ] {
        let view = if decl.contains("entity_status") {
            "entity_status"
        } else {
            "item_totals"
        };
        let select = if view == "entity_status" {
            SEL_STATUS
        } else {
            SEL_TOTALS
        };
        let def = script(view, select, &[decl]);
        assert!(
            refusal(&def).is_empty(),
            "{what}: `{decl}` is the spelling the owner ruled, it was refused: {}",
            refusal(&def)
        );
        assert_eq!(
            declared_pk(&def),
            key,
            "{what}: `{decl}` must be kept as the view's key, `name|cols`"
        );
    }
    // The key is not a member of the index set: `decls` stays what the view's indexes are, so the
    // reconciler never plans a second structure for it (rule (d) of the ruling is the same idea on
    // the other side, and it is the engine's).
    let def = script(
        "entity_status",
        SEL_STATUS,
        &["ALTER TABLE entity_status ADD PRIMARY KEY (id)"],
    );
    assert!(
        declared(&def).is_empty(),
        "a declared key declares no index: {:?}",
        declared(&def)
    );
    assert!(
        warnings(&def).is_empty(),
        "a key lazyview honours says nothing: {:?}",
        warnings(&def)
    );
}

/// One key per view (owner ruling of 2026-12-03): a second clause — of the same statement or of a
/// later one — is that clause's own refusal, and the key that stands is the first one written.
#[test]
fn a_view_declares_one_primary_key() {
    let def = script(
        "entity_status",
        SEL_STATUS,
        &["ALTER TABLE entity_status ADD PRIMARY KEY (id), ADD PRIMARY KEY (grp)"],
    );
    assert_eq!(
        declared_pk(&def),
        "|id",
        "the first key written is the view's"
    );
    let err = refusal(&def);
    assert!(
        mentions(&err, "one primary key") && mentions(&err, "second"),
        "the second clause of the same statement is refused by name: {err}"
    );
    // …and so is the second statement's, while the first view's key stands.
    let def = script(
        "entity_status",
        SEL_STATUS,
        &[
            "ALTER TABLE entity_status ADD PRIMARY KEY (id)",
            "ALTER TABLE entity_status ADD PRIMARY KEY (grp)",
        ],
    );
    assert_eq!(declared_pk(&def), "|id", "the first statement wins");
    assert!(
        mentions(&refusal(&def), "another"),
        "the later statement's key is its own refusal: {}",
        refusal(&def)
    );
    // The indexes of either statement are untouched by it (no whole-statement refusal).
    let def = script(
        "entity_status",
        SEL_STATUS,
        &[
            "ALTER TABLE entity_status ADD PRIMARY KEY (id), ADD INDEX i_grp (grp)",
            "ALTER TABLE entity_status ADD PRIMARY KEY (grp)",
        ],
    );
    assert_eq!(
        declared(&def),
        vec!["i_grp|grp|false|false"],
        "a refused second key takes neither the first key nor the index beside it down"
    );
}

/// A key that cannot BE this view's key is refused as a declaration (one ERROR, one failed record,
/// the view untouched), not silently dropped: the same seam #469 opened for an index the target
/// refuses. Each of these is the grammar's own cross-check (`check_pk`), so the operator reads the
/// reason at parse time and not only in `_lazyview_state`.
#[test]
fn refuses_a_key_that_cannot_be_that_views_key() {
    for (what, decl, needle) in [
        (
            "another table's key",
            "ALTER TABLE other ADD PRIMARY KEY (total)",
            "names table",
        ),
        (
            "a name in the engine's namespace",
            "ALTER TABLE item_totals ADD CONSTRAINT _lv_pk PRIMARY KEY (total)",
            "_lv_",
        ),
        (
            "the name MySQL gives its own key",
            "ALTER TABLE item_totals ADD CONSTRAINT PRIMARY PRIMARY KEY (total)",
            "PRIMARY",
        ),
        (
            "a column of the engine",
            "ALTER TABLE item_totals ADD PRIMARY KEY (_lv_row)",
            "_lv_",
        ),
        (
            "a column twice",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total, total)",
            "twice",
        ),
        (
            "a column the view does not project",
            "ALTER TABLE item_totals ADD PRIMARY KEY (amount)",
            "does not define column",
        ),
    ] {
        let def = script("item_totals", SEL_TOTALS, &[decl]);
        let err = refusal(&def);
        assert!(
            !err.is_empty(),
            "{what}: `{decl}` must be refused, it was accepted"
        );
        assert!(
            mentions(&err, needle),
            "{what}: the refusal must say why (`{needle}`): {err}"
        );
        assert!(
            declared_pk(&def).is_empty(),
            "{what}: a refused key declares nothing: {:?}",
            declared_pk(&def)
        );
    }
    // One refused key does not take the statement's indexes down (owner 2026-12-01: the view is
    // maintained without the declaration it cannot have).
    let def = script(
        "item_totals",
        SEL_TOTALS,
        &["ALTER TABLE item_totals ADD INDEX i_total (total), ADD PRIMARY KEY (amount)"],
    );
    assert_eq!(
        declared(&def),
        vec!["i_total|total|false|false"],
        "the index of a statement whose key was refused is still declared"
    );
    assert!(declared_pk(&def).is_empty(), "and the key is not");
}

/// The options of a declared key follow the same rule as the options of a declared index (owner
/// 2026-12-03: "allow syntax … warnings"): each lazyview does not implement is read, ignored, and
/// says one WARN — the key itself is still built, because an option changes nothing about which key
/// it is. The WARN names the key, not an index.
#[test]
fn ignores_the_options_of_a_declared_key() {
    for (what, decl, needle) in [
        (
            "USING method",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total) USING BTREE",
            "USING BTREE",
        ),
        (
            "USING before the list",
            "ALTER TABLE item_totals ADD PRIMARY KEY USING HASH (total)",
            "USING HASH",
        ),
        (
            "index COMMENT",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total) COMMENT 'by hand'",
            "an index COMMENT",
        ),
        (
            "KEY_BLOCK_SIZE",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total) KEY_BLOCK_SIZE=16",
            "KEY_BLOCK_SIZE",
        ),
        (
            "INVISIBLE",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total) INVISIBLE",
            "INVISIBLE",
        ),
        (
            "ALGORITHM clause",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total) ALGORITHM=INPLACE",
            "ALGORITHM=INPLACE",
        ),
        (
            "LOCK clause",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total) LOCK=NONE",
            "LOCK=NONE",
        ),
        (
            "WITH storage options",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total) WITH (fillfactor=70)",
            "WITH storage options",
        ),
        (
            "several of them at once",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total) USING BTREE COMMENT 'x' INVISIBLE",
            "INVISIBLE",
        ),
    ] {
        let def = script("item_totals", SEL_TOTALS, &[decl]);
        assert!(
            refusal(&def).is_empty(),
            "{what}: `{decl}` is read and ignored, never refused: {}",
            refusal(&def)
        );
        assert_eq!(
            declared_pk(&def),
            "|total",
            "{what}: the option of a key changes nothing about the key it declares"
        );
        let w = warnings(&def);
        assert!(
            w.iter()
                .any(|x| mentions(x, needle) && mentions(x, "not implemented yet")),
            "{what}: `{decl}` must say `not implemented yet` about {needle}: {w:?}"
        );
        assert!(
            w.iter().all(|x| !mentions(x, "no key is declared")),
            "{what}: an option of a key that IS declared must not say the key was skipped: {w:?}"
        );
    }
}

/// The four shapes that change WHICH key a clause declares are not the key lazyview builds: an
/// expression (functional) part, a prefix length, a per-column sort order, a partial-index `WHERE`.
/// Each is one WARN and no key at all — the sibling of a skipped index (owner 2026-12-03: "skip
/// that one … with one WARN (no failed record)"), and the view keeps the key the engine derived.
/// The options of a key that is not declared are noise beside the reason it is not, so the clause
/// says exactly one thing.
#[test]
fn skips_a_key_lazyview_cannot_build_with_one_warn() {
    for (what, decl, needle) in [
        (
            "an expression (functional) part",
            "ALTER TABLE item_totals ADD PRIMARY KEY ((LOWER(total)))",
            "functional",
        ),
        (
            "a prefix length",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total(4))",
            "prefix length",
        ),
        (
            "a sort order",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total DESC)",
            "DESC",
        ),
        (
            "a partial-index WHERE",
            "ALTER TABLE item_totals ADD PRIMARY KEY (total) WHERE total > 0",
            "WHERE",
        ),
        (
            "the same shape on the named spelling",
            "ALTER TABLE item_totals ADD CONSTRAINT pk PRIMARY KEY (total(4))",
            "prefix length",
        ),
    ] {
        let def = script("item_totals", SEL_TOTALS, &[decl]);
        assert!(
            refusal(&def).is_empty(),
            "{what}: `{decl}` is a key lazyview cannot mean: one WARN, not a refusal ({})",
            refusal(&def)
        );
        assert!(
            declared_pk(&def).is_empty(),
            "{what}: `{decl}` must declare no key: {:?}",
            declared_pk(&def)
        );
        let w = warnings(&def);
        assert_eq!(
            w.len(),
            1,
            "{what}: the skipped key of `{decl}` says exactly one WARN"
        );
        assert!(
            mentions(&w[0], "not implemented yet")
                && mentions(&w[0], needle)
                && mentions(&w[0], "no key is declared"),
            "{what}: the WARN must say `not implemented yet`, name {what} and say the key is not \
             declared: {}",
            w[0]
        );
    }
    // Only THAT key is skipped: the indexes of the same statement are declared as always, and a key
    // that is skipped earns no second WARN for the options beside it.
    let def = script(
        "item_totals",
        SEL_TOTALS,
        &[
            "ALTER TABLE item_totals ADD INDEX i_total (total), ADD PRIMARY KEY (total(4)) \
             USING BTREE COMMENT 'x'",
        ],
    );
    assert_eq!(
        declared(&def),
        vec!["i_total|total|false|false"],
        "a skipped key never takes the index clause beside it down"
    );
    assert_eq!(
        warnings(&def).len(),
        1,
        "one WARN for the skipped key, whatever options it carried: {:?}",
        warnings(&def)
    );
}
