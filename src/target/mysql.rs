//! The MySQL family as a target: the statements `crate::mv` issues, moving here as the seam
//! lands (PR S2 onward). Verbatim moves: the SQL strings are the ones `crate::mv` rendered.

use std::collections::{HashMap, HashSet};
use std::time::Duration;

use anyhow::{anyhow, Context, Result};
use mysql_async::prelude::*;
use mysql_async::{Conn, Opts, Value};

use crate::accumulate::{UnitChunk, UnitKind, UnitSet};
use crate::analyze::quote_ident as q;
use crate::mv::{Layout, MvCol, Upsert, WriteOpts, ROW_INDEX};
use crate::supervisor::{Timeout, CONNECT_TIMEOUT, FENCE_WAIT};
use crate::target::{
    lineage_indexes, old_name, partial_indexes, row_index, shadow_name, union_unit_indexes,
    unit_index, ColumnInfo, KeyPart, KeyPlan, KeyRefused, Kind, MvFilter, Product, RowIndex,
    ServerInfo, TableColumn, HOW_TO_KEY, MARKER_PREFIX,
};

/// Row alias of upserts (`INSERT ... AS <alias> ON DUPLICATE KEY UPDATE`).
const ROW_ALIAS: &str = "_lv_new";

/// A multi-row INSERT of `n` rows; with `upsert`, rows whose key exists replace that row.
pub(crate) fn insert_sql(
    schema: &str,
    table: &str,
    layout: &Layout,
    n: usize,
    upsert: Option<Upsert>,
) -> String {
    let tuple = format!("({})", vec!["?"; layout.cols.len()].join(","));
    let mut sql = format!(
        "INSERT INTO {}.{} ({}) VALUES {}",
        q(schema),
        q(table),
        layout.col_list(),
        vec![tuple.as_str(); n].join(",")
    );
    // Every column is set, the key columns too: a collation-equal key takes the new bytes.
    let set = |value: &dyn Fn(&str) -> String| {
        layout
            .cols
            .iter()
            .map(|c| format!("{} = {}", q(&c.name), value(&q(&c.name))))
            .collect::<Vec<_>>()
            .join(", ")
    };
    match upsert {
        // `ON CONFLICT` is PostgreSQL's (target/postgres.rs renders it, T4); a MySQL
        // connection never carries these opts (they come from `PgConn::write_opts`).
        None | Some(Upsert::OnConflict) => {}
        Some(Upsert::RowAlias) => {
            // (The row alias must differ from the table name.)
            let alias = if table.eq_ignore_ascii_case(ROW_ALIAS) {
                q(&format!("{ROW_ALIAS}_"))
            } else {
                q(ROW_ALIAS)
            };
            let updates = set(&|c| format!("{alias}.{c}"));
            sql.push_str(&format!(" AS {alias} ON DUPLICATE KEY UPDATE {updates}"));
        }
        Some(Upsert::Values) => {
            let updates = set(&|c| format!("VALUES({c})"));
            sql.push_str(&format!(" ON DUPLICATE KEY UPDATE {updates}"));
        }
    }
    sql
}

/// `(predicate, parameters)` matching exactly `chunk`'s keys on `cols` (the WHERE of a DELETE or
/// of a diff read): the MySQL family's shape, [`UnitChunk::filter_typed`] unchanged. The one
/// line is the dispatch point, not the logic (`src/accumulate.rs` stays as it is).
pub(crate) fn unit_filter(
    chunk: &UnitChunk,
    cols: &[String],
    kinds: &[UnitKind],
) -> (String, Vec<Value>) {
    chunk.filter_typed(cols, kinds)
}

/// Index prefix of TEXT / BLOB unit columns, in characters (bytes for BLOB).
const TEXT_PREFIX: u64 = 255;

/// The column, and the key, a MySQL server adds to a table created without a primary key while
/// `sql_generate_invisible_primary_key` is ON (MySQL 8.0.30 and later): `my_row_id BIGINT UNSIGNED
/// NOT NULL AUTO_INCREMENT INVISIBLE`, the table's FIRST column, its `PRIMARY KEY`. The server's,
/// never a column of the layout: no read, diff, upsert or delete of lazyview names it, and as an
/// INVISIBLE column it is not in a `SELECT *` either.
const GIPK_COLUMN: &str = "my_row_id";

/// [`GIPK_COLUMN`]'s `COLUMN_TYPE`, as `information_schema.COLUMNS` reports it.
const GIPK_TYPE: &str = "bigint unsigned";

/// The server's switch for [`GIPK_COLUMN`].
const GIPK_VAR: &str = "sql_generate_invisible_primary_key";

/// Whether `information_schema` lists [`GIPK_COLUMN`] and its `PRIMARY` (ON by default).
const GIPK_SHOWN_VAR: &str = "show_gipk_in_create_table_and_information_schema";

/// What a MySQL-family target says about a table without a primary key (#570, #945). Read when a
/// view whose table the layout gives none is built ([`create_shadow_marked`]) or resumed
/// ([`has_row_index`]): never on the write path, and never from the server's name or version.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct KeyRule {
    /// The setting by which the server refuses such a table (its `CREATE`, or every write into
    /// it); `None` when nothing does.
    pub(crate) required_by: Option<&'static str>,
    /// The session's [`GIPK_VAR`]: `None` when the server has no such variable, else whether it
    /// is ON.
    pub(crate) gipk: Option<bool>,
    /// [`GIPK_SHOWN_VAR`]: whether `information_schema` lists the server's key at all (true where
    /// the server has no such variable: there is nothing it could hide).
    pub(crate) gipk_shown: bool,
}

/// [`KeyRule`] from what the server answered: whether the `group_replication` plugin is ACTIVE, and
/// the `(Variable_name, Value)` rows of the session variables [`key_rule`] asks for (a server
/// lists only those it has).
///
/// * Group Replication refuses every write into a table that has neither a primary key nor a unique
///   key of `NOT NULL` columns (`ERROR 3098`). The plugin being active decides, not the member's
///   state: a server that runs it can start or rejoin a group under a running engine.
/// * `sql_require_primary_key = ON` (MySQL 8.0.13+; Percona XtraDB Cluster sets it under
///   `pxc_strict_mode = ENFORCING`, and managed MySQL often does) refuses the `CREATE` itself
///   (`ERROR 3750`).
/// * `innodb_force_primary_key = ON` (MariaDB) refuses the `CREATE` too (`ERROR 1173`).
fn key_rule_of(group_replication: bool, vars: &[(String, String)]) -> KeyRule {
    let value = |name: &str| {
        vars.iter()
            .find(|(n, _)| n.eq_ignore_ascii_case(name))
            .map(|(_, v)| v.eq_ignore_ascii_case("ON") || v == "1")
    };
    let on = |name: &str| value(name) == Some(true);
    let required_by = if group_replication {
        Some("the group_replication plugin is active")
    } else if on("sql_require_primary_key") {
        Some("sql_require_primary_key = ON")
    } else if on("innodb_force_primary_key") {
        Some("innodb_force_primary_key = ON")
    } else {
        None
    };
    KeyRule {
        required_by,
        gipk: value(GIPK_VAR),
        gipk_shown: value(GIPK_SHOWN_VAR) != Some(false),
    }
}

/// Reads the target's [`KeyRule`]: two reads any account may run (`information_schema.PLUGINS`,
/// `SHOW SESSION VARIABLES`), on every product of the family.
pub(crate) async fn key_rule(conn: &mut Conn) -> Result<KeyRule> {
    let group_replication: Option<i64> = conn
        .query_first(
            "SELECT COUNT(*) FROM information_schema.PLUGINS \
             WHERE PLUGIN_NAME = 'group_replication' AND PLUGIN_STATUS = 'ACTIVE'",
        )
        .await?;
    let vars: Vec<(String, String)> = conn
        .query(format!(
            "SHOW SESSION VARIABLES WHERE Variable_name IN ('sql_require_primary_key', \
             'innodb_force_primary_key', '{GIPK_VAR}', '{GIPK_SHOWN_VAR}')"
        ))
        .await?;
    Ok(key_rule_of(group_replication.unwrap_or(0) > 0, &vars))
}

/// How the table of a view that the layout gives no primary key is created on a target with
/// `rule` (owner ruling of 2026-12-22: the key is what the view derives or declares; where the
/// target requires one and the view has none, the server's own generated invisible key, else the
/// view is refused on that target).
#[derive(Debug, PartialEq, Eq)]
enum NoKey {
    /// The target requires no key: the statement main always sent.
    Plain,
    /// The server adds [`GIPK_COLUMN`]; `set`: the session's switch is OFF and is turned ON for
    /// this `CREATE` only.
    Gipk { set: bool },
    /// No key can be had on this target: the reason, naming the view and the setting.
    Refused(String),
}

fn no_key(view: &str, rule: &KeyRule) -> NoKey {
    let Some(setting) = rule.required_by else {
        return NoKey::Plain;
    };
    let lead = format!(
        "the view `{view}` has no primary key of its own, and this target requires one \
         ({setting})"
    );
    // MySQL manual, "Generated Invisible Primary Keys" (15.1.20.11,
    // https://dev.mysql.com/doc/refman/8.4/en/create-table-gipks.html): while GIPK is enabled a
    // table cannot have a column named `my_row_id` without an explicit primary key; with
    // With `sql_require_primary_key=ON` a keyless CREATE can give ERROR 3750 (HY000), "Unable to
    // create or change a table without a primary key"; MySQL 8.4 reports this GIPK collision as
    // ERROR 4108. lazyview does not decide that collision from the layout: it sends the CREATE and
    // reports the server's refusal as this view's one ERROR.
    match rule.gipk {
        None => NoKey::Refused(format!(
            "{lead}, and this server cannot add its own (it has no {GIPK_VAR}, MySQL 8.0.30 and \
             later): the view is not built on this target; give it a key: {HOW_TO_KEY}"
        )),
        Some(on) => NoKey::Gipk { set: !on },
    }
}

/// Keep the server's key refusal of a key-requiring `CREATE` (`ERROR 3750`, or MySQL 8.4's GIPK
/// collision `ERROR 4108`) in the engine's one-ERROR refusal path. The server, not a layout name
/// check, made that decision; other errors retain their existing retry behaviour.
fn server_key_refusal(view: &str, rule: &KeyRule, e: anyhow::Error) -> anyhow::Error {
    let refused = rule.required_by.is_some()
        && e.chain().any(|c| {
            matches!(
                c.downcast_ref::<mysql_async::Error>(),
                Some(mysql_async::Error::Server(s)) if matches!(s.code, 3750 | 4108)
            )
        });
    if refused {
        KeyRefused(format!(
            "the view `{view}` has no primary key of its own, and this target requires one \
             ({}); the server refused the CREATE: {e:#}",
            rule.required_by.unwrap_or("a primary key is required")
        ))
        .into()
    } else {
        e
    }
}

/// The refusal of a view whose session cannot turn [`GIPK_VAR`] on (`ERROR 1227`: on MySQL a
/// restricted session variable, which takes `SESSION_VARIABLES_ADMIN`): the fix, as
/// `crate::meta::SetupRequired` names it for lazyview's own tables.
fn gipk_denied(view: &str, setting: &str, account: &str, e: &mysql_async::Error) -> String {
    format!(
        "the view `{view}` has no primary key of its own, and this target requires one \
         ({setting}); the server's generated invisible primary key would give it one, but this \
         account may not turn {GIPK_VAR} on for its session ({e}): the view is not built on this \
         target. Fix: GRANT SESSION_VARIABLES_ADMIN ON *.* TO {account}; or turn it on for the \
         whole server (SET PERSIST {GIPK_VAR} = ON); then ask for a rebuild of the view. Or give \
         the view a key: {HOW_TO_KEY}"
    )
}

/// `user@host` as `CURRENT_USER()` spells it, written the way a `GRANT` names the account.
fn account_literal(current_user: &str) -> String {
    match current_user.rsplit_once('@') {
        Some((user, host)) => format!("'{user}'@'{host}'"),
        None => format!("'{current_user}'"),
    }
}

/// Whether the layout gives the table a primary key of its own: the unit, when [`unit_index`] makes
/// it the PRIMARY KEY. Every other table (a dedup route's `_lv_row` over nullable lineage columns,
/// a non-unique `_lv_unit`, no key at all) has none.
fn unit_primary(layout: &Layout) -> bool {
    matches!(
        unit_index(layout, &KeyPlan::for_layout(layout, Kind::Mysql)),
        Some((true, _))
    )
}

/// `CREATE TABLE` with an optional ownership marker as the table comment (see
/// [`crate::target::marker`]).
pub(crate) fn create_sql_marked(
    layout: &Layout,
    schema: &str,
    table: &str,
    marker: Option<&str>,
) -> String {
    let plan = KeyPlan::for_layout(layout, Kind::Mysql);
    let index = unit_index(layout, &plan);
    let row = row_index(layout, &plan);
    let primary = matches!(index, Some((true, _)));
    let mut defs: Vec<String> = layout
        .cols
        .iter()
        .enumerate()
        .map(|(i, c)| {
            let mut d = format!("{} {}", q(&c.name), c.column_type);
            if let (Some(cs), Some(co)) = (&c.charset, &c.collation) {
                d.push_str(&format!(" CHARACTER SET {cs} COLLATE {co}"));
            }
            // The key columns are NOT NULL (a PRIMARY KEY cannot hold one): the same set the inline
            // `PRIMARY KEY` below writes, whichever order it writes them in.
            let in_pk = primary && layout.key_cols().contains(&i);
            let branch = crate::mv::union_branch_col(layout) == Some(i);
            d.push_str(if in_pk || branch {
                " NOT NULL"
            } else {
                " NULL"
            });
            // MariaDB requires a default on every NOT NULL INVISIBLE column. The branch value is
            // always written by UNION ALL, so zero is only a DDL fallback, never a row value.
            if branch {
                d.push_str(" DEFAULT 0");
            }
            if i >= layout.n_visible {
                d.push_str(" INVISIBLE");
            }
            d
        })
        .collect();
    if crate::mv::union_branch_col(layout).is_some() {
        for (name, parts) in union_unit_indexes(layout, &plan) {
            defs.push(format!("KEY {} ({parts})", q(&name)));
        }
    } else {
        match (index, &row) {
            (Some((true, parts)), _) => defs.push(format!("PRIMARY KEY ({parts})")),
            // `_lv_row` starts with the unit columns: it serves unit filters too.
            (Some((false, _)), Some(RowIndex::Unique(_))) => {}
            (Some((false, parts)), _) => defs.push(format!("KEY `_lv_unit` ({parts})")),
            (None, _) => {}
        }
    }
    if let Some(RowIndex::Unique(parts)) = &row {
        defs.push(format!("UNIQUE KEY `{ROW_INDEX}` ({parts})"));
    }
    for (name, parts) in lineage_indexes(layout, &plan)
        .into_iter()
        .chain(partial_indexes(layout, &plan))
    {
        defs.push(format!("KEY {} ({parts})", q(&name)));
    }
    let comment = marker
        .map(|m| format!(" COMMENT='{}'", m.replace('\'', "''")))
        .unwrap_or_default();
    format!(
        "CREATE TABLE {}.{} (\n  {}\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4{comment}",
        q(schema),
        q(table),
        defs.join(",\n  ")
    )
}

/// How `col` can be part of an index.
pub(crate) fn key_part(col: &MvCol) -> KeyPart {
    let ct = col.column_type.to_ascii_lowercase();
    let n = paren_number(&ct);
    let per_char = mbmaxlen(col.charset.as_deref());
    let text = |len, per_char, must_prefix| KeyPart::Str {
        len,
        per_char,
        must_prefix,
    };
    match col.data_type.as_str() {
        "tinyint" | "year" => KeyPart::Fixed(1),
        "smallint" | "enum" => KeyPart::Fixed(2),
        "mediumint" | "date" => KeyPart::Fixed(3),
        "int" | "integer" | "float" | "inet4" => KeyPart::Fixed(4),
        "bigint" | "double" | "real" | "set" | "datetime" | "timestamp" | "time" => {
            KeyPart::Fixed(8)
        }
        "decimal" | "numeric" => KeyPart::Fixed(n.unwrap_or(10) / 9 * 4 + 8),
        "bit" => KeyPart::Fixed(n.unwrap_or(1).div_ceil(8)),
        "uuid" | "inet6" => KeyPart::Fixed(16),
        "char" | "varchar" => text(n.unwrap_or(255), per_char, false),
        "binary" | "varbinary" => text(n.unwrap_or(255), 1, false),
        "tinytext" | "text" | "mediumtext" | "longtext" => text(TEXT_PREFIX, per_char, true),
        "tinyblob" | "blob" | "mediumblob" | "longblob" => text(TEXT_PREFIX, 1, true),
        _ => KeyPart::None,
    }
}

/// Maximum bytes per character of a character set (4 when unknown: the table default is utf8mb4).
fn mbmaxlen(charset: Option<&str>) -> u64 {
    match charset.map(str::to_ascii_lowercase).as_deref() {
        Some(
            "latin1" | "latin2" | "latin5" | "latin7" | "ascii" | "binary" | "dec8" | "cp850"
            | "hp8" | "koi8r" | "koi8u" | "swe7" | "hebrew" | "tis620" | "greek" | "cp1250"
            | "cp1251" | "cp1256" | "cp1257" | "armscii8" | "cp866" | "keybcs2" | "macce"
            | "macroman" | "cp852" | "geostd8",
        ) => 1,
        Some("big5" | "sjis" | "euckr" | "gb2312" | "gbk" | "cp932" | "ucs2") => 2,
        Some("utf8mb3" | "utf8" | "ujis" | "eucjpms") => 3,
        _ => 4,
    }
}

/// `varchar(300)` → 300, `decimal(10,2)` → 10.
fn paren_number(column_type: &str) -> Option<u64> {
    let start = column_type.find('(')? + 1;
    let digits: String = column_type[start..]
        .chars()
        .take_while(char::is_ascii_digit)
        .collect();
    digits.parse().ok()
}

/// This layout for a target of another product: every collation the target does not know is
/// replaced by the target's default collation of the column's character set; a column whose
/// character set is unknown too loses both clauses (the table default applies).
pub(crate) async fn with_target_collations(layout: &Layout, conn: &mut Conn) -> Result<Layout> {
    let rows: Vec<(String, String, String)> = conn
        .query(
            "SELECT CAST(COLLATION_NAME AS CHAR), CAST(CHARACTER_SET_NAME AS CHAR), \
             CAST(IS_DEFAULT AS CHAR) FROM information_schema.COLLATIONS",
        )
        .await
        .context("reading the target's collations")?;
    let known: HashSet<String> = rows
        .iter()
        .map(|(c, _, _)| c.to_ascii_lowercase())
        .collect();
    let default: HashMap<String, String> = rows
        .iter()
        .filter(|(_, _, d)| d.eq_ignore_ascii_case("yes"))
        .map(|(c, cs, _)| (cs.to_ascii_lowercase(), c.clone()))
        .collect();
    let mut l = layout.clone();
    for c in &mut l.cols {
        let (Some(cs), Some(co)) = (&c.charset, &c.collation) else {
            continue;
        };
        if known.contains(&co.to_ascii_lowercase()) {
            continue;
        }
        match default.get(&cs.to_ascii_lowercase()) {
            Some(d) => c.collation = Some(d.clone()),
            None => {
                c.charset = None;
                c.collation = None;
            }
        }
    }
    Ok(l)
}

/// The ownership marker (see [`crate::target::marker`]) of an existing table, if its comment
/// is one.
pub(crate) async fn table_marker(
    conn: &mut Conn,
    schema: &str,
    name: &str,
) -> Result<Option<String>> {
    let comment: Option<Option<String>> = conn
        .exec_first(
            "SELECT CAST(TABLE_COMMENT AS CHAR) FROM information_schema.TABLES \
             WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (schema, name),
        )
        .await?;
    Ok(comment.flatten().filter(|c| c.starts_with(MARKER_PREFIX)))
}

/// The same-session ownership check used by shadow creation and the swap. Metadata read errors
/// are propagated: a failed check must never turn into permission to drop a table.
async fn ensure_owned(conn: &mut Conn, schema: &str, name: &str, marker: &str) -> Result<()> {
    if table_kind(conn, schema, name).await?.is_some()
        && table_marker(conn, schema, name).await?.as_deref() != Some(marker)
    {
        return Err(crate::target::foreign_table_error(schema, name));
    }
    Ok(())
}

/// Marks a table whose lazyview metadata identity and layout have been verified during an
/// upgrade. The marker is deliberately written only after those checks, never as a name fallback.
pub(crate) async fn mark_table(
    conn: &mut Conn,
    schema: &str,
    name: &str,
    marker: &str,
) -> Result<()> {
    conn.query_drop(format!(
        "ALTER TABLE {}.{} COMMENT='{}'",
        q(schema),
        q(name),
        marker.replace('\'', "''")
    ))
    .await?;
    Ok(())
}

/// The name the MySQL family gives the unique index behind [`Layout::row_key`] (`PRIMARY` on the
/// unit, else `_lv_row`), as `CREATE TABLE` above makes it and a 1062 names it; None when the
/// rows have no row key.
pub(crate) fn row_index_name(layout: &Layout) -> Option<&'static str> {
    Some(
        match row_index(layout, &KeyPlan::for_layout(layout, Kind::Mysql))? {
            RowIndex::Primary => "PRIMARY",
            RowIndex::Unique(_) => ROW_INDEX,
        },
    )
}

/// #469 (lv-super ruling 2026-12-02): whether the failed write `e` is a 1062 on the row's own key
/// ([`row_index_name`]) rather than on a declared UNIQUE: the index the server names, read by
/// the one classifier [`crate::target::decls::collision_index`]. Asked only for a write that
/// failed.
pub(crate) fn row_key_collision(layout: &Layout, e: &anyhow::Error) -> bool {
    match (
        crate::target::decls::collision_index(e),
        row_index_name(layout),
    ) {
        (Some(named), Some(own)) => named.eq_ignore_ascii_case(own),
        _ => false,
    }
}

/// The operator fix for an existing table that should have the server's key but has no PRIMARY
/// index. The statement is deliberately one explicit migration: startup must never answer this
/// condition by starting a build of an incremental view.
fn missing_primary_key(schema: &str, table: &str, rule: &KeyRule) -> KeyRefused {
    // The ALTER text is lv-super's ruling of 2026-12-22; quote unusual identifiers so the advice
    // remains valid for a view whose name is not a bare SQL identifier.
    let ident = |name: &str| {
        if !name.is_empty() && name.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            name.to_string()
        } else {
            q(name)
        }
    };
    let table = ident(table);
    let fix = if rule.gipk.is_some() {
        format!(
            "ALTER TABLE {table} ADD COLUMN {GIPK_COLUMN} BIGINT UNSIGNED NOT NULL AUTO_INCREMENT \
             INVISIBLE PRIMARY KEY FIRST; or DROP TABLE {table} so lazyview creates it with the \
             server key"
        )
    } else {
        format!(
            "give the view a key: {HOW_TO_KEY}; or DROP TABLE {table} so lazyview can create it \
             with that key"
        )
    };
    KeyRefused(format!(
        "the view's table `{table}` in schema `{schema}` has no PRIMARY key, and this target \
         requires one ({}); Fix: {fix}. The view is refused and is not rebuilt implicitly",
        rule.required_by.unwrap_or("a primary key is required")
    ))
}

/// Whether `table` has the unique index its rows are upserted by (see [`Layout::row_key`]);
/// true when the layout has none. Tables created before upserts lack `_lv_row`.
///
/// A table the layout gives no primary key must carry the server's ([`GIPK_COLUMN`]) on a target
/// that requires one ([`KeyRule::required_by`]): one built before #570 has none and is refused with
/// an explicit operator fix, never an implicit full rebuild.
///
/// The columns are compared as a SET, not position by position: the index is the table's own key,
/// which a declared PRIMARY KEY writes in the order the view declared, and a resume that compared
/// against the unit order would call such a table broken and rebuild it for nothing.
pub(crate) async fn has_row_index(
    conn: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
) -> Result<bool> {
    if !unit_primary(layout) {
        // #570, #945: where the target requires a primary key, a table the layout gives none must
        // carry the server's ([`GIPK_COLUMN`]). One built before has none: resume refuses that view
        // with the operator's explicit migration instead of sending an incremental view through a
        // full rebuild. A server that hides its key from `information_schema` cannot be asked, and
        // its table is taken as it is. A read at resume, never on the write path.
        let rule = key_rule(conn).await?;
        if rule.required_by.is_some() && rule.gipk_shown {
            let primary: Option<i64> = conn
                .exec_first(
                    "SELECT COUNT(*) FROM information_schema.STATISTICS \
                     WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? AND INDEX_NAME = 'PRIMARY'",
                    (schema, table),
                )
                .await?;
            if primary.unwrap_or(0) == 0 {
                return Err(missing_primary_key(schema, table, &rule).into());
            }
        }
    }
    let Some(index) = row_index_name(layout) else {
        return Ok(true);
    };
    let want: Vec<String> = if index == ROW_INDEX {
        layout.identity.clone()
    } else {
        // The table's own key, in the order its DDL writes it: the declared order when the view
        // declares a PRIMARY KEY (`Layout::decl_pk`), so this compares against what is really on
        // the table instead of against the unit order (which a declared key may reorder).
        layout.key_cols().to_vec()
    }
    .iter()
    .map(|&p| layout.cols[p].name.clone())
    .collect();
    let parts: Vec<(String, i64, Option<i64>)> = conn
        .exec(
            "SELECT CAST(COLUMN_NAME AS CHAR), CAST(NON_UNIQUE AS SIGNED), CAST(SUB_PART AS SIGNED) \
             FROM information_schema.STATISTICS WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ? \
             AND INDEX_NAME = ? ORDER BY SEQ_IN_INDEX",
            (schema, table, index),
        )
        .await?;
    Ok(is_row_key(&want, &parts))
}

/// Whether the parts the server lists for the table's row index are exactly the columns `want`:
/// equal as a SET, every part unique and whole (no `SUB_PART` prefix).
///
/// A SET and not a sequence, because an index's columns are a key the operator may have declared in
/// their own order: the DDL of a view that declares a PRIMARY KEY writes `PRIMARY KEY (b, a)` while
/// the view's unit is `(a, b)` (owner ruling of 2026-12-03), and a resume that compared position by
/// position would call that table broken and rebuild it for nothing. Both directions are checked: a
/// one-sided test would let a key with a repeated part pass.
fn is_row_key(want: &[String], parts: &[(String, i64, Option<i64>)]) -> bool {
    want.len() == parts.len()
        && parts
            .iter()
            .all(|(_name, non_unique, sub)| *non_unique == 0 && sub.is_none())
        && parts
            .iter()
            .all(|(name, _, _)| want.iter().any(|w| name.eq_ignore_ascii_case(w)))
        && want.iter().all(|w| {
            parts
                .iter()
                .any(|(name, _, _)| name.eq_ignore_ascii_case(w))
        })
}

/// `BASE TABLE` / `VIEW` / None.
pub(crate) async fn table_kind(
    conn: &mut Conn,
    schema: &str,
    name: &str,
) -> Result<Option<String>> {
    Ok(conn
        .exec_first(
            "SELECT CAST(TABLE_TYPE AS CHAR) FROM information_schema.TABLES WHERE TABLE_SCHEMA = ? AND TABLE_NAME = ?",
            (schema, name),
        )
        .await?)
}

/// Visible + invisible columns of an existing table, with the MySQL catalog facts needed to
/// recognize the server's generated invisible primary key. `STATISTICS` is joined by column name:
/// a user column called `my_row_id` is not the server's key merely because its name and type match.
pub(crate) async fn table_columns(
    conn: &mut Conn,
    schema: &str,
    name: &str,
) -> Result<Vec<TableColumn>> {
    let rows: Vec<(String, String, String, Option<String>, i64)> = conn
        .exec(
            "SELECT CAST(c.COLUMN_NAME AS CHAR), CAST(c.COLUMN_TYPE AS CHAR), \
             CAST(c.EXTRA AS CHAR), CAST(s.INDEX_NAME AS CHAR), \
             CAST((SELECT COUNT(*) FROM information_schema.STATISTICS p \
              WHERE p.TABLE_SCHEMA = c.TABLE_SCHEMA AND p.TABLE_NAME = c.TABLE_NAME \
              AND p.INDEX_NAME = 'PRIMARY') AS SIGNED) \
             FROM information_schema.COLUMNS c \
             LEFT JOIN information_schema.STATISTICS s \
             ON s.TABLE_SCHEMA = c.TABLE_SCHEMA AND s.TABLE_NAME = c.TABLE_NAME \
             AND s.COLUMN_NAME = c.COLUMN_NAME AND s.INDEX_NAME = 'PRIMARY' \
             WHERE c.TABLE_SCHEMA = ? AND c.TABLE_NAME = ? ORDER BY c.ORDINAL_POSITION",
            (schema, name),
        )
        .await?;
    Ok(rows
        .into_iter()
        .map(
            |(name, column_type, extra, primary, primary_parts)| TableColumn {
                name,
                column_type,
                extra,
                primary: primary.is_some(),
                primary_parts,
            },
        )
        .collect())
}

/// Whether `extra` contains one of the server's column keywords, rather than a substring of a
/// different keyword. MySQL spells these in `COLUMNS.EXTRA` as space-separated uppercase words.
fn extra_has(extra: &str, word: &str) -> bool {
    extra
        .split(|c: char| c.is_ascii_whitespace() || c == ',')
        .any(|part| part.eq_ignore_ascii_case(word))
}

/// The catalog identity of MySQL's generated invisible primary key: the exact type, invisible and
/// auto-increment metadata, and sole-column PRIMARY key are necessary and sufficient here. The
/// column's name is deliberately not part of this predicate; `layout_matches` checks the required
/// first position and removes that column only when the layout has no primary key of its own.
fn is_server_gipk<C: ColumnInfo>(column: &C) -> bool {
    column.column_type().eq_ignore_ascii_case(GIPK_TYPE)
        && extra_has(column.extra(), "INVISIBLE")
        && extra_has(column.extra(), "auto_increment")
        && column.primary()
        && column.primary_parts() == 1
}

pub(crate) fn layout_matches<C: ColumnInfo>(layout: &Layout, existing: &[C]) -> bool {
    // #570, #945: the server's generated invisible primary key of a table the layout gives none is
    // the table's FIRST column and no column of the layout: the layout is the columns after it.
    // Identify it by COLUMNS.EXTRA plus STATISTICS, never by name + type alone.
    let existing = match existing.split_first() {
        Some((first, rest)) if is_server_gipk(first) && !unit_primary(layout) => rest,
        _ => existing,
    };
    layout.cols.len() == existing.len()
        && layout.cols.iter().zip(existing).all(|(c, existing)| {
            c.name.eq_ignore_ascii_case(existing.name())
                && c.column_type.eq_ignore_ascii_case(existing.column_type())
        })
}

/// The lookup paths' read of the materialized table (the MySQL arm of
/// [`crate::target::Conn::read_materialized`]): the unit columns of the rows a chunk of keys (or
/// a pinned cascade child's presence column) selects. The open result set is the cursor, as in
/// [`crate::mv::fill`]: rows are filled into one batch of at most `batch` and handed to `sink`,
/// so neither the driver answer nor an output vector grows to the whole DISTINCT result. One
/// cursor statement answers the read; `metrics` counts that statement once.
///
/// Cost per batch: no new statement, at most `per` driver rows and at most `per` units in the
/// batch; the allocations are the current row, its key and the batch set. `per` is the existing
/// `query_chunk` bound clamped to the filter parameter budget.
///
/// Cost per call (once per lookup-path read of a chunk of keys or of a pinned child's presence):
/// one prepare through the statement cache as before (a round trip only on a miss; a statement of
/// more than 64 parameters is never cached, see `crate::mv::PREPARED_PARAMS_KEPT`) and one
/// execute whose open result set is the cursor; per row, its unit key (O(unit columns)) into the
/// batch set; per batch, one `sink` call. When the filter binds more than 64 parameters, after the
/// cursor: one COM_STMT_CLOSE the server does not answer (no round trip) and the driver's O(1)
/// cache removal. The block that holds the cursor is awaited in place: no allocation of its own.
#[allow(clippy::too_many_arguments)] // read_materialized: the batch, metrics and sink are its explicit inputs.
pub(crate) async fn read_materialized(
    conn: &mut Conn,
    schema: &str,
    table: &str,
    layout: &Layout,
    filter: MvFilter<'_>,
    batch: usize,
    metrics: &crate::metrics::Metrics,
    sink: &mut crate::target::MaterializedSink<'_>,
) -> Result<usize> {
    let list = layout.unit_cols().join(", ");
    let (f, params) = match filter {
        MvFilter::Keys { chunk, cols } => {
            let exprs: Vec<String> = cols.iter().map(|c| q(c)).collect();
            chunk.filter_typed(&exprs, &[])
        }
        MvFilter::Presence { p, value } => (p.marks(value), Vec::new()),
    };
    // The layout proves at most one row per unit for keyed and grouped views. Keep the
    // server-side dedup for a unit with several rows, such as a keyless SPJ view.
    let distinct = if layout.unit_is_unique() {
        ""
    } else {
        "DISTINCT "
    };
    let sql = format!(
        "SELECT {distinct}{list} FROM {}.{} WHERE {f}",
        q(schema),
        q(table)
    );
    let per = crate::mv::chunk_limit(layout.unit_pos.len(), batch).max(1);
    // The statement stays prepared only while it is small (`crate::mv::PREPARED_PARAMS_KEPT`); a
    // larger one is closed once its cursor is done with, failed or not.
    let keep = crate::mv::keeps_prepared(params.len());
    let stmt = conn.prep(sql).await?;
    let read = async {
        let mut res = conn.exec_iter(&stmt, params).await?;
        crate::metrics::Metrics::add(&metrics.mv_queries, 1);
        // `Row::unwrap` as `crate::mv::read_old` does: a row of the layout's own unit columns has
        // no value that fails to convert. Count rows separately from the set: a duplicate key must
        // not make a batch read past its row bound.
        let mut buf = UnitSet::default();
        let mut buffered_rows = 0usize;
        let mut total = 0usize;
        let mut done = false;
        while !done {
            while buffered_rows < per {
                let Some(r) = res.next().await? else {
                    done = true;
                    break;
                };
                crate::target::insert_materialized_row(&mut buf, r.unwrap());
                buffered_rows += 1;
            }
            if buffered_rows != 0 {
                total += buffered_rows;
                sink(buf)?;
                buf = UnitSet::default();
                buffered_rows = 0;
            }
        }
        Ok::<usize, anyhow::Error>(total)
    }
    .await;
    if keep {
        return read;
    }
    let closed = conn.close(stmt).await;
    let total = read?;
    closed?;
    Ok(total)
}

/// Creates the shadow table with an ownership marker (see [`crate::target::marker`]) as the
/// table comment.
/// Whether `e` says the target does not know a collation / character set (MariaDB 13's
/// default `utf8mb4_uca1400_ai_ci` on MySQL): the adapt branch below, never a retry.
fn collation_gap(e: &mysql_async::Error) -> bool {
    matches!(e, mysql_async::Error::Server(se) if se.code == 1273 || se.code == 1115)
}

/// Creates the shadow table: the drop + create is one idempotent block through the shared
/// policy (R4.2); the 1273/1115 collation adapt keeps its own non-retry branch.
pub(crate) async fn create_shadow_marked(
    conn: &mut Conn,
    schema: &str,
    name: &str,
    layout: &Layout,
    marker: &str,
    metrics: &crate::metrics::Metrics,
) -> Result<String> {
    // #570, #945: asked once per build, and only for a table the layout gives no primary key. Every
    // other table, and every table of a target that requires no key, gets main's statements.
    if unit_primary(layout) {
        return create_shadow(conn, schema, name, layout, marker, metrics).await;
    }
    let rule = key_rule(conn).await?;
    match no_key(name, &rule) {
        NoKey::Plain => create_shadow(conn, schema, name, layout, marker, metrics).await,
        NoKey::Gipk { set: false } => create_shadow(conn, schema, name, layout, marker, metrics)
            .await
            .map_err(|e| server_key_refusal(name, &rule, e)),
        NoKey::Refused(why) => Err(KeyRefused(why).into()),
        NoKey::Gipk { set: true } => {
            // The server's key for this table only: ON for its `CREATE`, OFF again after it, on
            // the session the build goes on writing through.
            if let Err(e) = conn
                .query_drop(format!("SET SESSION {GIPK_VAR} = ON"))
                .await
            {
                if !matches!(&e, mysql_async::Error::Server(s) if s.code == 1227) {
                    return Err(e.into());
                }
                let account: Option<String> = conn
                    .query_first("SELECT CAST(CURRENT_USER() AS CHAR)")
                    .await?;
                let account = account_literal(&account.unwrap_or_default());
                let setting = rule.required_by.unwrap_or_default();
                return Err(KeyRefused(gipk_denied(name, setting, &account, &e)).into());
            }
            let created = create_shadow(conn, schema, name, layout, marker, metrics).await;
            let off = conn
                .query_drop(format!("SET SESSION {GIPK_VAR} = OFF"))
                .await;
            let shadow = created.map_err(|e| server_key_refusal(name, &rule, e))?;
            off?;
            Ok(shadow)
        }
    }
}

/// [`create_shadow_marked`]'s statements, main's: the drop + create of the shadow table.
async fn create_shadow(
    conn: &mut Conn,
    schema: &str,
    name: &str,
    layout: &Layout,
    marker: &str,
    metrics: &crate::metrics::Metrics,
) -> Result<String> {
    let shadow = shadow_name(name);
    // The statements are identical on every try: render once, clone per try. The ownership read
    // is repeated on every try, on the same session as the DROP that follows it.
    let drop_sql = format!("DROP TABLE IF EXISTS {}.{}", q(schema), q(&shadow));
    let create_sql = layout.create_sql_marked(Kind::Mysql, schema, &shadow, Some(marker));
    let (schema_t, shadow_t, marker_t) = (schema.to_string(), shadow.clone(), marker.to_string());
    let known = crate::supervisor::retrying_mut(
        metrics,
        "creating the shadow table",
        crate::supervisor::Policy::STATEMENTS,
        conn,
        |conn| {
            let (drop_sql, create_sql) = (drop_sql.clone(), create_sql.clone());
            let (schema_t, shadow_t, marker_t) =
                (schema_t.clone(), shadow_t.clone(), marker_t.clone());
            Box::pin(async move {
                ensure_owned(conn, &schema_t, &shadow_t, &marker_t).await?;
                conn.query_drop(drop_sql).await?;
                match conn.query_drop(create_sql).await {
                    Ok(()) => Ok(true),
                    Err(e) if collation_gap(&e) => Ok(false),
                    Err(e) => Err(e.into()),
                }
            })
        },
    )
    .await?;
    if known {
        return Ok(shadow);
    }
    // The target's default collation of each column's character set is the closest match.
    let adapted = with_target_collations(layout, conn).await?;
    tracing::warn!(
        table = %name,
        "the source collations are unknown to this target; creating the table with the target's default collations instead"
    );
    conn.query_drop(adapted.create_sql_marked(Kind::Mysql, schema, &shadow, Some(marker)))
        .await?;
    Ok(shadow)
}

/// Atomically replaces `name` with its shadow table (or renames the shadow when `name` is new).
/// Atomically replaces `name` with its shadow table: one idempotent block through the shared
/// policy (R4.2) — the `table_kind` checks below make a repeat a no-op ("already swapped").
/// The lock wait is the swap's own operator setting, `swap_lock_wait_s` (N-01, the release's
/// 5 s), tried a bounded number of times ([`crate::supervisor::Policy::SWAP`]); the session's
/// general `session_lock_wait_s` is restored before returning, as this connection is shared
/// with the engine's other statements (they keep the general wait). A swap that still cannot
/// get the lock returns the error: the call site reports it and leaves it to the next rebuild.
#[allow(clippy::too_many_arguments)] // the swap's operation inputs, including its ownership marker
pub(crate) async fn swap(
    conn: &mut Conn,
    schema: &str,
    name: &str,
    marker: &str,
    swap_lock_wait_s: u64,
    session_lock_wait_s: u64,
    single_try: bool,
    metrics: &crate::metrics::Metrics,
) -> Result<()> {
    let shadow = shadow_name(name);
    let old = old_name(name);
    let (s, n) = (q(schema), q(name));
    let (old_q, shadow_q) = (q(&old), q(&shadow));
    // The statements are identical on every try: render them once, clone per try.
    let set_swap = format!("SET SESSION lock_wait_timeout = {swap_lock_wait_s}");
    let set_general = format!("SET SESSION lock_wait_timeout = {session_lock_wait_s}");
    let drop_old = format!("DROP TABLE IF EXISTS {s}.{old_q}");
    let swap_two = format!("RENAME TABLE {s}.{n} TO {s}.{old_q}, {s}.{shadow_q} TO {s}.{n}");
    let swap_one = format!("RENAME TABLE {s}.{shadow_q} TO {s}.{n}");
    let (schema_t, shadow_t, name_t) = (schema.to_string(), shadow.clone(), name.to_string());
    let (old_t, marker_t) = (old.clone(), marker.to_string());
    // The swap's own bounded wait (N-01), a bounded number of tries. The binlog loop's tail
    // passes `single_try`: one try with the loop's short wait, so the shared reader never waits
    // for a lock it cannot get (N-02); the operator's wait is spent in the swap task off the loop.
    let policy = if single_try {
        crate::supervisor::Policy {
            attempts: 0,
            ..crate::supervisor::Policy::SWAP
        }
    } else {
        crate::supervisor::Policy::SWAP
    };
    crate::supervisor::retrying_mut(metrics, "swapping the shadow table", policy, conn, |conn| {
        let (
            set_swap,
            set_general,
            drop_old,
            swap_two,
            swap_one,
            schema_t,
            shadow_t,
            name_t,
            old_t,
            marker_t,
        ) = (
            set_swap.clone(),
            set_general.clone(),
            drop_old.clone(),
            swap_two.clone(),
            swap_one.clone(),
            schema_t.clone(),
            shadow_t.clone(),
            name_t.clone(),
            old_t.clone(),
            marker_t.clone(),
        );
        Box::pin(async move {
            // Readers with open transactions on the old table hold its metadata lock: the
            // swap waits for it at most `swap_lock_wait_s` per try (a bounded number of
            // tries), then reports and the next rebuild retries (N-01, N-02). The general
            // lock wait is restored for whatever else runs on this session.
            conn.query_drop(set_swap).await?;
            let r = async {
                if table_kind(conn, &schema_t, &shadow_t).await?.is_none() {
                    // Already swapped (an earlier attempt was interrupted after the rename).
                    // A foreign live table is not accepted as a successful swap either.
                    ensure_owned(conn, &schema_t, &name_t, &marker_t).await?;
                    return Ok(());
                }
                ensure_owned(conn, &schema_t, &shadow_t, &marker_t).await?;
                if table_kind(conn, &schema_t, &name_t).await?.is_some() {
                    ensure_owned(conn, &schema_t, &name_t, &marker_t).await?;
                    ensure_owned(conn, &schema_t, &old_t, &marker_t).await?;
                    conn.query_drop(drop_old.clone()).await?;
                    // Re-check both sides immediately before the atomic rename.
                    ensure_owned(conn, &schema_t, &name_t, &marker_t).await?;
                    ensure_owned(conn, &schema_t, &shadow_t, &marker_t).await?;
                    conn.query_drop(swap_two).await?;
                    // The old name now holds the previous live table; check it again before its
                    // DROP rather than trusting the earlier read.
                    ensure_owned(conn, &schema_t, &old_t, &marker_t).await?;
                    conn.query_drop(drop_old).await?;
                } else {
                    ensure_owned(conn, &schema_t, &name_t, &marker_t).await?;
                    ensure_owned(conn, &schema_t, &shadow_t, &marker_t).await?;
                    conn.query_drop(swap_one).await?;
                }
                Ok(())
            }
            .await;
            conn.query_drop(set_general).await?;
            r
        })
    })
    .await
}

pub(crate) async fn drop_table(
    conn: &mut Conn,
    schema: &str,
    name: &str,
    marker: &str,
    metrics: &crate::metrics::Metrics,
) -> Result<()> {
    // DROP TABLE IF EXISTS is a repeat (R4.2). The marker check is inside the retry as well:
    // a retry must not turn an earlier ownership answer into permission for a replacement table.
    let sql = format!("DROP TABLE IF EXISTS {}.{}", q(schema), q(name));
    let (schema_t, name_t, marker_t) = (schema.to_string(), name.to_string(), marker.to_string());
    crate::supervisor::retrying_mut(
        metrics,
        "dropping a table",
        crate::supervisor::Policy::STATEMENTS,
        conn,
        |conn| {
            let sql = sql.clone();
            let (schema_t, name_t, marker_t) = (schema_t.clone(), name_t.clone(), marker_t.clone());
            Box::pin(async move {
                ensure_owned(conn, &schema_t, &name_t, &marker_t).await?;
                conn.query_drop(sql).await?;
                Ok(())
            })
        },
    )
    .await
}

/// Session time zone in which TIMESTAMPs are written (see [`crate::mv::Layout::epoch_timestamps`]).
pub(crate) const UTC_SESSION: &str = "SESSION time_zone = '+00:00'";

/// Session settings for every connection the service opens: non-locking reads, an sql_mode
/// in which values are stored as they were read (zero dates, no strict-mode rejections), and a
/// bounded table-lock wait (`lock_wait_s`) so a session blocked by a `LOCK TABLES` fails with
/// 1205 instead of waiting out the server default (a year). The two renderings it runs are the
/// dialect's ([`crate::dialect::mysql::session_setup`] and
/// [`crate::dialect::mysql::permissive_sql_mode`]); what stays here is the wire: read the current
/// mode, apply only what differs.
///
/// `row_lock_wait`: the #416 bound on one row-lock wait, run on the sessions that CARRY TARGET
/// WRITES (`Engine::target_conn`, the supervisor's write pools) and `None` on every other session
/// — a source read waits no bound of ours on a lock a foreign writer holds.
pub(crate) async fn init_session(
    conn: &mut Conn,
    lock_wait_s: u64,
    row_lock_wait: Option<Duration>,
    metrics: &crate::metrics::Metrics,
) -> Result<()> {
    // One idempotent block through the shared policy (R4.2): every read and SET here is a
    // repeat, a transient failure simply re-runs the whole session setup.
    crate::supervisor::retrying_mut(
        metrics,
        "session setup",
        crate::supervisor::Policy::STATEMENTS,
        conn,
        |conn| {
            Box::pin(async move {
                let mode: Option<String> = conn
                    .query_first("SELECT CAST(@@SESSION.sql_mode AS CHAR)")
                    .await?;
                let mode = mode.unwrap_or_default();
                let permissive = crate::dialect::mysql::permissive_sql_mode(&mode);
                let [isolation, set_mode, lock_wait] =
                    crate::dialect::mysql::session_setup(&permissive, lock_wait_s);
                conn.query_drop(isolation).await?;
                if permissive != mode {
                    conn.query_drop(set_mode).await?;
                }
                conn.query_drop(lock_wait).await?;
                if let Some(bound) = row_lock_wait {
                    conn.query_drop(crate::dialect::mysql::innodb_lock_wait_setup(bound))
                        .await?;
                }
                Ok(())
            })
        },
    )
    .await
}

/// The server's own answer about what product it is: `SELECT CAST(VERSION() AS CHAR)`, the one
/// read whose result becomes a connection's [`ServerInfo`] (#332). It replaces the reconcile's
/// per-statement sniff, which asked the same question again before every DDL statement.
pub(crate) async fn server_version(conn: &mut Conn) -> Result<String> {
    Ok(conn
        .query_first::<String, _>("SELECT CAST(VERSION() AS CHAR)")
        .await?
        .unwrap_or_default())
}

/// [`WriteOpts`] for the server `conn` is connected to, and the [`ServerInfo`] the same read of
/// the server's version gives the target layer (#332: one product answer per connection).
pub(crate) async fn write_opts(
    conn: &mut Conn,
    kind: Kind,
    batch_rows: usize,
    batch_bytes: usize,
    metrics: &crate::metrics::Metrics,
    declared: Option<Product>,
) -> Result<(WriteOpts, ServerInfo)> {
    // The read is idempotent (R4.2).
    let (version, packet): (String, u64) = crate::supervisor::retrying_mut(
        metrics,
        "reading the target's write options",
        crate::supervisor::Policy::STATEMENTS,
        conn,
        |conn| {
            Box::pin(async move {
                Ok(conn
                    .query_first::<(String, u64), _>(
                        "SELECT CAST(@@version AS CHAR), @@max_allowed_packet",
                    )
                    .await?)
            })
        },
    )
    .await?
    .context("reading @@version and @@max_allowed_packet")?;
    let w = for_server(kind, &version, packet, batch_rows, batch_bytes);
    // The same version text the upsert form was chosen from becomes the connection's one product
    // answer; `for_server` reads it through `Product::from_version` too, so both are the same
    // answer by construction and the server was asked once.
    let srv = ServerInfo::mysql(declared, version);
    srv.note_disagreement("the target's write connection");
    Ok((w, srv))
}

/// For a server reporting `version` (`@@version`) and `max_packet` (`@@max_allowed_packet`).
/// The upsert form is a *capability* question about the version: `AS new` needs MySQL 8.0.19, and
/// MariaDB has no row alias at all — the last half is the product's answer, and it is asked through
/// [`Product::from_version`], the one place a version text is read as a product (the connection's
/// own answer is [`ServerInfo`], and the gate reads that).
pub(crate) fn for_server(
    kind: Kind,
    version: &str,
    max_packet: u64,
    batch_rows: usize,
    batch_bytes: usize,
) -> WriteOpts {
    let num: Vec<u32> = version
        .split(|c: char| !c.is_ascii_digit())
        .take(3)
        .map(|p| p.parse().unwrap_or(0))
        .collect();
    let mysql_alias = num.len() == 3 && (num[0], num[1], num[2]) >= (8, 0, 19);
    let upsert = if Product::from_version(version) == Product::MariaDb || !mysql_alias {
        Upsert::Values
    } else {
        Upsert::RowAlias
    };
    let cap = usize::try_from(max_packet / 2).unwrap_or(usize::MAX);
    WriteOpts {
        batch_rows: batch_rows.max(1),
        batch_bytes: batch_bytes.min(cap).max(1024),
        upsert,
        kind,
    }
}

/// Only 1094 (`ER_NO_SUCH_THREAD`) proves the killed thread is gone. Any other server error —
/// 1045/1044 (no `SUPER`/`CONNECTION_ADMIN`), 1290 (`--read-only`), 1142 (killed) — means the
/// KILL never ran, so the fence must fail and `Endpoint::fence` parks the id in `zombies`.
fn kill_is_gone(err: &mysql_async::Error) -> bool {
    const ER_NO_SUCH_THREAD: u16 = 1094;
    matches!(err, mysql_async::Error::Server(se) if se.code == ER_NO_SUCH_THREAD)
}

/// `KILL CONNECTION id` on a fresh connection, then waits until `SHOW PROCESSLIST` (which lists
/// the user's own threads without privileges) no longer has it.
///
/// Leaving that list proves the killed write over, its commit included. The KILL shuts the
/// session's socket down at once, but the server leaves a session out only once its `net.vio` is
/// null, and the session's own thread clears that after its last statement has returned
/// (`THD::release_resources` in MySQL 8.0.46 and 8.4.13, `THD::free_connection` in MariaDB
/// 10.11.20). A statement past its last kill check, such as one inside a group commit, stays
/// listed as `Killed` until it has committed. Pinned on live servers by
/// `visibility_killed_session_is_listed_until_its_commit_ends` (tests/visibility.rs). Not measured:
/// `performance_schema_show_processlist=ON` (the test servers run without performance_schema); by
/// the 8.4.13 source that list drops a session later still, after its `THD` is deleted.
pub(crate) async fn kill_and_wait(
    opts: &Opts,
    id: u32,
    metrics: &crate::metrics::Metrics,
) -> Result<()> {
    let fut = async {
        // The connect and the KILL are repeats (R4.2): KILL is idempotent and "unknown thread
        // id" already proves the thread is gone. The SHOW PROCESSLIST deadline poll below stays
        // a poll.
        let mut c = crate::supervisor::retrying(
            metrics,
            "fencing a target connection",
            crate::supervisor::Policy::STATEMENTS,
            || async {
                let mut c = Conn::new(opts.clone()).await?;
                match c.query_drop(format!("KILL CONNECTION {id}")).await {
                    Ok(()) => {}
                    Err(e) if kill_is_gone(&e) => {}
                    Err(e) => {
                        return Err(anyhow::Error::from(e)
                            .context(format!("killing target connection {id}")))
                    }
                }
                Ok(c)
            },
        )
        .await?;
        let deadline = tokio::time::Instant::now() + FENCE_WAIT;
        loop {
            let rows: Vec<mysql_async::Row> = c.query("SHOW PROCESSLIST").await?;
            let listed = rows.iter().any(|r| {
                r.get::<Option<u64>, _>(0)
                    .flatten()
                    .is_some_and(|x| x == u64::from(id))
            });
            if !listed {
                let _ = c.disconnect().await;
                return Ok(());
            }
            if tokio::time::Instant::now() >= deadline {
                let _ = c.disconnect().await;
                return Err(anyhow!(
                    "connection {id} still listed {FENCE_WAIT:?} after KILL"
                ));
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    };
    match tokio::time::timeout(FENCE_WAIT + CONNECT_TIMEOUT, fut).await {
        Ok(r) => r,
        Err(_) => Err(anyhow::Error::new(Timeout(FENCE_WAIT + CONNECT_TIMEOUT))),
    }
}

/// The schema a target DSN names (its path).
pub(crate) fn schema_of(opts: &Opts, what: &str) -> Result<String> {
    opts.db_name().map(str::to_string).ok_or_else(|| {
        anyhow!("{what} DSN must name a database (mysql://user:pass@host:port/<schema>)")
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn server_err(code: u16) -> mysql_async::Error {
        mysql_async::Error::Server(mysql_async::ServerError {
            code,
            message: "denied".into(),
            state: "HY000".into(),
        })
    }

    /// Only 1094 means the killed thread is already gone; an error that means the KILL never
    /// ran must keep the fence failing. Fails before the fix: any server error read as
    /// "already gone", so 1045/1290/1142 returned `true`.
    #[test]
    fn kill_is_gone_only_takes_unknown_thread() {
        assert!(kill_is_gone(&server_err(1094)));
        for code in [1045u16, 1290, 1142] {
            assert!(
                !kill_is_gone(&server_err(code)),
                "{code} is not already gone"
            );
        }
        let io =
            mysql_async::Error::Io(mysql_async::IoError::Io(std::io::Error::other("net down")));
        assert!(!kill_is_gone(&io));
    }

    fn col(name: &str, data_type: &str, column_type: &str) -> MvCol {
        MvCol {
            name: name.into(),
            src_name: name.into(),
            column_type: column_type.into(),
            data_type: data_type.into(),
            charset: None,
            collation: None,
            nullable: true,
        }
    }

    fn layout(cols: Vec<MvCol>, n_visible: usize, unit_pos: Vec<usize>, primary: bool) -> Layout {
        Layout {
            hidden: (0..cols.len() - n_visible).collect(),
            cols,
            n_visible,
            unit_pos,
            primary,
            lineage: Vec::new(),
            epoch: Vec::new(),
            reads: Default::default(),
            identity: Vec::new(),
            partial: Vec::new(),
            key_budget: crate::target::MY_KEY_BYTES,
            declared_unique: Vec::new(),
            unique_proof: Default::default(),
            decl_pk: None,
            union: None,
        }
    }

    /// #570, #945 (owner ruling of 2026-12-22): what a target says about a table without a primary
    /// key, read from its answers alone. Group Replication, `sql_require_primary_key` and
    /// `innodb_force_primary_key` each require one; the server's generated invisible key is the
    /// fallback where the server has it, and a refusal naming the view and the setting where it has
    /// not. A target that requires nothing gets main's statements, whatever else it has.
    #[test]
    fn a_target_that_requires_a_primary_key_gets_the_servers_or_refuses_the_view() {
        let vars = |pairs: &[(&str, &str)]| {
            pairs
                .iter()
                .map(|(n, v)| (n.to_string(), v.to_string()))
                .collect::<Vec<_>>()
        };
        let mysql84 = vars(&[
            ("sql_require_primary_key", "OFF"),
            (GIPK_VAR, "OFF"),
            (GIPK_SHOWN_VAR, "ON"),
        ]);
        let plain = key_rule_of(false, &mysql84);
        assert_eq!(plain.required_by, None);
        assert_eq!(plain.gipk, Some(false));
        assert!(plain.gipk_shown);
        assert_eq!(
            key_rule_of(true, &mysql84).required_by,
            Some("the group_replication plugin is active")
        );
        let required = key_rule_of(
            false,
            &vars(&[("sql_require_primary_key", "ON"), (GIPK_VAR, "OFF")]),
        );
        assert_eq!(required.required_by, Some("sql_require_primary_key = ON"));
        let on = key_rule_of(
            false,
            &vars(&[("sql_require_primary_key", "ON"), (GIPK_VAR, "ON")]),
        );
        assert_eq!(on.gipk, Some(true));
        // MariaDB: no GIPK, no `sql_require_primary_key`, its own switch.
        let maria = key_rule_of(false, &vars(&[("innodb_force_primary_key", "ON")]));
        assert_eq!(maria.required_by, Some("innodb_force_primary_key = ON"));
        assert_eq!(maria.gipk, None);
        assert!(
            maria.gipk_shown,
            "nothing to hide where there is no such key"
        );
        assert!(
            !key_rule_of(false, &vars(&[(GIPK_SHOWN_VAR, "OFF")])).gipk_shown,
            "a server that hides its key from information_schema"
        );

        assert_eq!(no_key("v", &plain), NoKey::Plain);
        assert_eq!(no_key("v", &required), NoKey::Gipk { set: true });
        assert_eq!(no_key("v", &on), NoKey::Gipk { set: false });
        let NoKey::Refused(why) = no_key("v_join", &maria) else {
            panic!("a server without its own key refuses the view")
        };
        assert!(
            why.contains("`v_join`")
                && why.contains("innodb_force_primary_key = ON")
                && why.contains(HOW_TO_KEY),
            "{why}"
        );
        // The layout's names are opaque here: the server gets to decide a collision.
        let clash = layout(vec![col(GIPK_COLUMN, "int", "int")], 1, vec![0], false);
        assert_eq!(no_key("v", &required), NoKey::Gipk { set: true });
        assert!(!unit_primary(&clash));

        for code in [3750, 4108] {
            let refused = server_key_refusal("v", &required, server_err(code).into());
            assert!(crate::target::is_key_refused(&refused));
            assert!(format!("{refused:#}").contains("`v`"));
        }
        let retry = server_key_refusal("v", &required, server_err(1205).into());
        assert!(!crate::target::is_key_refused(&retry));

        let denied = gipk_denied(
            "v_join",
            "sql_require_primary_key = ON",
            &account_literal("lvop@%"),
            &server_err(1227),
        );
        assert!(
            denied.contains("GRANT SESSION_VARIABLES_ADMIN ON *.* TO 'lvop'@'%'")
                && denied.contains("SET PERSIST sql_generate_invisible_primary_key = ON")
                && denied.contains("`v_join`"),
            "{denied}"
        );
    }

    /// #570, #945: the statement a table without a key of its own is created by is main's on every
    /// target (the server adds its own key where it must); a resume reads the server's
    /// [`GIPK_COLUMN`], the table's first column, as the table's key and never as a column of the
    /// layout. A table whose unit is its primary key never carries one.
    #[test]
    fn a_resume_reads_the_servers_invisible_key_as_no_column_of_the_layout() {
        let mut dedup = layout(
            vec![
                col("id", "int", "int"),
                col("v", "int", "int"),
                col("_lv_a1_pk0", "int", "int"),
            ],
            2,
            vec![0],
            false,
        );
        dedup.identity = vec![0, 2];
        let ddl = create_sql_marked(&dedup, "s", "t", None);
        assert!(
            ddl.contains("UNIQUE KEY `_lv_row` (`id`, `_lv_a1_pk0`)")
                && !ddl.contains("PRIMARY")
                && !ddl.contains(GIPK_COLUMN),
            "{ddl}"
        );
        assert!(!unit_primary(&dedup) && !crate::target::has_primary_key(&dedup));
        let unit_pk = layout(
            vec![col("id", "int", "int"), col("v", "int", "int")],
            2,
            vec![0],
            true,
        );
        assert!(unit_primary(&unit_pk) && crate::target::has_primary_key(&unit_pk));

        let columns = |l: &Layout, gipk: Option<&str>| {
            gipk.map(|t| TableColumn {
                name: GIPK_COLUMN.to_string(),
                column_type: t.to_string(),
                extra: "NOT NULL AUTO_INCREMENT INVISIBLE".to_string(),
                primary: true,
                primary_parts: 1,
            })
            .into_iter()
            .chain(
                l.cols
                    .iter()
                    .map(|c| TableColumn::new(c.name.clone(), c.column_type.clone())),
            )
            .collect::<Vec<_>>()
        };
        assert!(layout_matches(&dedup, &columns(&dedup, None)));
        assert!(layout_matches(
            &dedup,
            &columns(&dedup, Some("bigint unsigned"))
        ));
        assert!(
            !layout_matches(&dedup, &columns(&dedup, Some("int"))),
            "not the server's key"
        );
        assert!(
            !layout_matches(&unit_pk, &columns(&unit_pk, Some("bigint unsigned"))),
            "a table keyed by its unit never carries the server's key"
        );
        let mut trailing = columns(&dedup, None);
        trailing.push(TableColumn::new(
            GIPK_COLUMN.to_string(),
            GIPK_TYPE.to_string(),
        ));
        assert!(
            !layout_matches(&dedup, &trailing),
            "the server's key is the FIRST column"
        );
    }

    /// A user column with the server's fixed name and type is not the server's key. This test uses
    /// the tuple catalog form deliberately: on the old name+type implementation it is red, and on
    /// the metadata implementation it remains an ordinary column and is not skipped.
    #[test]
    fn a_user_column_with_the_gipk_name_and_type_is_not_skipped() {
        let l = layout(vec![col("id", "int", "int")], 1, vec![], false);
        let existing = vec![
            (GIPK_COLUMN.to_string(), GIPK_TYPE.to_string()),
            ("id".to_string(), "int".to_string()),
        ];
        assert!(
            !layout_matches(&l, &existing),
            "a visible, non-PK user column must not be discarded"
        );
    }

    /// The generated key's name is opaque. The same catalog shape under another name is still the
    /// server's first-column key, while the fixed name with a different shape is an ordinary column.
    #[test]
    fn the_gipk_identity_uses_catalog_shape_not_its_name() {
        let l = layout(vec![col("id", "int", "int")], 1, vec![], false);
        let ordinary = TableColumn::new("id".to_string(), "int".to_string());
        let generated = TableColumn {
            name: "server_key".to_string(),
            column_type: GIPK_TYPE.to_string(),
            extra: "NOT NULL AUTO_INCREMENT INVISIBLE".to_string(),
            primary: true,
            primary_parts: 1,
        };
        assert!(layout_matches(&l, &[generated, ordinary.clone()]));

        let named_but_different_shape = TableColumn {
            name: GIPK_COLUMN.to_string(),
            column_type: "int".to_string(),
            extra: "NOT NULL AUTO_INCREMENT INVISIBLE".to_string(),
            primary: true,
            primary_parts: 1,
        };
        assert!(!layout_matches(&l, &[named_but_different_shape, ordinary]));
    }

    /// The row key a resume accepts is the key's COLUMNS, whichever order the table lists them in:
    /// a view that declares `PRIMARY KEY (grp, id)` builds a table whose `PRIMARY` reads `grp, id`
    /// while its unit is `id, grp`, and a comparison by position would call that table broken and
    /// rebuild it (see [`is_row_key`]). A part that is a prefix, a non-unique index, a missing
    /// column or a repeated one is not the key.
    #[test]
    fn the_row_key_of_a_reordered_table_is_still_its_key() {
        let part = |n: &str| (n.to_string(), 0i64, None::<i64>);
        let want = || vec!["id".to_string(), "grp".to_string()];
        assert!(is_row_key(&want(), &[part("id"), part("grp")]));
        assert!(
            is_row_key(&want(), &[part("grp"), part("id")]),
            "the declared order is not a difference"
        );
        assert!(
            is_row_key(&want(), &[part("ID"), part("Grp")]),
            "names, not case"
        );
        assert!(
            !is_row_key(&want(), &[part("id"), ("grp".into(), 0, Some(4))]),
            "a prefix part is not the whole column"
        );
        assert!(
            !is_row_key(&want(), &[part("id"), ("grp".into(), 1, None)]),
            "a non-unique index is not the row key"
        );
        assert!(
            !is_row_key(&want(), &[part("id")]),
            "a column of the key is missing"
        );
        assert!(
            !is_row_key(&want(), &[part("id"), part("grp"), part("total")]),
            "the index holds a column the key does not"
        );
        assert!(
            !is_row_key(&want(), &[part("id"), part("id")]),
            "a repeated part is not two columns"
        );
    }

    /// The owner's ruling of 2026-12-03, in the DDL: a declared key is the view's unit key in the
    /// ORDER the operator wrote, inline in the `CREATE TABLE` the shadow is built with — never an
    /// `ALTER … ADD PRIMARY KEY` after it, and never a second structure beside it. The name
    /// `ADD CONSTRAINT` gave the key is recorded, never rendered (lv-super's ruling of 2026-12-04):
    /// the physical key keeps the name the engine owns, `PRIMARY` on this family.
    #[test]
    fn a_declared_key_is_written_in_the_order_it_was_declared() {
        let cols = || vec![col("a", "int", "int"), col("b", "int", "int")];
        let mut l = layout(cols(), 2, vec![0, 1], true);
        l.identity = vec![0, 1];
        assert!(
            create_sql_marked(&l, "s", "t", None).contains("PRIMARY KEY (`a`, `b`)"),
            "with no declaration the key keeps the unit order"
        );
        l.decl_pk = Some(crate::mv::DeclPk {
            pos: vec![1, 0],
            name: Some("pk_t".to_string()),
        });
        let sql = create_sql_marked(&l, "s", "t", None);
        assert!(sql.contains("PRIMARY KEY (`b`, `a`)"), "{sql}");
        assert!(!sql.contains("PRIMARY KEY (`a`, `b`)"), "{sql}");
        assert!(
            !sql.contains("pk_t") && !sql.contains("CONSTRAINT"),
            "the declared name is recorded for `/stats`, never rendered into the DDL: {sql}"
        );
        // The NOT NULLs sit on the key's COLUMNS, not on its first or last: the same set in either
        // order, which is what keeps the upsert's row key (`RowIndex::Primary` over the unit) and
        // the resume check agreeing with the DDL the table was built with.
        for c in ["`a` int NOT NULL", "`b` int NOT NULL"] {
            assert!(sql.contains(c), "{c} of {sql}");
        }
        // And the key is still ONE key: no `_lv_unit`, no `_lv_row` beside it.
        assert!(
            !sql.contains("_lv_unit") && !sql.contains("_lv_row"),
            "{sql}"
        );
    }

    /// The ownership marker text and the quoting of the table comment (moved here with the items
    /// they test; the session renderings' own tests went with them to `crate::dialect::mysql`).
    #[test]
    fn markers_and_table_comment() {
        assert_eq!(crate::target::marker("v", 7), "lazyview:v1 view=v def=7");
        assert_eq!(
            crate::target::marker("a b'c%", 1),
            "lazyview:v1 view=a%20b%27c%25 def=1"
        );
        let l = layout(vec![col("v", "int", "int")], 1, vec![], false);
        assert!(create_sql_marked(&l, "s", "t", Some("it's"))
            .ends_with("DEFAULT CHARSET=utf8mb4 COMMENT='it''s'"));
    }

    /// #469: only a 1062 on the row's own key (`PRIMARY` on the unit, else `_lv_row`; MySQL 8's
    /// `table.key` and MariaDB's bare `key` alike) sends a new-key row back to the upsert; a
    /// declared UNIQUE, the other engine key, another error or a table without a row key never.
    #[test]
    fn row_key_collision_names_only_the_rows_own_key() {
        let dup = |key: &str| {
            anyhow::Error::from(mysql_async::Error::Server(mysql_async::ServerError {
                code: 1062,
                message: format!("Duplicate entry 'ABC' for key '{key}'"),
                state: "23000".into(),
            }))
        };
        let cols = || vec![col("id", "int", "int"), col("v", "int", "int")];
        let mut primary = layout(cols(), 2, vec![0], true);
        primary.identity = vec![0];
        let mut row = layout(cols(), 2, vec![0], false);
        row.identity = vec![0, 1];
        let none = layout(cols(), 2, vec![0], true);
        assert_eq!(row_index_name(&primary), Some("PRIMARY"));
        assert_eq!(row_index_name(&row), Some(ROW_INDEX));
        assert_eq!(row_index_name(&none), None);
        for key in ["entity_status.PRIMARY", "PRIMARY"] {
            assert!(row_key_collision(&primary, &dup(key)), "{key}");
            assert!(!row_key_collision(&row, &dup(key)), "{key}");
            assert!(!row_key_collision(&none, &dup(key)), "{key}");
        }
        assert!(row_key_collision(&row, &dup("entity_status._lv_row")));
        for l in [&primary, &row] {
            assert!(!row_key_collision(l, &dup("entity_status.u_status_grp")));
            assert!(!row_key_collision(l, &anyhow::anyhow!("for key 'PRIMARY'")));
        }
    }
}
