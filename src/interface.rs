//! A server-free view of lazyview's outer interface.
//!
//! The integration contract test compares these lines with `tests/fixtures/interface-0.2.txt`.
//! Each collector reads the production definitions or renderer; it does not keep a second list of
//! expected names in this module.

use std::cell::RefCell;
use std::collections::{BTreeMap, BTreeSet};

use serde_json::Value;

use crate::{cli, config, health, meta};

pub fn lines() -> Vec<String> {
    let mut lines = BTreeSet::new();
    environment_lines(&mut lines);
    cli_lines(&mut lines);
    metadata_lines(&mut lines);
    http_lines(&mut lines);
    metric_lines(&mut lines);
    lines.into_iter().collect()
}

/// Compare the current surface with a checked-in fixture. A changed or missing item is a breaking
/// 0.2.x change; a new item is additive and must be reviewed into the fixture.
pub fn check(expected: &str) -> Result<(), String> {
    let expected = items(expected);
    let current = items(&lines().join("\n"));
    let mut errors = Vec::new();
    for (key, wanted) in &expected {
        match current.get(key) {
            None => errors.push(format!(
                "breaking: only in 0.3.0; or restore it: {key:?} expected {wanted}"
            )),
            Some(found) if found != wanted => errors.push(format!(
                "breaking: only in 0.3.0; or restore it: {key:?}: expected {wanted}; found {found}"
            )),
            _ => {}
        }
    }
    for (key, found) in &current {
        if !expected.contains_key(key) {
            errors.push(format!(
                "additive: add this line to tests/fixtures/interface-0.2.txt: {key:?} {found}"
            ));
        }
    }
    if errors.is_empty() {
        Ok(())
    } else {
        Err(errors.join("\n"))
    }
}

fn items(text: &str) -> BTreeMap<(String, String), String> {
    let mut result = BTreeMap::new();
    for line in text.lines().filter(|line| !line.trim().is_empty()) {
        let mut fields = line.splitn(3, '|');
        let kind = fields.next().expect("interface item kind");
        let name = fields.next().expect("interface item name");
        let detail = fields.next().expect("interface item type/default");
        assert!(!detail.is_empty(), "missing interface type/default: {line}");
        let key = (kind.to_string(), name.to_string());
        assert!(
            result.insert(key.clone(), line.to_string()).is_none(),
            "duplicate interface item {key:?}: {line}"
        );
    }
    result
}

fn push(lines: &mut BTreeSet<String>, kind: &str, name: impl AsRef<str>, detail: impl AsRef<str>) {
    lines.insert(format!("{kind}|{}|{}", name.as_ref(), detail.as_ref()));
}

fn environment_lines(lines: &mut BTreeSet<String>) {
    let reads = recorded_environment();
    let (health, _) = health::Settings::from_lookup_lenient(|_| None);
    let mut emitted = BTreeSet::new();
    for name in reads
        .into_iter()
        .filter(|name| name.starts_with("LAZYVIEW_"))
    {
        if let Some(setting) = config::env_setting(&name) {
            if !emitted.insert(setting.name) {
                continue;
            }
            let default = match setting.default {
                "dynamic=cpu-workers" => "dynamic=cpu-workers".to_string(),
                "dynamic=write-batch-bytes" => {
                    format!("number={}", crate::mv::DEFAULT_WRITE_BATCH_BYTES)
                }
                "dynamic=health-stall" => format!("seconds={}", health.stall_secs),
                "dynamic=health-boot-stall" => format!("seconds={}", health.boot_stall_secs),
                "dynamic=health-disconnect-grace" => {
                    format!("seconds={}", health.disconnect_grace_secs)
                }
                other => other.to_string(),
            };
            push(lines, "env", setting.name, default);
        } else {
            push(lines, "env", name, "string=unregistered");
        }
    }
}

/// Drive the real config parser with no network and record every name it asks for. The first
/// pass covers DSN endpoints; the second covers assembled HOST/DATABASE endpoints and the
/// defaults of USER, PORT and PASSWORD. Health and entrypoint reads are added separately.
fn recorded_environment() -> BTreeSet<String> {
    let reads = RefCell::new(BTreeSet::new());
    let dsn = BTreeMap::from([
        (
            "LAZYVIEW_DSN".to_string(),
            "mysql://u:p@h:3306/db".to_string(),
        ),
        ("LAZYVIEW_TARGETS".to_string(), "contract".to_string()),
        (
            "LAZYVIEW_TARGET_CONTRACT_DSN".to_string(),
            "mysql://u:p@h:3306/db".to_string(),
        ),
    ]);
    record_config_pass(&dsn, &reads);

    let mut assembled = BTreeMap::from([(
        "LAZYVIEW_TARGETS".to_string(),
        "contract".to_string(),
    )]);
    for prefix in [
        "LAZYVIEW",
        "LAZYVIEW_TARGET_CONTRACT",
        "LAZYVIEW_TEST_BINLOG",
        "LAZYVIEW_TEST_QUERY",
        "LAZYVIEW_TEST_META",
        "LAZYVIEW_TEST_LOCK",
        "LAZYVIEW_READ",
    ] {
        assembled.insert(format!("{prefix}_HOST"), "h".to_string());
        assembled.insert(format!("{prefix}_DATABASE"), "db".to_string());
    }
    record_config_pass(&assembled, &reads);

    reads
        .borrow_mut()
        .insert(config::LOG_FORMAT_ENV.to_string());
    let health_reads = RefCell::new(BTreeSet::new());
    let _ = health::Settings::from_lookup_lenient(|key| {
        health_reads.borrow_mut().insert(key.to_string());
        None
    });
    let mut reads = reads.into_inner();
    reads.extend(health_reads.into_inner());
    reads
}

fn record_config_pass(values: &BTreeMap<String, String>, reads: &RefCell<BTreeSet<String>>) {
    let get = |key: &str| {
        reads.borrow_mut().insert(key.to_string());
        values.get(key).cloned()
    };
    let mut read = |_path: &std::path::Path| None;
    let mut read_memtotal = || None;
    config::Config::from_lookup_with_host_read(get, &mut read, &mut read_memtotal)
        .unwrap_or_else(|error| {
            panic!("breaking: only in 0.3.0; or restore it: contract config pass failed: {error:#}")
        });
}

fn cli_lines(lines: &mut BTreeSet<String>) {
    for item in cli::CLI {
        push(
            lines,
            "cli",
            item.name,
            format!("{}={}", item.kind, item.detail),
        );
    }
}

type Columns = BTreeMap<(String, String), String>;

fn metadata_lines(lines: &mut BTreeSet<String>) {
    let mut mysql = Columns::new();
    for (table, ddl) in [
        (meta::DEFS, meta::CREATE_DEFS),
        (meta::STATE, meta::CREATE_STATE),
        (meta::STATUS, meta::CREATE_STATUS),
    ] {
        mysql_columns(ddl, table, &mut mysql);
    }
    for (table, column, definition) in meta::MIGRATIONS {
        mysql.insert(
            (table.to_string(), column.to_string()),
            mysql_definition(definition),
        );
    }
    mysql_columns(&meta::create_fence(), crate::fence::table(), &mut mysql);
    emit_columns(lines, "mysql", &mysql);
    emit_overview(
        lines,
        "mysql",
        &meta::create_overview("app"),
        meta::DEFS,
        meta::STATE,
        &mysql,
        '`',
    );

    let mut postgres = Columns::new();
    for (table, ddl) in [
        (meta::DEFS, meta::postgres::create_defs("app")),
        (meta::STATE, meta::postgres::create_state("app")),
        (meta::STATUS, meta::postgres::create_status("app")),
    ] {
        postgres_columns(&ddl, table, &mut postgres);
    }
    for (table, column, definition) in meta::postgres::MIGRATIONS {
        postgres.insert((table.to_string(), column.to_string()), definition.to_string());
    }
    emit_columns(lines, "postgres", &postgres);
    emit_overview(
        lines,
        "postgres",
        &meta::postgres::create_overview("app", "app"),
        meta::DEFS,
        meta::STATE,
        &postgres,
        '"',
    );
}

fn emit_columns(lines: &mut BTreeSet<String>, family: &str, columns: &Columns) {
    for ((table, column), definition) in columns {
        push(
            lines,
            "column",
            format!("{family}.{table}.{column}"),
            format!("type={definition}"),
        );
    }
}

/// Split the body of a CREATE TABLE statement at top-level commas.
fn sql_items(sql: &str) -> Vec<String> {
    let Some(start) = sql.find('(') else {
        return Vec::new();
    };
    let mut depth = 0usize;
    let mut quote = None;
    let mut escaped = false;
    let mut end = None;
    for (offset, ch) in sql[start..].char_indices() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' && q != '`' {
                escaped = true;
            } else if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '`' | '"' | '\'' => quote = Some(ch),
            '(' => depth += 1,
            ')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    end = Some(start + offset);
                    break;
                }
            }
            _ => {}
        }
    }
    let Some(end) = end else {
        return Vec::new();
    };
    split_top_level(&sql[start + 1..end])
}

fn split_top_level(text: &str) -> Vec<String> {
    let mut items = Vec::new();
    let mut start = 0;
    let mut depth = 0usize;
    let mut quote = None;
    let mut escaped = false;
    for (index, ch) in text.char_indices() {
        if let Some(q) = quote {
            if escaped {
                escaped = false;
            } else if ch == '\\' && q != '`' {
                escaped = true;
            } else if ch == q {
                quote = None;
            }
            continue;
        }
        match ch {
            '`' | '"' | '\'' => quote = Some(ch),
            '(' => depth += 1,
            ')' => depth = depth.saturating_sub(1),
            ',' if depth == 0 => {
                items.push(text[start..index].trim().to_string());
                start = index + 1;
            }
            _ => {}
        }
    }
    if start < text.len() {
        items.push(text[start..].trim().to_string());
    }
    items
}

fn mysql_definition(definition: &str) -> String {
    definition
        .split(" AFTER ")
        .next()
        .unwrap_or(definition)
        .trim()
        .to_string()
}

fn mysql_columns(sql: &str, table: &str, columns: &mut Columns) {
    for item in sql_items(sql) {
        let Some(rest) = item.strip_prefix('`') else {
            continue;
        };
        let Some(end) = rest.find('`') else {
            continue;
        };
        let column = &rest[..end];
        let definition = mysql_definition(rest[end + 1..].trim());
        columns.insert((table.to_string(), column.to_string()), definition);
    }
}

fn postgres_columns(sql: &str, table: &str, columns: &mut Columns) {
    for item in sql_items(sql) {
        let Some(rest) = item.strip_prefix('"') else {
            continue;
        };
        let Some(end) = rest.find('"') else {
            continue;
        };
        let column = &rest[..end];
        columns.insert(
            (table.to_string(), column.to_string()),
            rest[end + 1..].trim().to_string(),
        );
    }
}

fn emit_overview(
    lines: &mut BTreeSet<String>,
    family: &str,
    sql: &str,
    defs: &str,
    state: &str,
    columns: &Columns,
    quote: char,
) {
    let Some(select) = sql.find("SELECT") else {
        return;
    };
    let Some(from) = sql[select + 6..].find("FROM ") else {
        return;
    };
    let select_list = &sql[select + 6..select + 6 + from];
    for expression in split_top_level(select_list) {
        let (source, alias) = match expression.rfind(" AS ") {
            Some(at) => (&expression[..at], expression[at + 4..].trim().to_string()),
            None => (expression.as_str(), String::new()),
        };
        let alias = if alias.is_empty() {
            quoted_identifier(source, quote).unwrap_or_default()
        } else {
            alias.trim_matches(quote).to_string()
        };
        let Some(column) = first_quoted_identifier(source, quote) else {
            continue;
        };
        let source_table = match (source.find("s."), source.find("d.")) {
            (Some(s), Some(d)) if s < d => state,
            (Some(_), None) => state,
            _ => defs,
        };
        let definition = columns
            .get(&(source_table.to_string(), column.clone()))
            .cloned()
            .unwrap_or_else(|| "unknown".into());
        push(
            lines,
            "overview-column",
            format!("{family}._lazyview_overview.{alias}"),
            format!("type={definition}"),
        );
    }
}

fn quoted_identifier(text: &str, quote: char) -> Option<String> {
    let mut rest = text;
    let mut found = None;
    while let Some(start) = rest.find(quote) {
        rest = &rest[start + quote.len_utf8()..];
        let Some(end) = rest.find(quote) else {
            break;
        };
        found = Some(rest[..end].to_string());
        rest = &rest[end + quote.len_utf8()..];
    }
    found
}

fn first_quoted_identifier(text: &str, quote: char) -> Option<String> {
    let start = text.find(quote)?;
    let rest = &text[start + quote.len_utf8()..];
    let end = rest.find(quote)?;
    Some(rest[..end].to_string())
}

fn http_lines(lines: &mut BTreeSet<String>) {
    for path in health::endpoint_names() {
        let detail = match path {
            "/stats" => "GET,HEAD;json",
            "/metrics" => "GET,HEAD;prometheus",
            "/" => "GET,HEAD;text",
            _ => "GET,HEAD;probe",
        };
        push(lines, "http", path, detail);
    }

    let empty = crate::stats::Snapshot {
        read_position: Some("0/1".into()),
        ..Default::default()
    };
    collect_json(lines, "/stats", &empty.to_json());
    let view = crate::stats::ViewSnapshot {
        last_whole_view_refresh: Some(("contract".into(), 1)),
        since: Some(("0/1".into(), 1)),
        failed_indexes: vec![crate::stats::FailedIndex::default()],
        pending_indexes: vec![crate::stats::PendingIndex::default()],
        built_indexes: vec![crate::stats::BuiltIndex::default()],
        covered_keys: vec![crate::stats::CoveredKey::default()],
        ..Default::default()
    };
    collect_json(lines, "/stats.views.<view>", &view.to_json());
    for (path, document) in health::json_contract() {
        let value: Value = serde_json::from_str(&document).expect("probe JSON contract");
        collect_json(lines, &path, &value);
    }
}

fn collect_json(lines: &mut BTreeSet<String>, prefix: &str, value: &Value) {
    match value {
        Value::Object(map) => {
            for (name, value) in map {
                let path = format!("{prefix}.{name}");
                push(lines, "json", &path, json_type(value));
                collect_json(lines, &path, value);
            }
        }
        Value::Array(items) => {
            if let Some(first) = items.first() {
                push(lines, "json", format!("{prefix}[]"), json_type(first));
                for item in items {
                    collect_json(lines, &format!("{prefix}[]"), item);
                }
            }
        }
        _ => {}
    }
}

fn json_type(value: &Value) -> &'static str {
    match value {
        Value::Null => "null",
        Value::Bool(_) => "boolean",
        Value::Number(_) => "number",
        Value::String(_) => "string",
        Value::Array(_) => "array",
        Value::Object(_) => "object",
    }
}

fn metric_lines(lines: &mut BTreeSet<String>) {
    let text = health::metrics_contract_text();
    let mut types = BTreeMap::new();
    for line in text.lines() {
        if let Some(rest) = line.strip_prefix("# TYPE ") {
            let mut fields = rest.split_whitespace();
            if let (Some(name), Some(kind)) = (fields.next(), fields.next()) {
                types.insert(name.to_string(), kind.to_string());
            }
        }
    }
    for line in text.lines().filter(|line| !line.starts_with('#')) {
        let Some(sample) = line.split_whitespace().next() else {
            continue;
        };
        let (name, labels) = metric_sample(sample);
        let kind = types.get(&name).map(String::as_str).unwrap_or("unknown");
        push(
            lines,
            "metric",
            name,
            format!("type={kind};labels={}", labels.join(",")),
        );
    }
}

fn metric_sample(sample: &str) -> (String, Vec<String>) {
    let Some(open) = sample.find('{') else {
        return (sample.to_string(), Vec::new());
    };
    let name = sample[..open].to_string();
    let Some(close) = sample[open + 1..].find('}') else {
        return (name, Vec::new());
    };
    let body = &sample[open + 1..open + 1 + close];
    let mut labels = Vec::new();
    let mut start = 0;
    let mut quoted = false;
    let mut escaped = false;
    for (index, ch) in body.char_indices() {
        if escaped {
            escaped = false;
            continue;
        }
        if ch == '\\' && quoted {
            escaped = true;
            continue;
        }
        if ch == '"' {
            quoted = !quoted;
        } else if ch == ',' && !quoted {
            labels.push(label_name(&body[start..index]));
            start = index + 1;
        }
    }
    if start < body.len() {
        labels.push(label_name(&body[start..]));
    }
    labels.sort();
    (name, labels)
}

fn label_name(label: &str) -> String {
    label
        .split('=')
        .next()
        .unwrap_or(label)
        .trim()
        .to_string()
}

#[cfg(test)]
mod tests {
    #[test]
    fn outer_interface_contract_in_lib_gate() {
        if let Err(errors) = super::check(include_str!("../tests/fixtures/interface-0.2.txt")) {
            panic!("{errors}");
        }
    }
}
