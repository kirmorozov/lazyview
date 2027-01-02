//! A PostgreSQL source's reads on its ordinary session (#57, E3b): every statement a refresh, a
//! lookup, a derivation, a hop, a sweep and a catch-up sends to the source — B2's statements, printed
//! in the plan's family and filled by the production fillers — run here, and nowhere a MySQL-family
//! connection is asked to run them.
//!
//! **Text, as the stream prints it.** A statement is read through one wrapper,
//! `SELECT <item>, ... FROM (<statement>) AS _lv_read(c1, ...)` ([`text_read`]), whose items are each
//! column's **output** text: `pg_catalog.format('%s', c)` calls the type's output function, the one
//! `pgoutput` prints a streamed tuple with. A cast to `text` would not be that text for every type —
//! `boolean::text` is `true` where the stream says `t`, `character(n)::text` drops the padding the
//! stream keeps — and a key read here must be the key the stream gives for the same value, or a
//! changed row would never find its unit. `format` answers `''` for NULL, so the item keeps NULL
//! itself: `CASE WHEN c IS NULL THEN NULL ELSE pg_catalog.format('%s', c) END`. The build read
//! ([`super::build::build_read_sql`]) is the same wrapper, so a built row and a refreshed row of one
//! source row are the same values.
//!
//! **Decoded as the stream decodes.** Each column's decoder is the catalog column the loader builds
//! for the server's type of that column ([`super::catalog::catalog_types`] of its `format_type`),
//! and every cell is read with `try_get::<Option<&str>>` and turned into a value by
//! [`Datum::from_pg_text`] — the function a streamed row's cell goes through. No second parser.
//!
//! **Bound with the target's codec.** A parameter travels as text
//! ([`crate::target::postgres::Param`]) in the form [`crate::target::postgres::value_text`] renders,
//! by the type the server inferred for that parameter when the statement was prepared: bytes as
//! `\x`+hex for a `bytea` parameter, a date without its time for a `date` one. The statements carry
//! their own casts where a family needs one (B2's `Param::write`); nothing here reads the SQL text.
//!
//! **Prepared once per text.** A text the session has not seen is described (one `Parse`), its new
//! column types named (one `format_type` read, only for a type this session has not named yet),
//! and its wrapper prepared (one `Parse`); after that an execution is one round trip, as the
//! MySQL-family driver's statement cache makes it there. Ordinary and page entries share the
//! [`CACHED`] statement bound, [`TYPES`] bounds type names, and each session starts empty.

use std::collections::HashMap;
use std::sync::Arc;

use anyhow::{bail, Context, Result};
use futures_util::TryStreamExt;
use mysql_async::Value;
use tokio_postgres::types::Type;
use tokio_postgres::{Client, Statement};

use crate::catalog::Column;
use crate::datum::{Datum, Key};
use crate::target::postgres::{refs, value_text, Param, PgConn};

/// The derived table every read wraps its statement in.
const ALIAS: &str = "_lv_read";

/// Statements one session keeps prepared. Past it the cache starts over (a lookup's text varies with
/// the number of keys its chunk binds, so a busy flush can see many texts; each costs its prepare
/// once, and a full cache costs one prepare per text again — never memory without a bound).
pub(crate) const CACHED: usize = 256;

/// `format_type` answers one session keeps. Past it the map starts over, as [`CACHED`] does.
pub(crate) const TYPES: usize = 1024;

/// A PostgreSQL source session: the bare session (no target floor; the source's own floor is asked
/// once per start, by the engine's `server_info`) under the engine's connect bound, reading in the
/// schema its DSN names (E3a). That is the place a MySQL session reads in, its default database: a
/// plan keeps the operator's own unqualified table names (B2), so the session's `search_path` is what
/// resolves them to the tables the planner loaded from that schema. `pg_catalog` stays first on the
/// path (the server searches it before any schema it is not listed in), and every catalog read of
/// `crate::pgsrc` qualifies its names anyway. The engine's source role and the supervisor's pooled
/// source reads (E3b) both connect here.
pub(crate) async fn connect_source(dsn: &str, lock_wait_s: u64) -> Result<PgConn> {
    let schema = crate::target::schema_of(
        &crate::target::Opts::Postgres(dsn.to_string()),
        "LAZYVIEW_DSN",
    )?;
    let conn = PgConn::connect(dsn, lock_wait_s, None, crate::supervisor::CONNECT_TIMEOUT)
        .await
        .context("connecting to the PostgreSQL source")?;
    conn.client
        .batch_execute(&search_path(&schema))
        .await
        .with_context(|| format!("reading the PostgreSQL source in schema `{schema}`"))?;
    Ok(conn)
}

/// The statement that puts a PostgreSQL source session in `schema`.
pub(crate) fn search_path(schema: &str) -> String {
    format!(
        "SET search_path TO {}",
        crate::target::postgres::quote_ident(schema)
    )
}

/// One output item of [`text_read`]: column `c` of the wrapper's derived table as its type's output
/// text, NULL kept NULL (see the module doc for why not a cast).
fn text_item(c: &str) -> String {
    format!("CASE WHEN {ALIAS}.{c} IS NULL THEN NULL ELSE pg_catalog.format('%s', {ALIAS}.{c}) END")
}

/// The wrapper of a read: `rows` as the derived table `_lv_read`, its columns renamed `c1..cn` by
/// position, each read as its output text ([`text_item`]) and named `labels[i]`. Cells are taken by
/// position; the labels are for the operator who looks at the statement (two may be equal).
/// Composition around a printed statement, never a rewrite of it: O(columns) once per text.
pub(crate) fn text_read(rows: &str, labels: &[String]) -> String {
    let mut items = String::new();
    let mut cols = String::new();
    for (i, label) in labels.iter().enumerate() {
        if i > 0 {
            items.push_str(", ");
            cols.push_str(", ");
        }
        let c = format!("c{}", i + 1);
        items.push_str(&text_item(&c));
        items.push_str(" AS ");
        items.push_str(&crate::target::postgres::quote_ident(label));
        cols.push_str(&c);
    }
    format!("SELECT {items} FROM ({rows}) AS {ALIAS}({cols})")
}

/// The decoder of one output column: the catalog column the loader builds for a column of server
/// type `pg_type` (`format_type`'s text), so [`Datum::from_pg_text`] reads its text exactly as it
/// reads a streamed cell of that type. `nullable`: D5's rule, NULL in a NOT NULL date column.
pub(crate) fn decoder(name: &str, pg_type: &str, nullable: bool) -> Column {
    let (data_type, column_type) = super::catalog::catalog_types(pg_type);
    decoder_of(name, &data_type, &column_type, nullable)
}

/// [`decoder`] for a column whose catalog pair is already known: a layout column the read-only
/// probe made from the same `catalog_types` answer ([`crate::mv::probe_pg`]).
pub(crate) fn decoder_of(name: &str, data_type: &str, column_type: &str, nullable: bool) -> Column {
    Column {
        nullable,
        ..Column::new(
            name,
            data_type,
            column_type,
            None,
            None,
            None,
            super::preflight::pg_caps(),
        )
    }
}

/// One row of a [`text_read`] as values: cell `i` through `cols[i]` ([`decoder`]), read with
/// `try_get` as the exact `Option<&str>` the wrapper answers. `what` names the read in an error.
pub(crate) fn decode_row(
    row: &tokio_postgres::Row,
    cols: &[Column],
    what: &str,
) -> Result<Vec<Value>> {
    let mut out = Vec::with_capacity(cols.len());
    decode_into(row, cols, what, &mut out)?;
    Ok(out)
}

/// [`decode_row`] appending to `out`, a vector the caller may recycle (the build read's chunks):
/// no allocation of ours beyond the values themselves.
pub(crate) fn decode_into(
    row: &tokio_postgres::Row,
    cols: &[Column],
    what: &str,
    out: &mut Vec<Value>,
) -> Result<()> {
    anyhow::ensure!(
        row.len() == cols.len(),
        "{what} answered {} columns where its statement describes {}",
        row.len(),
        cols.len()
    );
    for (i, col) in cols.iter().enumerate() {
        let cell: Option<&str> = row
            .try_get(i)
            .with_context(|| format!("{what}: column {} (`{}`) as text", i + 1, col.name))?;
        out.push(Datum::from_pg_text(cell, col).into_value());
    }
    Ok(())
}

/// The `format_type` names of `(oid, typmod)` pairs, in order: one statement for all of them.
/// The layout probe ([`crate::mv::probe_pg`]) and this module's decoders read the same names.
pub(crate) async fn type_names(client: &Client, oids: &[u32], mods: &[i32]) -> Result<Vec<String>> {
    let printed = client
        .query(
            // `ROWS FROM` of two one-array calls, each `pg_catalog`-qualified: the multi-array
            // `unnest(a, b)` is FROM-clause syntax the parser expands only unqualified.
            "SELECT pg_catalog.format_type(t.oid, t.typmod) \
             FROM ROWS FROM (pg_catalog.unnest($1::pg_catalog.oid[]), \
                             pg_catalog.unnest($2::pg_catalog.int4[])) \
             WITH ORDINALITY AS t(oid, typmod, n) ORDER BY t.n",
            &[&oids, &mods],
        )
        .await
        .context("reading the column types of a source read")?;
    anyhow::ensure!(
        printed.len() == oids.len(),
        "{} column types read for {} columns",
        printed.len(),
        oids.len()
    );
    let mut out = Vec::with_capacity(printed.len());
    for (row, oid) in printed.iter().zip(oids) {
        let name: Option<String> = row
            .try_get(0)
            .context("a column type (format_type: text)")?;
        out.push(name.with_context(|| format!("the server names no type for oid {oid}"))?);
    }
    Ok(out)
}

/// A statement ready to execute: the wrapper prepared, the types the server inferred for its
/// parameters, and one decoder per column.
pub(crate) struct Prepared {
    read: Statement,
    params: Vec<Type>,
    cols: Vec<Column>,
}

/// One source session's prepared reads and type names ([`CACHED`], [`TYPES`]).
#[derive(Default)]
pub(crate) struct Statements {
    by_text: HashMap<String, Arc<Prepared>>,
    by_page: HashMap<String, (String, Arc<Prepared>)>,
    types: HashMap<(u32, i32), String>,
}

impl Statements {
    /// `sql` prepared on `client` for reading: from the cache, or described, typed and wrapped now
    /// (see the module doc for the round trips).
    pub(crate) async fn prepared(&mut self, client: &Client, sql: &str) -> Result<Arc<Prepared>> {
        self.prepared_impl(client, sql, None).await
    }

    /// The inner page's decoders and parameter types, with a caller-rendered outer page as the
    /// executable statement. The outer page carries the same parameters as the inner one.
    pub(crate) async fn prepared_page(
        &mut self,
        client: &Client,
        inner: &str,
        outer: &str,
    ) -> Result<Arc<Prepared>> {
        self.prepared_impl(client, inner, Some(outer)).await
    }

    async fn prepared_impl(
        &mut self,
        client: &Client,
        sql: &str,
        outer: Option<&str>,
    ) -> Result<Arc<Prepared>> {
        let cached = match outer {
            Some(outer) => self
                .by_page
                .get(outer)
                .filter(|(inner, _)| inner == sql)
                .map(|(_, p)| p),
            None => self.by_text.get(sql),
        };
        if let Some(p) = cached {
            return Ok(p.clone());
        }
        let described = client
            .prepare(sql)
            .await
            .with_context(|| format!("preparing a source read: {sql}"))?;
        let columns = described.columns();
        if columns.is_empty() {
            bail!("a source read returns no column: {sql}");
        }
        let missing: Vec<(u32, i32)> = columns
            .iter()
            .map(|c| (c.type_().oid(), c.type_modifier()))
            .filter(|k| !self.types.contains_key(k))
            .collect();
        if !missing.is_empty() {
            let (oids, mods): (Vec<u32>, Vec<i32>) = missing.iter().copied().unzip();
            let names = type_names(client, &oids, &mods)
                .await
                .with_context(|| format!("naming the column types of {sql}"))?;
            if self.types.len() + names.len() > TYPES {
                self.types.clear();
            }
            self.types.extend(missing.into_iter().zip(names));
        }
        let cols: Vec<Column> = columns
            .iter()
            .map(|c| {
                decoder(
                    c.name(),
                    &self.types[&(c.type_().oid(), c.type_modifier())],
                    true,
                )
            })
            .collect();
        let params = described.params().to_vec();
        let read = match outer {
            Some(outer) => client
                .prepare_typed(outer, &params)
                .await
                .with_context(|| format!("preparing a source page: {outer}"))?,
            None => {
                let labels: Vec<String> = (1..=cols.len()).map(|i| format!("c{i}")).collect();
                let text = text_read(sql, &labels);
                client
                    .prepare_typed(&text, &params)
                    .await
                    .with_context(|| format!("preparing a source read: {text}"))?
            }
        };
        let p = Arc::new(Prepared { read, params, cols });
        if self.by_text.len().saturating_add(self.by_page.len()) >= CACHED {
            self.by_text.clear();
            self.by_page.clear();
        }
        match outer {
            Some(outer) => {
                self.by_page
                    .insert(outer.to_string(), (sql.to_string(), p.clone()));
            }
            None => {
                self.by_text.insert(sql.to_string(), p.clone());
            }
        }
        Ok(p)
    }

    /// Drops `sql`'s statement: an execution failed on it, and the next one prepares again (a
    /// changed relation's statement answers `cached plan must not change result type` until then).
    pub(crate) fn forget(&mut self, sql: &str) {
        self.by_text.remove(sql);
    }
}

/// The parameters of one execution of `p`, as text by the server's type of each.
fn bind(p: &Prepared, params: &[Value], sql: &str) -> Result<Vec<Param>> {
    anyhow::ensure!(
        params.len() == p.params.len(),
        "a source read binds {} values to {} parameters: {sql}",
        params.len(),
        p.params.len()
    );
    Ok(params
        .iter()
        .zip(&p.params)
        .map(|(v, ty)| {
            Param(value_text(v, *ty == Type::BYTEA, *ty == Type::DATE).map(|t| t.into_owned()))
        })
        .collect())
}

/// Runs `sql` with `params` on `client` and answers its rows as values ([`decode_row`]). One round
/// trip for a text this session has prepared ([`Statements`]); a failed execution forgets the text.
pub(crate) async fn query(
    client: &Client,
    cache: &mut Statements,
    sql: &str,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let mut rows = Vec::new();
    query_each(client, cache, sql, params, |row| rows.push(row)).await?;
    Ok(rows)
}

/// Execute an already rendered outer page while keeping the inner statement's decoders and
/// server-inferred parameter types. The inner SQL is used only for description and binding; the
/// outer SQL is the statement sent to the server, so its explicit ordering is preserved.
pub(crate) async fn query_page(
    client: &Client,
    cache: &mut Statements,
    inner: &str,
    outer: &str,
    units: usize,
    params: &[Value],
) -> Result<Vec<Vec<Value>>> {
    let p = cache.prepared_page(client, inner, outer).await?;
    anyhow::ensure!(
        p.cols.len() >= units,
        "a source page has {} decoders for {units} unit columns",
        p.cols.len()
    );
    let r = async {
        let bound = bind(&p, params, inner)?;
        let rows = client
            .query(&p.read, &refs(&bound))
            .await
            .with_context(|| format!("a source page: {outer}"))?;
        rows.iter()
            .map(|row| decode_row(row, &p.cols[..units], "a source page"))
            .collect::<Result<Vec<_>>>()
    }
    .await;
    if r.is_err() {
        cache.by_page.remove(outer);
    }
    r
}

/// [`query`] with each decoded row handed to `on_row` as it arrives instead of collected: the
/// streamed hop read ([`crate::mv::exec_source_rows`] is the MySQL family's), which keeps only its
/// bounded link chunk and what the hop-answer cache admits. Per row: the driver's `Row` and its
/// decoded values, both handed on or dropped before the next row is read.
pub(crate) async fn query_each(
    client: &Client,
    cache: &mut Statements,
    sql: &str,
    params: &[Value],
    mut on_row: impl FnMut(Vec<Value>),
) -> Result<()> {
    let p = cache.prepared(client, sql).await?;
    let r = async {
        let bound = bind(&p, params, sql)?;
        let stream = client
            .query_raw(&p.read, refs(&bound))
            .await
            .with_context(|| format!("a source read: {sql}"))?;
        let mut stream = std::pin::pin!(stream);
        while let Some(row) = stream
            .try_next()
            .await
            .with_context(|| format!("a source read: {sql}"))?
        {
            on_row(decode_row(&row, &p.cols, "a source read")?);
        }
        Ok(())
    }
    .await;
    if r.is_err() {
        cache.forget(sql);
    }
    r
}

/// [`crate::mv::read_source`] on a PostgreSQL source session: the plan's own template and key filter
/// ([`crate::mv::read_source_pg`]) through this session's prepared reads. Its cells are already the
/// values a built row holds, so no normalization follows. The engine's source role and the
/// supervisor's pooled chunk reads both read here. Cost: [`query`]'s, O(rows of `chunk`); with no
/// chunk it is the MySQL family's whole-read floor and behind the same gates (a `Mode::Global` plan,
/// or a `SweepRound::Whole` read admitted by `sweep::admit_whole_read`; a unit-based view's whole
/// refresh is swept in chunks by [`UnitCursor`] instead), O(view rows) until the shared follow-up
/// for both families (the mem-window plan of the remaining whole-read shapes) lands.
pub(crate) async fn source_rows(
    c: &mut PgConn,
    plan: &crate::analyze::ViewPlan,
    layout: &crate::mv::Layout,
    chunk: Option<&crate::accumulate::UnitChunk>,
    metrics: &crate::metrics::Metrics,
) -> Result<Vec<Vec<Value>>> {
    let (sql, params) = crate::mv::read_source_pg(plan, layout, chunk)?;
    let (client, reads) = c.reader();
    let rows = query(client, reads, &sql, &params).await?;
    crate::metrics::Metrics::add(&metrics.source_queries, 1);
    Ok(rows)
}

/// [`crate::mv::vanished`] on a PostgreSQL source session: the same statement
/// ([`crate::mv::vanished_statement`]), its answers keyed by the stream's decoder (the unit columns
/// lead each row) and compared as [`crate::mv::vanished_of`] compares them.
pub(crate) async fn vanished(
    c: &mut PgConn,
    plan: &crate::analyze::ViewPlan,
    layout: &crate::mv::Layout,
    chunk: &crate::accumulate::UnitChunk,
    metrics: &crate::metrics::Metrics,
) -> Result<crate::mv::Vanished> {
    let (sql, params, keys) = crate::mv::vanished_statement(plan, layout, chunk)?;
    let units = plan.unit_exprs.len();
    let (client, reads) = c.reader();
    let rows = query(client, reads, &sql, &params).await?;
    crate::metrics::Metrics::add(&metrics.source_queries, 1);
    let answers: std::collections::HashSet<Key> = rows
        .into_iter()
        .map(|r| r.into_iter().take(units).map(Datum::from_value).collect())
        .collect();
    Ok(crate::mv::vanished_of(keys, &answers))
}

/// The cursor of a sweep's units on a PostgreSQL source (pass S, [`crate::mv::source_units`]'s twin):
/// the plan's units statement read in one transaction through a server-side cursor, `chunk` keys a
/// `FETCH`. The session is the sweep's own (the cursor holds its transaction, as the MySQL family's
/// open result set holds its connection), and each fetch is one fixed statement: memory is one
/// chunk of keys, whatever the source holds. Its transaction is read-only and READ COMMITTED: the
/// cursor reads the snapshot it was declared in, and a unit added after it is the stream's to
/// deliver, as it is for the MySQL cursor.
pub(crate) struct UnitCursor<'c> {
    client: &'c Client,
    cols: Vec<Column>,
    fetch: String,
    read: String,
    done: bool,
    /// Keys handed out so far.
    seen: usize,
}

/// The units of `plan`'s source as a [`UnitCursor`] ([`crate::mv::source_units`]'s twin): the plan's
/// units statement ([`crate::mv::units_sql`], B2's template in the plan's family), `chunk` clamped
/// as the MySQL cursor clamps it ([`crate::mv::chunk_limit`]). `Err` for a plan the cursor cannot
/// stream, which keeps the whole read it has today.
pub(crate) async fn source_units<'c>(
    client: &'c Client,
    plan: &crate::analyze::ViewPlan,
    layout: &crate::mv::Layout,
    chunk: usize,
    metrics: &crate::metrics::Metrics,
) -> Result<UnitCursor<'c>> {
    let (sql, _) = crate::mv::units_sql(plan, layout)?;
    let units = plan.unit_exprs.len();
    let cur = UnitCursor::open(client, &sql, units, crate::mv::chunk_limit(units, chunk)).await?;
    crate::metrics::Metrics::add(&metrics.source_queries, 1);
    Ok(cur)
}

/// The cursor's name: one per session, and the session is the sweep's own.
const UNITS_CURSOR: &str = "lv_units";

impl<'c> UnitCursor<'c> {
    /// Opens the cursor over `sql` (a units statement with no parameter) on `client`, `units` key
    /// columns leading each row and `chunk` keys per [`Self::next_keys`] (at least one).
    pub(crate) async fn open(
        client: &'c Client,
        sql: &str,
        units: usize,
        chunk: usize,
    ) -> Result<Self> {
        let mut types = Statements::default();
        let p = types.prepared(client, sql).await?;
        anyhow::ensure!(
            p.cols.len() >= units && p.params.is_empty(),
            "a units statement answers {} columns for {units} unit columns and binds {} values: {sql}",
            p.cols.len(),
            p.params.len()
        );
        let cols = p.cols[..units].to_vec();
        // (The described statement closes with the cache: the cursor declares its own read.)
        drop(p);
        drop(types);
        let read = unit_prefix(sql, units);
        client
            .batch_execute(&format!(
                "BEGIN READ ONLY ISOLATION LEVEL READ COMMITTED; \
                 DECLARE {UNITS_CURSOR} NO SCROLL CURSOR FOR {read}"
            ))
            .await
            .with_context(|| format!("opening the units cursor: {read}"))?;
        Ok(Self {
            client,
            cols,
            fetch: format!("FETCH FORWARD {} FROM {UNITS_CURSOR}", chunk.max(1)),
            read,
            done: false,
            seen: 0,
        })
    }

    /// The next chunk of units as a [`crate::accumulate::UnitChunk`] (a single integer unit as the
    /// integer fast path, [`crate::mv::keys_chunk`]), `None` once the cursor has none left.
    pub(crate) async fn next_chunk(&mut self) -> Result<Option<crate::accumulate::UnitChunk>> {
        Ok(self.next_keys().await?.map(|k| crate::mv::keys_chunk(&k)))
    }

    /// Keys handed out so far.
    pub(crate) fn units(&self) -> usize {
        self.seen
    }

    /// The next chunk of unit keys, `None` once the cursor has none left.
    pub(crate) async fn next_keys(&mut self) -> Result<Option<Vec<Key>>> {
        if self.done {
            return Ok(None);
        }
        let rows = self
            .client
            .query(&self.fetch, &[])
            .await
            .with_context(|| format!("the units cursor: {}", self.read))?;
        if rows.is_empty() {
            self.done = true;
            return Ok(None);
        }
        let mut keys = Vec::with_capacity(rows.len());
        for row in &rows {
            let vals = decode_row(row, &self.cols, "the units cursor")?;
            keys.push(vals.into_iter().map(Datum::from_value).collect::<Key>());
        }
        self.seen += keys.len();
        Ok(Some(keys))
    }

    /// Closes the cursor and ends its transaction.
    pub(crate) async fn finish(self) -> Result<()> {
        self.client
            .batch_execute(&format!("CLOSE {UNITS_CURSOR}; COMMIT"))
            .await
            .context("closing the units cursor")
    }
}

/// The units cursor's read: only the first `units` columns of `sql`, each as its output text — a
/// grouped plan's own items ride along in the statement to keep its aliases defined, never into a
/// key.
fn unit_prefix(sql: &str, units: usize) -> String {
    let labels: Vec<String> = (1..=units).map(|i| format!("c{i}")).collect();
    let mut items = String::new();
    for (i, c) in labels.iter().enumerate() {
        if i > 0 {
            items.push_str(", ");
        }
        items.push_str(&text_item(c));
    }
    // `_lv_read(c1, ..., cn)` may name fewer columns than the statement has: PostgreSQL keeps the
    // remaining columns under their own names, and the read never selects them.
    format!(
        "SELECT {items} FROM ({sql}) AS {ALIAS}({})",
        labels.join(", ")
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The wrapper reads every column as its output text by position, NULL kept, and labels each
    /// for the operator; the statement inside is untouched.
    #[test]
    fn the_read_wraps_the_statement_and_reads_output_text() {
        let sql = "SELECT id, \"Name\" FROM t WHERE id = $1";
        let got = text_read(sql, &["id".into(), "Name".into()]);
        assert_eq!(
            got,
            "SELECT CASE WHEN _lv_read.c1 IS NULL THEN NULL ELSE pg_catalog.format('%s', \
             _lv_read.c1) END AS \"id\", CASE WHEN _lv_read.c2 IS NULL THEN NULL ELSE \
             pg_catalog.format('%s', _lv_read.c2) END AS \"Name\" FROM (SELECT id, \"Name\" FROM \
             t WHERE id = $1) AS _lv_read(c1, c2)"
        );
    }

    /// The units cursor reads only the unit columns, the statement's other columns ride along.
    #[test]
    fn the_units_cursor_reads_the_leading_unit_columns() {
        let got = unit_prefix("SELECT DISTINCT a, b, n FROM t", 2);
        assert_eq!(
            got,
            "SELECT CASE WHEN _lv_read.c1 IS NULL THEN NULL ELSE pg_catalog.format('%s', \
             _lv_read.c1) END, CASE WHEN _lv_read.c2 IS NULL THEN NULL ELSE \
             pg_catalog.format('%s', _lv_read.c2) END FROM (SELECT DISTINCT a, b, n FROM t) AS \
             _lv_read(c1, c2)"
        );
    }

    /// A decoder reads a cell as the stream reads the same type: a boolean's `t` is 1, a
    /// `numeric(20,0)` above `i64::MAX` is unsigned, `bytea` is its bytes, padded `character(n)`
    /// keeps its padding.
    #[test]
    fn a_decoder_reads_as_the_stream_reads() {
        let cell = |ty: &str, text: Option<&str>| {
            Datum::from_value(Datum::from_pg_text(text, &decoder("c", ty, true)).into_value())
        };
        assert_eq!(cell("boolean", Some("t")), Datum::Int(1));
        assert_eq!(cell("boolean", Some("f")), Datum::Int(0));
        assert_eq!(
            cell("numeric(20,0)", Some("18446744073709551615")),
            Datum::UInt(u64::MAX)
        );
        assert_eq!(cell("bytea", Some("\\x00ff")), Datum::Bytes(vec![0, 255]));
        assert_eq!(
            cell("character(4)", Some("ab  ")),
            Datum::Bytes(b"ab  ".to_vec())
        );
        assert_eq!(cell("integer", None), Datum::Null);
        assert_eq!(
            cell("time without time zone", Some("12:34:56.5")),
            Datum::Time(false, 0, 12, 34, 56, 500_000)
        );
    }

    /// Every datum comes back from its value unchanged (the decoders' `into_value`).
    #[test]
    fn into_value_is_from_value_s_inverse() {
        for d in [
            Datum::Null,
            Datum::Int(-3),
            Datum::UInt(u64::MAX),
            Datum::Float(f64::NAN.to_bits()),
            Datum::Bytes(b"x".to_vec()),
            Datum::Date(2024, 2, 29, 23, 59, 58, 1),
            Datum::Time(true, 34, 22, 59, 59, 999_999),
        ] {
            assert_eq!(Datum::from_value(d.clone().into_value()), d);
        }
    }
}
