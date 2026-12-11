//! The one way this family takes a value out of a `tokio_postgres` row (issue #57).
//!
//! Every read is `Row::try_get`, so the three things `Row::get` panics on are an `Err` the caller
//! returns instead: a column whose type the requested Rust type does not accept, a SQL `NULL` read
//! into a non-`Option` type, and an index the statement does not return. A panic in the code that
//! reads a customer's source is a crash where a refusal belongs — lv-super's rule for the PostgreSQL
//! source (2026-12-09), after two `tokio_postgres` panics in #667.
//!
//! WHICH Rust type is exact for which column is what the helpers below encode, and each call names
//! the column the statement spelled, because the error has to say which probe met which server
//! answer. Two of the mappings are worth stating, since they are what a panic in this family comes
//! from: `String` is accepted for `text`, `varchar`, `bpchar` and `name` only, and the catalog's
//! one-byte `"char"` type — `pg_class.relkind` and `relreplident`, `pg_attribute.attidentity` and
//! `attgenerated`, `pg_constraint.confdeltype` and `confupdtype` — is `i8`, never a `String` or a
//! `char`. A statement that reads one of those as text has to cast it (`::pg_catalog.text`), which
//! is what the probes do; drop that cast and the read answers `Err` here rather than panicking.

use anyhow::{anyhow, Result};
use tokio_postgres::types::FromSql;
use tokio_postgres::Row;

/// The one call into `Row::try_get` this family makes. See the module doc for why it is not
/// `Row::get`.
fn at<'a, T>(row: &'a Row, index: usize, what: &str) -> Result<T>
where
    T: FromSql<'a>,
{
    row.try_get(index).map_err(|e| {
        anyhow!(
            "the PostgreSQL source's read of {what} answered something this reader cannot use: {e}"
        )
    })
}

/// One `text`/`varchar`/`name` column that carries a value. A `NULL` where a value is due is the
/// server disagreeing with the statement, which is an error to report, not an empty string to
/// substitute (never degrade silently, D2 #6).
pub(crate) fn text_at(row: &Row, index: usize, what: &str) -> Result<String> {
    at(row, index, what)
}

/// The same column where SQL `NULL` IS an answer the caller expects — a `LEFT JOIN` that found no
/// row, a scalar subquery over no rows, a setting this build of the server does not have. Read as
/// `Option<String>`, so the missing value is the finding rather than a panic.
pub(crate) fn opt_text_at(row: &Row, index: usize, what: &str) -> Result<Option<String>> {
    at(row, index, what)
}

/// One `bool` column.
pub(crate) fn flag_at(row: &Row, index: usize, what: &str) -> Result<bool> {
    at(row, index, what)
}

/// One `int8` column a `LEFT JOIN` can leave `NULL` (an `ORDINALITY` over an empty vector is the
/// case this exists for). The caller decides what a row without a position means.
pub(crate) fn opt_int8_at(row: &Row, index: usize, what: &str) -> Result<Option<i64>> {
    at(row, index, what)
}

/// How many columns of one reader come through one helper: the count the two guard tests
/// (`preflight::tests::no_probe_row_read_can_panic`, `pgsrc::tests::the_loader_reads_every_row_…`)
/// assert as the module's nullability map, so a read that changes which helper it uses — a `LEFT
/// JOIN`'s column read as a plain `String`, the case the rule above exists for — fails a test.
/// `reader` is the reader's `fn` name and its slice ends at its closing brace; `helper` is matched at
/// a word boundary only, because `text_at` is a DIFFERENT read from `opt_text_at` and this crate's
/// lines spell a plain one as `&text_at(` or `: text_at(`.
#[cfg(test)]
pub(crate) fn reads_through(source: &str, reader: &str, helper: &str) -> usize {
    let needle = format!("{helper}(");
    source
        .split_once(&format!("fn {reader}"))
        .unwrap_or_else(|| panic!("no reader `{reader}` in this module"))
        .1
        .lines()
        .take_while(|line| *line != "}")
        .filter(|line| {
            line.match_indices(needle.as_str()).any(|(at, _)| {
                !line[..at]
                    .chars()
                    .next_back()
                    .is_some_and(|c| c.is_alphanumeric() || c == '_')
            })
        })
        .count()
}
