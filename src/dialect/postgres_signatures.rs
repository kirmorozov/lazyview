//! The measured volatility of PostgreSQL built-in overloads by exact input types (#964): the table
//! the argument-type determinism classifier (`crate::analyze::pg_types`) resolves a call against.
//!
//! Small measured data: `scripts/pg-proc-signatures.py` generates the rows from the read-only probe
//! `scripts/pg-proc-signatures.sql` run on every supported major, and keeps an overload only when it
//! is scalar (a plain function, not set-returning, not variadic, IN arguments only, no polymorphic
//! argument) with the same `provolatile` on every major. An overload whose answer differs between
//! majors is left out (Unknown), never per-version logic. The live leg
//! `pgsrc::fn_vocab::signatures_match_pg_proc_on_every_server` checks every row on every major of
//! the CI grid. Planning-time data only: the analyzer never queries `pg_proc`.

/// The schema of every row.
pub(crate) const PG_CATALOG: &str = "pg_catalog";

/// `(name, input types as format_type spells them, provolatile)`.
pub(crate) const SIGNATURES: &[(&str, &[&str], char)] = &[
    ("date", &["timestamp with time zone"], 's'),
    ("date", &["timestamp without time zone"], 'i'),
    ("length", &["bit"], 'i'),
    ("length", &["bytea"], 'i'),
    ("length", &["bytea", "name"], 's'),
    ("length", &["character"], 'i'),
    ("length", &["lseg"], 'i'),
    ("length", &["path"], 'i'),
    ("length", &["text"], 'i'),
    ("length", &["tsvector"], 'i'),
];

/// The `provolatile` of the overload `name(input_types)`, when the table has it.
pub(crate) fn volatility(name: &str, input_types: &[&str]) -> Option<char> {
    SIGNATURES
        .iter()
        .find(|(n, types, _)| *n == name && *types == input_types)
        .map(|s| s.2)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn one_row_per_overload() {
        for (i, (name, types, v)) in SIGNATURES.iter().enumerate() {
            assert!(matches!(v, 'i' | 's' | 'v'), "{name}{types:?}: {v}");
            assert!(
                !SIGNATURES[..i]
                    .iter()
                    .any(|(n, t, _)| n == name && t == types),
                "{name}{types:?} twice"
            );
        }
        assert_eq!(
            volatility("date", &["timestamp without time zone"]),
            Some('i')
        );
        assert_eq!(volatility("date", &["timestamp with time zone"]), Some('s'));
        assert_eq!(volatility("date", &["date"]), None);
    }
}
