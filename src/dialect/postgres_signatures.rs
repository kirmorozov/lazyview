//! Measured PostgreSQL scalar signatures used by the argument-type determinism classifier.
//!
//! This is planning-time data, not a catalog connection: the analyzer never queries `pg_proc`.
//! `scripts/pg-proc-signatures.py` generates the rows from read-only catalog probes. When several
//! servers are supplied, a row is emitted only when its namespace, name, input types and
//! volatility agree on every server; a disagreeing or unsupported row is omitted (Unknown).
//! Every row here is a scalar, non-set-returning, non-variadic function with IN input arguments.

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct Signature {
    pub namespace: &'static str,
    pub name: &'static str,
    pub input_types: &'static [&'static str],
    pub volatility: char,
    /// False rows are retained as measured history but never select an overload.
    pub active: bool,
}

pub(crate) const SIGNATURES: &[Signature] = &[
    Signature {
        namespace: "pg_catalog",
        name: "date",
        input_types: &["timestamp without time zone"],
        volatility: 'i',
        active: true,
    },
    Signature {
        namespace: "pg_catalog",
        name: "date",
        input_types: &["timestamp with time zone"],
        volatility: 's',
        active: true,
    },
    Signature {
        namespace: "pg_catalog",
        name: "length",
        input_types: &["bit"],
        volatility: 'i',
        active: true,
    },
    Signature {
        namespace: "pg_catalog",
        name: "length",
        input_types: &["bytea"],
        volatility: 'i',
        active: true,
    },
    Signature {
        namespace: "pg_catalog",
        name: "length",
        input_types: &["bytea", "name"],
        volatility: 's',
        active: true,
    },
    Signature {
        namespace: "pg_catalog",
        name: "length",
        input_types: &["character"],
        volatility: 'i',
        active: true,
    },
    Signature {
        namespace: "pg_catalog",
        name: "length",
        input_types: &["lseg"],
        volatility: 'i',
        active: true,
    },
    Signature {
        namespace: "pg_catalog",
        name: "length",
        input_types: &["path"],
        volatility: 'i',
        active: true,
    },
    Signature {
        namespace: "pg_catalog",
        name: "length",
        input_types: &["text"],
        volatility: 'i',
        active: true,
    },
    Signature {
        namespace: "pg_catalog",
        name: "length",
        input_types: &["tsvector"],
        volatility: 'i',
        active: true,
    },
];
