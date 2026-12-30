//! [`Param`]: how a value of one column is bound as a parameter, as a leaf that names WHICH value it
//! is (the column's kind), never how one family spells it. The spelling is the family's, written by
//! [`Param::write`] once, when a statement is planned; a flush puts only the number of a numbered
//! parameter into the finished text.
//!
//! `std` and the sibling dialect files only — no host code.

use std::borrow::Cow;
use std::fmt::{self, Write as _};

use super::rewrite::Unsupported;
use super::Family;

/// The parameter of one column's values, so that literal rows keep the column's type and collation
/// (and joins against them can use indexes). Which variant a column takes is the catalog's answer
/// (`crate::catalog::Column::new`); what a variant is written as in each family is [`Param::write`].
#[derive(Clone, PartialEq, Eq)]
pub enum Param {
    /// Bound as it is.
    Plain,
    /// A signed integer.
    Signed,
    /// An unsigned integer (also a BIT value, normalized to one).
    Unsigned,
    /// An exact decimal.
    Decimal,
    Date,
    /// A date and time with microseconds.
    DateTime,
    /// A time of day (or duration) with microseconds.
    Time,
    /// A TIMESTAMP, bound as its epoch seconds.
    Epoch,
    /// Bytes, bound as hex text and decoded by the server (see `crate::catalog::HEX_PARAM`); the
    /// declared length of a fixed-length `BINARY(n)`, whose padded values compare equal.
    Bytes(Option<u64>),
    /// A JSON text. `typed`: the server must be told it is JSON (MySQL: `CAST(? AS JSON)`);
    /// MariaDB, whose JSON is text and which has no JSON cast type, binds the text. The answer is
    /// the flavor's (`crate::source::SourceCaps::json_cast`, F6).
    Json {
        typed: bool,
    },
    /// A string's bytes, bound as hex text, in its character set, with its collation when that is
    /// not the character set's default (the text as the catalog spells them).
    Text {
        charset: String,
        collation: Option<String>,
    },
    /// A value of a PostgreSQL column, cast to the column's own type as the server names it
    /// (`format_type`): a row of parameters then has the column's type, whatever it is (`boolean`,
    /// `uuid`, an enum), and compares with the column without an implicit cast the server lacks.
    /// The MySQL family has no such column.
    Typed(String),
}

/// The MySQL family's text of [`Param::Bytes`] without a length (`crate::catalog::HEX_PARAM`).
pub const MYSQL_HEX: &str = "UNHEX(?)";

/// The start of the MySQL family's text of [`Param::Text`]: the collation probes of the flavors ask
/// the server about this same expression (`crate::catalog::TEXT_PARAM_PREFIX`).
pub const MYSQL_TEXT_PREFIX: &str = "CAST(UNHEX(?) AS CHAR CHARACTER SET ";

impl Param {
    /// Whether the value travels as hex text (`crate::catalog::Column::bind` hexes it).
    pub fn hex(&self) -> bool {
        matches!(self, Param::Bytes(_) | Param::Text { .. })
    }

    /// The parameter without the collation a bound string carries: the definition's own `COLLATE`
    /// decides then (two explicit collations are an error on the MySQL family).
    pub fn without_collation(&self) -> Cow<'_, Param> {
        match self {
            Param::Text {
                charset,
                collation: Some(_),
            } => Cow::Owned(Param::Text {
                charset: charset.clone(),
                collation: None,
            }),
            p => Cow::Borrowed(p),
        }
    }

    /// The MySQL family's text, `?` the placeholder: what a statement of that family holds. Only
    /// for a MySQL-family column ([`Param::Typed`] is none).
    pub fn mysql(&self) -> Cow<'static, str> {
        let mut out = String::new();
        match self.write(Family::Mysql, 0, &mut out) {
            Ok(()) => Cow::Owned(out),
            Err(_) => unreachable!("the MySQL family spells every parameter"),
        }
    }

    /// The text of the parameter in `family`'s SQL, appended to `out`. `n` is its number among the
    /// statement's parameters, from 1, for a family that numbers them (PostgreSQL's `$n`); the
    /// MySQL family's placeholder is `?` whatever `n` is. `Err`: the family has no certain form for
    /// this value (a refusal at planning, named).
    pub fn write(&self, family: Family, n: usize, out: &mut String) -> Result<(), Unsupported> {
        let (before, after) = self.around(family)?;
        out.push_str(before);
        match family {
            Family::Mysql => out.push('?'),
            Family::Postgres => {
                let _ = write!(out, "${n}");
            }
        }
        out.push_str(&after);
        Ok(())
    }

    /// The text before and after the placeholder in `family`'s SQL.
    pub fn around(&self, family: Family) -> Result<(&'static str, Cow<'_, str>), Unsupported> {
        let refuse = |form: String| Unsupported {
            form,
            from: Family::Mysql,
            to: family,
        };
        let plain = |before, after: &'static str| Ok((before, Cow::Borrowed(after)));
        match family {
            Family::Mysql => match self {
                Param::Plain | Param::Json { typed: false } => plain("", ""),
                Param::Signed => plain("CAST(", " AS SIGNED)"),
                Param::Unsigned => plain("CAST(", " AS UNSIGNED)"),
                Param::Decimal => plain("CAST(", " AS DECIMAL(65,30))"),
                Param::Date => plain("CAST(", " AS DATE)"),
                Param::DateTime => plain("CAST(", " AS DATETIME(6))"),
                Param::Time => plain("CAST(", " AS TIME(6))"),
                Param::Epoch => plain("FROM_UNIXTIME(", ")"),
                Param::Bytes(None) => plain("UNHEX(", ")"),
                Param::Bytes(Some(n)) => {
                    Ok(("CAST(UNHEX(", Cow::Owned(format!(") AS BINARY({n}))"))))
                }
                Param::Json { typed: true } => plain("CAST(", " AS JSON)"),
                Param::Text { charset, collation } => {
                    let after = match collation {
                        Some(co) => format!(") AS CHAR CHARACTER SET {charset}) COLLATE {co}"),
                        None => format!(") AS CHAR CHARACTER SET {charset})"),
                    };
                    Ok(("CAST(UNHEX(", Cow::Owned(after)))
                }
                Param::Typed(ty) => Err(Unsupported {
                    form: format!("a parameter of the PostgreSQL type `{ty}`"),
                    from: Family::Postgres,
                    to: family,
                }),
            },
            Family::Postgres => match self {
                Param::Plain => plain("", ""),
                Param::Signed => plain("CAST(", " AS BIGINT)"),
                Param::Decimal => plain("CAST(", " AS NUMERIC)"),
                Param::Date => plain("CAST(", " AS DATE)"),
                Param::DateTime => plain("CAST(", " AS TIMESTAMP(6))"),
                Param::Time => plain("CAST(", " AS TIME(6))"),
                Param::Epoch => plain("to_timestamp(", ")"),
                Param::Bytes(None) => plain("decode(", ", 'hex')"),
                Param::Json { .. } => plain("CAST(", " AS JSONB)"),
                Param::Typed(ty) => Ok(("CAST(", Cow::Owned(format!(" AS {ty})")))),
                Param::Unsigned => Err(refuse("an UNSIGNED parameter".into())),
                Param::Bytes(Some(n)) => Err(refuse(format!("a BINARY({n}) parameter"))),
                Param::Text { charset, .. } => Err(refuse(format!(
                    "a parameter in the character set `{charset}`"
                ))),
            },
        }
    }
}

// The spellings of a key filter (`crate::accumulate::UnitChunk::filter_in`): the leaves a filter
// over a view's unit expressions is made of, per family. The filter's shape (ranges, `IN` lists,
// NULL parts) is the host's; how each leaf is written is the family's.

/// How a key part is compared when it is NULL-safe matched (a key with a TIME part): MySQL's
/// `<=>`, PostgreSQL's `IS NOT DISTINCT FROM`, with the spaces around it.
pub fn null_safe_eq(family: Family) -> &'static str {
    match family {
        Family::Mysql => " <=> ",
        Family::Postgres => " IS NOT DISTINCT FROM ",
    }
}

/// The parameter of one key part, number `n` (from 1) of its statement, appended to `out`. A JSON
/// key on the MySQL family is told it is JSON (`CAST(? AS JSON)`: MySQL groups JSON-equal values and
/// compares a JSON column with a plain string as text); PostgreSQL binds every key untyped and the
/// server types it from the comparison (`jsonb` compared by value, `crate::dialect::Scoping`'s
/// `jsonb_units`).
pub fn write_key(family: Family, json: bool, n: usize, out: &mut String) {
    match (family, json) {
        (Family::Mysql, false) => out.push('?'),
        (Family::Mysql, true) => out.push_str(super::mysql::json_param()),
        (Family::Postgres, _) => {
            let _ = write!(out, "${n}");
        }
    }
}

/// The length of what [`write_key`] appends for the same arguments, so a caller sizes its buffer
/// once: O(1) on the MySQL family, O(digits of `n`) on PostgreSQL. No allocation.
pub fn key_len(family: Family, json: bool, n: usize) -> usize {
    match (family, json) {
        (Family::Mysql, false) => 1,
        (Family::Mysql, true) => super::mysql::json_param().len(),
        (Family::Postgres, _) => 1 + n.checked_ilog10().map_or(1, |d| d as usize + 1),
    }
}

/// Whether a TIMESTAMP key may be matched by its local time within an hour around it (MySQL: a
/// local time of the session's zone is two instants in a DST fall-back hour, and an index lookup
/// of `ts = ?` finds only the first). PostgreSQL has no measured counterpart of that window: a
/// plan that would need it is refused at planning, by this name.
pub fn local_time_window(family: Family) -> Result<(), Unsupported> {
    match family {
        Family::Mysql => Ok(()),
        Family::Postgres => Err(Unsupported {
            form: "the local-time hour window of a TIMESTAMP key".into(),
            from: Family::Mysql,
            to: family,
        }),
    }
}

/// The MySQL family's text, as plan dumps have always shown a column's parameter.
impl fmt::Debug for Param {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Param::Typed(ty) => write!(f, "{:?}", format!("CAST($ AS {ty})")),
            p => fmt::Debug::fmt(&p.mysql(), f),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn every() -> Vec<Param> {
        vec![
            Param::Plain,
            Param::Signed,
            Param::Unsigned,
            Param::Decimal,
            Param::Date,
            Param::DateTime,
            Param::Time,
            Param::Epoch,
            Param::Bytes(None),
            Param::Bytes(Some(4)),
            Param::Json { typed: true },
            Param::Json { typed: false },
            Param::Text {
                charset: "latin1".into(),
                collation: Some("latin1_bin".into()),
            },
            Param::Text {
                charset: "utf8mb4".into(),
                collation: None,
            },
        ]
    }

    /// The MySQL family's text of each parameter is the one its statements have always held.
    #[test]
    fn the_mysql_family_spells_each_as_before() {
        let texts: Vec<String> = every().iter().map(|p| p.mysql().into_owned()).collect();
        assert_eq!(
            texts,
            [
                "?",
                "CAST(? AS SIGNED)",
                "CAST(? AS UNSIGNED)",
                "CAST(? AS DECIMAL(65,30))",
                "CAST(? AS DATE)",
                "CAST(? AS DATETIME(6))",
                "CAST(? AS TIME(6))",
                "FROM_UNIXTIME(?)",
                MYSQL_HEX,
                "CAST(UNHEX(?) AS BINARY(4))",
                "CAST(? AS JSON)",
                "?",
                "CAST(UNHEX(?) AS CHAR CHARACTER SET latin1) COLLATE latin1_bin",
                "CAST(UNHEX(?) AS CHAR CHARACTER SET utf8mb4)",
            ]
        );
        for p in every() {
            assert_eq!(format!("{p:?}"), format!("{:?}", p.mysql()));
            assert_eq!(p.hex(), p.mysql().contains(MYSQL_HEX));
            if let Param::Text { .. } = p {
                assert!(p.mysql().starts_with(MYSQL_TEXT_PREFIX));
            }
        }
    }

    /// PostgreSQL numbers its parameters and has its own forms; what it has no certain form for is
    /// refused by name.
    #[test]
    fn postgres_numbers_its_parameters() {
        let pg = |p: &Param, n| {
            let mut s = String::new();
            p.write(Family::Postgres, n, &mut s).map(|()| s)
        };
        assert_eq!(pg(&Param::Plain, 1).unwrap(), "$1");
        assert_eq!(pg(&Param::Signed, 2).unwrap(), "CAST($2 AS BIGINT)");
        assert_eq!(pg(&Param::Decimal, 3).unwrap(), "CAST($3 AS NUMERIC)");
        assert_eq!(pg(&Param::DateTime, 4).unwrap(), "CAST($4 AS TIMESTAMP(6))");
        assert_eq!(pg(&Param::Time, 5).unwrap(), "CAST($5 AS TIME(6))");
        assert_eq!(pg(&Param::Date, 6).unwrap(), "CAST($6 AS DATE)");
        assert_eq!(pg(&Param::Epoch, 7).unwrap(), "to_timestamp($7)");
        assert_eq!(pg(&Param::Bytes(None), 8).unwrap(), "decode($8, 'hex')");
        assert_eq!(
            pg(&Param::Json { typed: false }, 9).unwrap(),
            "CAST($9 AS JSONB)"
        );
        assert_eq!(pg(&Param::Plain, 12).unwrap(), "$12");
        for (p, form) in [
            (Param::Unsigned, "UNSIGNED"),
            (Param::Bytes(Some(4)), "BINARY(4)"),
            (every().remove(12), "`latin1`"),
        ] {
            let e = pg(&p, 1).unwrap_err().to_string();
            assert!(e.contains(form), "{e}");
        }
    }

    /// A key filter sizes its buffers with `key_len`: it must be exactly what `write_key` appends.
    #[test]
    fn key_len_is_what_write_key_appends() {
        for family in [Family::Mysql, Family::Postgres] {
            for json in [false, true] {
                for n in [0, 1, 9, 10, 99, 100, 59_999, 60_000, usize::MAX] {
                    let mut s = String::from("x");
                    write_key(family, json, n, &mut s);
                    assert_eq!(
                        s.len() - 1,
                        key_len(family, json, n),
                        "{family:?} {json} {n}"
                    );
                }
            }
        }
    }

    #[test]
    fn a_collation_can_be_left_to_the_definition() {
        let t = every().remove(12);
        assert_eq!(
            t.without_collation().mysql(),
            "CAST(UNHEX(?) AS CHAR CHARACTER SET latin1)"
        );
        assert!(matches!(
            Param::Signed.without_collation(),
            Cow::Borrowed(_)
        ));
    }
}
