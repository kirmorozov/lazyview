//! Hashable, owned SQL values used as de-duplication keys and as query parameters, and the one
//! row shape the de-duplication core reads ([`RowImage`]).
//!
//! This module is where a source's value representation becomes lazyview's: a MySQL-family
//! binlog value through [`Datum::from_binlog`], and a PostgreSQL pgoutput value through
//! `Datum::from_pg_text` (S2h, `pgsrc-pgdatum`). Both sit here, beside [`RowImage`], so no second
//! codec and no second row shape grows anywhere else.

use std::mem::size_of;

use mysql_async::binlog::row::BinlogRow;
use mysql_async::binlog::value::BinlogValue;
use mysql_async::Value;

use crate::catalog::{ColKind, Column};

/// One column value. Unlike `mysql_async::Value` it is `Eq + Hash`, so it can key a `HashSet`.
#[derive(Debug, Clone, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub enum Datum {
    Null,
    Int(i64),
    UInt(u64),
    /// Floats are keyed by bit pattern.
    Float(u64),
    Bytes(Vec<u8>),
    Date(u16, u8, u8, u8, u8, u8, u32),
    Time(bool, u32, u8, u8, u8, u32),
}

/// A tuple of datums (a unit key, a primary key or a projected row image).
pub type Key = Box<[Datum]>;

/// A TIME value as the server accepts it as a parameter. MySQL >= 9.0 (26.x included) rejects a
/// binary-protocol TIME parameter in the last hour of the range when it has a fraction ("TIME
/// value is out of range in 'set_parameter_value'" for 838:00:00.5 up to 838:59:59.999999,
/// either sign), although the server stores and returns such values (8.4 and MariaDB accept the
/// parameter). Such a value is sent as text instead, which every server converts like a literal
/// (lookups wrap it in `CAST(? AS TIME(6))`, see `Column::param_sql`; a TIME column takes it as
/// is). Other values pass through unchanged.
pub fn time_param(v: Value) -> Value {
    match v {
        Value::Time(neg, d, h, i, s, us) if us != 0 && d * 24 + u32::from(h) >= 838 => {
            Value::Bytes(
                format!(
                    "{}{}:{i:02}:{s:02}.{us:06}",
                    if neg { "-" } else { "" },
                    d * 24 + u32::from(h)
                )
                .into_bytes(),
            )
        }
        v => v,
    }
}

impl Datum {
    /// Unsigned values that fit are stored as `Int` so binlog- and query-sourced keys compare equal.
    pub fn uint(v: u64) -> Datum {
        match i64::try_from(v) {
            Ok(i) => Datum::Int(i),
            Err(_) => Datum::UInt(v),
        }
    }

    pub fn is_null(&self) -> bool {
        matches!(self, Datum::Null)
    }

    pub fn to_value(&self) -> Value {
        match self {
            Datum::Null => Value::NULL,
            Datum::Int(v) => Value::Int(*v),
            Datum::UInt(v) => Value::UInt(*v),
            Datum::Float(b) => Value::Double(f64::from_bits(*b)),
            Datum::Bytes(b) => Value::Bytes(b.clone()),
            Datum::Date(y, m, d, h, i, s, us) => Value::Date(*y, *m, *d, *h, *i, *s, *us),
            Datum::Time(neg, d, h, i, s, us) => time_param(Value::Time(*neg, *d, *h, *i, *s, *us)),
        }
    }

    /// The exact inverse of [`Self::from_value`], taking the datum: `from_value(d.into_value()) ==
    /// d` for every datum, and the bytes of a `Bytes` move instead of being copied. Unlike
    /// [`Self::to_value`] (a parameter's form) it keeps a TIME a `Time` whatever its range: a
    /// decoded row cell is a value, not a parameter (a PostgreSQL source's read, E3b).
    pub fn into_value(self) -> Value {
        match self {
            Datum::Bytes(b) => Value::Bytes(b),
            Datum::Time(neg, d, h, i, s, us) => Value::Time(neg, d, h, i, s, us),
            d => d.to_value(),
        }
    }

    /// Converts a value read with a regular query.
    pub fn from_value(v: Value) -> Datum {
        match v {
            Value::NULL => Datum::Null,
            Value::Int(v) => Datum::Int(v),
            Value::UInt(v) => Datum::uint(v),
            Value::Float(f) => Datum::Float((f as f64).to_bits()),
            Value::Double(f) => Datum::Float(f.to_bits()),
            Value::Bytes(b) => Datum::Bytes(b),
            Value::Date(y, m, d, h, i, s, us) => Datum::Date(y, m, d, h, i, s, us),
            Value::Time(neg, d, h, i, s, us) => Datum::Time(neg, d, h, i, s, us),
        }
    }

    /// Converts a binlog row value into the representation the server would accept back as a
    /// parameter for the same column (see `Column::param_sql` for the matching SQL wrapper).
    pub fn from_binlog(v: Option<&BinlogValue<'_>>, col: &Column) -> Datum {
        let v = match v {
            None => return Datum::Null,
            Some(BinlogValue::Value(v)) => v,
            Some(BinlogValue::Jsonb(j)) => {
                return match serde_json_text(j) {
                    Some(s) => Datum::Bytes(s.into_bytes()),
                    None => Datum::Null,
                }
            }
            // Partial JSON updates carry no full value; callers treat the column as changed.
            Some(BinlogValue::JsonDiff(_)) => return Datum::Null,
        };
        match (&col.kind, v) {
            (_, Value::NULL) => Datum::Null,
            (ColKind::Enum(labels), Value::Int(i)) => match usize::try_from(*i) {
                Ok(0) => Datum::Bytes(Vec::new()),
                Ok(i) if i <= labels.len() => Datum::Bytes(labels[i - 1].clone().into_bytes()),
                _ => Datum::Int(*i),
            },
            (ColKind::Set(labels), Value::Bytes(b)) => {
                let mut mask = 0u64;
                for (i, byte) in b.iter().enumerate().take(8) {
                    mask |= (*byte as u64) << (8 * i);
                }
                let parts: Vec<&str> = labels
                    .iter()
                    .enumerate()
                    .filter(|(i, _)| mask & (1u64 << i) != 0)
                    .map(|(_, l)| l.as_str())
                    .collect();
                Datum::Bytes(parts.join(",").into_bytes())
            }
            (ColKind::Unsigned(bits), Value::Int(i)) => {
                let mask = if *bits >= 64 {
                    u64::MAX
                } else {
                    (1u64 << bits) - 1
                };
                Datum::uint((*i as u64) & mask)
            }
            // TIMESTAMP2 arrives as "<epoch>[.<usec>]"; the param wrapper is FROM_UNIXTIME(?).
            (ColKind::Timestamp, Value::Int(i)) => Datum::Bytes(i.to_string().into_bytes()),
            // BIT(n): big-endian bytes; bound as CAST(? AS UNSIGNED).
            (ColKind::Bit(_), Value::Bytes(b)) => {
                Datum::uint(b.iter().take(8).fold(0u64, |acc, x| (acc << 8) | *x as u64))
            }
            // BINARY(n): the binlog drops trailing 0x00 padding that the stored value has.
            (ColKind::Binary, Value::Bytes(b)) if col.data_type == "binary" => {
                let mut b = b.clone();
                if let Some(n) = col.octet_len.and_then(|n| usize::try_from(n).ok()) {
                    if b.len() < n {
                        b.resize(n, 0);
                    }
                }
                Datum::Bytes(b)
            }
            (_, other) => Datum::from_value(other.clone()),
        }
    }

    /// Converts one cell of a value PostgreSQL **printed** into the datum the core keys and binds
    /// it by (PR S2h, `pgsrc-pgdatum`).
    ///
    /// PostgreSQL has one text rendering per type — the output function's — and both of this
    /// crate's readers of it call the same parsers, which live in `src/source/pgtext.rs` because
    /// this module must compile under `--no-default-features` and the target's diff read is not
    /// (issue #57 §0.2: a
    /// second parser is
    /// a guard finding). `None` is a SQL NULL: a `&str` cannot tell an empty `text` value from
    /// NULL, so the caller says which it holds.
    ///
    /// The dispatch is the target's type map read backwards — the column is the PostgreSQL
    /// catalog loader's, whose `data_type` is what that map renders back to the PostgreSQL type it
    /// came from — and the type semantics are the target plan's decisions, with no new mapping
    /// here:
    ///
    /// - **D1**: `time` is text, `[-]HH:MM:SS.uuuuuu` with `HH = days*24 + hours`, which is also
    ///   [`time_param`]'s canonical form, so the value survives a round trip through the writer
    ///   (`time` is the one case the target's type alone cannot tell apart, which is why the
    ///   `time` `data_type` is the signal rather than the column's SQL type).
    /// - **D2**: the map's 64-bit-unsigned column, `decimal(20,0)`, takes the wider shape — `UInt`
    ///   above `i64::MAX`, `Int` where it fits, so stream- and query-sourced keys compare equal
    ///   ([`Datum::uint`]). PostgreSQL itself has no unsigned integers.
    /// - **D3/D4**: `float8` is keyed by bit pattern ([`Datum::Float`]), from the shortest form
    ///   PostgreSQL prints, which `extra_float_digits = 1` makes bit-for-bit the same number.
    /// - **D5**: a NULL in a NOT NULL date-family column is the zero date, and a NULL anywhere
    ///   else is NULL — the same rule the target's diff read answers a target row by.
    ///
    /// Text that does not parse stays [`Datum::Bytes`], as it does there: a role that overrode
    /// `DateStyle` or `bytea_output`, or a type this map does not know, stays visible instead of
    /// quietly becoming a NULL.
    pub fn from_pg_text(text: Option<&str>, col: &Column) -> Datum {
        use crate::source::pgtext::{
            bytes, float_cell, int_cell, parse_bytea, parse_date_text, parse_time_text,
        };
        let Some(text) = text else {
            // D5, stated once for both readers of PostgreSQL's text.
            return if !col.nullable && is_date_family(&col.data_type) {
                Datum::Date(0, 0, 0, 0, 0, 0, 0)
            } else {
                Datum::Null
            };
        };
        // Every arm below is keyed on `data_type` alone, because that is the half of the column the
        // catalog loader gets from `catalog_types` — the target's map read backwards — and the
        // target's own read of the same text is keyed on the map's answer. `ColKind` is derived
        // from the same two strings and adds nothing here: PostgreSQL has no unsigned integers, no
        // `bit` column of the MySQL shape (the map renders one as `text`, whose printed form is a
        // bit string, not a number) and no enum labels to look up.
        match (col.data_type.as_str(), col.column_type.as_str()) {
            // `boolean` is the map's `tinyint(1)` and PostgreSQL prints it `t` / `f`. The two
            // labels become the 1 / 0 the target's `smallint` column holds and answers, so a row
            // read from the stream and the same row read back after a write key identically;
            // anything else the column holds goes through the integer parser and stays visible.
            ("tinyint", "tinyint(1)") => match text {
                "t" => Datum::Int(1),
                "f" => Datum::Int(0),
                _ => Datum::from_value(int_cell(text, false)),
            },
            // D1: TIME is text (the map's `text` column), and this `data_type` is what tells the
            // two of them apart — the form is also [`time_param`]'s canonical one.
            ("time", _) => parse_time_text(text)
                .map_or_else(|| Datum::from_value(bytes(text)), Self::from_value),
            ("smallint" | "integer" | "bigint", _) => Datum::from_value(int_cell(text, false)),
            // D2's wider shape, seen from this side: `decimal(20,0)` is the map's column for a
            // 64-bit unsigned value (`numeric(20,0)` on the target), so it reads as `UInt` above
            // `i64::MAX` and `Int` below — the same shape the target's read gives for the same
            // column, which is what lets a row key the same from the stream and from a build read.
            ("decimal", "decimal(20,0)") => Datum::from_value(int_cell(text, true)),
            // D3/D4: bit-exact, keyed by bit pattern like every other float here.
            ("float" | "double", _) => Datum::from_value(float_cell(text)),
            // The date family (D5's columns): `date`, and both timestamps (`datetime` is the map's
            // `timestamp without time zone`, `timestamp` its `with time zone` sibling, whose text
            // carries the `+00` of T1.4's UTC session).
            ("date" | "datetime" | "timestamp", _) => parse_date_text(text)
                .map_or_else(|| Datum::from_value(bytes(text)), Self::from_value),
            // `bytea`, as `\x0102ff` under the session's `bytea_output = 'hex'`.
            ("varbinary", _) => Datum::from_value(parse_bytea(text)),
            // Every other column of the map — `decimal` of a scale, `char`, `varchar`, `json`, and
            // the `text` of uuid, interval, PostgreSQL's own enum, `bit` and anything unknown: the
            // bytes as PostgreSQL printed them, which is what `normalize` compares for those
            // columns and what the target's read answers for them too.
            //
            // `json` covers both PostgreSQL JSON types: the catalog loader maps `json` and `jsonb`
            // to it, and jsonb is TEXT on the wire — the server's own canonical form (keys sorted,
            // whitespace gone), printed by the same output function in the stream and in the build
            // read. That canonical text is the counterpart of the MySQL-family reader's
            // `crate::mv::json_canonical`, which is why `Datum` gained no variant when PR S4e
            // turned on `Scoping::jsonb_units`: a jsonb unit key needs only these bytes, and the
            // target's filter compares them by jsonb value
            // (`crate::target::postgres`'s `filter_bind`, `crate::pgsrc::jsonb_units`).
            _ => Datum::Bytes(text.as_bytes().to_vec()),
        }
    }

    /// A binlog value that [`Self::from_binlog`] turns back into this datum for `col`: the
    /// cascade map (`crate::cascade`) keeps datums and replays them as row images.
    pub fn to_binlog(&self, col: &Column) -> Value {
        match (&col.kind, self) {
            (_, Datum::Null) => Value::NULL,
            (ColKind::Enum(labels), Datum::Bytes(b)) => {
                let i = labels.iter().position(|l| l.as_bytes() == b.as_slice());
                Value::Int(i.map_or(0, |i| i as i64 + 1))
            }
            (ColKind::Set(labels), Datum::Bytes(b)) => {
                let mut mask = 0u64;
                for part in b.split(|&c| c == b',') {
                    if let Some(i) = labels.iter().position(|l| l.as_bytes() == part) {
                        mask |= 1u64 << i;
                    }
                }
                Value::Bytes(mask.to_le_bytes()[..labels.len().div_ceil(8).max(1)].to_vec())
            }
            (ColKind::Unsigned(_), Datum::UInt(u)) => Value::Int(*u as i64),
            (ColKind::Timestamp, Datum::Bytes(b)) => {
                match std::str::from_utf8(b)
                    .ok()
                    .and_then(|s| s.parse::<i64>().ok())
                {
                    Some(i) => Value::Int(i),
                    None => Value::Bytes(b.clone()),
                }
            }
            (ColKind::Bit(_), Datum::Int(i)) => Value::Bytes((*i as u64).to_be_bytes().to_vec()),
            (ColKind::Bit(_), Datum::UInt(u)) => Value::Bytes(u.to_be_bytes().to_vec()),
            (_, Datum::Int(i)) => Value::Int(*i),
            (_, Datum::UInt(u)) => Value::UInt(*u),
            (_, Datum::Float(b)) => Value::Double(f64::from_bits(*b)),
            (_, Datum::Bytes(b)) => Value::Bytes(b.clone()),
            (_, Datum::Date(y, m, d, h, i, s, us)) => Value::Date(*y, *m, *d, *h, *i, *s, *us),
            (_, Datum::Time(neg, d, h, i, s, us)) => Value::Time(*neg, *d, *h, *i, *s, *us),
        }
    }
}

fn serde_json_text(j: &mysql_async::binlog::jsonb::Value<'_>) -> Option<String> {
    let v: serde_json::Value = j.clone().try_into().ok()?;
    Some(v.to_string())
}

/// The date family of the map — the columns D5's zero-date rule speaks of. One definition for
/// both readers of PostgreSQL's text: the target's diff read asks the same question of the same
/// `data_type` (`src/target/postgres.rs`'s `cell_value`), and the rule may not answer them
/// differently. Case-insensitive, as that read has always been.
pub(crate) fn is_date_family(data_type: &str) -> bool {
    data_type.eq_ignore_ascii_case("date")
        || data_type.eq_ignore_ascii_case("datetime")
        || data_type.eq_ignore_ascii_case("timestamp")
}

/// One row's columns as a replication event's image carries them: the row shape the de-duplication
/// core reads (S1b, `pgsrc-neutrow`).
///
/// The core is written against this and never against a source's own row type: a MySQL-family
/// reader hands it [`RowImage::Binlog`], and a PostgreSQL reader hands it the columns of a pgoutput
/// `Tuple` message as [`RowImage::Pg`] (S2h, `pgsrc-pgdatum`, beside [`Datum::from_pg_text`]).
/// Every read the core makes of a row is one of the methods below, so a new source family answers
/// the same handful of questions and no shape in `src/dedup/` changes. Each method matches on the
/// variant rather than hiding it behind a trait: adding a variant makes the compiler name every
/// place the new family must answer.
///
/// Cost: a variant that borrows one row carries no payload, so each arm is the reference the core
/// took before, and the two arms together are one reference plus the tag that says which family
/// it is — the "one enum wrap + tag read" the source plan's cost audit budgets for this pair. No
/// arm allocates, copies or decodes on its own; the compile-time check below pins the layout, and
/// `alloc_measure::a_pg_row_image_reads_an_eight_column_row_at_no_cost` the work per row. Each
/// method is the call the core made before: `BinlogRow::as_ref` on the row's own slots, and
/// [`Datum::from_binlog`] on what it finds there.
#[derive(Clone, Copy)]
pub enum RowImage<'a> {
    /// A MySQL-family binlog image, borrowed from the reader's row event.
    Binlog(&'a BinlogRow),
    /// A PostgreSQL pgoutput image, borrowed from the CopyData record the row arrived in.
    Pg(&'a PgRowImage<'a>),
}

/// A PostgreSQL pgoutput row image: the cells of one `Tuple` message, borrowed from the record the
/// row arrived in (PR S2h, `pgsrc-pgdatum`).
///
/// One of these is made per row side by the reader of this family
/// (`crate::pgsrc::stream::PgReader::decoded_row`), on the caller's stack, and reaches the core as
/// `RowImage::Pg(&…)`: the row's bytes are never copied and no value vector is built, because a
/// pgoutput tuple is already the cells, in order, as PostgreSQL's output functions printed them.
///
/// Like a binlog row, a cell is read at its **slot**: which catalog column sits at which slot is
/// the relation's `ImageRead`, the same question [`crate::binlog::ImageMap`] answers for the
/// MySQL family, and the reader applies it — the image itself knows only its own cells.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct PgRowImage<'a> {
    /// The tuple as `crate::pgoutput` decoded it: the cell count and the cell records.
    tuple: crate::pgoutput::Tuple<'a>,
}

impl<'a> PgRowImage<'a> {
    /// Wraps one decoded tuple. Resolving the relation, its column list and the width its
    /// `Relation` message declared is the reader's job, done before this is built: an image of a
    /// relation nobody described, or of a width nobody declared, never reaches the core.
    pub fn new(tuple: crate::pgoutput::Tuple<'a>) -> Self {
        Self { tuple }
    }

    /// The columns the image carries: the count the tuple's own header says.
    pub fn len(&self) -> usize {
        self.tuple.len()
    }

    /// Whether the image carries no columns at all (the companion of [`Self::len`]).
    pub fn is_empty(&self) -> bool {
        self.tuple.is_empty()
    }

    /// The cell at `slot`, or `None` past its end. pgoutput's cells are variable-length and a
    /// tuple carries no index, so this walks the cell records from the front: a read costs
    /// `O(slot)` and no allocation, where the MySQL arm builds the value vector its decoder
    /// returns once per row. Reading the columns a flush needs is the whole of the per-row cost
    /// this arm has, and it is the number the PR body states.
    ///
    /// A cell record that does not read answers `None`, like a column past the end:
    /// [`crate::pgoutput::parse`] checked every bound before this could be reached, so that case
    /// is the decoder's own bug and not the stream's, and the core reads it as a short image (a
    /// rebuild) rather than as a value it cannot trust.
    fn cell(&self, slot: usize) -> Option<crate::pgoutput::Column<'a>> {
        if slot >= self.tuple.len() {
            return None;
        }
        self.tuple.columns().nth(slot).and_then(Result::ok)
    }

    /// Whether the image holds a value of column `c`: the cell is there. A TOAST-unchanged cell is
    /// there too — it carries no value, which is [`Self::partial_at`]'s question — and a column
    /// past the end is not, which is what [`Self::datum`] reads as SQL NULL.
    pub fn present_at(&self, c: usize) -> bool {
        self.cell(c).is_some()
    }

    /// Whether column `c` is a TOAST value the statement did not change (`'u'`): present, but
    /// holding no value to read, so any compare of it says changed. This is the PostgreSQL
    /// counterpart of MySQL's `PARTIAL_JSON`, and the core's rule for it is the same one
    /// (`crate::dedup::consumer::changed`). With `REPLICA IDENTITY FULL` — what the source's
    /// preflight requires — PostgreSQL de-TOASTs both tuples of an update before pgoutput sees
    /// them, so no `'u'` reaches the wire at all (measured, `crate::pgsrc::relation`); the arm
    /// answers the question rather than assuming it away.
    pub fn partial_at(&self, c: usize) -> bool {
        matches!(self.cell(c), Some(crate::pgoutput::Column::Unchanged))
    }

    /// Column `c` as the [`Datum`] the core keys and binds it by, decoded as `col` declares it.
    /// A column past the image and an unchanged TOAST cell both give `Datum::Null`, as
    /// [`Datum::from_binlog`] does for the two shapes of absence beside a SQL NULL; a SQL NULL
    /// cell goes through [`Datum::from_pg_text`] with `None`, which is where D5's zero-date rule
    /// lives.
    pub fn datum(&self, c: usize, col: &Column) -> Datum {
        use crate::pgoutput::Column as Cell;
        match self.cell(c) {
            None | Some(Cell::Unchanged) => Datum::Null,
            Some(Cell::Null) => Datum::from_pg_text(None, col),
            Some(Cell::Text(b)) => match std::str::from_utf8(b) {
                // pgoutput sends each value through its type's output function in the database
                // encoding, and the replication session pins UTF-8; bytes that are not UTF-8 are
                // a surprise, and a surprise stays the bytes rather than becoming a NULL.
                Ok(s) => Datum::from_pg_text(Some(s), col),
                Err(_) => Datum::Bytes(b.to_vec()),
            },
            // Only a publisher started with the `binary` option sends these, which this crate
            // never asks for: the raw bytes stand, visible rather than NULL.
            Some(Cell::Binary(b)) => Datum::Bytes(b.to_vec()),
        }
    }
}

/// `BinlogRow` is not itself `Debug`, so an image prints its family and its width: enough to name
/// the row in a failed assert, without printing every value in it.
impl std::fmt::Debug for RowImage<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Binlog(r) => f.debug_tuple("Binlog").field(&r.len()).finish(),
            Self::Pg(r) => f.debug_tuple("Pg").field(&r.len()).finish(),
        }
    }
}

/// Each arm is the reference the core took before, so the neutral shape is one reference plus the
/// tag that says which family it is — and `Option<RowImage>` costs nothing over `RowImage`, the
/// tag having the spare values to hold absence (S1b's claim, kept true for the second family
/// rather than spent: neutral *and* free, not neutral *instead of* free).
const _: () = {
    assert!(size_of::<RowImage<'static>>() == 2 * size_of::<&'static BinlogRow>());
    assert!(size_of::<Option<RowImage<'static>>>() == size_of::<RowImage<'static>>());
};

impl RowImage<'_> {
    /// The columns the image carries. A row event that omits trailing columns carries a shorter
    /// image than the table has columns (see `crate::cascade::provable_omission`); a pgoutput
    /// tuple is as wide as its `Relation` message said.
    pub fn len(self) -> usize {
        match self {
            Self::Binlog(r) => r.len(),
            Self::Pg(r) => r.len(),
        }
    }

    /// Whether the image carries no columns at all (the companion of [`Self::len`]).
    pub fn is_empty(self) -> bool {
        self.len() == 0
    }

    /// Whether the image holds a value of column `c`: the column is inside the image and its cell
    /// was written. A column past its end and a cell the event left out both answer `false`, which
    /// is what [`Self::datum`] reads as SQL NULL.
    pub fn present_at(self, c: usize) -> bool {
        match self {
            Self::Binlog(r) => r.as_ref(c).is_some(),
            Self::Pg(r) => r.present_at(c),
        }
    }

    /// Whether column `c` is a partial in-place update (MySQL's `PARTIAL_JSON`) or a TOAST value
    /// the statement left unchanged (pgoutput's `'u'`): the event carries no readable value for
    /// it, so the column cannot be read and any compare of it says changed.
    pub fn partial_at(self, c: usize) -> bool {
        match self {
            Self::Binlog(r) => matches!(r.as_ref(c), Some(BinlogValue::JsonDiff(_))),
            Self::Pg(r) => r.partial_at(c),
        }
    }

    /// Whether column `c` can be read: [`Self::present_at`] and not [`Self::partial_at`]. The
    /// question `crate::cascade` asks before it keeps or replays a column's value.
    pub fn readable_at(self, c: usize) -> bool {
        self.present_at(c) && !self.partial_at(c)
    }

    /// Whether `self` and `other` hold the same value of column `c`, compared where the values
    /// stand: no decode and no allocation. Two images of different source families never compare
    /// equal, which reads as changed — the conservative side: one id too many, never one too few.
    pub fn same_at(self, other: Self, c: usize) -> bool {
        match (self, other) {
            (Self::Binlog(a), Self::Binlog(b)) => a.as_ref(c) == b.as_ref(c),
            (Self::Pg(a), Self::Pg(b)) => match (a.cell(c), b.cell(c)) {
                // Two `'u'` cells are the same cell kind, and it is `partial_at` that says a
                // column holding no value is a change — the two questions stay separate here
                // exactly as they are for a binlog row's `PARTIAL_JSON`.
                (Some(x), Some(y)) => x == y,
                (None, None) => true,
                _ => false,
            },
            (Self::Binlog(_), Self::Pg(_)) | (Self::Pg(_), Self::Binlog(_)) => false,
        }
    }

    /// Column `c` as the [`Datum`] the core keys and binds it by, decoded as `col` declares it. A
    /// column past the image, an unwritten cell and a partial update all give `Datum::Null`,
    /// exactly as [`Datum::from_binlog`] does for the same three (`row_image_datum_matches_from_binlog`).
    pub fn datum(self, c: usize, col: &Column) -> Datum {
        match self {
            Self::Binlog(r) => Datum::from_binlog(r.as_ref(c), col),
            Self::Pg(r) => r.datum(c, col),
        }
    }
}

pub fn key_has_null(k: &[Datum]) -> bool {
    k.iter().any(Datum::is_null)
}

#[cfg(test)]
mod tests {
    use super::*;
    use mysql_async::binlog::value::BinlogValue;

    fn bv(v: Value) -> BinlogValue<'static> {
        BinlogValue::Value(v)
    }

    #[test]
    fn time_param_in_the_last_hour_with_a_fraction_is_text() {
        // Accepted as binary TIME by every server.
        let plain = Datum::Time(true, 34, 21, 59, 59, 990_000); // -837:59:59.99
        assert_eq!(plain.to_value(), Value::Time(true, 34, 21, 59, 59, 990_000));
        let whole = Datum::Time(true, 34, 22, 59, 59, 0); // -838:59:59
        assert_eq!(whole.to_value(), Value::Time(true, 34, 22, 59, 59, 0));
        // Rejected by MySQL >= 9.0 as a binary parameter: sent as text instead.
        let edge = Datum::Time(true, 34, 22, 59, 58, 990_000); // -838:59:58.99
        assert_eq!(edge.to_value(), Value::Bytes(b"-838:59:58.990000".to_vec()));
        let pos = Datum::Time(false, 34, 22, 0, 0, 500_000); // 838:00:00.5
        assert_eq!(pos.to_value(), Value::Bytes(b"838:00:00.500000".to_vec()));
        // Rows read back from a table go through the same conversion.
        assert_eq!(
            time_param(Value::Time(true, 34, 22, 59, 58, 990_000)),
            Value::Bytes(b"-838:59:58.990000".to_vec())
        );
        assert_eq!(time_param(Value::Int(5)), Value::Int(5));
        assert_eq!(
            time_param(Value::Time(false, 0, 1, 2, 3, 4)),
            Value::Time(false, 0, 1, 2, 3, 4)
        );
    }

    #[test]
    fn binary_padding_and_bit() {
        let bin = Column::new("b", "binary", "binary(4)", None, None, Some(4), false);
        let d = Datum::from_binlog(Some(&bv(Value::Bytes(vec![1, 2]))), &bin);
        assert_eq!(d, Datum::Bytes(vec![1, 2, 0, 0]));
        let varbin = Column::new("b", "varbinary", "varbinary(4)", None, None, Some(4), false);
        let d = Datum::from_binlog(Some(&bv(Value::Bytes(vec![1, 2]))), &varbin);
        assert_eq!(d, Datum::Bytes(vec![1, 2]));
        let bit = Column::new("f", "bit", "bit(12)", None, None, None, false);
        let d = Datum::from_binlog(Some(&bv(Value::Bytes(vec![0x0a, 0xbc]))), &bit);
        assert_eq!(d, Datum::Int(0x0abc));
        let wide = Column::new("f", "bit", "bit(64)", None, None, None, false);
        let d = Datum::from_binlog(Some(&bv(Value::Bytes(vec![0xff; 8]))), &wide);
        assert_eq!(d, Datum::UInt(u64::MAX));
    }

    /// One column of every kind [`Datum::from_binlog`] decodes by, with the binlog values of it a
    /// row event carries. The shared fixture of [`binlog_values_round_trip`] and
    /// [`row_image_datum_matches_from_binlog`], so the second cannot drift from the first.
    fn kind_cases() -> Vec<(Column, Vec<Value>)> {
        let col = |dt: &str, ct: &str, octets: Option<u64>| {
            Column::new("c", dt, ct, None, None, octets, false)
        };
        vec![
            (
                col("int", "int", None),
                vec![Value::Int(-7), Value::Int(0), Value::NULL],
            ),
            (
                col("bigint", "bigint unsigned", None),
                vec![Value::Int(5), Value::Int(-1), Value::Int(i64::MIN)],
            ),
            (
                col("tinyint", "tinyint unsigned", None),
                vec![Value::Int(-1)],
            ),
            (
                col("enum", "enum('a','b','c')", None),
                vec![Value::Int(0), Value::Int(1), Value::Int(3)],
            ),
            (
                col("set", "set('a','b','c','d','e','f','g','h','i')", None),
                vec![Value::Bytes(vec![0, 0]), Value::Bytes(vec![0b101, 1])],
            ),
            (
                col("timestamp", "timestamp", None),
                vec![Value::Int(1_700_000_000)],
            ),
            (
                col("timestamp", "timestamp(3)", None),
                vec![Value::Bytes(b"1700000000.125".to_vec())],
            ),
            (
                col("bit", "bit(12)", None),
                vec![Value::Bytes(vec![0x0a, 0xbc])],
            ),
            (
                col("bit", "bit(64)", None),
                vec![Value::Bytes(vec![0xff; 8])],
            ),
            (
                col("binary", "binary(4)", Some(4)),
                vec![Value::Bytes(vec![1, 2])],
            ),
            (
                col("varchar", "varchar(10)", Some(40)),
                vec![Value::Bytes(b"x y".to_vec())],
            ),
            (
                col("json", "json", None),
                vec![Value::Bytes(br#"{"a":1}"#.to_vec())],
            ),
            (col("float", "float", None), vec![Value::Float(1.5)]),
            (col("double", "double", None), vec![Value::Double(-2.25)]),
            (
                col("datetime", "datetime(6)", None),
                vec![Value::Date(2024, 2, 29, 23, 59, 58, 1)],
            ),
            (
                col("time", "time(6)", None),
                vec![Value::Time(true, 34, 22, 59, 58, 990_000)],
            ),
            (
                col("decimal", "decimal(10,2)", None),
                vec![Value::Bytes(b"-12.50".to_vec())],
            ),
        ]
    }

    /// Every binlog value of every column kind survives `from_binlog` -> `to_binlog` ->
    /// `from_binlog` unchanged (the cascade map replays kept datums as row images).
    #[test]
    fn binlog_values_round_trip() {
        for (c, values) in kind_cases() {
            for v in values {
                let d = Datum::from_binlog(Some(&bv(v.clone())), &c);
                let back = Datum::from_binlog(Some(&bv(d.to_binlog(&c))), &c);
                assert_eq!(back, d, "{} {v:?}", c.data_type);
            }
        }
    }

    /// A binlog image of `vals`, one value per column it carries (an image that omits a column is
    /// short: the values it does hold stand in table order from slot 0). Only the length of the
    /// column list matters here — `as_ref` reads the values by position.
    fn image(vals: Vec<Option<BinlogValue<'static>>>) -> BinlogRow {
        use mysql_async::consts::ColumnType;
        let columns: Vec<mysql_async::Column> = (0..vals.len())
            .map(|_| mysql_async::Column::new(ColumnType::MYSQL_TYPE_NULL))
            .collect();
        BinlogRow::new(vals, std::sync::Arc::from(columns))
    }

    /// A partial JSON update: the event carries a diff, not the new value.
    fn diff() -> BinlogValue<'static> {
        BinlogValue::JsonDiff(Vec::new())
    }

    /// The neutral row image answers the four questions the core asks of it exactly as the binlog
    /// row behind it does: how wide the image is, whether it holds a column, and how a column of
    /// each shape of absence reads. Nothing here is a rule the core invents about binlog rows:
    /// each assert names a fact of the row event, and [`row_image_datum_matches_from_binlog`]
    /// ties the answers to the decoder's own.
    #[test]
    fn row_image_len_and_nulls() {
        let col = Column::simple("c", "int");
        // Three columns: a value, an SQL NULL, and a partial JSON update.
        let raw = image(vec![
            Some(BinlogValue::Value(Value::Int(7))),
            Some(BinlogValue::Value(Value::NULL)),
            Some(diff()),
        ]);
        let r = RowImage::Binlog(&raw);
        assert_eq!(r.len(), 3, "the image is as wide as the event wrote");
        assert!(!r.is_empty());
        assert!(
            r.present_at(0) && r.present_at(1) && r.present_at(2),
            "every column of the image is present, whatever its value"
        );
        // An SQL NULL is a present column whose value is NULL — not a missing one.
        assert_eq!(r.datum(0, &col), Datum::Int(7));
        assert_eq!(r.datum(1, &col), Datum::Null);
        assert!(r.datum(1, &col).is_null());
        // A partial update is present but holds no value to read: it is never readable, and the
        // core's compare of it says changed even against an identical cell — the rule of
        // `crate::dedup::consumer::changed` ("not the same value, or a diff"), which is why
        // `same_at` and `partial_at` are two questions and not one.
        assert!(r.present_at(2) && r.partial_at(2));
        assert!(!r.readable_at(2));
        assert_eq!(r.datum(2, &col), Datum::Null);
        assert!(r.same_at(r, 2), "two identical cells do compare equal");
        assert!(
            crate::dedup::consumer::changed(r, r, &[false, false, true]),
            "…and yet a diff is a change: the core never treats a partial JSON update as an \
             unchanged column"
        );
        assert!(
            !crate::dedup::consumer::changed(r, r, &[true, true, false]),
            "and only through that column: the two values beside it are unchanged"
        );
        assert!(r.same_at(r, 0) && r.same_at(r, 1), "a value is itself");

        // The three shapes of absence — an unwritten cell, a column past the image's end, and an
        // image of no columns at all — read the same way: not present, not partial, not readable,
        // and `Datum::Null` as a key, the way `Datum::from_binlog(None, _)` answers.
        let holes = image(vec![None, Some(BinlogValue::Value(Value::Int(1)))]);
        let h = RowImage::Binlog(&holes);
        assert_eq!(h.len(), 2);
        assert!(!h.present_at(0) && !h.partial_at(0) && !h.readable_at(0));
        assert_eq!(h.datum(0, &col), Datum::Null);
        assert!(
            h.present_at(1) && h.readable_at(1),
            "the next column is intact"
        );
        for c in [2, 3, 64] {
            assert!(
                !h.present_at(c) && !h.readable_at(c) && h.datum(c, &col).is_null(),
                "column {c} is past the end of a two-column image"
            );
        }
        // A short image is compared column by column, not by width: a column one side does not
        // carry differs from a column the other does, and two columns neither carries agree.
        let short = image(vec![Some(BinlogValue::Value(Value::Int(1)))]);
        let s = RowImage::Binlog(&short);
        assert!(!s.same_at(h, 0), "absent on one side is a change");
        assert!(!s.same_at(h, 1), "the other way round too");
        assert!(
            s.same_at(s, 1),
            "a column past both images is the same in both"
        );
        let none = image(Vec::new());
        let n = RowImage::Binlog(&none);
        assert_eq!(n.len(), 0);
        assert!(n.is_empty());
        assert!(!n.present_at(0) && !n.readable_at(0) && n.same_at(n, 0));
        assert_eq!(n.datum(0, &col), Datum::Null);
    }

    /// The neutral image is not a second codec: for every column of a row, and for every kind
    /// [`Datum::from_binlog`] decodes, [`RowImage::datum`] returns exactly what
    /// `Datum::from_binlog` returns for the value the row holds at that position — including the
    /// three shapes of absence, which both read as SQL NULL.
    #[test]
    fn row_image_datum_matches_from_binlog() {
        // One row, one column of each of several kinds, read by position the way the core reads it.
        let cols: Vec<Column> = vec![
            Column::simple("id", "int"),
            Column::new("u", "bigint", "bigint unsigned", None, None, None, false),
            Column::simple("s", "varchar"),
            Column::new("b", "binary", "binary(4)", None, None, Some(4), false),
            Column::new("f", "bit", "bit(12)", None, None, None, false),
            Column::new("e", "enum", "enum('a','b','c')", None, None, None, false),
            Column::simple("t", "timestamp"),
            Column::simple("n", "int"),
        ];
        let raw = image(vec![
            Some(BinlogValue::Value(Value::Int(-7))),
            Some(BinlogValue::Value(Value::Int(-1))),
            Some(BinlogValue::Value(Value::Bytes(b"a b".to_vec()))),
            Some(BinlogValue::Value(Value::Bytes(vec![1, 2]))),
            Some(BinlogValue::Value(Value::Bytes(vec![0x0a, 0xbc]))),
            Some(BinlogValue::Value(Value::Int(2))),
            Some(BinlogValue::Value(Value::Int(1_700_000_000))),
            Some(diff()),
        ]);
        let r = RowImage::Binlog(&raw);
        assert_eq!(r.len(), cols.len());
        for (c, col) in cols.iter().enumerate() {
            assert_eq!(
                r.datum(c, col),
                Datum::from_binlog(raw.as_ref(c), col),
                "column {c} ({}) must decode through the image exactly as through the row",
                col.data_type,
            );
        }
        // The absent column past the end, and every kind the decoder dispatches on, one value at
        // a time: the same equality, on the shared fixture of `binlog_values_round_trip`.
        let tail = Column::simple("x", "int");
        assert_eq!(
            r.datum(cols.len(), &tail),
            Datum::from_binlog(raw.as_ref(cols.len()), &tail),
            "a column past the image's end is the same answer both ways"
        );
        for (col, values) in kind_cases() {
            for v in values {
                let one = image(vec![Some(BinlogValue::Value(v.clone()))]);
                let i = RowImage::Binlog(&one);
                assert_eq!(
                    i.datum(0, &col),
                    Datum::from_binlog(one.as_ref(0), &col),
                    "{} {v:?}",
                    col.data_type,
                );
            }
        }
    }

    // ---- PostgreSQL: the text a publisher printed (PR S2h, `pgsrc-pgdatum) ----------------------
    //
    // The `Column`s here are built from the (data_type, column_type) pairs
    // `crate::pgsrc::catalog::catalog_types` answers for a PostgreSQL type — the target's type map
    // read backwards, the only shape a source column of this family has. Their `SourceCaps` and
    // charset are not written: neither enters a decode (the target's own test
    // `cell_value_agrees_with_from_pg_text` reads the same texts through the target's diff read and
    // the two must agree).

    // The bytes of a row record come from `crate::pgoutput::build`, the writers beside the decoder,
    // and are read back through the real parser: these tests ask the image what a real publisher's
    // bytes say, never what a hand-built struct of our own layout says.

    /// One row's worth of cells for the builders.
    use crate::pgoutput::build::{insert, new_tuple, old_tuple, update, Cell as PCell};

    /// One column of every family [`Datum::from_pg_text`] decodes by, with the text a publisher
    /// prints for it and the datum that text has to become. The shared fixture of
    /// [`pg_text_values_decode_one_per_type_family`] and
    /// [`pg_row_image_datum_matches_from_pg_text`], so the second cannot drift from the first — the
    /// pair the MySQL side has in `kind_cases` / `binlog_values_round_trip`.
    fn pg_kind_cases() -> Vec<(Column, Vec<(&'static str, Datum)>)> {
        let col = |dt: &str, ct: &str| Column::new("c", dt, ct, None, None, None, false);
        vec![
            // The integer family: PostgreSQL's own three (the map's unsigned shapes are MySQL's,
            // this source has no such column to decode).
            (
                col("smallint", "smallint"),
                vec![("-7", Datum::Int(-7)), ("0", Datum::Int(0))],
            ),
            (
                col("integer", "integer"),
                vec![("2147483647", Datum::Int(2_147_483_647))],
            ),
            (
                col("bigint", "bigint"),
                vec![("-9223372036854775808", Datum::Int(i64::MIN))],
            ),
            // The map's `boolean`: PostgreSQL prints `t` / `f`, the writer binds `1` / `0`, and both
            // have to reach the same datum or a row keys differently from the server's own answer.
            (
                col("tinyint", "tinyint(1)"),
                vec![
                    ("t", Datum::Int(1)),
                    ("f", Datum::Int(0)),
                    ("1", Datum::Int(1)),
                ],
            ),
            // The decimal family stays text — except the map's one wide integer column (D2), which
            // is the shape a 64-bit-unsigned value keeps so the stream and a build read agree.
            (
                col("decimal", "decimal(10,2)"),
                vec![("-12.50", Datum::Bytes(b"-12.50".to_vec()))],
            ),
            (
                col("decimal", "decimal(20,0)"),
                vec![
                    ("5", Datum::Int(5)),
                    ("18446744073709551615", Datum::UInt(u64::MAX)),
                ],
            ),
            // The float family (D3/D4): keyed by bit pattern, from the shortest form that
            // round-trips (D4), which is what `extra_float_digits = 1` makes PostgreSQL print.
            (
                col("float", "float"),
                vec![("1.5", Datum::Float(1.5f64.to_bits()))],
            ),
            (
                col("double", "double"),
                vec![("-2.25", Datum::Float((-2.25f64).to_bits()))],
            ),
            // The date family — D5's columns — as `date` and as both timestamps (`datetime` is the
            // map's `timestamp without time zone`, `timestamp` its `with time zone` sibling, whose
            // text carries the `+00` of the UTC session).
            (
                col("date", "date"),
                vec![("2024-02-29", Datum::Date(2024, 2, 29, 0, 0, 0, 0))],
            ),
            (
                col("datetime", "datetime"),
                vec![(
                    "2024-02-29 23:59:58.000001",
                    Datum::Date(2024, 2, 29, 23, 59, 58, 1),
                )],
            ),
            (
                col("timestamp", "timestamp"),
                vec![(
                    "2024-02-29 23:59:58.000001+00",
                    Datum::Date(2024, 2, 29, 23, 59, 58, 1),
                )],
            ),
            // TIME (D1): the map keeps it as text, the datum keeps it as a Time — the one shape the
            // target's type alone cannot tell apart.
            (
                col("time", "time"),
                vec![
                    (
                        "-838:59:58.990000",
                        Datum::Time(true, 34, 22, 59, 58, 990_000),
                    ),
                    ("01:02:03", Datum::Time(false, 0, 1, 2, 3, 0)),
                ],
            ),
            // `bytea`, as `bytea_output = 'hex'` prints it.
            (
                col("varbinary", "varbinary"),
                vec![("\\x0102ff", Datum::Bytes(vec![1, 2, 0xff]))],
            ),
            // The text family and json: the bytes as PostgreSQL printed them.
            (
                col("varchar", "varchar(10)"),
                vec![("a b", Datum::Bytes(b"a b".to_vec()))],
            ),
            (
                col("text", "text"),
                vec![
                    ("2024-02-29", Datum::Bytes(b"2024-02-29".to_vec())),
                    ("", Datum::Bytes(Vec::new())),
                ],
            ),
            (
                col("json", "json"),
                vec![(r#"{"a": 1}"#, Datum::Bytes(br#"{"a": 1}"#.to_vec()))],
            ),
        ]
    }

    /// One datum per type family: every text a publisher prints becomes the datum the core keys and
    /// binds by, and no family is decoded through another's arm.
    #[test]
    fn pg_text_values_decode_one_per_type_family() {
        for (c, cases) in pg_kind_cases() {
            for (text, want) in cases {
                assert_eq!(
                    Datum::from_pg_text(Some(text), &c),
                    want,
                    "{}: {:?} did not decode as the core keys it",
                    c.data_type,
                    text,
                );
            }
        }
    }

    /// The fixture above reaches **every** family a PostgreSQL source column can have, and the three
    /// of [`crate::catalog::TypeFamily`] it does not reach are MySQL's own.
    ///
    /// This is the coverage half the dispatch itself cannot state: from inside
    /// [`Datum::from_pg_text`] the arms are keyed on the target map's labels, so nothing there says
    /// the set of labels a PostgreSQL column ever produces is the set the arms — and so the fixture —
    /// walk. So the list below is the list of type spellings `pg_attribute` reports for a published
    /// table, including the ones `catalog_types` deliberately lets fall through to `text` ("this type
    /// has no shape in the target's map" is itself a rule a leg has to pin), and each spelling is
    /// walked through `catalog_types` to its family. What the walk answers has to be the family set
    /// the fixture covers, one column per family.
    // Gated on `service` by the nodefault leg's boundary (the `library shape
    // (--no-default-features)` check): this leg asks `pgsrc`'s catalog loader — the
    // `crate::pgsrc::catalog::catalog_types` use below — which type spellings reach which family,
    // and `pgsrc` is a host module. The library shape builds `datum` without `pgsrc`, so the
    // reference has to sit behind the same seam `lib.rs` draws for `livetest`
    // (`cfg(all(test, feature = "service"))`). `datum` is a shared module, so in the library shape
    // a `crate::pgsrc::` path is a compile error and nowhere else — which is exactly what makes
    // this gate the honest one: the default build still compiles and runs this test (service on),
    // so the coverage is never proven by its absence, only the library shape stops naming a module
    // it does not carry.
    #[cfg(feature = "service")]
    #[test]
    fn pg_kind_cases_cover_every_family_a_postgres_column_has() {
        use crate::catalog::TypeFamily;
        use crate::pgsrc::catalog::catalog_types;
        let label = |c: &Column| match c.family() {
            TypeFamily::Integer => "Integer".to_string(),
            TypeFamily::Decimal => "Decimal".to_string(),
            TypeFamily::Float => "Float".to_string(),
            TypeFamily::Text(_, _) => "Text".to_string(),
            TypeFamily::Binary => "Binary".to_string(),
            TypeFamily::Date => "Date".to_string(),
            TypeFamily::DateTime => "DateTime".to_string(),
            TypeFamily::Time => "Time".to_string(),
            TypeFamily::Year => "Year".to_string(),
            TypeFamily::Bit => "Bit".to_string(),
            TypeFamily::Json => "Json".to_string(),
            TypeFamily::Other(name) => format!("Other({name})"),
        };
        let sorted = |mut v: Vec<String>| {
            v.sort();
            v.dedup();
            v
        };
        // The spellings of every type a published column can carry: the named arms of `catalog_types`
        // first, then the types with no shape in the target's map, which this source publishes as
        // `text` (`uuid`, `interval`, `bit`, `inet` — and any type added after that map was written,
        // which is why the fall-through is a rule to pin rather than a gap).
        let pg_types = [
            "boolean",
            "smallint",
            "integer",
            "bigint",
            "numeric(10,2)",
            "numeric(20,0)",
            "real",
            "double precision",
            "date",
            "timestamp without time zone",
            "timestamp with time zone",
            "time",
            "time(3)",
            "bytea",
            "text",
            "character varying(10)",
            "character(3)",
            "json",
            "jsonb",
            "uuid",
            "interval",
            "bit(3)",
            "inet",
        ];
        let reached = sorted(
            pg_types
                .iter()
                .map(|t| {
                    let (data_type, column_type) = catalog_types(t);
                    label(&Column::new(
                        "c",
                        &data_type,
                        &column_type,
                        None,
                        None,
                        None,
                        false,
                    ))
                })
                .collect(),
        );
        let covered = sorted(pg_kind_cases().iter().map(|(c, _)| label(c)).collect());
        assert_eq!(
            covered, reached,
            "the fixture of the round trip does not cover the families a PostgreSQL column reaches \
             (or covers one no column has): the decode dispatches by the target map's labels, so \
             this walk through catalog_types is the only statement of what the source can ask for"
        );
        // The families of that enum no PostgreSQL column reaches, named rather than silently absent:
        // `Year` is MySQL's (PostgreSQL has no YEAR), `Bit` is MySQL's BIT — whose binlog bytes are a
        // bitmap — because this source publishes PostgreSQL's `bit` as its printed text, and `Other`
        // is the fallback for a `data_type` no `catalog_types` answer produces, which is exactly what
        // the fall-through above pins: an unknown type becomes the source's text, never `Other`, so
        // there is nothing for a decode arm to be missing an arm for.
        for absent in ["Year", "Bit"] {
            assert!(
                !covered.iter().any(|f| f == absent) && !reached.iter().any(|f| f == absent),
                "{absent} is a family of MySQL's own: no column this source's map answers has it"
            );
        }
        assert!(
            !covered.iter().any(|f| f.starts_with("Other"))
                && !reached.iter().any(|f| f.starts_with("Other")),
            "an unknown type is published as this source's text, so Other is out of reach by \
             construction — which is why no arm of the decode is missing for it"
        );
        assert_eq!(
            covered.len(),
            9,
            "Integer, Decimal, Float, Text, Binary, Date, DateTime, Time, Json: the nine this \
             source's map answers, and the nine the fixture has one column of"
        );
    }
    /// D5, the one rule a NULL cannot carry in its own bytes: a NOT NULL date-family column holds
    /// no NULL, so the only value the writer ever sent for its NULL is the zero date — and every
    /// other NULL stays NULL, including in a *nullable* date column, where a NULL is what it says.
    #[test]
    fn pg_text_null_follows_the_zero_date_rule() {
        let not_null = |dt: &str, ct: &str| Column {
            nullable: false,
            ..Column::new("c", dt, ct, None, None, None, false)
        };
        let nullable = |dt: &str, ct: &str| Column {
            nullable: true,
            ..Column::new("c", dt, ct, None, None, None, false)
        };
        let zero = Datum::Date(0, 0, 0, 0, 0, 0, 0);
        for (dt, ct) in [
            ("date", "date"),
            ("datetime", "datetime"),
            ("timestamp", "timestamp"),
        ] {
            assert_eq!(
                Datum::from_pg_text(None, &not_null(dt, ct)),
                zero,
                "a NOT NULL {dt} column reads its NULL back as the zero date the writer sent"
            );
            assert!(
                Datum::from_pg_text(None, &nullable(dt, ct)).is_null(),
                "a nullable {dt} column keeps the NULL: nothing had to stand for it"
            );
        }
        for (dt, ct) in [
            ("integer", "integer"),
            ("text", "text"),
            ("varbinary", "varbinary"),
            ("json", "json"),
            ("time", "time"),
            ("tinyint", "tinyint(1)"),
        ] {
            assert!(
                Datum::from_pg_text(None, &not_null(dt, ct)).is_null(),
                "a NOT NULL {dt} column holds real NULLs: nothing rewrites them"
            );
        }
    }

    /// A surprise stays visible. A role that overrode `DateStyle` or `bytea_output`, a value outside
    /// the column's range, or a type this map does not know comes back as the bytes PostgreSQL
    /// printed — the same fallback the target's diff read takes, so the two readers disagree with
    /// each other in the same direction and a human sees a diff rather than a silent NULL.
    #[test]
    fn pg_text_that_does_not_parse_stays_visible() {
        let keep = |dt: &str, ct: &str, text: &str| {
            let c = Column::new("c", dt, ct, None, None, None, false);
            assert_eq!(
                Datum::from_pg_text(Some(text), &c),
                Datum::Bytes(text.as_bytes().to_vec()),
                "{dt} {text:?} must stay what PostgreSQL printed"
            );
        };
        keep("date", "date", "29/02/2024"); // DateStyle=SQL, not ISO
        keep("datetime", "datetime", "not a timestamp");
        keep("time", "time", "abc");
        keep("varbinary", "varbinary", "\\x010"); // an odd number of hex digits
        keep("varbinary", "varbinary", "octet-not-hex");
        keep("integer", "integer", "12x");
        // A `bigint` column has no wide shape to hold it: PostgreSQL's `numeric` is where D2 sends a
        // value above `i64::MAX`, so a `bigint` cell that prints one (a corrupt tuple, or a role that
        // wrote past the column) stays the printed text rather than becoming a `UInt` the writer of
        // a signed column could never have sent.
        keep("bigint", "bigint", "18446744073709551615");
        keep("decimal", "decimal(20,0)", "18446744073709551616"); // above u64
        keep("float", "float", "1.2.3");
        keep("tinyint", "tinyint(1)", "maybe");
        // A column this map does not know is the fallback it was made for.
        keep("text", "text", "anything at all");
    }

    /// The PostgreSQL arm answers the same four questions the core asks of a binlog image — width,
    /// presence, partiality, and a column's value — on a tuple the real parser produced, including
    /// the two shapes of absence this family has: a column past the tuple's end and an SQL NULL.
    #[test]
    fn pg_row_image_reads_a_tuple_by_slots() {
        let rec = insert(1, &[PCell::Text("7"), PCell::Null, PCell::Text("hi")]);
        let new = new_tuple(&rec);
        let img = PgRowImage::new(new);
        let int = Column::new("i", "integer", "integer", None, None, None, false);
        let txt = Column::new("s", "text", "text", None, None, None, false);
        assert_eq!(
            img.len(),
            3,
            "the image is as wide as the tuple's header says"
        );
        assert!(!img.is_empty());
        let r = RowImage::Pg(&img);
        assert_eq!(r.len(), 3, "the neutral shape answers width the same way");
        assert!(r.present_at(0) && r.present_at(1) && r.present_at(2));
        assert_eq!(r.datum(0, &int), Datum::Int(7));
        // An SQL NULL is a present column whose value is NULL, not a missing one — and in a
        // nullable column it is a NULL, which is `pg_text_null_follows_the_zero_date_rule`'s half.
        assert!(r.present_at(1) && !r.partial_at(1) && r.readable_at(1));
        assert!(r.datum(1, &txt).is_null());
        assert_eq!(r.datum(2, &txt), Datum::Bytes(b"hi".to_vec()));
        // Past the end: not present, not partial, and `Datum::Null` as a key — the same three
        // answers a binlog image gives for a column it does not carry.
        for c in [3, 4, 64] {
            assert!(
                !r.present_at(c)
                    && !r.partial_at(c)
                    && !r.readable_at(c)
                    && r.datum(c, &int).is_null(),
                "slot {c} is past a three-cell tuple"
            );
        }
        // An image of no columns at all: empty, and nothing in it is present or readable.
        let none = insert(2, &[]);
        let n = RowImage::Pg(&PgRowImage::new(new_tuple(&none)));
        assert_eq!(n.len(), 0);
        assert!(n.is_empty() && !n.present_at(0) && !n.readable_at(0) && n.same_at(n, 0));
        assert_eq!(n.datum(0, &int), Datum::Null);
    }

    /// The `'u'` cell — a TOAST value the statement did not change — is this family's counterpart of
    /// MySQL's `PARTIAL_JSON`: present, holding no value to read, never readable, and a change
    /// against an identical cell. With `REPLICA IDENTITY FULL` the server de-TOASTs both tuples of an
    /// update before pgoutput sees them (measured, `crate::pgsrc::relation`), so this arm answers a
    /// question a healthy stream does not ask rather than assuming it away.
    #[test]
    fn pg_row_image_an_unchanged_toast_cell_is_present_but_not_readable() {
        let rec = update(
            1,
            &[PCell::Text("1"), PCell::Unchanged],
            &[PCell::Text("1"), PCell::Text("body")],
        );
        let old = PgRowImage::new(old_tuple(&rec));
        let new = PgRowImage::new(new_tuple(&rec));
        let (o, n) = (RowImage::Pg(&old), RowImage::Pg(&new));
        let txt = Column::new("b", "text", "text", None, None, None, false);
        assert!(
            o.present_at(1),
            "the cell is there: the column is in the row"
        );
        assert!(o.partial_at(1), "and it is the kind that holds no value");
        assert!(!o.readable_at(1));
        assert!(
            o.datum(1, &txt).is_null(),
            "read as absent, never as an empty value"
        );
        assert!(
            !n.partial_at(1),
            "the same column of the new tuple is a value"
        );
        assert_eq!(n.datum(1, &txt), Datum::Bytes(b"body".to_vec()));
        // Two `'u'` cells compare equal to each other — that is `partial_at`'s question, kept
        // separate from `same_at` exactly as it is for a binlog row's `PARTIAL_JSON`, so the core's
        // rule (`crate::dedup::consumer::changed`: not the same value, or a diff) says changed.
        assert!(o.same_at(o, 1));
        assert!(
            crate::dedup::consumer::changed(o, o, &[false, true]),
            "a column that carried no value is never an unchanged column"
        );
        assert!(
            !crate::dedup::consumer::changed(o, o, &[true, false]),
            "and only that column: the key beside it reads the same"
        );
        assert!(o.same_at(n, 0), "the key the update did not touch agrees");
        assert!(!o.same_at(n, 1), "and the toasted column is a change");
    }

    /// Two images of different source families never compare equal — the conservative side, one id
    /// too many and never one too few — while two images of the same tuple do.
    #[test]
    fn pg_row_image_never_compares_equal_to_a_binlog_image() {
        let rec = insert(1, &[PCell::Text("7"), PCell::Text("x")]);
        let img = PgRowImage::new(new_tuple(&rec));
        let same = PgRowImage::new(new_tuple(&rec));
        let (p, q) = (RowImage::Pg(&img), RowImage::Pg(&same));
        assert!(
            p.same_at(q, 0) && p.same_at(q, 1),
            "the same cells, read twice"
        );
        assert!(p.same_at(p, 7), "and a slot neither carries");

        let raw = image(vec![
            Some(BinlogValue::Value(Value::Int(7))),
            Some(BinlogValue::Value(Value::Bytes(b"x".to_vec()))),
        ]);
        let b = RowImage::Binlog(&raw);
        // The two families hold different representations of the same row (`Int(7)` in one, the text
        // `"7"` in the other), so they do not compare — a row that arrives as both is read as
        // changed, which costs an id and never loses one.
        for c in [0, 1] {
            assert!(
                !b.same_at(p, c) && !p.same_at(b, c),
                "a binlog image and a pgoutput image are never the same column {c}"
            );
            assert!(
                crate::dedup::consumer::changed(b, p, &[c == 0, c == 1]),
                "and the core reads that as a change in {c}"
            );
        }
    }

    /// The PostgreSQL image is not a second codec: for every column of a row and every family
    /// [`Datum::from_pg_text`] decodes, [`RowImage::datum`] returns exactly what the decoder returns
    /// for the cell the tuple holds at that position — including the shapes of absence, which both
    /// read as SQL NULL. The twin of `row_image_datum_matches_from_binlog`, on the shared fixture.
    #[test]
    fn pg_row_image_datum_matches_from_pg_text() {
        let cases = pg_kind_cases();
        // One row carrying one column of every family, read by position the way the core reads it.
        // One of the cells is an SQL NULL — a cell kind, not a text, so the image has to be asked
        // that question too, and the answer must be the decoder's own.
        let mut cells: Vec<PCell<'_>> = Vec::with_capacity(cases.len());
        let mut texts: Vec<Option<&'static str>> = Vec::with_capacity(cases.len());
        for (c, v) in &cases {
            match (c.data_type.as_str(), v.first().map(|(t, _)| *t)) {
                ("json", _) => {
                    cells.push(PCell::Null);
                    texts.push(None);
                }
                (_, Some(t)) => {
                    cells.push(PCell::Text(t));
                    texts.push(Some(t));
                }
                (_, None) => {
                    cells.push(PCell::Text(""));
                    texts.push(Some(""));
                }
            }
        }
        let cols: Vec<Column> = cases.iter().map(|(c, _)| c.clone()).collect();
        let rec = insert(9, &cells);
        let img = PgRowImage::new(new_tuple(&rec));
        let r = RowImage::Pg(&img);
        assert_eq!(r.len(), cols.len());
        for (slot, col) in cols.iter().enumerate() {
            assert_eq!(
                r.datum(slot, col),
                Datum::from_pg_text(texts[slot], col),
                "slot {slot} ({}) must decode through the image exactly as through the decoder",
                col.data_type,
            );
        }
        // Family by family, one cell per case: the same equality on every text the fixture holds,
        // which is what keeps the image from inventing a rule of its own about a value.
        for (col, values) in pg_kind_cases() {
            for (text, _) in values {
                let one = insert(9, &[PCell::Text(text)]);
                let i = RowImage::Pg(&PgRowImage::new(new_tuple(&one)));
                assert_eq!(
                    i.datum(0, &col),
                    Datum::from_pg_text(Some(text), &col),
                    "{} {text:?}",
                    col.data_type,
                );
            }
        }
    }
}
