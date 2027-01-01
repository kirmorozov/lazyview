//! The PostgreSQL **text** codec: the parsers that turn one cell of a value
//! PostgreSQL *printed* into the `Value` shape the `mv` layout's `normalize` keeps.
//!
//! # Why this file exists (and why the parsers are not in `src/target/postgres.rs`)
//!
//! Two halves of the crate read PostgreSQL's own text, and they are on opposite sides of the
//! `service` line:
//!
//! - the **target's diff read** (`CellRead` in `src/target/postgres.rs`) reads back the rows the
//!   target wrote, and
//! - the **source's row decode** ([`crate::datum::Datum::from_pg_text`], PR S2h `pgsrc-pgdatum`)
//!   reads the cells of a pgoutput tuple, which are the same text — pgoutput sends every value
//!   through the type's output function, so a `date` arrives as `2024-02-29` and a `bytea` as
//!   `\x0102ff`.
//!
//! The second of those lives in `src/datum.rs`, a shared library module: it must compile under
//! `--no-default-features`, where the target is not built at all (`mysql_async::Value` and these
//! parsing rules are the whole of what it needs). So the
//! parsers live here, in the source seam: they name `std` and `mysql_async` only, which keeps
//! this file inside D5 (nothing under `src/source/` reaches a host
//! module), and the target calls them from here — one codec, one home (issue #57 §0.2,
//! *a second parser is a guard finding*). That the two readers still agree is not a convention:
//! the target's own tests assert, per type family, that `Datum::from_pg_text` answers what
//! `cell_value` answers for the same text and the same column.
//!
//! # What each parser accepts, and what it refuses
//!
//! Every one of them keeps a surprise **visible** rather than guessing a shape: text that does not
//! parse stays [`Value::Bytes`], so a role that overrode `DateStyle` or `bytea_output`, a value
//! outside the column's range, or a type this map does not know shows up as a diff a human can
//! read — never as a silent NULL and never as a dropped row. The doc comments of the individual
//! parsers say what each accepts, and they came over from the target unchanged: moving them here
//! changed no behaviour, which is what the target's `cell_value_forms` still pins.

use mysql_async::Value;

/// The `Bytes` answer every parser falls back to: the text as PostgreSQL printed it.
pub(crate) fn bytes(text: &str) -> Value {
    Value::Bytes(text.as_bytes().to_vec())
}

/// `Int` for the integer family; with `wide` (a `numeric(20,0)`), `UInt` above `i64::MAX`.
pub(crate) fn int_cell(text: &str, wide: bool) -> Value {
    if let Ok(u) = text.parse::<u64>() {
        return match i64::try_from(u) {
            // `Int` where it fits, so binlog- and query-sourced keys compare equal.
            Ok(i) => Value::Int(i),
            // A u64 above `i64::MAX`: `UInt` in the column the map made for it (`numeric(20,0)`),
            // elsewhere the bytes, which keep the surprise visible instead of losing the row.
            Err(_) if wide => Value::UInt(u),
            Err(_) => bytes(text),
        };
    }
    if let Ok(i) = text.parse::<i64>() {
        return Value::Int(i);
    }
    bytes(text)
}

/// `real` / `double precision` as `Value::Double`: PostgreSQL prints a float with
/// `extra_float_digits = 1`, the shortest form that round-trips (D4), so parsing it is exact and
/// the datum keys the bit pattern (D3). Anything else is kept as written.
pub(crate) fn float_cell(text: &str) -> Value {
    text.parse::<f64>()
        .map_or_else(|_| bytes(text), Value::Double)
}

/// BIT as `UInt` — the same shape `normalize` keeps it in (the binlog gives it as big-endian
/// bytes), whatever the map made of the column: `smallint`, `bigint`, or the `numeric` of a BIT
/// wider than 63 bits. Keying this on the column's SQL type would lose the shape above 63 bits.
pub(crate) fn bit_cell(text: &str) -> Value {
    text.parse::<u64>()
        .map_or_else(|_| bytes(text), Value::UInt)
}

/// `\x0102ff` - the text form of `bytea` under the session's `bytea_output = 'hex'` - to the raw
/// bytes. The empty value is `\x` with no digit at all (what the server prints, and what the
/// target's writer sends for it): no bytes, not the two bytes of its text. Anything else is kept as
/// written, so a role that overrode the GUC shows up as a diff.
pub(crate) fn parse_bytea(text: &str) -> Value {
    let hexed = match text
        .strip_prefix("\\x")
        .or_else(|| text.strip_prefix("\\X"))
    {
        Some(h) if h.len() % 2 == 0 => h,
        _ => return bytes(text),
    };
    match hex::decode(hexed) {
        Ok(b) => Value::Bytes(b),
        Err(_) => bytes(text),
    }
}

/// The `DateStyle = 'ISO'` text of `date`, `timestamp` and `timestamp with time zone`
/// (`2024-02-29 23:59:58.000001+00`) as `Value::Date`. The session is UTC (T1.4), so the only
/// suffix is PostgreSQL's `+00` (or an ISO `Z`); stripping it is what makes the value exact.
pub(crate) fn parse_date_text(text: &str) -> Option<Value> {
    let (date, time) = match text.split_once([' ', 'T']) {
        Some((d, x)) => (d, Some(x)),
        None => (text, None),
    };
    let mut d = date.split('-');
    let (Some(y), Some(m), Some(day)) = (d.next(), d.next(), d.next()) else {
        return None;
    };
    let (h, i, s, us) = match time {
        None => (0, 0, 0, 0),
        Some(x) => {
            let x = x.split(['+', 'Z']).next()?;
            let (clock, frac) = match x.split_once('.') {
                Some((c, f)) => (c, Some(f)),
                None => (x, None),
            };
            let mut c = clock.split(':');
            let (Some(h), Some(i), Some(s)) = (c.next(), c.next(), c.next()) else {
                return None;
            };
            (
                h.parse().ok()?,
                i.parse().ok()?,
                s.parse().ok()?,
                match frac {
                    None => 0,
                    Some(f) => micros(f)?,
                },
            )
        }
    };
    Some(Value::Date(
        y.parse().ok()?,
        m.parse().ok()?,
        day.parse().ok()?,
        h,
        i,
        s,
        us,
    ))
}

/// The canonical TIME text `[-]HH:MM:SS.uuuuuu` (`HH = days*24 + hours`, D1) as `Value::Time`,
/// the shape the `mv` layout's `normalize` keeps TIME in.
pub(crate) fn parse_time_text(text: &str) -> Option<Value> {
    let (neg, rest) = match text.strip_prefix('-') {
        Some(r) => (true, r),
        None => (false, text.strip_prefix('+').unwrap_or(text)),
    };
    let mut p = rest.split(':');
    let (Some(h), Some(m), Some(sec)) = (p.next(), p.next(), p.next()) else {
        return None;
    };
    let hours: u32 = h.parse().ok()?;
    let s = sec.split('.').next()?.parse().ok()?;
    let us = match sec.split_once('.') {
        None => 0,
        Some((_, f)) => micros(f)?,
    };
    Some(Value::Time(
        neg,
        hours / 24,
        (hours % 24) as u8,
        m.parse().ok()?,
        s,
        us,
    ))
}

/// A fraction of a second as microseconds (`5` -> 500000, `000001` -> 1): its first six digits,
/// zero-padded on the right, the rest ignored (PostgreSQL prints at most six). Anything but an
/// ASCII digit among those six is `None`, so the caller keeps the text visible. Per cell it walks
/// at most six bytes and allocates nothing: both parsers above run once per cell of a row.
fn micros(frac: &str) -> Option<u32> {
    let mut digits = frac.bytes();
    let mut us = 0u32;
    for _ in 0..6 {
        let digit = match digits.next() {
            Some(b) if b.is_ascii_digit() => u32::from(b - b'0'),
            Some(_) => return None,
            None => 0,
        };
        us = us * 10 + digit;
    }
    Some(us)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Every parser's fallback is the same one, and it is the rule of this file rather than a
    /// detail of one parser: text nothing parses becomes the bytes, so it stays visible.
    #[test]
    fn the_fallback_of_every_parser_is_its_own_text() {
        let odd = "not a value";
        assert_eq!(int_cell(odd, false), bytes(odd));
        assert_eq!(int_cell(odd, true), bytes(odd));
        assert_eq!(parse_bytea(odd), bytes(odd));
        assert!(parse_date_text(odd).is_none());
        assert!(parse_time_text(odd).is_none());
        // A value above the range of a signed column is a surprise in the narrow column and the
        // number in the wide one, which is the difference `wide` is for.
        let over = "18446744073709551615";
        assert_eq!(int_cell(over, false), bytes(over));
        assert_eq!(int_cell(over, true), Value::UInt(u64::MAX));
    }

    /// The empty `bytea` is `\x` and nothing after it: no bytes, which is what the writer sends
    /// for an empty value (`crate::target::postgres::value_text`), so it reads back as itself. A
    /// stray odd digit is still text nothing parses.
    #[test]
    fn the_empty_bytea_is_no_bytes() {
        assert_eq!(parse_bytea("\\x"), Value::Bytes(Vec::new()));
        assert_eq!(parse_bytea("\\x5c00"), Value::Bytes(vec![0x5c, 0]));
        assert_eq!(parse_bytea("\\x5"), bytes("\\x5"));
    }

    /// The fraction both clock parsers share: short ones pad, long ones cut at six digits, and a
    /// non-digit among the six (a multi-byte one included) refuses the value instead of guessing.
    #[test]
    fn a_fraction_reads_as_microseconds() {
        assert_eq!(micros(""), Some(0));
        assert_eq!(micros("5"), Some(500_000));
        assert_eq!(micros("000001"), Some(1));
        assert_eq!(micros("1234567"), Some(123_456));
        assert_eq!(micros("12a"), None);
        assert_eq!(micros("12345\u{e9}"), None);
        assert_eq!(
            parse_date_text("2024-02-29 23:59:58.5+00"),
            Some(Value::Date(2024, 2, 29, 23, 59, 58, 500_000))
        );
        assert_eq!(
            parse_time_text("-838:59:59.000001"),
            Some(Value::Time(true, 34, 22, 59, 59, 1))
        );
    }
}
