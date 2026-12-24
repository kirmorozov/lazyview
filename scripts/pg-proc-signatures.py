#!/usr/bin/env python3
"""Generate the checked-in PostgreSQL function-signature rows from read-only pg_proc probes.

Usage (outputs belong under this checkout's tmp/out/):
    scripts/pg-proc-signatures.py DSN [DSN ...] > tmp/out/pg-signatures.tsv
    scripts/pg-proc-signatures.py --all DSN [DSN ...] > tmp/out/pg-signatures-all.tsv

Each DSN is probed independently with psql and only SELECT statements are issued. A signature is
active only when it is an eligible scalar row on every supplied server and its volatility agrees
there. Missing, unsupported, polymorphic, OUT/INOUT/variadic, set-returning and disagreeing rows
are inactive (Unknown), never resolved differently per server. --all also prints inactive rows
with volatility '?' for review; the normal output is the active table to transcribe into
src/dialect/postgres_signatures.rs.
"""

import argparse
import json
import subprocess
import sys


QUERY = r"""
SELECT n.nspname::text,
       p.proname::text,
       p.pronargs::text,
       COALESCE((SELECT pg_catalog.json_agg(pg_catalog.format_type(t, NULL) ORDER BY ord)
                 FROM pg_catalog.unnest(p.proargtypes) WITH ORDINALITY AS a(t, ord)),
                '[]'::pg_catalog.json)::text,
       p.provolatile::text,
       p.prokind::text,
       p.proretset::text,
       p.provariadic::text,
       p.proargmodes::text
  FROM pg_catalog.pg_proc p
  JOIN pg_catalog.pg_namespace n ON n.oid = p.pronamespace
 WHERE n.nspname = 'pg_catalog'
   AND p.proname IN ('date', 'length')
 ORDER BY n.nspname, p.proname, p.oid
"""


def probe(dsn):
    result = subprocess.run(
        [
            "psql",
            dsn,
            "-X",
            "-A",
            "-t",
            "-F",
            "\t",
            "-P",
            "null=NULL",
            "-v",
            "ON_ERROR_STOP=1",
            "-c",
            QUERY,
        ],
        check=False,
        capture_output=True,
        text=True,
    )
    if result.returncode:
        sys.stderr.write(result.stderr)
        raise RuntimeError(f"pg_proc probe failed for {dsn}")
    rows = []
    for line in result.stdout.splitlines():
        if not line:
            continue
        fields = line.split("\t")
        if len(fields) != 9:
            raise RuntimeError(f"unexpected pg_proc row for {dsn}: {line!r}")
        rows.append(
            {
                "namespace": fields[0],
                "name": fields[1],
                "pronargs": int(fields[2]),
                "input_types": tuple(json.loads(fields[3])),
                "volatility": fields[4],
                "kind": fields[5],
                "returns_set": fields[6] == "true",
                "variadic": fields[7] == "true",
                "modes": None if fields[8] == "NULL" else fields[8],
            }
        )
    return rows


def eligible(row):
    if row["kind"] != "f" or row["returns_set"] or row["variadic"]:
        return False
    if row["pronargs"] != len(row["input_types"]):
        return False
    if any(type_name.startswith("any") for type_name in row["input_types"]):
        return False
    if row["modes"] is not None:
        modes = row["modes"].strip()
        if modes.startswith("{") and modes.endswith("}"):
            modes = modes[1:-1]
        if modes:
            if any(mode.strip('"') != "i" for mode in modes.split(",")):
                return False
    return True


def key(row):
    return row["namespace"], row["name"], row["input_types"]


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--all", action="store_true", help="include inactive rows as volatility '?'")
    parser.add_argument("dsns", nargs="+", metavar="DSN")
    args = parser.parse_args()
    try:
        per_server = [probe(dsn) for dsn in args.dsns]
    except (RuntimeError, ValueError, json.JSONDecodeError) as error:
        print(error, file=sys.stderr)
        return 1

    by_key = {}
    for server_index, rows in enumerate(per_server):
        for row in rows:
            row["server"] = server_index
            by_key.setdefault(key(row), []).append(row)

    print("namespace\tname\tinput_types\tvolatility")
    for signature in sorted(by_key):
        rows = by_key[signature]
        # A key can occur once per server. Any missing/duplicate/ineligible/disagreeing answer is
        # inactive; this is deliberately not per-version classifier logic.
        active = len(rows) == len(per_server) and len(
            {row["server"] for row in rows}
        ) == len(per_server)
        active = active and all(eligible(row) for row in rows)
        active = active and len({row["volatility"] for row in rows}) == 1
        if not active and not args.all:
            continue
        volatility = rows[0]["volatility"] if active else "?"
        namespace, name, input_types = signature
        print(f"{namespace}\t{name}\t{','.join(input_types)}\t{volatility}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
