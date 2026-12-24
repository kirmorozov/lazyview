#!/usr/bin/env python3
"""Generate the rows of src/dialect/postgres_signatures.rs from pg_proc probes of several majors.

Run the read-only probe scripts/pg-proc-signatures.sql on every supported PostgreSQL major, one
output file per server, unaligned and tab-separated:

    psql -X -A -t -F "$(printf '\\t')" -v ON_ERROR_STOP=1 -f scripts/pg-proc-signatures.sql DSN > tmp/out/pg17.tsv

then print the table's rows:

    scripts/pg-proc-signatures.py tmp/out/pg17.tsv tmp/out/pg18.tsv tmp/out/pg19.tsv

A row is emitted only when the overload exists on every server, is scalar on every server and has
the same provolatile on every server. A row whose answer differs between majors is left out
(Unknown to the classifier), never turned into per-version logic.
"""

import sys


def probe(path):
    rows = {}
    with open(path, encoding="utf-8") as f:
        for line in f:
            line = line.rstrip("\n")
            if not line:
                continue
            fields = line.split("\t")
            if len(fields) != 4:
                sys.exit(f"{path}: not a pg-proc-signatures.sql row: {line!r}")
            name, types, volatility, scalar = fields
            rows[(name, types)] = (volatility, scalar == "true")
    if not rows:
        sys.exit(f"{path}: no rows")
    return rows


def main(paths):
    if not paths:
        sys.exit(__doc__)
    servers = [probe(p) for p in paths]
    for key in sorted(servers[0]):
        answers = {s.get(key) for s in servers}
        if len(answers) != 1:
            continue
        volatility, scalar = answers.pop()
        if not scalar:
            continue
        name, types = key
        args = ", ".join(f'"{t}"' for t in types.split(",") if t)
        print(f'    ("{name}", &[{args}], \'{volatility}\'),')


if __name__ == "__main__":
    main(sys.argv[1:])
