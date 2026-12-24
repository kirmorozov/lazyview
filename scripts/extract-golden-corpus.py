#!/usr/bin/env python3
"""Extract the golden plan corpus: every view definition the test suites use.

PR0 of the plan-equivalence work (design §11.1, plan §6): the golden lib test
(`src/analyzer/tests/golden_plans.rs`) recompiles the corpus for both dialect
profiles; the plans are generated, never stored, and the CI job `golden plans`
diffs the dump of the merge base with the dump of the PR head. This script is
the ONLY writer of the corpus inputs:

    corpus.tsv    one definition per line (id + the statement text,
                  tabs and newlines escaped); the lib test reads this
    catalog.tsv   the tables the definitions resolve against, parsed
                  from the suites' static CREATE TABLE literals

Usage:
    python3 scripts/extract-golden-corpus.py <output-dir>            # write the files
    python3 scripts/extract-golden-corpus.py --check <output-dir>    # fail if they differ
    python3 scripts/extract-golden-corpus.py --root TREE <output-dir>  # scan TREE, not this script's tree

The output directory is REQUIRED: the corpus is generated output, never
committed (owner 2026-12-20: "commit the generator, not its output"). CI and
scripts/golden-plans-local-diff.sh pass their own run's output dir; the lib
test reads the directory named by LAZYVIEW_GOLDEN_CORPUS_DIR.

What is extracted (static literals only; a definition built at runtime from a
format! template is listed as a `# skipped:` line, never silently dropped):

    src/catalog.rs                 every literal of `pub const VIEW_CORPUS`
    tests/cte/*.rs                 the `select` of every static `case(...)` call
                                   and `ViewSpec::new` (wrapped as the suites wrap it)
    tests/common/workload.rs       the `ViewSpec::new` inside `fn all_ecommerce_views`
                                   (the `ecommerce_views` set)
    tests/rename_invariance.rs     every `ViewSpec::new`
    tests/efficiency.rs            every `ViewSpec::new`
    tests/regressions/*.rs         every `ViewSpec::new`

CREATE TABLE literals from those files (except src/catalog.rs) build the catalog;
a table seen in several suites merges column-wise, first occurrence wins.
"""

import os
import re
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# (path, mode): mode picks which literals of the file are definitions.
SOURCES = [
    ("src/catalog.rs", "view_corpus"),
    ("tests/cte/definitions.rs", "calls"),
    ("tests/cte/defs.rs", "calls"),
    ("tests/cte/edge.rs", "calls"),
    ("tests/cte/json_keys.rs", "calls"),
    ("tests/cte/orders_schema.rs", "calls"),
    ("tests/cte/routes.rs", "calls"),
    ("tests/cte/semi_joins.rs", "calls"),
    ("tests/cte/virtuals.rs", "calls"),
    ("tests/common/workload.rs", "fn:all_ecommerce_views"),
    ("tests/rename_invariance.rs", "calls"),
    ("tests/efficiency.rs", "calls"),
    ("tests/regressions/availability.rs", "calls"),
    ("tests/regressions/builds.rs", "calls"),
    ("tests/regressions/catchup.rs", "calls"),
    ("tests/regressions/full_mode.rs", "calls"),
    ("tests/regressions/joins.rs", "calls"),
    ("tests/regressions/json.rs", "calls"),
    ("tests/regressions/lifecycle.rs", "calls"),
    ("tests/regressions/pinned.rs", "calls"),
    ("tests/regressions/short_image.rs", "calls"),
    ("tests/regressions/state.rs", "calls"),
]


# --------------------------------------------------------------------------
# Rust source scanning: comments, string literals with Rust's exact semantics
# --------------------------------------------------------------------------

class Str:
    """One Rust string literal: its value, and the offset it starts at."""

    def __init__(self, start, end, value):
        self.start = start
        self.end = end
        self.value = value


def scan(src):
    """Return (code_mask, strings): code_mask[i] is True when src[i] is code
    (not comment, not string content), strings lists every Str literal in order.

    Handles //, /* */ (nested), char literals, `"..."` with escapes and the
    leading-newline strip rule, `r"..."` / `r#"..."#` raw strings, and the
    backslash-newline line continuation.
    """
    n = len(src)
    code = [False] * n
    strings = []
    i = 0
    while i < n:
        c = src[i]
        if c == "/" and i + 1 < n and src[i + 1] == "/":
            i += 2
            while i < n and src[i] != "\n":
                i += 1
            continue
        if c == "/" and i + 1 < n and src[i + 1] == "*":
            depth = 1
            i += 2
            while i < n and depth:
                if src.startswith("/*", i):
                    depth += 1
                    i += 2
                elif src.startswith("*/", i):
                    depth -= 1
                    i += 2
                else:
                    i += 1
            continue
        if c == "'":  # char literal (only outside strings, and we are)
            j = i + 1
            if j < n and src[j] == "\\":
                j += 2
            j += 1
            if j < n and src[j] == "'":
                i = j + 1
                continue
            code[i] = True
            i += 1
            continue
        # string literals, with optional raw/byte prefixes
        m = re.match(r'(b?r?)(#*)"', src[i:])
        if m and (m.group(1) in ("", "b", "r", "br") or (m.group(1) == "r" and m.group(2))):
            prefix, hashes = m.group(1), m.group(2)
            raw = "r" in prefix
            open_at = i + len(prefix) + len(hashes)  # index of the opening "
            close = '"' + hashes
            j = open_at + 1
            value = []
            first = True
            while j < n:
                if src[j] == "\\" and not raw:
                    nxt = src[j + 1] if j + 1 < n else ""
                    if nxt == "\n":  # line continuation: skip newline + leading ws
                        j += 2
                        while j < n and src[j] in " \t\r":
                            j += 1
                        continue
                    if nxt == "u" and src.startswith("\\u{", j):
                        k = src.index("}", j)
                        value.append(chr(int(src[j + 3 : k], 16)))
                        j = k + 1
                        continue
                    un = {"n": "\n", "r": "\r", "t": "\t", "\\": "\\", '"': '"',
                          "'": "'", "0": "\0"}.get(nxt)
                    if un is not None:
                        value.append(un)
                        j += 2
                        continue
                    if nxt == "x" and j + 3 < n:
                        value.append(chr(int(src[j + 2 : j + 4], 16)))
                        j += 4
                        continue
                    value.append(nxt)
                    j += 2
                    continue
                if src.startswith(close, j):
                    break
                value.append(src[j])
                j += 1
            end = j + len(close)
            val = "".join(value)
            if first and not raw and val.startswith("\n"):
                # Rust: a newline right after the opening quote and the leading
                # whitespace of the next line are ignored.
                val = val[1:].lstrip(" \t\r\n")
            strings.append(Str(open_at, end, val))
            i = end
            continue
        code[i] = True
        i += 1
    return code, strings


def line_of(src, pos):
    return src.count("\n", 0, pos) + 1


def skip_code(code, src, i, open_ch, close_ch):
    """From the `open_ch` at src[i], return the index just past its matching
    `close_ch`, ignoring string/comment content via `code`."""
    depth = 0
    n = len(src)
    while i < n:
        c = src[i]
        if code[i]:
            if c == open_ch:
                depth += 1
            elif c == close_ch:
                depth -= 1
                if depth == 0:
                    return i + 1
        i += 1
    raise SystemExit("unbalanced %s%s at offset %d" % (open_ch, close_ch, i))


def call_args(code, src, open_at):
    """Top-level arguments of the call whose `(` is at `open_at`: a list of
    ("lit", value) or ("expr", raw)."""
    close = skip_code(code, src, open_at, "(", ")")
    body = src[open_at + 1 : close - 1]
    # re-scan the slice for structure at its own offsets
    depth = 0
    args = []
    start = 0
    i = 0
    while i < len(body):
        ch = body[i]
        if ch in "\"'":
            # consume a literal (the slice's own scanner)
            if ch == "'":
                i += 1
                if body[i] == "\\":
                    i += 1
                i += 1
                i += 1
                continue
            m = re.match(r'(b?r?)(#*)"', body[i:])
            prefix, hashes = m.group(1), m.group(2)
            close_seq = '"' + hashes
            j = i + len(m.group(0))
            while j < len(body):
                if body[j] == "\\" and "r" not in prefix:
                    j += 2
                    continue
                if body.startswith(close_seq, j):
                    j += len(close_seq)
                    break
                j += 1
            i = j
            continue
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth -= 1
        elif ch == "," and depth == 0:
            args.append(body[start:i])
            start = i + 1
        i += 1
    if body[start:].strip():
        args.append(body[start:])
    return args


def literal_at(src, arg):
    """The Rust string value of `arg` if the whole argument is one string
    literal (prefix and all), else None."""
    s = arg.strip()
    if not re.match(r'(b?r?#*)"', s):
        return None
    code_local, strs_local = scan(s)
    if strs_local and strs_local[0].start == 0 and strs_local[0].end == len(s):
        return strs_local[0].value
    return None


# --------------------------------------------------------------------------
# definitions
# --------------------------------------------------------------------------

CREATE_HEAD = re.compile(
    r"^\s*CREATE\s+(?:OR\s+REPLACE\s+)?(?:(?:ALGORITHM|DEFINER)\s*=\s*\S+\s+)*"
    r"(?:SQL\s+SECURITY\s+\w+\s+)?VIEW\s+(?:IF\s+NOT\s+EXISTS\s+)?`?([^`\s(]+)`?",
    re.I,
)


def view_name_of(def_sql, fallback):
    m = CREATE_HEAD.match(def_sql)
    return m.group(1) if m else fallback


def normalize_ws(s):
    return " ".join(s.split())


def strip_ddl_ws(s):
    # the suites pass raw literals to the server: keep the text as written
    return s


def extract_defs(rel, mode, src, code, strings, skipped):
    """Return [(view_name, definition_sql, source_line)]."""
    out = []

    def call_defs(fn_names, pick):
        for m in re.finditer(r"(?<![\w:])(" + "|".join(fn_names) + r")\s*\(", src):
            if not code[m.start(1)]:
                continue
            # restrict to the function scope when the mode names one
            if scope_end is not None and not (scope_start <= m.start(1) < scope_end):
                continue
            open_at = src.index("(", m.start(1))
            try:
                args = call_args(code, src, open_at)
            except SystemExit:
                continue
            lits = [literal_at(src, a) for a in args]
            got = pick(lits)
            if got is None:
                skipped.append((line_of(src, m.start(1)),
                                "%s(...) built at runtime (not a static literal)" % m.group(1)))
                continue
            out.append((got[0], got[1], line_of(src, m.start(1))))

    scope_start = scope_end = None
    if mode.startswith("fn:"):
        fn = mode[3:]
        m = re.search(r"(?:pub(\s+super)?\s+)?fn\s+" + fn + r"\s*\(", src)
        if not m:
            raise SystemExit("%s: fn %s() not found" % (rel, fn))
        brace = src.index("{", m.end())
        scope_start = m.start()
        scope_end = skip_code(code, src, brace, "{", "}")
        mode = "calls"

    if mode == "view_corpus":
        m = re.search(r"pub\s+const\s+VIEW_CORPUS\s*:\s*&\s*\[\s*&str\s*\]\s*=\s*&\s*\[", src)
        if not m:
            raise SystemExit("%s: VIEW_CORPUS not found" % rel)
        bracket = src.index("[", m.end() - 1)
        close = skip_code(code, src, bracket, "[", "]")
        idx = 0
        for s in strings:
            if bracket < s.start < close - 1:
                idx += 1
                name = view_name_of(s.value, "entry%d" % idx)
                out.append((name, s.value, line_of(src, s.start)))
        return out

    def pick_case(lits):
        # case(name, mode, detail, select): the 4th argument is the definition
        if len(lits) == 4 and lits[0] is not None and lits[3] is not None:
            return (lits[0], "CREATE VIEW %s AS %s" % (lits[0], lits[3]))
        return None

    def pick_spec(lits):
        # ViewSpec::new(name, Kind, select): the 1st and 3rd arguments
        if len(lits) == 3 and lits[0] is not None and lits[2] is not None:
            return (lits[0], "CREATE VIEW %s AS %s" % (lits[0], normalize_ws(lits[2])))
        return None

    call_defs(["case"], pick_case)
    call_defs(["ViewSpec::new"], pick_spec)
    return out


# --------------------------------------------------------------------------
# DDL parsing (the catalog)
# --------------------------------------------------------------------------

TABLE_CLAUSE = {"PRIMARY", "UNIQUE", "KEY", "INDEX", "FULLTEXT", "SPATIAL",
                "CONSTRAINT", "FOREIGN", "CHECK"}
TYPE_STOP = {"NOT", "NULL", "PRIMARY", "UNIQUE", "KEY", "DEFAULT", "AUTO_INCREMENT",
             "COMMENT", "AS", "GENERATED", "STORED", "VIRTUAL", "COLLATE",
             "CHARACTER", "CHARSET", "CHECK", "REFERENCES", "ON", "INVISIBLE",
             "VISIBLE", "FIRST", "AFTER", "SERIAL"}
TYPE_MORE = {"UNSIGNED", "SIGNED", "ZEROFILL"}


def split_top(s, sep=","):
    """Split on `sep` outside parentheses and single-quoted strings."""
    parts = []
    depth = 0
    in_str = False
    start = 0
    i = 0
    while i < len(s):
        c = s[i]
        if in_str:
            if c == "'":
                if i + 1 < len(s) and s[i + 1] == "'":
                    i += 2
                    continue
                in_str = False
        elif c == "'":
            in_str = True
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
        elif c == sep and depth == 0:
            parts.append(s[start:i])
            start = i + 1
        i += 1
    parts.append(s[start:])
    return [p for p in (x.strip() for x in parts) if p]


def bare(word):
    return word.strip().strip("`").strip('"')


def tokens_top(s):
    """Whitespace tokens of a column/clause definition, keeping parenthesised
    runs and quoted strings glued to their head."""
    toks = []
    i = 0
    n = len(s)
    while i < n:
        while i < n and s[i].isspace():
            i += 1
        if i >= n:
            break
        start = i
        depth = 0
        in_str = False
        while i < n:
            c = s[i]
            if in_str:
                if c == "'":
                    if i + 1 < n and s[i + 1] == "'":
                        i += 2
                        continue
                    in_str = False
            elif c == "'":
                in_str = True
            elif c == "(":
                depth += 1
            elif c == ")":
                depth -= 1
            elif depth == 0 and not in_str and s[i].isspace():
                break
            i += 1
        toks.append(s[start:i])
    return toks


def parse_fk_action(tokens, kw):
    """The action after ON <kw> in the token list (RESTRICT/NO/... default)."""
    for i, t in enumerate(tokens):
        if t.upper() == "ON" and i + 1 < len(tokens) and tokens[i + 1].upper() == kw:
            if i + 2 >= len(tokens):
                return "RESTRICT"
            act = tokens[i + 2].upper()
            if act == "NO":
                return "RESTRICT"
            if act == "SET":
                if i + 3 < len(tokens) and tokens[i + 3].upper() == "NULL":
                    return "SET NULL"
                return "RESTRICT"
            return act
    return "RESTRICT"


def parse_ddl(text, tables, seen_order):
    """One CREATE TABLE statement into the catalog dict."""
    m = re.match(
        r"^\s*CREATE\s+TABLE\s+(?:IF\s+NOT\s+EXISTS\s+)?([`\w.]+)\s*\(", text, re.I
    )
    if not m:
        if re.match(r"^\s*CREATE\s+TABLE\s.*\bLIKE\b", text, re.I):
            return  # gh-ost/pt-osc copies: internal tables, no view names them
        raise SystemExit("unparsed CREATE TABLE: %.60s" % text)
    name = bare(m.group(1).split(".")[-1])
    # find the body: from the first top-level ( to its match
    open_at = text.index("(", m.end() - 1)
    depth = 0
    in_str = False
    end = None
    i = open_at
    while i < len(text):
        c = text[i]
        if in_str:
            if c == "'":
                if i + 1 < len(text) and text[i + 1] == "'":
                    i += 2
                    continue
                in_str = False
        elif c == "'":
            in_str = True
        elif c == "(":
            depth += 1
        elif c == ")":
            depth -= 1
            if depth == 0:
                end = i
                break
        i += 1
    if end is None:
        raise SystemExit("unbalanced CREATE TABLE: %.60s" % text)
    body = text[open_at + 1 : end]

    t = tables.setdefault(
        name, {"cols": [], "col_idx": {}, "pk": None, "uq": [], "fk": []}
    )
    if name not in seen_order:
        seen_order.append(name)

    pk_inline = []
    pks = []  # collected from PRIMARY KEY clauses and inline, in order
    uq = []
    fk = []

    for item in split_top(body):
        toks = tokens_top(item)
        head = toks[0].upper().strip("`")
        if head in TABLE_CLAUSE:
            up = [t.upper() for t in toks]
            if head == "PRIMARY":
                k = up.index("KEY")
                for c in split_top(toks[k + 1].strip("()")):
                    pks.append(bare(c))
            elif head == "UNIQUE" or (head == "CONSTRAINT" and "UNIQUE" in up):
                idx = next((j for j, t in enumerate(up) if t == "UNIQUE"), None)
                cols_tok = toks[idx + 1]
                if cols_tok.upper() == "KEY" or cols_tok.upper() == "INDEX":
                    cols_tok = toks[idx + 2]
                for c in split_top(cols_tok.strip("()")):
                    uq.append([bare(c)])
            elif head == "CONSTRAINT" and "FOREIGN" in up:
                j = up.index("FOREIGN")
                k = up.index("KEY", j)
                child = [bare(c) for c in split_top(toks[k + 1].strip("()"))]
                r = up.index("REFERENCES", k)
                parent = bare(toks[r + 1].split(".")[-1])
                parent_cols = [bare(c) for c in split_top(toks[r + 2].strip("()"))]
                del_a = parse_fk_action(toks, "DELETE")
                upd_a = parse_fk_action(toks, "UPDATE")
                fk.append((parent, child, parent_cols, del_a, upd_a))
            # KEY / INDEX / FULLTEXT / CHECK: no plan-time metadata here
            continue

        col = bare(toks[0])
        ttype_i = 1
        if len(toks) < 2:
            raise SystemExit("column without a type: %.60s" % item)
        ttok = [toks[ttype_i]]
        while ttype_i + 1 < len(toks) and toks[ttype_i + 1].upper() in TYPE_MORE:
            ttype_i += 1
            ttok.append(toks[ttype_i])
        column_type = " ".join(ttok).lower()
        data_type = ttok[0].split("(")[0].lower()
        nullable = True
        charset = None
        collation = None
        rest = toks[ttype_i + 1 :]
        up = [t.upper() for t in rest]
        if "NOT" in up and up.index("NOT") + 1 < len(up) and up[up.index("NOT") + 1] == "NULL":
            nullable = False
        for j, u in enumerate(up):
            if u == "CHARACTER" and j + 2 < len(up) and up[j + 1] == "SET":
                charset = rest[j + 2].lower()
            elif u == "CHARSET" and j + 1 < len(rest):
                charset = rest[j + 1].lower().split("=")[-1]
            elif u == "COLLATE" and j + 1 < len(rest):
                collation = rest[j + 1].lower()
        if "PRIMARY" in up and "KEY" in up:
            pk_inline.append(col)
            nullable = False
        if col not in t["col_idx"]:
            t["col_idx"][col] = len(t["cols"])
            t["cols"].append({
                "name": col,
                "data_type": data_type,
                "column_type": column_type,
                "nullable": nullable,
                "charset": charset,
                "collation": collation,
            })
    if t["pk"] is None:
        keys = pks if pks else pk_inline
        if keys:
            t["pk"] = keys
    if not t["uq"] and uq:
        t["uq"] = uq
    if not t["fk"] and fk:
        t["fk"] = fk


# --------------------------------------------------------------------------
# main
# --------------------------------------------------------------------------

def build(root=ROOT):
    corpus_lines = []
    catalog_lines = []
    skipped = []
    tables = {}
    seen_order = []
    n_defs = 0

    for rel, mode in SOURCES:
        path = os.path.join(root, rel)
        with open(path, "r", encoding="utf-8") as f:
            src = f.read()
        code, strings = scan(src)
        file_skips = []
        defs = extract_defs(rel, mode, src, code, strings, file_skips)
        for line, fn in file_skips:
            skipped.append((rel, line, fn))
        ids_used = {}
        for name, def_sql, line in defs:
            base = "%s:%d#%s" % (rel, line, name)
            cnt = ids_used.get(base, 0) + 1
            ids_used[base] = cnt
            ident = base if cnt == 1 else "%s~%d" % (base, cnt)
            esc = def_sql.replace("\\", "\\\\").replace("\t", "\\t").replace("\n", "\\n").replace("\r", "\\r")
            corpus_lines.append("def\t%s\t%s" % (ident, esc))
            n_defs += 1
        if mode == "view_corpus":
            continue
        for s in strings:
            if not re.match(r"^\s*CREATE\s+TABLE\s", s.value, re.I):
                continue
            # format!-built DDL of the `CREATE TABLE {s}.name (...)` shape is static
            # once its schema-prefix placeholder is dropped; anything with a
            # remaining placeholder is dynamic and only noted.
            val = re.sub(r"\{\s*\w+\s*\}\s*\.\s*", "", s.value, count=1)
            if "{" in val:
                skipped.append((rel, line_of(src, s.start), "dynamic DDL (format! template)"))
                continue
            parse_ddl(val, tables, seen_order)

    for name in seen_order:
        t = tables[name]
        pk = t["pk"] or []
        for i, c in enumerate(t["cols"]):
            pk_ord = str(pk.index(c["name"])) if c["name"] in pk else "-"
            catalog_lines.append("\t".join([
                "col", name, pk_ord, c["name"], c["data_type"], c["column_type"],
                "1" if c["nullable"] else "0",
                c["charset"] or "-", c["collation"] or "-",
            ]))
        for cols in t["uq"]:
            cols = [c for c in cols if c in t["col_idx"]]
            if not cols or any(not t["cols"][t["col_idx"][c]]["nullable"] for c in cols):
                continue  # unique_keys are UNIQUE indexes over NOT NULL columns only
            catalog_lines.append("\t".join(["uq", name, ",".join(cols)]))
        for parent, child_cols, parent_cols, del_a, upd_a in t["fk"]:
            if "CASCADE" not in (del_a, upd_a) and "SET NULL" not in (del_a, upd_a):
                continue  # TableInfo::cascades keeps the actions that change rows
            if any(c not in t["col_idx"] for c in child_cols):
                continue
            catalog_lines.append("\t".join(
                ["fk", name, parent, ",".join(child_cols), ",".join(parent_cols),
                 del_a, upd_a]))

    header_c = [
        "# generated by scripts/extract-golden-corpus.py; do not edit by hand",
        "# regenerate: python3 scripts/extract-golden-corpus.py; CI diffs a fresh"
        " extraction with --check",
        "# one definition per line: def<TAB>id<TAB>statement (\\\\t, \\\\n, \\\\r escaped)",
    ]
    header_k = [
        "# generated by scripts/extract-golden-corpus.py; do not edit by hand",
        "# the tables the corpus resolves against, from the suites' static DDL",
        "# col<TAB>table<TAB>pk_ord<TAB>col<TAB>data_type<TAB>column_type<TAB>nullable<TAB>charset<TAB>collation",
        "# uq<TAB>table<TAB>cols        fk<TAB>child<TAB>parent<TAB>childcols<TAB>parentcols<TAB>on_delete<TAB>on_update",
    ]
    for rel, line, text in skipped:
        header_c.append("# skipped: %s:%d %s" % (rel, line, text))
    corpus = "\n".join(header_c + corpus_lines) + "\n"
    catalog = "\n".join(header_k + catalog_lines) + "\n"
    return corpus, catalog, n_defs, len(skipped)


def main():
    args = []
    root = ROOT
    check = False
    argv = sys.argv[1:]
    i = 0
    while i < len(argv):
        arg = argv[i]
        if arg == "--check":
            check = True
        elif arg == "--root":
            i += 1
            if i >= len(argv):
                sys.stderr.write("extract-golden-corpus.py: --root needs a tree directory\n")
                sys.exit(2)
            root = os.path.abspath(argv[i])
        else:
            args.append(arg)
        i += 1
    if len(args) != 1:
        sys.stderr.write(
            "usage: extract-golden-corpus.py [--check] [--root TREE] <output-dir>\n"
            "  <output-dir> is REQUIRED: the corpus is generated output, never committed.\n"
            "  CI and scripts/golden-plans-local-diff.sh pass their own run's output dir.\n")
        sys.exit(2)
    out_dir = args[0]
    corpus, catalog, n_defs, n_skips = build(root)
    paths = {
        os.path.join(out_dir, "corpus.tsv"): corpus,
        os.path.join(out_dir, "catalog.tsv"): catalog,
    }
    os.makedirs(out_dir, exist_ok=True)
    bad = []
    for path, want in paths.items():
        have = ""
        if os.path.exists(path):
            with open(path, "r", encoding="utf-8") as f:
                have = f.read()
        if check:
            if have != want:
                bad.append(path)
        else:
            with open(path, "w", encoding="utf-8") as f:
                f.write(want)
    if bad:
        sys.stderr.write(
            "the golden corpus is not current: %s differ from a fresh extraction\n"
            "(run python3 scripts/extract-golden-corpus.py <output-dir> to regenerate)\n"
            % ", ".join(bad))
        sys.exit(1)
    print("definitions: %d, skipped dynamic sites: %d%s"
          % (n_defs, n_skips, " (check)" if check else " (written to %s)" % out_dir))


if __name__ == "__main__":
    main()
