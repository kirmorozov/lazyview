# Query analyzer: design

Status: phases A and B are done and wired for ordinary SELECT plans (`analyze::plan` delegates to
`analyzer::plan`; the old planner body is the block planner `analyze::plan_block`). A plain top-level
`UNION ALL` chain now uses branch plans (`plan_engine` enables them and `src/engine/union.rs`
maintains them). JSON columns are plain group keys since the engine's typed unit filters and
JSON-aware comparison. Internal views are **shelved by owner decision** (their design made every
refresh of the parent wait on one more MV — a second hop per event, §4). `UNION ALL` is supported
as a plain top-level branch plan (an individual deterministic branch may itself be Full); referenced nested or
otherwise unsplittable shapes and the other set operations remain Full with a reason naming the
construct (§3.3). Owner rule: **a view is maintained incrementally unless it is mathematically
impossible to trace a source change to the output rows it affects.** Every Full fallback names the
construct and states why no trace exists. The owner's hot-path rule is that **the hot path (binlog
event → view refresh) does the minimal necessary work, ideally close to O(1) per event** — it is NOT
"nothing may add work to the hot path": a construct that needs per-event work is admissible when
that work is the minimum and near O(1).

## 1. Tracing model

The executor keeps an MV partitioned into *units*. A refresh recomputes the rows of a set of units
from the current source state (one unit-filtered query) and writes the diff. Correctness = **delta
coverage**: for every source change, every unit whose rows differ between the old and the new
state is refreshed after the new state is visible. A change `(before, after)` of an alias is
traced to units by one of:

| trace | before side | after side |
|---|---|---|
| **direct unit** | the unit is (equal to) a column of the row: read it from the binlog image | same |
| **lineage** | `SELECT DISTINCT <unit> FROM mv WHERE (_lv_a<i>_pk…) IN (…)`: MV rows derived from that source row | forward query restricted by the row's key on the current state |
| **partial unit** | the row equals some unit expressions (`ViewPlan.partial`, same equality classes as direct units): every unit with those values is refreshed, the unit filter constraining only them on the source and the MV side (`UnitChunk::Partial`, MV index `_lv_p<k>`) | same |
| **forward key query** | current state is enough when the traced attribute belongs to the outer row (semi/anti-joins, §3.4) | same |
| **all units** | the change can affect every output row (cross join, global predicate) | same |

Lineage columns (hidden, INVISIBLE, indexed `KEY _lv_a<i>`) carry the row key of each
lookup-resolved alias, `_lv_a<i>_pk<j>`, after the hidden unit columns `_lv_u<k>` (shape shipped
by engine worker A: `ViewPlan.lineage: Vec<LineageKey { alias, cols, exprs }>`). The row key is the
primary key or a `UNIQUE NOT NULL` key; an alias without one uses the whole row when its values
compare exactly. A plain top-level `UNION ALL` layout instead has `_lv_branch` and branch-scoped
hidden `_lv_b<branch>_u<i>` / `_lv_b<branch>_a<alias>_pk<j>` columns. Lineage of NULL-extended rows
is NULL for the missing side (filters must be NULL-safe: a NULL component matches as an `IS NULL`
literal, never as a prepared `<=> ?` bound to NULL, which MySQL-family servers run on a NULLable
UNIQUE index as a one-row lookup). Lineage is by key, so it survives intermediate updates inside a
batch, PK changes (old and new keys are both traced) and duplicates (one lineage value, many MV rows,
refreshed as one unit). The overview's access plan reports `direct` / `partial` / `lineage` / `hop` /
`untraced` / `whole` per occurrence.

Before any trace, a side of the change is dropped when it fails one of the alias's **constant
filters** (`ViewPlan.alias_filters`, `analyze::const_filters`): conjuncts `col = lit`, `lit = col`,
`col <=> lit`, `col IN (lit, …)` over one integer column of that alias (signed / unsigned,
not VIRTUAL; integer literals only), taken from a WHERE or inner-join ON conjunct over it alone
(wherever it is written: the flat FROM filters an inner join's ON like the WHERE) or from its own
LEFT JOIN condition, and carried to every column equal to a filtered one on the alias's rows
(the equality classes of direct units). Each is NULL-rejecting, so a failing row is never the
alias's row in any output row (its own LEFT JOIN condition does not match it; the WHERE / inner
ON drops every row holding it and the NULL-extended row it could displace); the binlog value is
the integer itself, so the test is exact. A change failing on both sides is skipped for that
alias, on one side it is the insert / delete of the other side. A table joined once per key
value then gives images only to the aliases of the changed row's key.

## 2. Architecture

```
ParsedDef ─build─► IR ─normalize─► IR' ─classify─► Strategy tree ─lower─► Outcome
                (scopes, names)  (rewrites)      (per subtree)        ViewPlan(s), branch plans,
                                                                       or internal views
```

* `src/analyzer/ir.rs` — logical plan with resolved names: `Rel = Block(Box<Block>) | Opaque { why }`.
  A `Block` keeps a sqlparser `Select` and the canonical pipeline metadata
  `Join(kind, cond)* → Filter → Aggregate → Having → Window → Distinct → Order/Limit → Project`;
  every FROM item has a block-unique alias, a position, an origin (`table`, `cte <name>`, `derived`)
  and a `Source` (`Table(TableRef, Arc<TableInfo>)` or `Derived(Rel)`). Outputs keep `(name, expr,
  original)`; expressions stay sqlparser `Expr`s and column references are resolved through a scope
  chain. Set operations, recursive CTEs, VALUES and other relations the normalizer cannot inspect
  are `Opaque` with a reason.
* `build.rs` — name resolution exactly as MySQL/MariaDB do it: a WITH clause opens a scope for
  its later CTEs and its body (a non-recursive CTE is *not* visible in its own body, so
  `WITH orders AS (SELECT … FROM orders)` reads the base table); qualified names never hit CTEs;
  derived tables see only outer CTEs; GROUP BY/HAVING resolve FROM columns before select
  aliases, ORDER BY the reverse; unreferenced CTEs are ignored (never evaluated by the server).
* `normalize.rs` — semantics-preserving rewrites, each with a precondition that yields a precise
  reason when it does not apply: CTE inlining (one copy per reference), derived-table merging,
  merge-up of a sole aggregated item, pull-up through key-preserving joins, DISTINCT→GROUP BY,
  semi-join→join or semi-join alias (markers), scalar subquery→LEFT JOIN, ORDER BY drop,
  wildcard expansion. Predicate pushdown falls out of merging (outer predicates land in the flat
  WHERE); for merge-up, group-key-only conjuncts go to WHERE, the rest to HAVING.
* `joins.rs` (a leading RIGHT→LEFT, STRAIGHT_JOIN, NATURAL→USING with common columns, nested inner
  joins flattened), `scope.rs`
  (WITH scoping, `referenced_tables`), `names.rs` (§5), `source.rs` (spans into the text as
  written), `internal.rs` (§4), `union.rs` (branch plans), `ast.rs` (helpers).
* `lower.rs` — renders a flat block back to a sqlparser `Select` + synthetic `ParsedDef` and hands
  it to the **block planner** `analyze::plan_block` (units, equality classes, null-side rules,
  lineage, cascades, unit reduction by FDs, windows, top-N), then attaches semi-join aliases.
  There is exactly one implementation of those rules, so a merged CTE is planned *identically*
  to its hand-inlined form. Full plans for an ordinary definition are built from the user's
  statement as written (`full_select`, watched tables from the scoped resolution, subquery tables
  included); a UNION ALL full branch is planned from that branch's SELECT with its output names
  applied.

**Per-family scoping** (`src/dialect/mod.rs`'s `Scoping`, read once per plan through
`dialect::scoping(family)`). What a server allows where a name may be resolved is the family's
answer, not MySQL's: the bundle carries `group_by_output_alias`, `having_output_alias`,
`functional_dependency_on_pk`, `lateral`, `distinct_on`; `string_agg` is off on both families, while
`jsonb_units` is off on MySQL and on for PostgreSQL (PR S4e). Every flag follows the rule
`dialect::postgres::NONDETERMINISTIC` states for the vocabularies: it says what is *safe* to
assume, so an off flag is conservative in one direction only — it refuses a construct the server
would run, or leaves a name exactly as the server reads it; it never plans a view the server would
answer differently. Accepting a refused construct later is the flip of its flag there and nothing
else, which is why each refusal is keyed on its own flag instead of written at the call site.
Four rules ask the bundle (#57 S4d):

* the two output-alias clauses, which `normalize.rs`'s `resolve_aliases` / `output_alias` ask one
  flag each: MySQL resolves a select-list alias in `GROUP BY` *and* in `HAVING`, PostgreSQL in
  `GROUP BY` only, so one flag for both clauses would be wrong on one of the two families; off
  leaves the name exactly as written and treats it as the plain FROM-column reference the server
  sees there, which for `HAVING <alias>` on PostgreSQL is the server's `42703 undefined_column`.
* the `GROUP BY` functional-dependency merge (`normalize.rs`'s `determined_outputs`, behind
  `functional_dependency_on_pk`; the boundary of what it trusts is §9's key row).
* `LATERAL`, refused by `build.rs`'s `lateral_refusal` on both families even though the servers run
  it (MySQL from 8.0.14, as §3's row says; PostgreSQL as always), so the refusal is lazyview's v1
  choice and waits for phase D's per-outer-row units (§3, §8).
* `SELECT DISTINCT ON (…)`, refused by the PostgreSQL parse profile
  `dialect::postgres::tokenize_view` — a construct that server runs too, so as with `LATERAL` the
  refusal is lazyview's own and not the server's limit (the live legs named below run both of them,
  which is how that is known).

A definition carries the server family whose SQL it is (`ParsedDef::family`), and its plan carries
the same one (`ViewPlan::family`). The production `parse_definition` entry point gives definitions
the MySQL family; a `postgres://` source is not user-facing on main (it is development/test-hook
only). So the PostgreSQL answers are exercised through family-aware test entry points that set the
family of a parsed definition (`plan_for`, [`src/analyzer/tests.rs`](../src/analyzer/tests.rs)):
the lib tests of `src/analyzer/tests/group_scope.rs` prove both directions of each rule by asking
with the other family's bundle and pin `Scoping::MYSQL` byte for byte (a MySQL-family plan is what
those answers have always produced, so a change to that bundle is a MySQL plan change with its own
guard), and the live legs of `src/pgsrc/group_scope.rs` measure the PostgreSQL answers on pg17,
pg18 and pg19 (CI's `integration-pgsrc` leg "GROUP BY scoping live SQL leg",
`scripts/pgsrc-legs.d/20-group-scope-live-sql.sh`).

Contract: `analyzer::analyze(def, schema, tables, opts) -> Outcome` with `Outcome::Plan`,
`Outcome::NeedsInternal(Vec<InternalView>)` or `Outcome::Branches`. `analyzer::plan()` uses the
default options with internal views and branch plans disabled, so those unsupported shapes become
Full plans with their reasons (internal views are shelved, §4; nested branch plans end in
`(needs branch plans)`). The engine-facing `analyze::plan` calls `plan_engine`: ordinary definitions
delegate to `analyzer::plan`, while a top-level set operation enables `branch_plans` and wraps
`Outcome::Branches` in a synthetic `ViewPlan`. Internal views remain disabled.
`ViewPlan` stays the executor contract. For an ordinary incremental view, `query` holds the flat
SELECT as a tree, `units` the unit expressions, `lookup_where` the WHERE of weak lookups, and `semis`
the semi-/anti-join subqueries; a synthetic UNION plan additionally carries its branch plans.
`ViewPlan.unique_proof` is a separate `QueryProof` over visible output positions, copied to
`Layout.unique_proof`; it is not `unit_unique` or the join/lineage `rows_identified` answer.
`src/analyze/follow.rs` derives the row, key and changed-row lookup statements from the plan's trees.
`src/dialect/text.rs` turns those trees into templates when the plan or its column-type-dependent
layout is finished; a refresh fills key filters and changed rows.

## 3. Taxonomy

### 3.1 CTEs and derived tables (merge family — no executor change)

| class | strategy | correctness |
|---|---|---|
| single-reference SPJ CTE / derived table (filter, projection, rename, inner/comma joins) | **merge**: inner FROM joins the outer FROM (aliases renamed on collision, `t__o`), inner WHERE into the outer WHERE (first/comma item) or the join's ON, outer refs replaced by the (parenthesized, fully qualified) inner expressions | σ/π/⋈ commute under bag semantics; no DISTINCT, aggregate, window, LIMIT or non-determinism inside |
| CTE referenced 2–3× (self-joins, different filters) | merge **per reference** (fresh aliases each) | a deterministic CTE denotes one bag; each reference is an independent copy |
| column lists `WITH t(a,b)`, `(…) AS d(a,b)` | rename positionally, then merge; count mismatch is an error (as on the server) | renaming only |
| chained CTEs | DAG in textual order (MySQL/MariaDB allow only earlier references), inlined bottom-up | composition of merges |
| nested WITH in derived tables / subqueries / CTE bodies | lexical scopes, merged inside-out | scoping only |
| CTE name shadowing a table | resolved lexically (see build) | scoping only |
| derived/CTE on the preserved side of LEFT JOIN | merge, inner WHERE stays in WHERE | σ on the preserved side commutes with ⟕ |
| single-table derived/CTE on the NULL side | merge, inner WHERE into the ON; outputs that are not NULL-propagating become `IF(alias.pk IS NULL, NULL, e)`. NULL-propagating = columns, literals, strict operators and the strict builtins of `analyze::NULL_STRICT` (an allow-list: `CHAR`, `CHARSET`, `COERCIBILITY`, `NVL2`, `DECODE_ORACLE`, `IF`/`COALESCE`, aggregates, `CASE`, `<=>`, AND/OR and every unlisted function have a value for NULL and are guarded; A2) | `L ⟕c σq R = L ⟕(c∧q) R`; a NULL-extended row has NULL pk, a real one never |
| multi-table derived on the NULL side | Full ``derived table `d` joins several tables on the NULL side of a LEFT JOIN``; would need an **internal view** (SPJ, lineage) joined as one table (shelved, §4) | `L ⟕ (R1⋈R2) ≠ (L⟕R1)⟕R2` (partial matches), so it cannot be flattened |
| ORDER BY without LIMIT inside | dropped | no effect on the bag |
| aggregated / DISTINCT CTE as the only FROM item of a filter/project block | **merge-up**: one Grouped/Global block; outer predicates on group keys → WHERE, others → HAVING | `σp(γG(Q)) = γG(σp Q)` for `p` over G; `π` over aggregates is HAVING/projection |
| aggregated / DISTINCT CTE joined on the other tables' keys | **pull-up**: one grouped block over the CTE's tables joined to the others, grouped by the CTE's keys plus the other tables' used columns; aggregate conditions → HAVING | each group joins ≤ 1 row per table (its whole PK equals group keys or bound columns, same type family, no TIMESTAMP), the same row for every base row of the group (Yan & Larson) |
| aggregated / DISTINCT CTE joined otherwise | Full ``GROUP BY in CTE `t` joined to other tables``; would need an **internal grouped view** `_lv_int_<h>` (key = GROUP BY columns, unique) + outer as a chained view; joins on the key give direct units (shelved, §4) | the internal view is exact; the outer is a view over a table |
| LATERAL derived table (MySQL ≥ 8.0.14) | Full `LATERAL derived table …` today; phase D would use per-outer-row units (unit = outer key) | — |

### 3.2 Block shapes

| class | strategy | units / lineage | why it is exact |
|---|---|---|---|
| DISTINCT | GROUP BY all output columns; if the tuple contains a source key that determines it (anchor PK, key-preserving joins) the unit is reduced to that key (FD); DISTINCT over a global aggregate or over a full GROUP BY key is dropped | unit = tuple or key; presence = group non-empty | DISTINCT and GROUP BY use the same equality (NULL = NULL, collation-aware); with ci collations the representative of equal values is server-chosen in both |
| GROUP BY with ≥ 2 lookup-resolved aliases, a NULL-side group key, or an inexact group key | ≥ 2 lookup aliases: incremental (the engine's remembered before-images); NULL-side key: Full `group key on the NULL side of a LEFT JOIN`; inexact key: Full with its reason. Exact for all three would need a **tuple-lineage internal view** `J = π(group exprs, agg args, lineage) σ FROM` + the grouped view over `J` (shelved, §4) | V's only alias is J; J's binlog rows carry the group key → direct units; J traces its aliases by lineage | γ over the materialized join equals γ over the join; J is maintained like any SPJ view |
| COUNT(DISTINCT), GROUP_CONCAT(… ORDER BY), HAVING over aggregates | already per group | group key | a refresh recomputes whole groups |
| plain top-level UNION ALL chain | **branch plan** (wired on main): each branch is planned separately; rows tagged `_lv_branch`; one source row may feed several branches (all traced). An individual deterministic branch may itself be Full and is refreshed as that branch | (branch, branch unit); per-branch lineage | ⊎ is per-branch; refreshing (b, u) rewrites exactly branch b's rows of u; multiplicities exact. A referenced `UNION ALL` in a CTE/derived table or another shape the top-level planner cannot split stays Full with its reason |
| UNION / mixed | Full (construct name), except the plain top-level UNION ALL chain above. MySQL precedence: a DISTINCT union absorbs every branch to its left → `DISTINCT(A⊎…⊎C) ⊎ D`; the DISTINCT part would need an internal UNION ALL view + grouped view over it (shelved, §4) | tuple | UNION = δ(⊎) |
| INTERSECT / EXCEPT (8.0.31+, MariaDB) | Full (construct name); would need an internal UNION ALL view with branch counts + grouped view (`HAVING SUM(b=1)>0 AND SUM(b=2)>0` / `=0`) (shelved, §4) | tuple | set semantics by counting |
| IN / EXISTS with a unique subquery key (its PK, key-preserving join) | **semi-join → inner join**, merged, when every key column equals an outer column of the same type family (for strings the same charset and collation; no TIMESTAMP on either side, G4) or, for an integer key, an integer expression (G1); otherwise a semi-join alias | normal alias | ⋉ = ⋈ when each outer row matches ≤ 1 inner row; IN's NULL logic ≡ `=`. A string key against a number (`'1'`, `'01'`, `'1.0'` all equal 1) or under a weaker `COLLATE` matches several key rows; so does a TIMESTAMP key under a time zone with DST (two instants of the fall-back hour show one local time) |
| IN / EXISTS / NOT EXISTS whose correlation equals the unit | **semi-join alias**: predicate kept in the refresh, subquery table traced by direct units | unit | the predicate of unit u reads only subquery rows with key u |
| IN / EXISTS / NOT EXISTS / NOT IN over an inner join of tables (L4) | **semi-join aliases, one per table** of the subquery: its ON conditions become conjuncts of its WHERE; a table whose correlation equals the unit is traced by direct units, the others by lookups whose EXISTS template names the subquery's other tables (`analyze::semi_table_marker`): a lookup that substitutes several of them (the engine's combinations of plain aliases) evaluates *one* subquery over all their rows. The subquery's aliases are renamed away from the block's final aliases (`o` → `o__m1`) before the outer expressions are filled in, so a merged derived table's inner alias or a qualified outer column is never captured (F3). Outer joins, LIMIT, aggregates, windows and derived tables inside stay subqueries with a reason naming the construct | direct / lookup | a change of one table's row changes `P` only for outer rows related to it through the other tables; with one changed table their current state is exact (a changed partner is traced by its own images), with several the joint substitution sees the old combinations |
| other IN / EXISTS with equality correlation `k = x` | **semi-join alias traced by forward lookups**: the changed rows of S substituted into `EXISTS (SELECT 1 FROM S WHERE p AND k = x)` over the view's FROM and WHERE (without the subquery predicates) give the affected units | lookup | as for NOT EXISTS below: P changes only for outer rows with x = k of the old or new row; an outer row that changed itself is traced by its own images |
| other NOT EXISTS with equality correlation `k = x` | semi-join alias traced by a **forward key query** `… WHERE <outer WHERE without it> AND x IN (k values)` (phase B) | outer units with x = k | the old relevance of a subquery row depends only on outer rows with x = k now or before; those that changed are traced by their own images |
| correlated scalar subquery `(SELECT e FROM s WHERE s.pk = x …)`, the key bound as for semi-joins (G1) | **LEFT JOIN** `s ON s.pk = x …`, value `e` (guarded `IF(s.pk IS NULL, NULL, e)` unless `e` is NULL-propagating over at least one column of `s`; a value over outer columns or constants alone keeps its value in the NULL-extended row and is always guarded, A6) | normal alias | ≤ 1 row matches; no row gives NULL in both forms |
| NOT IN | as NOT EXISTS, plus units with `x IS NULL` on any change and **all units** when a NULL k enters/leaves. The refresh SELECT carries its exact filter form `NOT EXISTS (K) OR (x IS NOT NULL AND NOT EXISTS (K, k = x) AND NOT EXISTS (K, k IS NULL))` instead of `NOT IN` (F5: MariaDB 10.11 / 13.0 re-use a stale NOT IN result when a prepared statement is re-executed after K flips between empty and non-empty). A NOT IN subquery in the ORDER BY of a top-N view (not a filter context) is Full | — | `x NOT IN K` is TRUE iff K = ∅ or (x, K have no NULL and x ∉ K) |
| uncorrelated EXISTS / scalar subquery in WHERE | all units on a change of the subquery's tables | — | the predicate is one value for all rows |
| window functions with PARTITION BY | **partitioned units**: unit = the PARTITION BY columns common to all windows (named windows resolved), reduced by keys like GROUP BY (a member the rest of the key determines adds nothing to the unit), not unique; filter before windowing keeps whole partitions | partition key; per-alias lineage (rows are 1:1 with source tuples) | window values of a partition depend only on its rows |
| window without PARTITION BY | one unit (Global), **bounded recompute** (one query, diff; no swap) | — | the result is one partition |
| named windows `… OVER w … WINDOW w AS (…)` | resolved like inline windows (partition from the named spec, also through `OVER (w ORDER BY …)`); the WINDOW clause stays in the plan's SELECT | as above | syntax |
| top-N `ORDER BY … LIMIT n` over a plain SELECT (a set operation stays Full) | **bounded recompute**; the ORDER BY columns (plain, in expressions, aggregate inputs, of joined aliases) are read columns even when not projected, so an UPDATE of one reaches the recompute (L1): one unit (Global), the refresh query keeps `ORDER BY … LIMIT` (`order_limit_sql`). The ORDER BY goes through derived-table / CTE merges like the projection (L5). A subquery in it is traced: each table it reads becomes a recompute alias with the columns it names; the view's columns it correlates on are read columns (ORDER BY without LIMIT decides nothing and is not traced). Phase D: an internal `top-(n+B)` buffer view, changes ranked strictly below its last key skipped | one unit | the refresh recomputes the whole top-n; with ties at the boundary the definition itself picks rows arbitrarily (tests use a total ORDER BY) |
| filter on a window result (top-N per partition) | Full ``… with a window function``; would need the window block as an internal partitioned view + outer filter as chained view (unit = partition key) (shelved, §4) | partition key | composition |
| RIGHT JOIN at the start, STRAIGHT_JOIN, NATURAL JOIN, parenthesized inner joins | rewritten to LEFT JOIN / JOIN / USING (common columns) / one chain | normal | syntax; inner joins associate |
| `SELECT *` over USING / NATURAL joins of base tables (A4) | `*` expanded as the server does before any rewrite (`analyze::expand_star_over_using`): per join, the shared columns once, first, then the left side's remaining columns, then the right table's; a RIGHT JOIN is the mirrored LEFT JOIN (shared columns and the rest of the right table first); applied along the chain | normal | the servers define `*` exactly so (`COALESCE` of the shared columns equals the preserved side's value) |
| LEFT JOIN with WHERE keeping NULL-extended rows (`IS NULL`, `COALESCE`, `OR`) | lookups of the NULL-side alias drop the conjuncts that are not NULL-rejecting on it (superset), refresh re-evaluates them | normal | dropping conjuncts can only add units |
| child of a cascading / SET NULL foreign key (`CascadeRoute`) | **unit route** when the child's unit columns are the FK columns (units from the parent's image); otherwise **traced** when the view reads the parent through a unit or lineage alias `x` and every alias `y` of the child is joined so that *y's row present ⇒ x holds its parent*: the key equality follows from the WHERE / inner-join equalities plus y's own LEFT JOIN condition, or x is on the NULL side with a join condition that is exactly the FK equality (the constraint guarantees the match). A NULL-side parent with any further conjunct (`… AND p.active = 1`, A1), a parent joined through a third alias, or a weak (NULL-kept) parent alias keeps child rows without parent lineage: **rebuild route** with `CascadeRoute.untraced` naming the conjunct. The parent alias may also be a partial-unit alias (its own change refreshes every unit holding it). Otherwise the route is **derived** when every alias of the child is bounded by the parent's row (`cascade_derivations`): partial unit keys from the parent's key where the alias's partial unit is the FK, or a pin: the alias's constant filters on a single-column FK, where a parent key outside the pinned values reaches nothing and a pinned one finds its units through a hidden presence column of the MV (`ViewPlan::presence`: `COUNT(CASE WHEN fk = v THEN 1 END)` per group, or the FK value per select/join row; the old key by an MV lookup, a key update's new key by a source key query). A pin is exact only where the alias's rows cannot keep a unit out of the MV (no HAVING, or inner-joined and pinned to one value; select/join: no NULL-kept WHERE), else the route stays untraced. Derived routes never rebuild (only a parent image lacking columns does, with a warning). Whatever the route, when every alias of the child pins a single-column FK and the cascade continues into no untraced level, `CascadeRoute::reach` holds the pinned values: a parent key outside them (old key, and the new key of a CASCADE update; SET NULL leaves NULL) is no alias's row's FK, so the parent row is skipped; an untraced route's reason names the keys that still rebuild. Every route still untraced after that gets a **cascade map** (`CascadeRoute::map`, `MapPlan`; the kept rows live in the in-memory cascade cache, `src/cascade.rs`) when the child table has a primary or NOT NULL unique key and the foreign key is compared by equality: the child's key (its primary key, else its shortest NOT NULL unique key), its FK columns and the stored columns its routes take values from (images, units, partial units, filter columns, the columns of the cascades out of the child, the FK columns of the cascades into it), kept for the rows its aliases' filters keep; seeded from the source at the build and at the startup, kept current from the child's own row events (changes logged while a build seeds are replayed in binlog order when the seed is installed). A parent delete or key update takes the rows under the old key and replays them through every route of the child table (`accumulate::replay`), chains level by level, as the change the storage engine made: no rebuild; a route replayed from before the startup seed counts `cascade_gaps` and warns at most once a minute (no recovery, the rows heal on their next change). Not for a child without such a key, or with a foreign key compared by collation or type conversion: those routes stay rebuild routes, the reason says why. Unit, traced and derived routes all need every further cascade out of the child (chains) to be joined that way; a cycle (self-referential key, A3; mutual keys) is never traced. A semi-join subquery table that is such a child gets routes too (C3): a unit route where the subquery is correlated on the unit through the FK columns (`EXISTS (SELECT 1 FROM kids k WHERE k.par_id = p.id …)`), else the view is Full ``EXISTS subquery over `kids`: the units a cascade from `pars` changes are not known`` (no rebuild route for an incremental view) | parent's own route / partial keys / rebuild, or the kept child rows of a cascade map | a storage-engine cascaded child row has no binlog event and sits only in rows found through its parent; a SQL-layer cascade can log the child rows instead (a mapped route keeps the child's rows in the cascade cache and replays them as the storage engine's changes) |
| table without PK as anchor | **value units**: unit = its referenced columns (exact kinds), duplicates counted by the refresh | whole-row lineage in `_lv_a<i>_pk<j>` when every value compares exactly | equal rows are interchangeable; the refresh rewrites the multiset |
| SQL view as a source | Full ``reads SQL view `v` ``: lazyview watches the expanded base tables and rebuilds; inlining `VIEW_DEFINITION` remains phase D | base tables | a SQL view has no binlog rows of its own, so its base tables are the traceable sources |
| BIT unit keys | plain units (BIT values compare exactly through typed placeholders) | unit | measured on all six servers (`edge_bit_group`) |
| JSON unit keys | a JSON **column** is a plain unit: the engine binds its values as `CAST(? AS JSON)` on MySQL (typed unit filters, `UnitKind::Json` from the probed MV column type; engine A, main 882ee55) and compares JSON columns by the value the server stores (main 6e142a7); MariaDB JSON is LONGTEXT: text units. A JSON value **computed by a function** (`JSON_EXTRACT`, `->`, `CAST(… AS JSON)`) is Full ``group key `JSON_EXTRACT(meta, '$.lang')` is a JSON value computed by a function (MariaDB compares it as JSON, its unit filter as text): …``: measured on MariaDB 13.0, `JSON_EXTRACT(meta, '$.lang') = '"de"'` matches no row (the JSON side compares as `de`), so a refreshed group came back empty. Its text (`->>`, `JSON_UNQUOTE`) is a plain unit everywhere. A JSON **value** in a **composite** unit (with other group keys, also DISTINCT and PARTITION BY; decided on the value's type: a JSON column, a value computed as JSON (`CAST(… AS JSON)` and `CONVERT(…, JSON)` alike), or IFNULL / COALESCE / NULLIF / IF / CASE choosing one; not `->>`, JSON_UNQUOTE, JSON_VALUE, JSON_LENGTH, `CAST(… AS CHAR)`) is Full ``JSON value `doc` in a composite group key: MySQL compares JSON by representation in multi-row IN lists`` (G5: `(g, doc) IN ((?, ?))` compares by value, a list of two or more tuples, the engine's filter for several units, by representation); a GROUP BY unit the keys reduce to columns without JSON (`GROUP BY id, doc`, also through `=` or one-element `IN (y)` joins on keys) is not affected; window units are reduced by keys like GROUP BY, so `PARTITION BY id, doc` next to the key `id` is not affected | unit | MySQL groups JSON-equal values and compares the bound JSON the same way; the MV keeps the server's representative text of each group |
| opaque (UUID, INET6) unit keys | Full ``UUID column `devices`.`id` decides which rows match, but its binlog value cannot be compared with its SQL value``; a SQL surrogate (`HEX(k)`, `CAST(k AS CHAR)`) as the downstream unit would need an internal view (shelved, §4) | surrogate | SQL computes both sides of the comparison |

### 3.3 Full fallbacks (impossibility arguments)

| construct | reason text | why no trace exists |
|---|---|---|
| non-deterministic function (`NOW`, `RAND`, `UUID`, `CURRENT_USER`, …), also in the ORDER BY of a top-N view (it decides the rows) | `non-deterministic function NOW` (`… in the ORDER BY of a top-N view`) | the output changes without any source change: there is no event to trace |
| LIMIT without ORDER BY (top level or in a CTE) | `LIMIT without ORDER BY` | the result is not a function of the data, so there is no target to converge to |
| WITH RECURSIVE (used) | ``recursive CTE `t` `` | an output row depends on an unbounded chain of source rows; no finite key relation maps a changed row to the closure rows it supports. A DRed delete-and-rederive operator would be needed (future) |
| `MATCH … AGAINST` (all modes today) | `MATCH ... AGAINST` | the analyzer does not plan either mode; natural-language relevance uses table-wide statistics, and boolean mode has no separate incremental path |
| user / system variables | error (servers reject them in views) | — |
| `\|\|` | error: ``\`\|\|\` is OR on the server (sql_mode without PIPES_AS_CONCAT) but concatenation to the parser: write OR or CONCAT()`` | the two readings differ; the definition is refused as written |
| sequences, advisory locks, `LOAD_FILE`, `RANDOM_BYTES`, `SYS_GUID`, replication waits | `non-deterministic function NEXTVAL` | as for `NOW()`: a value or side effect per evaluation |
| a refresh SELECT past 1 MiB (the last guard after the budgets) | `the planned SELECT is N bytes (limit 1048576): too large to run on every refresh` | not impossible: a size limit, so a pathological definition cannot stall the engine's loop |
| a join block (one SELECT with what is merged into it; each UNION branch on its own) whose inlined form exceeds `INLINE_BUDGET` (32 base-table references; A5, L6) | ``inlining the WITH clause reads 64 table references in one SELECT (budget 32): CTE `t5` is referenced 2 times``; `… in UNION branch 2 …`; `inlining derived tables …` when there is no WITH | each CTE reference is inlined as a copy (2^n for a chain of double references); the size is measured once per body before building (linear, saturating), so planning stays bounded. A UNION ALL's branches are planned separately and measured separately (a 50-branch union of one-table SELECTs plans); a join written out without CTEs or derived tables is never refused (the server decides). An internal view (§4, shelved) would materialize a multiply-referenced CTE once |
| subquery in the ORDER BY of a top-N view whose FROM / WHERE the analyzer rewrites (L5) | `subquery in the ORDER BY of a top-N view over derived table `d``; `… whose other subqueries, DISTINCT or joins are rewritten` | not impossible: names in the subquery resolve in its own FROM first, so the analyzer leaves it as written, which is only valid over the FROM as written (scope-aware rewriting is future work) |
| `SELECT *` over a USING / NATURAL join through a derived table or a comma join (A4, rest) | `SELECT * over a USING or NATURAL join (shared columns are coalesced): list the columns` | the chain expansion below covers only base tables in one join chain; elsewhere neither the per-table expansion (duplicate columns) nor an empty projection is a valid view |
| cross join with a changing table | stays `table … contributes to every row` (an *all units* trace: every output row contains that row) | the minimal affected set is the whole view |

Everything else is traceable in principle, but only through a piece that does not exist for that
shape: an internal view (shelved by owner decision, §4), or a branch plan for a referenced
nested/unsupported `UNION ALL` shape (the plain top-level branch plan is already implemented). Those
views are Full
with a reason that names the construct and the limit; only the branch-plan reasons name the missing
piece:

| construct (today Full) | reason | what would trace it |
|---|---|---|
| aggregated / DISTINCT / window / top-N CTE or derived table joined to other tables (no pull-up) | ``GROUP BY in CTE `t` joined to other tables`` (`DISTINCT …`, `… with a window function`, `ORDER BY … LIMIT in …`) | an internal view of the CTE (shelved) |
| group key on the NULL side of a LEFT JOIN; NULL-side DISTINCT | `group key on the NULL side of a LEFT JOIN` | tuple lineage J (shelved) |
| multi-table derived table / CTE, or a subquery inside one, on the NULL side of a LEFT JOIN | ``derived table `d` joins several tables on the NULL side of a LEFT JOIN``, ``IN subquery in a derived table or CTE on the NULL side of a LEFT JOIN`` | an internal SPJ view joined as one table (shelved) |
| parenthesized join that cannot be flattened (an inner join on the NULL side of a LEFT JOIN, a LEFT JOIN inside parentheses) | ``parenthesized join (…) that cannot be flattened into the FROM chain`` | an internal SPJ view (shelved) |
| referenced `UNION ALL` in a CTE/derived table or another shape the top-level planner cannot split | `UNION ALL … (needs branch plans)` (or the more specific branch refusal) | plain top-level branch plans are implemented; other shapes still need an internal view or a new branch shape |
| UNION (distinct), INTERSECT, EXCEPT | construct name | internal views (shelved; §3.2 rows) |
| ORDER BY … LIMIT over a set operation (C4) | ``ORDER BY … LIMIT over a UNION ALL`` | an internal view of the union, bounded recompute over it (shelved) |
| correlated / uncorrelated aggregate scalar subquery (C6) | ``correlated aggregate subquery in the SELECT list`` / ``uncorrelated aggregate subquery in the WHERE clause`` | an internal grouped view joined on the correlation key, one value for all rows when uncorrelated (shelved) |
| a server SQL view as a source (C5) | ``reads SQL view `v` `` | inline its `VIEW_DEFINITION` like a derived table (phase D) |

**Known limits** (pre-existing, conservative: the view is Full or less direct than it could be,
never wrong; tracked for the per-source-table key-map rewrite; each is pinned by a test that flips
on purpose when the limit is lifted):

| limit | example | today | test |
|---|---|---|---|
| semi- / anti-joins are extracted from WHERE conjuncts only | `… JOIN e ON e.id = l.ent_id AND e.id NOT IN (SELECT …)` | the predicate stays a subquery: Full `subquery` (its WHERE form is incremental) | `known_limit_on_form_semi_join_full` |
| the unit of a select/join view is the first table's key | `FROM link l JOIN entity e … WHERE EXISTS (SELECT 1 FROM item i WHERE i.ent_id = e.id)`, `item` a cascading child of `entity` | not on the unit: Full ``EXISTS subquery over `item`: the units a cascade from `entity` changes are not known`` (with `entity` first: `^entity:unit`) | `known_limit_unit_follows_from_order` |

### 3.4 Semi- and anti-joins in detail

`P(l) = [NOT] EXISTS(σ k=x(l) ∧ p S)`; `x IN (π_k σ_p S)` normalizes to the EXISTS form. A change
`s⁻→s⁺` of S changes `P` only for outer rows with `x ∈ {k(s⁻), k(s⁺)}`. Those rows are found on
the current outer state: an outer row that had that `x` before and not now changed itself and is
traced by its own images. The refresh re-evaluates `P` against the current state. Other aliases'
lookups may evaluate `P` on the current state: a unit whose `P` flipped is already traced through
S. With S's key unique (`k` = PK of S), `P` is an inner join and S an ordinary alias.

## 4. Internal views (`_lv_int_<hash16>`): shelved

**Not planned (owner decision, 2026-10-19; reason restated by the owner 2026-12-13).** An internal
view is one more MV that every refresh of its parent waits on: a second hop per event. The owner's
rule is that the hot path (binlog event → view refresh) does the minimal necessary work, ideally
close to O(1) per event — NOT that nothing may add work to it, so a construct that needs per-event
work is admissible when that work is the minimum and near O(1). What this design put on the path
was not that minimum, so it is shelved. The views of §3.3 that would need one stay Full with their
reason. The analysis below is kept as the record of how those constructs could be traced. The
analyzer side (`src/analyzer/internal.rs`, `Outcome::NeedsInternal`) is kept but never enabled:
`analyzer::plan` runs with `internal_views: false`.

* **What**: a subtree isolated by the classifier (grouped/DISTINCT CTE joined to tables,
  tuple-lineage J, top-N buffer, partitioned window block, multi-table NULL-side derived table,
  DISTINCT part of a UNION, surrogate-key view). Its definition is a self-contained
  `SELECT` with explicit column names; it is planned by the same analyzer (it may need internal
  views itself: a DAG).
* **Name** `_lv_int_` + 16 hex of SHA-256(schema, normalized SQL): identical subtrees of different
  definitions share one table (refcount). `_lv_` names are reserved for users already.
* **Lifecycle**: created (on target `source` only) when a definition that needs it is planned;
  the parent waits (state `building`) until it is live, then is planned against its table as a
  chained view; dropped when no live or next version of any definition references it; rebuilt
  online on source DDL like any view (its swap rebuilds dependants online). Resume: internal
  views have `_lazyview_state` rows (`definition_id` NULL, `parent` = comma list of user views)
  and resume like user views.
* **Overview**: shown in `_lazyview_overview` with `kind = 'internal'` and `parent`; `detail`
  says why it exists (`intermediate of v_x: GROUP BY in CTE t`).
* **Engine contract**: `Outcome::NeedsInternal([InternalView { name, sql, purpose, key }])`;
  the engine ensures the slots, waits, then re-plans the parent with their `TableInfo`s (`key` =
  unique key columns when the MV could not get a PRIMARY KEY, e.g. a nullable group key).
  The tuple-lineage J replaces worker A's interim "remembered before-images" resolver for grouped
  views with ≥ 2 lookup aliases: the analyzer emits J whenever the block planner reports ≥ 2
  aliases without direct units in a grouped block.

## 5. Output column names

The MV must have the oracle VIEW's column names. Measured on all six servers: an alias gives its
name; a column reference (also parenthesized) gives the identifier *as written*; an unaliased
expression gives its source text; names longer than 64 characters or ending in a space become
`Name_exp_<position>`. Flavor-dependent: duplicates of generated names (`Name_exp_<x>` on MySQL /
Percona, `My_exp_<x>` on MariaDB) and comments inside the text (kept by 8.4, stripped by 8.0 and
MariaDB). Items the rewrite leaves alone keep their source text (the server names them); rewritten
items get an explicit alias computed by those rules; when the result would be flavor-dependent
the merge is refused with ``unaliased column `…` needs an alias``. Types come from probing the
flat SELECT; merged expressions are the same expressions, so types match.

## 6. MySQL vs MariaDB

CTEs in views: MySQL 8.0+, MariaDB 10.2+; same visibility rules (earlier CTEs only, no
self-visibility without RECURSIVE), WITH allowed in subqueries and derived tables. `derived_merge`,
`/*+ MERGE NO_MERGE */` and `ALGORITHM=` change execution only (full rebuilds keep them as written).
LATERAL is MySQL-only; INTERSECT/EXCEPT need MySQL 8.0.31+ or MariaDB 10.3+; derived condition
pushdown (MySQL 8.0.22+, MariaDB 10.2+) only affects rebuild speed. Naming differences: §5.

## 7. Tests

* Unit (`src/analyzer/tests.rs` and its files): **differential**
  (`src/analyzer/tests/differential.rs`) — every statement of the shared view corpus
  (`VIEW_CORPUS`, `src/catalog.rs`): incremental plans must be identical (Debug-equal ViewPlan),
  Full plans identical or listed as an improvement with the expected new mode; **metamorphic**
  (`src/analyzer/tests/cte_inlining.rs`) — CTE/derived form vs. hand-inlined form produce
  identical plans (modulo `full_select`/`hash`; `full_select` is set for full plans only);
  **per class** — strategy and exact reason text, including every refusal.
* Integration (`tests/cte.rs` and its `cte/` files — the definitions of the taxonomy classes,
  `edge.rs`, `routes.rs`, `semi_joins.rs`, `virtuals.rs`, `json_keys.rs`; all 6 flavors,
  `LAZYVIEW_FULL_REFRESH_MS=0`,
  several seeds): ≥ 12 CTE/derived views (one per class) plus the edge-case corpus (NULL join/
  group/DISTINCT keys, NOT IN with NULLs, NULL-extended rows feeding DISTINCT/GROUP BY, PK-less
  duplicates appearing/disappearing, key moves and key swaps in one transaction, delete+reinsert,
  self-joins through a CTE referenced 3×, ci/ai collations and PAD SPACE, emoji, DECIMAL scale,
  DATETIME(6), TIMESTAMP, ENUM order, BIT, BIGINT UNSIGNED max, ±0.0, nested CTEs, shadowing,
  shared CTE text across definitions, window ties and partition moves, top-N ties at the
  boundary, 30× hammering, big transactions, groups becoming empty, HAVING crossed both ways).
  Each view asserts mode/detail and MV == oracle (rows and column names).
* State: the differential is strict (an incremental plan that
  changes, or a Full plan that changes without an `improvements()` entry naming the new mode,
  fails; the corpus is asserted to hold more than 60 statements). `tests/cte.rs` runs the taxonomy
  classes and the edge-case corpus on every flavor; the mode/detail asserted is the
  engine's own (read from `_lazyview_state` after start) and equals the analyzer's plan.

## 8. Rollout

* **A** (done; analyzer, no executor change): build/normalize/lower; merge family, merge-up,
  pull-up, DISTINCT→GROUP BY, semi-joins with unique keys or unit correlation, scalar lookups
  as LEFT JOINs, join syntax; analyzer side of internal views (`analyze()` with `Options`,
  `Outcome::NeedsInternal`: aggregated / window / top-N CTEs, tuple lineage; kept, never enabled:
  shelved, §4) and of UNION ALL branch plans (`Outcome::Branches`); tests.
* **B** (done and wired): `analyze::plan` / `referenced_tables` delegate; block-planner additions
  that need no engine change: partitioned windows, bounded recompute (top-N, windows without
  PARTITION BY), semi/anti-join forward-key lookups (EXISTS template per alias, `AliasPlan.semi`;
  NOT IN with its NULL branches), NULL-side lookup weakening (weak aliases filter with
  `lookup_where` and carry no lineage), value units for PK-less anchors, BIT units,
  DISTINCT/GROUP BY unit reduction by FD closure (`reduce_unit`), leading RIGHT/NATURAL with common
  columns/STRAIGHT, and JSON group keys (typed unit filters and JSON-aware comparison on main).
* **C** (engine work present on main): top-level UNION ALL branch plans (one slot, N plans sharing
  the table, `_lv_branch` in unit filters), NULL-safe lineage filters, `detail` from the plan
  (`union all: <branch modes>`), and `VIEW_DEFINITION` reading/validation. SQL-view inlining remains
  phase D. Internal views (§4) are shelved by owner decision.
* **D**: LATERAL, DRed for recursion. The top-N buffer, INTERSECT/EXCEPT and surrogate keys were
  internal views: shelved with them.

## 9. Server schema & metadata

What the analyzer and planner take from the server today, verified in the code, and what they
should take. Risk: **W** = wrong results possible, **M** = missed incremental opportunity only.

| item | today | risk | decision |
|---|---|---|---|
| columns: type, charset/collation, octet length, INVISIBLE | family catalog (`catalog.rs` / `information_schema.COLUMNS` on MySQL, `pgsrc/catalog.rs` / `pg_catalog` on PostgreSQL) → exact kinds, type families, typed placeholders | — | keep |
| PRIMARY KEY | family key catalog (`KEY_COLUMN_USAGE` on MySQL, `pg_index` / `pg_constraint` on PostgreSQL) → `TableInfo.pk` (lineage, semi→join, pull-up, unit reduction) | — | keep |
| cascading FKs, SQL-view sources | `REFERENTIAL_CONSTRAINTS` / `pg_constraint`; `VIEWS.VIEW_DEFINITION` / `pg_get_viewdef` (SQL-view sources stay Full) | — | keep; inline SQL views later (phase D) |
| stored / loadable functions | `parse_and_plan` in [`src/engine/plan.rs`](../src/engine/plan.rs) reads `information_schema.ROUTINES` and rejects a stored function; the per-family allow-list keeps an unknown UDF Full | — | keep (their reads are invisible) |
| output names and types | MySQL `mv::probe` creates temporary VIEWs of the planned SELECT and reads `COLUMNS`; PostgreSQL reads `pg_catalog` and uses the same `layout_from`; UNION ALL probes the whole union and its generated branch SELECTs | M | ordinary MySQL probe names come from the *rewritten* SELECT (our `names.rs` prediction); UNION ALL visible names/types come from the whole-union probe, with branch names taken from the first branch; see canonical form |
| UNIQUE keys other than the PK | **loaded** (`TableInfo.unique_keys`: family key catalogs (`STATISTICS NON_UNIQUE = 0` on MySQL, `pg_index` / `pg_constraint` on PostgreSQL), whole columns only, every column NOT NULL; `TableInfo::keys()` / `row_key()`) and used as row keys: unit of a PK-less anchor, lineage of a PK-less lookup alias, FD closure in `reduce_unit` (DISTINCT / GROUP BY reduction), the parent key a cascading FK may reference | — | done: the block planner, and in `normalize.rs` semi→join, pull-up, scalar subquery→LEFT JOIN and the NULL-side merge guard take any whole key (the PK or a UNIQUE NOT NULL key). The one place that deliberately does **not** is the `GROUP BY` functional-dependency merge (`normalize.rs`'s `determined_outputs`, behind `Scoping::functional_dependency_on_pk`, §2): it reads `TableInfo::pk` and nothing else, because that is as far as the PostgreSQL server's own `GROUP BY` rule reaches — measured on pg17–pg19, a `UNIQUE NOT NULL` key beside the PK, a nullable `UNIQUE`, half a composite key, a plain non-key column and another table's key in a join all answer `42803` there — so trusting `unique_keys` at that seam would plan a `GROUP BY` the server refuses (an item without a primary key, and an internal view's synthesized key, determine nothing). The MySQL family answers the flag off: its `ONLY_FULL_GROUP_BY` does know the rule, but no MySQL plan has ever assumed it and turning it on there shifts MySQL plans, so that is a plan-shift-guarded decision of its own |
| NOT NULL | **loaded** (`Column.nullable`), used for the UNIQUE-key rule above | — | done: `x NOT IN (SELECT k …)` with x a NOT NULL column of a table not on the NULL side of a LEFT JOIN and k a NOT NULL column of the subquery is `NOT EXISTS (… AND k = x)` (no all-units trace for NULL keys, direct units where k = x is the unit) |
| generated columns | **loaded** (`Column.generated { expr, stored, deps }`, base columns parsed from `GENERATION_EXPRESSION`; unparsable → all columns). The block planner **inlines every reference to a VIRTUAL column as its expression** over the alias-qualified base columns (`analyze::virtual_expansion`; a bare projection item keeps the column's name), so no plan ever reads a VIRTUAL value from a row image: measured on MariaDB 13.0 / 13.2, a unit lookup over `GROUP BY g` with `g` VIRTUAL took the image's value and missed the group (MySQL 8.4 / 26.7, Percona and MariaDB 10.11 happened to pass). The expression is **converted to the declared type as the server reads the column** (B1; `virtual_conversion`, measured on all eight servers): integers clipped *before* the CAST (F1, F2): `CAST(LEAST(GREATEST(CAST(e AS DECIMAL(65,0)), min), max) AS SIGNED)` for an exact number or a string (half away from zero like the column; `CAST(… AS SIGNED)` alone would wrap an unsigned value >= 2^63), `CAST(LEAST(GREATEST(e, min), max) AS SIGNED)` for a DOUBLE (half to even like the column; MySQL raises ERROR 1690 for an out-of-range function result inside a CAST), `CAST(e AS DECIMAL(p,s))`, `CAST(e AS DOUBLE)`, DATE from a DATETIME `CAST(CAST(e AS DATETIME) AS DATE)` (MySQL rounds, MariaDB truncates, both like the column), `CAST(e AS DATETIME(n))` / `TIME(n)`, strings `LEFT(CONVERT(e USING cs), n) COLLATE co` (CHAR trims trailing spaces); the kind of `e` is inferred from its columns, literals and operators. Nested VIRTUAL columns expand through their own conversion, everywhere identically (MySQL's ONLY_FULL_GROUP_BY compares the texts), before window partitions and units are derived, and inside semi-join subqueries (B2). Each column's inlined form is measured before it is built (memoized per column) and refused past 256 base-column references (nested columns are copied per reference: fan-out^depth, F4): ``VIRTUAL generated column `vg`.`h6` expands to 262144 base-column references (budget 256): …``. No exact form (FLOAT, BIGINT UNSIGNED from a DOUBLE, a number into a string, DATE from a string, TEXT / TINYTEXT, ENUM, SET, BIT, YEAR, TIMESTAMP, JSON, binary types, an expression of unknown kind, or a string column next to an explicit `COLLATE`) is Full naming the column and its type. MySQL / Percona print `GENERATION_EXPRESSION` string-escaped (`_utf8mb4\'$.a\'`): unescaped before parsing (B3). An unreadable expression is Full with ``VIRTUAL generated column `t`.`g` with an expression the parser cannot read: …``. A referenced STORED column also marks its base columns referenced | — | done |
| canonical definition (probe `VIEW_DEFINITION`) | analyzer side done: `analyzer::validate(def, canonical, schema, tables)` checks the base tables and the column count against the server's canonical text (unreadable printing: not checked); the engine calls `check_reading` after probing (`src/engine/build.rs`) | **W** (resolution bugs undetected) | **validator, not input**: read it after the probe of the statement as written, parse it, and compare base tables, referenced columns per table and output names with the analyzer's resolution; a mismatch fails the definition with an error naming the difference. Not the input: its printing differs per flavor and version (`count(0)`, charset introducers, `(not(exists(…)))`, comments kept by 8.4), and Full plans, names and errors must stay the user's text |
| session sql_mode (MySQL family) | `mv::init_session` keeps the server's mode minus strict / zero-date flags; the parser assumes the default mode | **W** | `ANSI_QUOTES` (`"x"` is a column to the server, a string to us: its changes are never traced), `PIPES_AS_CONCAT`, `HIGH_NOT_PRECEDENCE`, `NO_BACKSLASH_ESCAPES` (tokens), MariaDB `ORACLE`/`MSSQL`/… change the parse. Recommended: strip these flags in `init_session` like the strict ones (server and parser then agree by construction; documented in docs/views.md); otherwise read `@@SESSION.sql_mode` when planning and fail the definition naming the flag. `IGNORE_SPACE`, `ONLY_FULL_GROUP_BY`, `REAL_AS_FLOAT` do not change our parse. Already in the default mode sqlparser 0.64 parses `||` as concatenation (at multiplication precedence) where the servers read OR: refuse `||` with an error asking for `OR` / `CONCAT()` |
| `lower_case_table_names` | **read at connect** (`source::ServerInfo::lower_case_table_names`, the `server_info` probe) and combined with the flavor's `SourceCaps::cte_names_fold_case` into `dialect::NameCase`, which the engine sets on every parsed definition (`ParsedDef::names`). CTE and alias lookups follow it: CTE names (`analyzer::scope::Scope::lookup`), qualifier -> alias in the analyzer's `Resolver`, alias renames (`normalize::rename_refs`), the block planner's `analyze::expr::Scope::resolve`, wildcard counts, and the read check (`analyzer::validate`, which compares only the CTE bodies each text reads: MySQL drops an unreferenced CTE from `VIEW_DEFINITION`, MariaDB keeps it). Base-table names are matched as written: base-table resolution uses `object_table_ref` followed by an exact `HashMap::get` (`src/analyzer/build.rs`), and `src/analyzer/ast.rs` keeps the written identifier; the `lower_case_table_names=1/2` schema/table canonicalization is not implemented. Measured with lctn=0: MySQL 8.4 / MariaDB 10.11 keep aliases `O` / `o` apart; MySQL 8.4 / 9.7 read `orders` in `WITH Orders AS (…) SELECT id FROM orders` as the base table, MariaDB 10.6 / 10.11 / 11.4 as the CTE (#979, #980). Columns stay case-insensitive. Fresh aliases the analyzer invents still avoid case-insensitive collisions (safe on every rule) | — (lctn 0) / **W** for table-name canonicalization under 1/2 | 1/2: canonicalize schema/table names to the stored `TABLE_NAME` (else binlog events for `orders` never match a definition writing `Orders`) is still open; it needs a test server with `lower_case_table_names = 1` (the matrix runs 0) |
| flavor-specific functions | per-family `NONDETERMINISTIC` and `DETERMINISTIC` tables; PostgreSQL measured overload volatility through `pg_types` | **W** for an unknown name or mixed-volatility overload | unknown names are Full (`unknown function`), never accepted by absence; add missing built-ins conservatively. MariaDB JSON is LONGTEXT (text units, correct) |
| session variables (`group_concat_max_len`, `div_precision_increment`, `time_zone`, `lc_time_names`, `default_week_format`) | the service's session values | — | they change values, not traces; MV and oracle agree when sessions agree; document |
| CHECK constraints, other FDs | not loaded | M | skip |

## 10. AccessPlan

One public per-source-table projection of a `ViewPlan` — `src/access.rs`, plain data, the copy
set, depends only on `analyze`, `catalog` and `datum`: `AccessPlan::of(&ViewPlan)`, computed on
demand at build time and logged once per plan build with its route and fingerprint (`access plan
…` in `start_next`, [`src/engine/build.rs`](../src/engine/build.rs)). The route decides who maintains a live version: `dedup` is fed by the
de-duplication core (`src/dedup`), every other route and every plan the core declines is fed by
the viewplan executor ([views.md](views.md#access-plan)). The `building` line keeps its format
(the rename-invariance harness compares it).

### Types

| type | fields | source in `ViewPlan` |
|---|---|---|
| `AccessPlan` | `view`, `hash`, `id`, `route`, `occurrences`, `cascades`, `fingerprint` | `(schema, name)`, `hash`; `fingerprint` = `definition_hash` of the EXPLAIN text without its header (16 hex) |
| `TargetId` / `IdPart` | `parts`, `unique`; `expr`, `output` | `unit_exprs` / `unit_in_projection` (`None` = the hidden unit column, `_lv_u<i>` ordinarily or the branch-scoped name for UNION ALL), `unit_unique` |
| `Route` | `Dedup`, `ViewPlan { reason }`, `Recompute`, `Full { reason }` | static, by traceability (rule below) |
| `Occurrence` | `table`, `alias`, `read_columns`, `filters`, `path` | per `aliases[i]` (Spj/Grouped/Global, same index) or per `tables[i]` (Full): `AliasPlan.table`/`.name`, `.referenced` (`None` = any column), `filters_of(i)` (integers, NULL never passes). A UNION occurrence is prefixed `b<branch>:` |
| `Path` | `Direct { cols }`, `Partial { set, positions, cols }`, `Lineage { cols, reason }`, `Hop(Hop)`, `Untraced { reason }`, `Whole` | `direct_unit`; `partial_of(i)` + `partial.sets[set]`; then the hop (below): the id through the occurrence's link tables, for a lookup / lineage alias joined to the id's aliases by equalities; `lineage_of(i)` (the materialized key columns, kept when the hop is refused); else untraced; `Whole` for the `Recompute`/`Full` routes |
| `Hop` | `link_cols`, `partner`, `partner_cols`, `positions`, `aliases`, `select`, `labelled` | the occurrence's columns on the chain's edges; the matching chain columns as `alias`.`col` and their `(alias, column)` ordinals; the id positions the chain reaches; the chain's aliases (without the occurrence); the parameterized SELECT mapping the partner values to the id values and its labelled form — the key filter on the partners is appended by the executor |
| `CascadeAccess` | `parent`, `parent_cols`, `child`, `child_cols`, `on_delete`, `on_update`, `via`, `reach` | one per `cascades[i]`, same index |
| `Via` | `Direct { parent_cols }`, `Traced`, `Derived { partial, presence }`, `Map { key, cols }`, `Untraced { reason }` | `unit_from_parent` / `traced` / `derived` (`pinned` → `presence` names) / `map` / else untraced (default: `` `parent` cascades into `schema`.`child` ``) |

### Route rule (static, by traceability)

- A synthetic `ViewPlan.branches` (plain top-level UNION ALL) → `viewplan (branch plans)`; its
  occurrences are branch-qualified, its branch plans carry the branch units, and there is no single
  ordinary dedup-core route or single ordinary unit/`TargetId`.
- `Mode::Full(reason)` → `full (reason)`; `Mode::Global` → `recompute`, every occurrence `Whole`.
- Spj / Grouped: the first occurrence whose path is `Lineage` or `Untraced` makes the route
  ``viewplan (`alias` (`table`): <why>)`` (lineage: `lineage only: <hop refusal>` — the hop was
  tried and refused; untraced: its reason). Else the first untraced cascade makes
  ``viewplan (cascade `parent` -> `child`: <reason>)``. Else `dedup`.
- `Derived` (presence columns), `Map` (the in-memory cascade cache) and `Hop` are clear
  derivations. No runtime input, no size threshold, no flag: views whose aliases are all
  direct, partial or hop show `dedup`.

### Hop rule

For an occurrence `y` that is neither `Direct` nor `Partial` (a lookup / lineage alias), the
id is tried through the occurrence's link tables:

- **Edges.** The usable edges are `ViewPlan.edges` with `only_with` ∈ {`None`, `Some(y)`}: the
  equalities valid on every view row that involves `y` — the WHERE / inner-join ON, plus `y`'s
  own LEFT-join ON.
- **Chain.** A breadth-first search from `y` over the usable edges, in alias-index order,
  reaches the aliases the id parts read (`ViewPlan.unit_refs`). The chain `S` is the union of
  the shortest paths, without `y`.
- **Positions.** `positions` are the id parts whose refs all lie in `S`; with none, the
  occurrence is `Untraced("not joined to the id by equalities")`.
- **Refusals** (each leaves the occurrence `Untraced` with the reason, keeping `Lineage` when
  the alias has one): `y` is a semi-join table or an ORDER BY subquery table; an id part reads
  `y`; an edge of the chain has a side without `Column::exact_key()` ("link compared by
  collation" — the step-6 hop cache stays exact only on values that compare as their SQL
  values do).
- **SQL.** `SELECT DISTINCT <partner>, <id parts> FROM <y's table>, <S's tables> WHERE <the
  chain's equalities> AND <S's constant filters>`: the key filter on the partner columns is
  appended by the executor (step 6), with `filter_typed`. The SQL drops the view's other
  conditions, which yields a superset of the ids — sound. It never contains a derived table.

### Why it is sound

Every view row that includes a `y` row satisfies the chain's equalities, so it is reached from
that row's link value, old and new images alike. A partner that changed is traced by its own
occurrence. A link row deleted in the same window emits through its own path.

### EXPLAIN

The plan's `Display` is the log message: a header, then one line per id part, occurrence and
cascade. The `fp` is the `definition_hash` of the text without the header.

```
view <schema>.<name> route <dedup|viewplan|recompute|full>[ (<reason>)] fp <16 hex>
id <i> <unit expression> (output <n>) | (hidden _lv_u<i>)
occ <alias> <schema>.<table> read <…>[ filter <col> IN (<values>)[ AND …]] -> <path>
  read <…>: * | (0-based column ordinals, ascending)
  path: direct id = (<ordinals>) | partial id[<positions>] = (<ordinals>)
        | lineage (<materialized key columns>)
        | hop <link ordinals> = <partner columns> -> id[<positions>] (<n> tables)
        | untraced (<reason>) | whole
cascade <schema>.<parent> -> <schema>.<child> (<parent col ordinals>) on delete <A> on update <B> via <…>[ reach <col> IN (<values>)]
  <A>/<B>: CASCADE | RESTRICT | SET NULL
  via: direct (<ordinals>) | traced | derived partial (<entries>)[ presence (<names>)]
        | map key (<ordinals>) | untraced (<reason>)
```

Column sets print 0-based ordinals in step 5; the places the plan stores names instead (the
materialized lineage columns, `Lineage.cols`, the hop's `partner` columns and the derived
`presence` names) print those names. Values are typed integer literals. The `fp` hashes only
the id, occurrence and cascade lines: it changes when any of them changes, and only then.

### Embedding

The public building blocks on main are the analyzer and the access projection; the access layer
does not have a separate SQL-string wrapper, so use the planner entry points below.

* `analyze::parse_select(sql, name)` / `parse_select_in` (`src/analyze/parse.rs`) parses a bare
  SELECT as the definition of a view called `name`: the same checks and the same plan as
  `CREATE VIEW name AS <sql>`, with `hash` the definition hash of `sql` itself. A `CREATE`
  statement is refused (``expected a SELECT statement, found CREATE``), and so is anything after
  the one definition (a trailing `WITH … CHECK OPTION` and semicolon aside).
* `analyze::plan` / `plan_block` (`src/analyze/build.rs`) plans a `ParsedDef` with a catalog
  `tables` map containing every table returned by `ParsedDef::tables` (or `referenced_tables`).
  `AccessPlan::of(&ViewPlan)` (`src/access.rs`) then returns the public access projection. Planner
  failures are `Err`; an untraceable statement is a `ViewPlan` whose route is `Full { reason }`.
* Setting `ParsedDef::id_outputs` directly chooses the target id columns in that order. A name
  matches a `CREATE VIEW` column-list name, an output alias, or the column name of an unaliased
  column reference, case-insensitively. Each named column must be a `GROUP BY` key of a grouped
  SELECT, or a `PARTITION BY` key shared by every window of a windowed one; a single-row aggregate
  has no id to name. A chosen id is the caller's: it is not reduced and is not known to be unique
  (`TargetId::unique` stays false). `AccessPlan.id.parts[i].output` is the projection index that
  already yields part `i` (`None` means the hidden unit column).
* `analyze::set_reserved(names, prefixes)` (`src/analyze/vocab.rs`) registers the embedding
  program's own tables — exact names and name prefixes, compared case-insensitively — refused as
  view sources like lazyview's metadata tables (``reserved table `x` cannot be a view source``).
  It is one process-wide `OnceLock`: only the first call takes effect, and its answer says whether
  this call was that one. lazyview itself never calls it.
