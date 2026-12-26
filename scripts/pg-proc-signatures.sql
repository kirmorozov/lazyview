-- The read-only pg_proc probe behind src/dialect/postgres_signatures.rs (#964): one row per
-- pg_catalog overload of the names the argument-type determinism classifier resolves.
--   name | input types (format_type, comma-separated) | provolatile | scalar
-- scalar is true for a plain function (prokind 'f'), not set-returning, not variadic, with IN
-- arguments only (proallargtypes is NULL) and no pseudo-type (polymorphic) argument: the only form
-- the classifier resolves. scripts/pg-proc-signatures.py merges this probe's output from every
-- supported major into the table; the live leg pgsrc::fn_vocab::signatures_match_pg_proc_on_every_server
-- runs this same file on every major of the CI grid.
SELECT p.proname::text,
       pg_catalog.array_to_string(ARRAY(
           SELECT pg_catalog.format_type(a.t, NULL)
             FROM pg_catalog.unnest(p.proargtypes::pg_catalog.oid[]) WITH ORDINALITY AS a(t, i)
            ORDER BY a.i), ','),
       p.provolatile::text,
       (p.prokind = 'f' AND NOT p.proretset AND p.provariadic = 0 AND p.proallargtypes IS NULL
        AND NOT EXISTS (SELECT 1
                          FROM pg_catalog.unnest(p.proargtypes::pg_catalog.oid[]) AS a(t)
                          JOIN pg_catalog.pg_type y ON y.oid = a.t
                         WHERE y.typtype = 'p'))::text
  FROM pg_catalog.pg_proc p
 WHERE p.pronamespace = 'pg_catalog'::pg_catalog.regnamespace
   AND p.proname IN ('date', 'length')
 ORDER BY 1, 2
