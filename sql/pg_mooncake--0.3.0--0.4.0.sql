-- pg_mooncake 0.4.0 runs on pg_duckdb 1.2, whose DuckDB (v2.0.1) can't load the mooncake DuckDB extension built for
-- 0.3.0's DuckDB (v1.4.1). Update pg_duckdb first, then install mooncake for its DuckDB.
DO $$
DECLARE
    pg_duckdb_version text := (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_duckdb');
BEGIN
    IF pg_duckdb_version IS NULL
       OR string_to_array(substring(pg_duckdb_version FROM '^[0-9]+(?:\.[0-9]+)*'), '.')::int[] < '{1,2,1}' THEN
        RAISE EXCEPTION 'pg_mooncake 0.4.0 requires pg_duckdb 1.2.1 or later; installed version is %',
            coalesce(pg_duckdb_version, 'none')
            USING ERRCODE = 'feature_not_supported',
                  HINT = 'Install pg_duckdb 1.2.1 or later, run ALTER EXTENSION pg_duckdb UPDATE, then update pg_mooncake.';
    END IF;
END
$$;

SELECT duckdb.install_extension('mooncake', 'community');
