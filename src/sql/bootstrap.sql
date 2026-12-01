-- The mooncake DuckDB extension is built for one DuckDB version, so pg_duckdb has to embed a DuckDB it is available
-- for: 1.2.1 is the first pg_duckdb with DuckDB v2.0.1.
DO $$
DECLARE
    pg_duckdb_version text := (SELECT extversion FROM pg_catalog.pg_extension WHERE extname = 'pg_duckdb');
BEGIN
    IF pg_duckdb_version IS NULL
       OR string_to_array(substring(pg_duckdb_version FROM '^[0-9]+(?:\.[0-9]+)*'), '.')::int[] < '{1,2,1}' THEN
        RAISE EXCEPTION 'pg_mooncake requires pg_duckdb 1.2.1 or later; installed version is %',
            coalesce(pg_duckdb_version, 'none')
            USING ERRCODE = 'feature_not_supported',
                  HINT = 'Install pg_duckdb 1.2.1 or later, then run ALTER EXTENSION pg_duckdb UPDATE.';
    END IF;
END
$$;

CREATE SCHEMA mooncake;

SELECT duckdb.install_extension('mooncake', 'community');
