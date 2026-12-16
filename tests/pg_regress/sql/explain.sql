-- A query on a mirror runs in DuckDB, which EXPLAIN shows.
CREATE TABLE ex (a int PRIMARY KEY, b text);
CALL mooncake.create_table('ex_mc', 'ex');
EXPLAIN (COSTS OFF) SELECT count(*) FROM ex_mc;
DROP TABLE ex_mc, ex;
