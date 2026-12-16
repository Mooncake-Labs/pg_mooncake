-- Inserts, updates and deletes through a partitioned table's root reach its mirror, and a forced snapshot still returns
-- when the session's last commit touched only another table.
CREATE TABLE prd (a int PRIMARY KEY, b text) PARTITION BY RANGE (a);
CREATE TABLE prd0 PARTITION OF prd FOR VALUES FROM (0) TO (50);
CREATE TABLE prd1 PARTITION OF prd FOR VALUES FROM (50) TO (100);
CREATE TABLE prd_other (a int);
CALL mooncake.create_table('prd_mc', 'prd');
INSERT INTO prd SELECT g, 'row_' || g FROM generate_series(0, 99) g;
UPDATE prd SET b = 'changed' WHERE a % 5 = 0;
DELETE FROM prd WHERE a > 90;
SELECT count(*), count(*) FILTER (WHERE b = 'changed') FROM prd_mc;
SELECT count(*) FROM prd_mc WHERE a < 25 OR a > 75;
INSERT INTO prd_other VALUES (1);
CALL mooncake.create_snapshot('prd_mc');
SELECT (SELECT md5(string_agg(a::text || ':' || b, ',' ORDER BY a)) FROM prd)
     = (SELECT md5(string_agg(a::text || ':' || b, ',' ORDER BY a)) FROM prd_mc) AS mirror_matches_source;
DROP TABLE prd_mc, prd, prd_other;
