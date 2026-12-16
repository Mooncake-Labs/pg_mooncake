-- A mirror of an empty table, then its first row, then no rows again.
CREATE TABLE et (a int PRIMARY KEY);
CALL mooncake.create_table('et_mc', 'et');
SELECT count(*) FROM et_mc;
INSERT INTO et VALUES (1);
SELECT * FROM et_mc;
DELETE FROM et;
SELECT count(*) FROM et_mc;
CALL mooncake.create_snapshot('et_mc');
SELECT count(*) FROM et_mc;
DROP TABLE et_mc, et;
