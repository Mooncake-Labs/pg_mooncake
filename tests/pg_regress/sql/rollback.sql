-- Changes of rolled-back transactions and subtransactions never reach the mirror.
CREATE TABLE rb (a int PRIMARY KEY, b text);
INSERT INTO rb VALUES (1, 'kept');
CALL mooncake.create_table('rb_mc', 'rb');
BEGIN;
INSERT INTO rb VALUES (2, 'rolled back');
UPDATE rb SET b = 'rolled back' WHERE a = 1;
ROLLBACK;
BEGIN;
INSERT INTO rb VALUES (3, 'committed');
SAVEPOINT s;
INSERT INTO rb VALUES (4, 'rolled back to savepoint');
DELETE FROM rb WHERE a = 1;
ROLLBACK TO SAVEPOINT s;
COMMIT;
SELECT * FROM rb_mc ORDER BY a;
CALL mooncake.create_snapshot('rb_mc');
SELECT * FROM rb_mc ORDER BY a;
DROP TABLE rb_mc, rb;
