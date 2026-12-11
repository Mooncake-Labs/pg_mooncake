CREATE SCHEMA copy_out;
CREATE TABLE copy_out.source (id int PRIMARY KEY, "Text Value" text);
INSERT INTO copy_out.source VALUES (42, 'a,b');
CALL mooncake.create_table('copy_out.mirror', 'copy_out.source');

COPY copy_out.mirror TO STDOUT;
COPY copy_out.mirror ("Text Value", id) TO STDOUT WITH (FORMAT csv, HEADER);
COPY copy_out.mirror (id, id) TO STDOUT;

CREATE ROLE mooncake_copy_reader;
GRANT USAGE ON SCHEMA copy_out TO mooncake_copy_reader;
SET ROLE mooncake_copy_reader;
COPY copy_out.mirror TO STDOUT;
RESET ROLE;

DROP TABLE copy_out.mirror, copy_out.source;
DROP SCHEMA copy_out;
DROP ROLE mooncake_copy_reader;
