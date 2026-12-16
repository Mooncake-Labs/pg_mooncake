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

CREATE SCHEMA "Copy Schema";
CREATE TABLE "Copy Schema"."Src ""Q""" (id int PRIMARY KEY, "Mixed Col" text);
INSERT INTO "Copy Schema"."Src ""Q""" VALUES (1, 'x');
CALL mooncake.create_table('"Copy Schema"."Mirror ""Q"""', '"Copy Schema"."Src ""Q"""');
COPY "Copy Schema"."Mirror ""Q""" TO STDOUT;
CREATE ROLE mooncake_copy_columns;
GRANT USAGE ON SCHEMA "Copy Schema" TO mooncake_copy_columns;
GRANT SELECT (id) ON "Copy Schema"."Mirror ""Q""" TO mooncake_copy_columns;
SET ROLE mooncake_copy_columns;
COPY "Copy Schema"."Mirror ""Q""" TO STDOUT;
COPY "Copy Schema"."Mirror ""Q""" ("Mixed Col") TO STDOUT;
RESET ROLE;
DROP TABLE "Copy Schema"."Mirror ""Q""", "Copy Schema"."Src ""Q""";
DROP SCHEMA "Copy Schema";
DROP ROLE mooncake_copy_columns;
