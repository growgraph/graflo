-- Load DuckPGQ first: INSTALL duckpgq FROM community; LOAD duckpgq;
-- (DuckDB 2: SET active_grammar_extensions = ['duckpgq'];)
CREATE OR REPLACE VIEW "City" AS SELECT * FROM read_parquet(['/data/graph/snapshots/<ID>/vertices/City/part-00000.parquet']);
CREATE OR REPLACE VIEW "Flight" AS SELECT * FROM read_parquet(['/data/graph/snapshots/<ID>/vertices/Flight/part-00000.parquet']);
CREATE OR REPLACE VIEW "Person" AS SELECT * FROM read_parquet(['/data/graph/snapshots/<ID>/vertices/Person/part-00000.parquet']);
CREATE OR REPLACE VIEW "Flight__located_in__City" AS SELECT * FROM read_parquet(['/data/graph/snapshots/<ID>/edges/Flight__located_in__City/part-00000.parquet']);
CREATE OR REPLACE VIEW "Person__booked__Flight" AS SELECT * FROM read_parquet(['/data/graph/snapshots/<ID>/edges/Person__booked__Flight/part-00000.parquet']);
CREATE OR REPLACE VIEW "Person__flew__Flight" AS SELECT * FROM read_parquet(['/data/graph/snapshots/<ID>/edges/Person__flew__Flight/part-00000.parquet']);
CREATE OR REPLACE VIEW "Person__knows__Person" AS SELECT * FROM read_parquet(['/data/graph/snapshots/<ID>/edges/Person__knows__Person/part-00000.parquet']);
CREATE OR REPLACE VIEW "Person__located_in__City" AS SELECT * FROM read_parquet(['/data/graph/snapshots/<ID>/edges/Person__located_in__City/part-00000.parquet']);
CREATE OR REPLACE PROPERTY GRAPH "travel"
VERTEX TABLES (
    "City" PROPERTIES ("cid") LABEL "City",
    "Flight" PROPERTIES ("carrier", "number") LABEL "Flight",
    "Person" PROPERTIES ("pid", "name") LABEL "Person"
)
EDGE TABLES (
    "Flight__located_in__City"
        SOURCE KEY ("_src_carrier", "_src_number") REFERENCES "Flight" ("carrier", "number")
        DESTINATION KEY ("_dst_cid") REFERENCES "City" ("cid")
        PROPERTIES ("gate") LABEL "located_in",
    "Person__booked__Flight"
        SOURCE KEY ("_src_pid") REFERENCES "Person" ("pid")
        DESTINATION KEY ("_dst_carrier", "_dst_number") REFERENCES "Flight" ("carrier", "number")
        PROPERTIES ("seat") LABEL "booked",
    "Person__flew__Flight"
        SOURCE KEY ("_src_pid") REFERENCES "Person" ("pid")
        DESTINATION KEY ("_dst_carrier", "_dst_number") REFERENCES "Flight" ("carrier", "number")
        PROPERTIES ("miles") LABEL "flew",
    "Person__knows__Person"
        SOURCE KEY ("_src_pid") REFERENCES "Person" ("pid")
        DESTINATION KEY ("_dst_pid") REFERENCES "Person" ("pid")
        PROPERTIES ("since") LABEL "knows",
    "Person__located_in__City"
        SOURCE KEY ("_src_pid") REFERENCES "Person" ("pid")
        DESTINATION KEY ("_dst_cid") REFERENCES "City" ("cid")
        PROPERTIES ("since") LABEL "located_in"
);
