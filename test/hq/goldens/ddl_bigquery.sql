CREATE OR REPLACE EXTERNAL TABLE `ds.City`
  OPTIONS (format = 'PARQUET', uris = ['gs://bucket/graph/snapshots/<ID>/vertices/City/part-00000.parquet'], enable_list_inference = TRUE);
CREATE OR REPLACE EXTERNAL TABLE `ds.Flight`
  OPTIONS (format = 'PARQUET', uris = ['gs://bucket/graph/snapshots/<ID>/vertices/Flight/part-00000.parquet'], enable_list_inference = TRUE);
CREATE OR REPLACE EXTERNAL TABLE `ds.Person`
  OPTIONS (format = 'PARQUET', uris = ['gs://bucket/graph/snapshots/<ID>/vertices/Person/part-00000.parquet'], enable_list_inference = TRUE);
CREATE OR REPLACE EXTERNAL TABLE `ds.Flight__located_in__City`
  OPTIONS (format = 'PARQUET', uris = ['gs://bucket/graph/snapshots/<ID>/edges/Flight__located_in__City/part-00000.parquet'], enable_list_inference = TRUE);
CREATE OR REPLACE EXTERNAL TABLE `ds.Person__booked__Flight`
  OPTIONS (format = 'PARQUET', uris = ['gs://bucket/graph/snapshots/<ID>/edges/Person__booked__Flight/part-00000.parquet'], enable_list_inference = TRUE);
CREATE OR REPLACE EXTERNAL TABLE `ds.Person__flew__Flight`
  OPTIONS (format = 'PARQUET', uris = ['gs://bucket/graph/snapshots/<ID>/edges/Person__flew__Flight/part-00000.parquet'], enable_list_inference = TRUE);
CREATE OR REPLACE EXTERNAL TABLE `ds.Person__knows__Person`
  OPTIONS (format = 'PARQUET', uris = ['gs://bucket/graph/snapshots/<ID>/edges/Person__knows__Person/part-00000.parquet'], enable_list_inference = TRUE);
CREATE OR REPLACE EXTERNAL TABLE `ds.Person__located_in__City`
  OPTIONS (format = 'PARQUET', uris = ['gs://bucket/graph/snapshots/<ID>/edges/Person__located_in__City/part-00000.parquet'], enable_list_inference = TRUE);
CREATE OR REPLACE PROPERTY GRAPH `ds.travel`
NODE TABLES (
    `ds.City` AS `City` KEY (`cid`) LABEL `City` PROPERTIES (`cid`),
    `ds.Flight` AS `Flight` KEY (`carrier`, `number`) LABEL `Flight` PROPERTIES (`carrier`, `number`),
    `ds.Person` AS `Person` KEY (`pid`) LABEL `Person` PROPERTIES (`pid`, `name`)
)
EDGE TABLES (
    `ds.Flight__located_in__City` AS `Flight__located_in__City` KEY (`_src_carrier`, `_src_number`, `_dst_cid`)
        SOURCE KEY (`_src_carrier`, `_src_number`) REFERENCES `Flight` (`carrier`, `number`)
        DESTINATION KEY (`_dst_cid`) REFERENCES `City` (`cid`)
        LABEL `located_in` PROPERTIES (`gate`, CAST(NULL AS INT64) AS `since`),
    `ds.Person__booked__Flight` AS `Person__booked__Flight` KEY (`_src_pid`, `_dst_carrier`, `_dst_number`)
        SOURCE KEY (`_src_pid`) REFERENCES `Person` (`pid`)
        DESTINATION KEY (`_dst_carrier`, `_dst_number`) REFERENCES `Flight` (`carrier`, `number`)
        LABEL `booked` PROPERTIES (`seat`),
    `ds.Person__flew__Flight` AS `Person__flew__Flight` KEY (`_src_pid`, `_dst_carrier`, `_dst_number`)
        SOURCE KEY (`_src_pid`) REFERENCES `Person` (`pid`)
        DESTINATION KEY (`_dst_carrier`, `_dst_number`) REFERENCES `Flight` (`carrier`, `number`)
        LABEL `flew` PROPERTIES (`miles`),
    `ds.Person__knows__Person` AS `Person__knows__Person` KEY (`_src_pid`, `_dst_pid`)
        SOURCE KEY (`_src_pid`) REFERENCES `Person` (`pid`)
        DESTINATION KEY (`_dst_pid`) REFERENCES `Person` (`pid`)
        LABEL `knows` PROPERTIES (`since`),
    `ds.Person__located_in__City` AS `Person__located_in__City` KEY (`_src_pid`, `_dst_cid`)
        SOURCE KEY (`_src_pid`) REFERENCES `Person` (`pid`)
        DESTINATION KEY (`_dst_cid`) REFERENCES `City` (`cid`)
        LABEL `located_in` PROPERTIES (CAST(NULL AS STRING) AS `gate`, `since`)
);
