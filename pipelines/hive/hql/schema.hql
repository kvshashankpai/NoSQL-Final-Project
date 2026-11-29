-- Schema definitions for the Apache Hive NASA HTTP log ETL pipeline.

CREATE DATABASE IF NOT EXISTS ${hivevar:HIVE_DB};
USE ${hivevar:HIVE_DB};

CREATE EXTERNAL TABLE raw_staged (
    record_number BIGINT,
    source_file STRING,
    raw_line STRING
)
PARTITIONED BY (batch_id INT)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.RegexSerDe'
WITH SERDEPROPERTIES (
    "input.regex" = "^([0-9]+)\\t([^\\t]*)\\t([\\s\\S]*)\\z"
)
STORED AS TEXTFILE
LOCATION '${hivevar:RAW_LOC}';

CREATE TABLE parsed_logs (
    record_number BIGINT,
    source_file STRING,
    raw_line STRING,
    valid BOOLEAN,
    reason STRING,
    host STRING,
    `timestamp` STRING,
    log_date STRING,
    log_hour INT,
    http_method STRING,
    resource_path STRING,
    protocol_version STRING,
    status_code INT,
    bytes_transferred BIGINT
)
PARTITIONED BY (batch_id INT)
STORED AS ORC
LOCATION '${hivevar:PARSED_LOC}';

CREATE EXTERNAL TABLE out_batches (
    batch_id INT,
    record_count BIGINT,
    malformed_count BIGINT
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
STORED AS TEXTFILE
LOCATION '${hivevar:OUT_BATCHES_LOC}';

CREATE EXTERNAL TABLE out_q1 (
    batch_id INT,
    log_date STRING,
    status_code INT,
    request_count BIGINT,
    total_bytes BIGINT
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
STORED AS TEXTFILE
LOCATION '${hivevar:OUT_Q1_LOC}';

CREATE EXTERNAL TABLE out_q2 (
    batch_id INT,
    rank INT,
    resource_path STRING,
    request_count BIGINT,
    total_bytes BIGINT,
    distinct_host_count BIGINT
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
STORED AS TEXTFILE
LOCATION '${hivevar:OUT_Q2_LOC}';

CREATE EXTERNAL TABLE out_q3 (
    batch_id INT,
    log_date STRING,
    log_hour INT,
    error_request_count BIGINT,
    total_request_count BIGINT,
    error_rate DOUBLE,
    distinct_error_hosts BIGINT
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
STORED AS TEXTFILE
LOCATION '${hivevar:OUT_Q3_LOC}';

CREATE EXTERNAL TABLE out_malformed (
    source_file STRING,
    record_number BIGINT,
    batch_id INT,
    reason STRING,
    raw_line STRING
)
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
STORED AS TEXTFILE
LOCATION '${hivevar:OUT_MALFORMED_LOC}';
