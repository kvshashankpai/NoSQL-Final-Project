-- Optional debug table for --debug-parsed fixture validation runs.

CREATE EXTERNAL TABLE out_parsed (
    record_number BIGINT,
    batch_id INT,
    source_file STRING,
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
ROW FORMAT SERDE 'org.apache.hadoop.hive.serde2.JsonSerDe'
STORED AS TEXTFILE
LOCATION '${hivevar:OUT_PARSED_LOC}';
