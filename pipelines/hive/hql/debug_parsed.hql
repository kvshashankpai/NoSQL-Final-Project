-- Export all parsed records for --debug-parsed fixture checks.

INSERT INTO TABLE out_parsed
SELECT
    record_number,
    batch_id,
    source_file,
    valid,
    reason,
    host,
    `timestamp`,
    log_date,
    log_hour,
    http_method,
    resource_path,
    protocol_version,
    status_code,
    bytes_transferred
FROM parsed_logs
ORDER BY record_number ASC;
