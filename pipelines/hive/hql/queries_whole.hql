-- Whole-run analytical queries Q1, Q2, Q3 and first-100 malformed samples.
-- Expects hivevar parameters: TOP_N, SAMPLE_LIMIT

INSERT INTO TABLE out_q1
SELECT
    CAST(NULL AS INT) AS batch_id,
    log_date,
    status_code,
    COUNT(*) AS request_count,
    SUM(bytes_transferred) AS total_bytes
FROM parsed_logs
WHERE valid = true
GROUP BY log_date, status_code;

INSERT INTO TABLE out_q2
SELECT
    CAST(NULL AS INT) AS batch_id,
    CAST(ROW_NUMBER() OVER (ORDER BY request_count DESC, resource_path ASC) AS INT) AS rank,
    resource_path,
    request_count,
    total_bytes,
    distinct_host_count
FROM (
    SELECT
        resource_path,
        COUNT(*) AS request_count,
        SUM(bytes_transferred) AS total_bytes,
        COUNT(DISTINCT host) AS distinct_host_count
    FROM parsed_logs
    WHERE valid = true AND resource_path IS NOT NULL
    GROUP BY resource_path
    ORDER BY request_count DESC, resource_path ASC
    LIMIT ${hivevar:TOP_N}
) q2_whole;

INSERT INTO TABLE out_q3
SELECT
    CAST(NULL AS INT) AS batch_id,
    log_date,
    log_hour,
    error_request_count,
    total_request_count,
    CAST(error_request_count AS DOUBLE) / CAST(total_request_count AS DOUBLE) AS error_rate,
    distinct_error_hosts
FROM (
    SELECT
        log_date,
        log_hour,
        SUM(CASE WHEN status_code BETWEEN 400 AND 599 THEN 1L ELSE 0L END) AS error_request_count,
        COUNT(*) AS total_request_count,
        COUNT(DISTINCT CASE WHEN status_code BETWEEN 400 AND 599 THEN host ELSE CAST(NULL AS STRING) END) AS distinct_error_hosts
    FROM parsed_logs
    WHERE valid = true
    GROUP BY log_date, log_hour
) q3_whole;

INSERT INTO TABLE out_malformed
SELECT
    source_file,
    record_number,
    batch_id,
    reason,
    raw_line
FROM parsed_logs
WHERE valid = false
ORDER BY record_number ASC
LIMIT ${hivevar:SAMPLE_LIMIT};
