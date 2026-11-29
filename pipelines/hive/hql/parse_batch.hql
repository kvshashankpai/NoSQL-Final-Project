-- Register and parse one staged batch partition into parsed_logs.
-- Expects hivevar parameters: BATCH_ID, BATCH_DIR

ALTER TABLE raw_staged ADD IF NOT EXISTS PARTITION (batch_id=${hivevar:BATCH_ID})
LOCATION '${hivevar:BATCH_DIR}';

INSERT OVERWRITE TABLE parsed_logs PARTITION (batch_id=${hivevar:BATCH_ID})
SELECT
    record_number,
    source_file,
    CASE WHEN reason IS NOT NULL THEN raw_line ELSE CAST(NULL AS STRING) END AS raw_line,
    (reason IS NULL) AS valid,
    reason,
    CASE WHEN reason IS NULL THEN g_host ELSE CAST(NULL AS STRING) END AS host,
    CASE WHEN reason IS NULL THEN g_ts ELSE CAST(NULL AS STRING) END AS `timestamp`,
    CASE WHEN reason IS NULL THEN concat(
        ts_y_str, '-',
        CASE ts_mon
            WHEN 'Jan' THEN '01' WHEN 'Feb' THEN '02' WHEN 'Mar' THEN '03'
            WHEN 'Apr' THEN '04' WHEN 'May' THEN '05' WHEN 'Jun' THEN '06'
            WHEN 'Jul' THEN '07' WHEN 'Aug' THEN '08' WHEN 'Sep' THEN '09'
            WHEN 'Oct' THEN '10' WHEN 'Nov' THEN '11' WHEN 'Dec' THEN '12'
        END,
        '-', ts_d_str
    ) ELSE CAST(NULL AS STRING) END AS log_date,
    CASE WHEN reason IS NULL THEN CAST(ts_hh_str AS INT) ELSE CAST(NULL AS INT) END AS log_hour,
    CASE WHEN reason IS NULL AND size(tokens) >= 1 THEN tokens[0] ELSE CAST(NULL AS STRING) END AS http_method,
    CASE WHEN reason IS NULL AND size(tokens) IN (2, 3) THEN tokens[1] ELSE CAST(NULL AS STRING) END AS resource_path,
    CASE WHEN reason IS NULL AND size(tokens) = 3 THEN tokens[2] ELSE CAST(NULL AS STRING) END AS protocol_version,
    CASE WHEN reason IS NULL THEN CAST(g_status AS INT) ELSE CAST(NULL AS INT) END AS status_code,
    CASE
        WHEN reason IS NOT NULL THEN CAST(NULL AS BIGINT)
        WHEN g_bytes IS NULL OR g_bytes = '-' OR bytes_norm = '' THEN 0L
        ELSE CAST(bytes_norm AS BIGINT)
    END AS bytes_transferred
FROM (
    SELECT
        record_number,
        source_file,
        raw_line,
        g_host,
        g_ts,
        ts_y_str,
        ts_mon,
        ts_d_str,
        ts_hh_str,
        g_status,
        g_bytes,
        bytes_norm,
        CASE
            WHEN req_trim = '' OR req_trim = '-' THEN array()
            ELSE split(req_trim, '[ \\t]+')
        END AS tokens,
        CASE
            WHEN is_blank THEN 'BLANK_LINE'
            WHEN has_nul THEN 'NUL_BYTE'
            WHEN NOT outer_ok THEN 'BAD_STRUCTURE'
            WHEN g_host = '-' THEN 'BAD_HOST'
            WHEN NOT (
                ts_ok_fmt
                AND CAST(ts_y_str AS INT) >= 1
                AND CAST(ts_d_str AS INT) >= 1
                AND CAST(ts_d_str AS INT) <= (
                    CASE
                        WHEN ts_mon IN ('Jan', 'Mar', 'May', 'Jul', 'Aug', 'Oct', 'Dec') THEN 31
                        WHEN ts_mon IN ('Apr', 'Jun', 'Sep', 'Nov') THEN 30
                        WHEN (CAST(ts_y_str AS INT) % 4 = 0 AND (CAST(ts_y_str AS INT) % 100 != 0 OR CAST(ts_y_str AS INT) % 400 = 0)) THEN 29
                        ELSE 28
                    END
                )
                AND CAST(ts_hh_str AS INT) <= 23
                AND CAST(ts_mi_str AS INT) <= 59
                AND CAST(ts_ss_str AS INT) <= 59
                AND CAST(ts_oh_str AS INT) <= 23
                AND CAST(ts_om_str AS INT) <= 59
            ) THEN 'BAD_TIMESTAMP'
            WHEN NOT (g_status RLIKE '^[0-9]{3}\\z') THEN 'BAD_STATUS'
            WHEN g_bytes IS NOT NULL AND g_bytes != '-' AND NOT (
                g_bytes RLIKE '^[0-9]+\\z'
                AND (
                    length(bytes_norm) < 19
                    OR (length(bytes_norm) = 19 AND bytes_norm <= '9223372036854775807')
                )
            ) THEN 'BAD_BYTES'
            ELSE CAST(NULL AS STRING)
        END AS reason
    FROM (
        SELECT
            record_number,
            source_file,
            raw_line,
            is_blank,
            has_nul,
            outer_ok,
            g_host,
            g_ts,
            g_status,
            g_bytes,
            (g_ts RLIKE '^([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\\z') AS ts_ok_fmt,
            regexp_extract(g_ts, '^([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\\z', 1) AS ts_d_str,
            regexp_extract(g_ts, '^([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\\z', 2) AS ts_mon,
            regexp_extract(g_ts, '^([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\\z', 3) AS ts_y_str,
            regexp_extract(g_ts, '^([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\\z', 4) AS ts_hh_str,
            regexp_extract(g_ts, '^([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\\z', 5) AS ts_mi_str,
            regexp_extract(g_ts, '^([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\\z', 6) AS ts_ss_str,
            regexp_extract(g_ts, '^([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\\z', 8) AS ts_oh_str,
            regexp_extract(g_ts, '^([0-9]{2})/(Jan|Feb|Mar|Apr|May|Jun|Jul|Aug|Sep|Oct|Nov|Dec)/([0-9]{4}):([0-9]{2}):([0-9]{2}):([0-9]{2}) ([+-])([0-9]{2})([0-9]{2})\\z', 9) AS ts_om_str,
            regexp_replace(g_req, '^[ \\t]+|[ \\t]+\\z', '') AS req_trim,
            regexp_replace(g_bytes, '^0+', '') AS bytes_norm
        FROM (
            SELECT
                record_number,
                source_file,
                raw_line,
                (raw_line = '') AS is_blank,
                (raw_line RLIKE '\\x00') AS has_nul,
                (raw_line RLIKE '^([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+\\[([^\\]]*)\\][ \\t]+"([\\s\\S]*)"[ \\t]+([^ \\t]+)(?:[ \\t]+([^ \\t]+))?[ \\t]*\\z') AS outer_ok,
                regexp_extract(raw_line, '^([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+\\[([^\\]]*)\\][ \\t]+"([\\s\\S]*)"[ \\t]+([^ \\t]+)(?:[ \\t]+([^ \\t]+))?[ \\t]*\\z', 1) AS g_host,
                regexp_extract(raw_line, '^([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+\\[([^\\]]*)\\][ \\t]+"([\\s\\S]*)"[ \\t]+([^ \\t]+)(?:[ \\t]+([^ \\t]+))?[ \\t]*\\z', 4) AS g_ts,
                regexp_extract(raw_line, '^([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+\\[([^\\]]*)\\][ \\t]+"([\\s\\S]*)"[ \\t]+([^ \\t]+)(?:[ \\t]+([^ \\t]+))?[ \\t]*\\z', 5) AS g_req,
                regexp_extract(raw_line, '^([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+\\[([^\\]]*)\\][ \\t]+"([\\s\\S]*)"[ \\t]+([^ \\t]+)(?:[ \\t]+([^ \\t]+))?[ \\t]*\\z', 6) AS g_status,
                regexp_extract(raw_line, '^([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+([^ \\t]+)[ \\t]+\\[([^\\]]*)\\][ \\t]+"([\\s\\S]*)"[ \\t]+([^ \\t]+)(?:[ \\t]+([^ \\t]+))?[ \\t]*\\z', 7) AS g_bytes
            FROM raw_staged
            WHERE batch_id = ${hivevar:BATCH_ID}
        ) AS s
    ) AS t
) AS v;
