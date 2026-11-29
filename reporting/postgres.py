"""Read completed run results from the shared relational database."""

from psycopg import sql
from psycopg.rows import dict_row

from controller.main import _db_connect

QUERIES = {
    "Q1 · Daily traffic": ("q1_daily_traffic", "log_date, status_code", "log_date, status_code, request_count, total_bytes"),
    "Q2 · Top 20 resources": ("q2_top_resources", "rank", "rank, resource_path, request_count, total_bytes, distinct_host_count"),
    "Q3 · Hourly errors": ("q3_hourly_errors", "log_date, log_hour", "log_date, log_hour, error_request_count, total_request_count, error_rate, distinct_error_hosts"),
}


def _read(statement, parameters=()):
    with _db_connect(connect_timeout=3) as connection, connection.cursor(row_factory=dict_row) as cursor:
        cursor.execute(statement, parameters)
        return cursor.fetchall()


def recent_runs(limit=20):
    return _read("""SELECT run_id, pipeline_name, batch_size, completed_at, elapsed_seconds
                    FROM public.runs WHERE status = 'COMPLETED'
                    ORDER BY completed_at DESC, run_id LIMIT %s""", (limit,))


def run_summary(run_id):
    rows = _read("""SELECT status, pipeline_name, batch_size, completed_at, elapsed_seconds,
                           total_records, total_batches, malformed_count, average_batch_size,
                           error_message, results_committed_at
                    FROM public.runs WHERE run_id = %s""", (run_id,))
    return rows[0] if rows else None


def result_rows(run_id, query, batch_id):
    table, order, columns = QUERIES[query]
    statement = sql.SQL("""SELECT {columns} FROM public.{table} AS q
        WHERE q.run_id = %s AND q.batch_id IS NOT DISTINCT FROM %s::integer
        AND EXISTS (SELECT 1 FROM public.runs r WHERE r.run_id = q.run_id AND r.status = 'COMPLETED')
        ORDER BY {order}""").format(
        columns=sql.SQL(columns), table=sql.Identifier(table), order=sql.SQL(order),
    )
    return _read(statement, (run_id, batch_id))


def batch_summary(run_id, batch_id):
    rows = _read("""SELECT b.record_count, b.malformed_count
                    FROM public.run_batches b JOIN public.runs r USING (run_id)
                    WHERE b.run_id = %s AND b.batch_id = %s AND r.status = 'COMPLETED'""",
                 (run_id, batch_id))
    return rows[0] if rows else None


def phase_timings(run_id):
    return _read("""SELECT p.phase_name AS phase, p.duration_seconds AS seconds
                    FROM public.phase_timings p JOIN public.runs r USING (run_id)
                    WHERE p.run_id = %s AND r.status = 'COMPLETED' ORDER BY p.timing_id""", (run_id,))
