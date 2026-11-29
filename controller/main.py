"""Run one NASA log analytics pipeline and load its results into PostgreSQL.

    python3 controller/main.py                                   # interactive menu
    python3 controller/main.py --pipeline mapreduce --batch-size 1000000
    python3 controller/main.py --pipeline hive --input A --input B --no-db
    python3 controller/main.py --list                            # stored runs
    python3 controller/main.py --report RUN_ID [--full]          # one stored run
    python3 controller/main.py --recover RUN_ID                  # resolve a run left RUNNING

Timing follows the brief: the timer starts before the adapter is launched and
stops after the result transaction commits. Input verification (SHA-256) and
the adapter's --engine-info check happen before the timer starts.
--no-db runs the adapter and validates its output without PostgreSQL; it is
for development only, because its runtime excludes the database load.
"""

import argparse
import json
import math
import os
import platform
import subprocess
import sys
import uuid
from datetime import datetime, timezone
from pathlib import Path
from time import perf_counter

REPO_ROOT = Path(__file__).resolve().parents[1]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from controller.adapters import StartError, canonical_name, launcher  # noqa: E402
from controller.validation import validate_output  # noqa: E402
from etl_common.config import (REPO_ROOT, default_batch_size, default_input_files,  # noqa: E402
                               load_config, load_dotenv, repo_path)
from etl_common.progress import PROGRESS_ENV, Progress  # noqa: E402
from scripts.verify_inputs import build_record, check_current, load_latest, write_record  # noqa: E402

BATCH_CHOICES = (100_000, 500_000, 1_000_000)
# Run outputs default to results/<run_id> (git-ignored). On WSL, point
# NOSQL_RUNS_DIR at the Linux file system so /mnt/c I/O does not distort timings.
RUNS = Path(os.environ.get("NOSQL_RUNS_DIR") or REPO_ROOT / "results")
VERIFICATION = Path(os.environ.get("NOSQL_VERIFICATION_DIR") or REPO_ROOT / "verification")
QUERY_TABLES = {
    "daily_traffic.jsonl": ("q1_daily_traffic", ("log_date", "status_code", "request_count",
                                                "total_bytes"), "log_date, status_code"),
    "top_resources.jsonl": ("q2_top_resources", ("rank", "resource_path", "request_count",
                                                "total_bytes", "distinct_host_count"), "rank"),
    "hourly_errors.jsonl": ("q3_hourly_errors", ("log_date", "log_hour", "error_request_count",
                                                "total_request_count", "error_rate",
                                                "distinct_error_hosts"), "log_date, log_hour"),
}


# ---------------------------------------------------------------- input / menu

def _interactive(config):
    configured = config["pipelines"]["adapters"]
    preferred = ("MapReduce", "Pig", "Hive", "MongoDB")
    by_name = {item["name"].lower(): item for item in configured}
    adapters = [by_name[name.lower()] for name in preferred if name.lower() in by_name]
    print("=" * 40 + "\n       NASA LOG ANALYTICS PROJECT\n" + "=" * 40)
    print("\nSelect Pipeline:")
    for i, item in enumerate(adapters, 1):
        print(f"{i}. {item['name']}")
    choice = int(input("\nYour choice: "))
    if choice < 1 or choice > len(adapters):
        raise ValueError("Invalid pipeline choice")
    pipeline = adapters[choice - 1]["name"]
    print("\nSelect Batch Size:\n1. 100,000\n2. 500,000\n3. 1,000,000\n4. Custom")
    size_choice = int(input("\nYour choice: "))
    batch = BATCH_CHOICES[size_choice - 1] if size_choice in (1, 2, 3) else int(input("Custom batch size: "))
    return pipeline, batch


def verified_inputs(inputs, encoding):
    """Reuse the latest verification record if it still matches; otherwise hash again (untimed)."""
    verification = load_latest(VERIFICATION)
    if verification is None or check_current(verification, inputs):
        print("Verifying input files (SHA-256, not part of the timed run)...", flush=True)
        verification = build_record(inputs, encoding)
        write_record(verification, VERIFICATION)
    return verification


def engine_info(command):
    result = subprocess.run(command + ["--engine-info"], cwd=REPO_ROOT, stdout=subprocess.PIPE,
                            stderr=subprocess.PIPE, encoding="utf-8", errors="replace")
    if result.returncode != 0:
        raise RuntimeError(f"Engine check failed (--engine-info):\n{result.stderr.strip()[-2000:]}")
    info = json.loads(result.stdout)
    if not isinstance(info, dict):
        raise ValueError("--engine-info must print a JSON object")
    return info


# ---------------------------------------------------------------- database

def _db_connect(**options):
    try:
        import psycopg
    except ImportError as e:
        raise RuntimeError("PostgreSQL loading requires psycopg; install requirements.txt") from e
    try:
        return psycopg.connect(
            host=os.getenv("PGHOST", "localhost"), port=os.getenv("PGPORT", "5432"),
            user=os.getenv("PGUSER", "etl"), password=os.getenv("PGPASSWORD", ""),
            dbname=os.getenv("PGDATABASE", "nosql_final_project"), autocommit=True,
            **options,
        )
    except Exception as e:
        raise RuntimeError(f"Could not connect to PostgreSQL: {e}. Check .env and start the database.") from e


def acquire_run_lock(conn, run_id):
    locked, = conn.execute("SELECT pg_try_advisory_lock(hashtextextended(%s, 0))",
                           (str(run_id),)).fetchone()
    if not locked:
        raise ValueError(f"Run {run_id} is still owned by an active controller.")


def insert_rows(conn, table, columns, values):
    # Identifiers come only from literals and QUERY_TABLES.
    with conn.cursor() as cursor:
        cursor.executemany(f"INSERT INTO public.{table} ({', '.join(columns)}) "
                           f"VALUES ({', '.join(['%s'] * len(columns))})", values)


def store_results(conn, run_id, pipeline, started_at, result):
    """All result rows and the run totals in one transaction."""
    data = result.data
    with conn.transaction():
        insert_rows(conn, "run_batches", ("run_id", "batch_id", "record_count", "malformed_count"),
                    [(run_id, r["batch_id"], r["record_count"], r["malformed_count"])
                     for r in data["batches.jsonl"]])
        insert_rows(conn, "malformed_samples",
                    ("run_id", "record_number", "batch_id", "source_file", "reason", "raw_line"),
                    [(run_id, r["record_number"], r["batch_id"], r["source_file"], r["reason"],
                      r["raw_line"].replace("\0", r"\u0000")) for r in data["malformed_samples.jsonl"]])
        insert_rows(conn, "phase_timings", ("run_id", "phase_name", "duration_seconds"),
                    [(run_id, r["phase_name"], r["duration_seconds"])
                     for r in data.get("phase_timings.jsonl", ())])
        for name, (table, fields, _) in QUERY_TABLES.items():
            insert_rows(conn, table, ("run_id", "pipeline_name", "batch_id", "executed_at") + fields,
                        [(run_id, pipeline, r["batch_id"], started_at, *(r[f] for f in fields))
                         for r in data[name]])
        conn.execute(
            """UPDATE public.runs SET total_records = %(total_records)s,
               total_batches = %(total_batches)s, malformed_count = %(malformed_count)s,
               average_batch_size = %(average_batch_size)s, results_committed_at = clock_timestamp()
               WHERE run_id = %(run_id)s""",
            {"run_id": run_id, **result.totals})


def write_completion(directory, run_id, elapsed, completed):
    """Durable record of the measured runtime, written after the commit (used by --recover)."""
    temporary = directory / "completion.tmp"
    with temporary.open("x", encoding="utf-8") as stream:
        json.dump({"run_id": str(run_id), "elapsed_seconds": elapsed,
                   "completed_at": completed.isoformat()}, stream, allow_nan=False)
        stream.flush()
        os.fsync(stream.fileno())
    temporary.replace(directory / "completion.json")


def publish(conn, run_id, elapsed, completed):
    changed = conn.execute(
        """UPDATE public.runs SET elapsed_seconds = %s, completed_at = %s, status = 'COMPLETED'
           WHERE run_id = %s AND status = 'RUNNING' AND results_committed_at IS NOT NULL""",
        (elapsed, completed, run_id))
    if changed.rowcount != 1:
        raise ValueError(f"Run {run_id} is not ready for publication.")


def record_failure(conn, run_id, message, *, allow_committed=False):
    conn.execute(
        """UPDATE public.runs SET status = 'FAILED', error_message = %s
           WHERE run_id = %s AND status = 'RUNNING' AND (%s OR results_committed_at IS NULL)""",
        (message.replace("\0", r"\u0000")[:8000], run_id, allow_committed))


def recover(conn, run_id):
    acquire_run_lock(conn, run_id)
    row = conn.execute("SELECT status, started_at, results_committed_at FROM public.runs "
                       "WHERE run_id = %s", (run_id,)).fetchone()
    if row is None:
        raise ValueError(f"Run {run_id} does not exist.")
    status, started, committed = row
    if status != "RUNNING":
        return status
    if committed is not None:
        try:
            record = json.loads((RUNS / str(run_id) / "completion.json").read_text(encoding="utf-8"))
            elapsed = record["elapsed_seconds"]
            completed = datetime.fromisoformat(record["completed_at"])
            if (record["run_id"] != str(run_id) or type(elapsed) not in (float, int)
                    or not math.isfinite(elapsed) or elapsed < 0 or completed.tzinfo is None
                    or completed < started):
                raise ValueError("invalid completion metadata")
        except (OSError, KeyError, TypeError, ValueError, OverflowError):
            pass
        else:
            publish(conn, run_id, elapsed, completed)
            return "COMPLETED"
    record_failure(conn, run_id, "Controller stopped without recoverable completion metadata.",
                   allow_committed=True)
    return "FAILED"


# ---------------------------------------------------------------- reporting

def report(conn, run_id):
    from psycopg.rows import dict_row

    with conn.cursor(row_factory=dict_row) as cursor:
        cursor.execute(
            """SELECT run_id, pipeline_name, engine_info->>'execution_mode' AS execution_mode,
               batch_size, started_at, completed_at, elapsed_seconds, total_records,
               total_batches, malformed_count, average_batch_size
               FROM public.runs WHERE run_id = %s AND status = 'COMPLETED'""", (run_id,))
        row = cursor.fetchone()
        if row is None:
            raise ValueError(f"Completed run {run_id} does not exist.")
        cursor.execute("SELECT batch_id, record_count, malformed_count FROM public.run_batches "
                       "WHERE run_id = %s ORDER BY batch_id", (run_id,))
        row["batches"] = cursor.fetchall()
        cursor.execute("SELECT phase_name, duration_seconds FROM public.phase_timings "
                       "WHERE run_id = %s ORDER BY timing_id", (run_id,))
        row["phase_timings"] = cursor.fetchall()
        for table, fields, order in QUERY_TABLES.values():
            cursor.execute(f"SELECT {', '.join(fields)} FROM public.{table} "
                           f"WHERE run_id = %s AND batch_id IS NULL ORDER BY {order}", (run_id,))
            row[table] = cursor.fetchall()
        return row


def summary(row):
    """A short run report; --full prints every whole-run result row instead."""
    lines = [
        f"Run {row['run_id']}",
        f"  pipeline        {row['pipeline_name']} ({row['execution_mode'] or 'unknown'} mode)",
        f"  batch size      {row['batch_size']:,}",
        f"  elapsed         {row['elapsed_seconds']:.1f} s  (adapter start to result commit)",
        f"  records         {row['total_records']:,}  in {row['total_batches']} batches, "
        f"average batch size {row['average_batch_size'] or 0:,.2f}",
        f"  malformed       {row['malformed_count']:,}",
    ]
    for phase in row["phase_timings"]:
        lines.append(f"  phase {phase['phase_name']:<12}{phase['duration_seconds']:.1f} s")
    if row["batches"]:
        lines.append("  batches         " + ", ".join(
            f"{b['batch_id']}: {b['record_count']:,} ({b['malformed_count']} malformed)"
            for b in row["batches"]))
    q1, q2, q3 = row["q1_daily_traffic"], row["q2_top_resources"], row["q3_hourly_errors"]
    days = sorted({r["log_date"] for r in q1})
    lines.append(f"  Q1 daily traffic   {len(q1)} rows, {len(days)} days"
                 + (f" ({days[0]} to {days[-1]})" if days else ""))
    lines.append(f"  Q2 top resources   {len(q2)} rows" + ("; top 5:" if q2 else ""))
    for r in q2[:5]:
        lines.append(f"      {r['rank']:>2}. {r['resource_path']}  {r['request_count']:,} requests, "
                     f"{r['distinct_host_count']:,} hosts")
    lines.append(f"  Q3 hourly errors   {len(q3)} hours (an error is HTTP status 400-599)")
    if q3:
        worst = max(q3, key=lambda r: (r["error_rate"], r["error_request_count"]))
        lines.append(f"      highest error rate {float(worst['error_rate']):.4f} on {worst['log_date']} "
                     f"{worst['log_hour']:02d}:00 ({worst['error_request_count']} of "
                     f"{worst['total_request_count']} requests)")
    return "\n".join(lines)


def list_runs(conn):
    rows = conn.execute(
        """SELECT run_id, pipeline_name, engine_info->>'execution_mode', status, batch_size,
           elapsed_seconds, total_records, started_at FROM public.runs ORDER BY started_at""").fetchall()
    print(f"{'run_id':<36}  {'pipeline':<9}  {'mode':<10}  {'status':<9}  {'batch':>9}  "
          f"{'elapsed_s':>9}  {'records':>9}  started (UTC)")
    for run_id, name, mode, status, batch, elapsed, records, started in rows:
        print(f"{str(run_id):<36}  {name:<9}  {mode or '-':<10}  {status:<9}  {batch:>9,}  "
              f"{'' if elapsed is None else f'{elapsed:.1f}':>9}  "
              f"{'' if records is None else records:>9}  {started:%Y-%m-%d %H:%M:%S}")


# ---------------------------------------------------------------- one run

def execute(pipeline, batch_size, inputs=None, output_dir=None, no_db=False, debug_parsed=False,
            full=False, *, run_id=None, progress=None):
    progress = progress or Progress()
    config = load_config()
    pipeline = canonical_name(pipeline)
    inputs = [repo_path(p).resolve() for p in (inputs or default_input_files(config))]
    if batch_size <= 0:
        raise ValueError("Batch size must be a positive integer")
    for path in inputs:
        if not path.is_file():
            raise FileNotFoundError(f"Input file not found: {path}")
    run_id = run_id or uuid.uuid4()
    directory = RUNS / str(run_id)
    out = Path(output_dir).resolve() if output_dir else directory / "output"
    if out.exists():
        raise FileExistsError(f"Run output already exists: {out}")
    command = launcher(pipeline)
    # Untimed preparation: engine check and input verification.
    with progress.stage("prepare", "Check the engine and verify inputs"):
        engine = engine_info(command)
        verification = None if no_db else verified_inputs(inputs, config["dataset"]["encoding"])
    command += ["--batch-size", str(batch_size), "--output-dir", str(out)]
    for p in inputs:
        command += ["--input", str(p)]
    if debug_parsed:
        command.append("--debug-parsed")
    directory.mkdir(parents=True, exist_ok=True)
    out.parent.mkdir(parents=True, exist_ok=True)
    log_path = directory / "adapter.log"
    env = os.environ.copy()
    if progress.path is not None:
        env[PROGRESS_ENV] = str(progress.path.resolve())

    conn = None if no_db else _db_connect()
    try:
        if conn is not None:
            from psycopg.types.json import Jsonb
            acquire_run_lock(conn, run_id)
        print(f"Starting {pipeline} run {run_id} ({engine.get('execution_mode', 'unknown')} mode, "
              f"batch size {batch_size:,})\nAdapter log: {log_path}", flush=True)
        started_at = datetime.now(timezone.utc)
        start = perf_counter()
        progress.emit("clock_start", at=start)
        try:
            if conn is not None:
                environment = {"platform": platform.platform(), "architecture": platform.machine(),
                               "python": platform.python_version(),
                               "postgresql": conn.info.server_version}
                conn.execute(
                    """INSERT INTO public.runs (run_id, pipeline_name, batch_size, status, started_at,
                       input_files, engine_info, environment)
                       VALUES (%s, %s, %s, 'RUNNING', %s, %s, %s, %s)""",
                    (run_id, pipeline, batch_size, started_at, Jsonb(verification["files"]),
                     Jsonb(engine), Jsonb(environment)))
            with progress.stage("engine", f"Run {pipeline} adapter"):
                with log_path.open("wb") as log:
                    adapter = subprocess.run(command, cwd=REPO_ROOT, stdout=log, stderr=subprocess.STDOUT, env=env)
                if adapter.returncode != 0:
                    tail = log_path.read_bytes()[-2000:].decode("utf-8", "replace")
                    raise RuntimeError(f"{pipeline} adapter exited with {adapter.returncode}:\n{tail}")
            with progress.stage("validate", "Validate output rows and counts"):
                check = validate_output(out, batch_size, require_parsed=debug_parsed)
                if not check.ok:
                    raise RuntimeError("Output validation failed:\n" + "\n".join(check.errors[:30]))
                if conn is not None:
                    problems = check_current(verification, inputs)
                    if problems:
                        raise ValueError("Inputs changed during the run:\n" + "\n".join(problems))
            if conn is None:
                end = perf_counter()
                elapsed = end - start
                progress.emit("clock_stop", at=end)
                avg = check.totals["average_batch_size"]
                print(f"SUCCESS (database not loaded): {pipeline}; {check.totals['total_records']:,} records; "
                      f"{check.totals['total_batches']} batches; {check.totals['malformed_count']} malformed; "
                      f"average batch {avg if avg is None else f'{avg:,.2f}'}; {elapsed:.1f} s "
                      f"(excludes the PostgreSQL load; do not use for runtime comparisons)\nOutput: {out}")
                return 0
            with progress.stage("commit", "Write results and commit in PostgreSQL"):
                store_results(conn, run_id, pipeline, started_at, check)
                end = perf_counter()
                elapsed = end - start
                progress.emit("clock_stop", at=end)
            completed_at = datetime.now(timezone.utc)
            with progress.stage("publish", "Save elapsed time and completion status"):
                write_completion(directory, run_id, elapsed, completed_at)
                publish(conn, run_id, elapsed, completed_at)
        except (Exception, KeyboardInterrupt) as error:
            if conn is not None and not conn.closed:
                try:
                    record_failure(conn, run_id, str(error) or type(error).__name__)
                except Exception as failure_error:
                    print(f"Could not record failure in PostgreSQL: {failure_error}", file=sys.stderr)
                print(f"Run {run_id} stopped. Use --recover {run_id} to resolve it if it stays RUNNING.",
                      file=sys.stderr)
            raise
        row = report(conn, run_id)
        print(json.dumps(row, indent=2, default=str) if full else summary(row))
        return 0
    finally:
        if conn is not None:
            conn.close()


def main(argv=None):
    load_dotenv()
    config = load_config()
    names = [a["name"].lower() for a in config["pipelines"]["adapters"]]
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--pipeline", type=str.lower, choices=names)
    ap.add_argument("--batch-size", type=int)
    ap.add_argument("--input", action="append", help="Input path; repeat to preserve source order")
    ap.add_argument("--output-dir", help="Fresh output directory (default: <runs dir>/<run-id>/output)")
    ap.add_argument("--no-db", action="store_true",
                    help="Run and validate without PostgreSQL (development only; not a benchmark)")
    ap.add_argument("--debug-parsed", action="store_true", help="Ask the adapter to write parsed_records.jsonl")
    ap.add_argument("--full", action="store_true", help="Print every whole-run result row as JSON")
    ap.add_argument("--run-id", type=uuid.UUID, help="UUID supplied by a caller following the run")
    ap.add_argument("--progress-file", type=Path, help="Append timestamped execution events to this file")
    stored = ap.add_mutually_exclusive_group()
    stored.add_argument("--list", action="store_true", help="List stored runs")
    stored.add_argument("--report", type=uuid.UUID, metavar="RUN_ID", help="Show a completed run")
    stored.add_argument("--recover", type=uuid.UUID, metavar="RUN_ID", help="Resolve a run left RUNNING")
    args = ap.parse_args(argv)
    progress = Progress(args.progress_file)
    try:
        if args.list or args.report or args.recover:
            conn = _db_connect()
            try:
                if args.list:
                    list_runs(conn)
                elif args.recover:
                    print(f"{args.recover}: {recover(conn, args.recover)}")
                else:
                    row = report(conn, args.report)
                    print(json.dumps(row, indent=2, default=str) if args.full else summary(row))
            finally:
                conn.close()
            return 0
        pipeline, batch = args.pipeline, args.batch_size
        if not pipeline:
            pipeline, batch = _interactive(config)
        elif batch is None:
            batch = default_batch_size(config)
        result = execute(pipeline, batch, args.input, args.output_dir, args.no_db, args.debug_parsed, args.full,
                         run_id=args.run_id, progress=progress)
        progress.emit("completed")
        return result
    except (ValueError, StartError, FileNotFoundError, FileExistsError) as exc:
        progress.emit("failed", detail=str(exc))
        print(f"Cannot start run: {exc}", file=sys.stderr)
        return 2
    except Exception as exc:
        progress.emit("failed", detail=str(exc))
        print(f"FAILED: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
