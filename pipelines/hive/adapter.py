#!/usr/bin/env python3
"""Apache Hive ETL adapter for the NASA HTTP log analytics project.

Stages raw ISO-8859-1 input files with the shared staging module, executes
HiveQL scripts (RegexSerDe external table -> ORC parsed table -> Q1/Q2/Q3
aggregations -> JsonSerDe outputs) via Beeline, and emits the common JSONL
output contract.
"""

import argparse
import gzip
import json
import os
import shutil
import subprocess
import sys
import time
from pathlib import Path
from uuid import uuid4
from xml.sax.saxutils import escape as xml_escape

REPO_ROOT = Path(__file__).resolve().parents[2]
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from controller.outputs import REQUIRED_FILES, SAMPLE_LIMIT, TOP_N  # noqa: E402
from etl_common.config import (  # noqa: E402
    default_batch_size,
    default_input_files,
    hadoop_execution_mode,
    load_dotenv,
    repo_path,
)
from etl_common.staging import write_staged_batches  # noqa: E402
from etl_common.progress import Progress  # noqa: E402

HERE = Path(__file__).resolve().parent
HQL_DIR = HERE / "hql"
DEFAULT_HIVE_HOME = Path("/usr/local/hive")
GZ_CHUNK_BYTES = 8 * 1024 * 1024


def _find_home(env_var, fallback_dir, probe_bin):
    configured = os.environ.get(env_var)
    if configured:
        return Path(configured).expanduser().resolve()
    on_path = shutil.which(probe_bin)
    if on_path:
        return Path(on_path).resolve().parent.parent
    if fallback_dir and (fallback_dir / "bin" / probe_bin).is_file():
        return fallback_dir
    return None


def _executable(env_var, name, fallback_dir=None):
    home = _find_home(env_var, fallback_dir, name)
    candidate = str(home / "bin" / name) if home else name
    resolved = shutil.which(candidate)
    if resolved is None:
        raise ValueError(
            f"{name} was not found. Ensure {env_var} is set or {name} is on PATH."
        )
    return resolved


def _tool_env(extra_conf_dir=None):
    env = os.environ.copy()
    path_entries = []
    for var, fallback, probe in (
        ("JAVA_HOME", None, "java"),
        ("HADOOP_HOME", None, "hadoop"),
        ("HIVE_HOME", DEFAULT_HIVE_HOME, "beeline"),
    ):
        home = _find_home(var, fallback, probe)
        if home is not None:
            env[var] = str(home)
            path_entries.append(str(home / "bin"))
    if path_entries:
        env["PATH"] = os.pathsep.join(path_entries + [env.get("PATH", "")])
    if extra_conf_dir is not None:
        env["HIVE_CONF_DIR"] = str(extra_conf_dir)
        # Keep Beeline history and user-level state inside this run's work dir.
        run_home = str(extra_conf_dir.parent)
        env["HOME"] = run_home
        env["HADOOP_OPTS"] = f'{env.get("HADOOP_OPTS", "").strip()} -Duser.home={run_home}'.strip()
    # Hive 4 defaults HADOOP_HEAPSIZE to 256 MB, which exhausts heap during
    # multi-batch embedded Beeline / LocalJobRunner runs.
    env.setdefault("HADOOP_HEAPSIZE", "2048")
    env.setdefault("HADOOP_HEAPSIZE_MAX", env["HADOOP_HEAPSIZE"])
    return env


def _requested_mode():
    """The shared Hadoop execution mode (config or HADOOP_EXECUTION_MODE).

    HIVE_EXECUTION_MODE overrides it for Hive alone; "hdfs" is accepted as a
    synonym for "yarn". Benchmarks should leave it unset so that Pig,
    MapReduce and Hive run in the same mode.
    """
    override = os.environ.get("HIVE_EXECUTION_MODE")
    mode = (override or hadoop_execution_mode()).strip().lower()
    if mode == "hdfs":
        mode = "yarn"
    if mode not in ("local", "yarn"):
        raise ValueError(f"Unsupported Hive execution mode {mode!r}; expected local or yarn")
    return mode


def _detect_execution_mode(env):
    """Return (mode, fs.defaultFS) for the requested mode, failing if yarn is unavailable."""
    if _requested_mode() == "local":
        return "local", "file:///"
    hdfs = shutil.which("hdfs", path=env.get("PATH"))
    if hdfs is None:
        raise ValueError("yarn execution mode needs the hdfs command on PATH")
    proc = subprocess.run(
        [hdfs, "getconf", "-confKey", "fs.defaultFS"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        encoding="utf-8",
        errors="replace",
    )
    default_fs = proc.stdout.strip() if proc.returncode == 0 else ""
    if not default_fs.startswith("hdfs://"):
        raise ValueError(
            f"yarn execution mode needs fs.defaultFS on HDFS, but it is {default_fs or 'unset'!r}; "
            "start HDFS and YARN or set HADOOP_EXECUTION_MODE=local"
        )
    return "yarn", default_fs


def engine_info():
    env = _tool_env()
    beeline = _executable("HIVE_HOME", "beeline", DEFAULT_HIVE_HOME)
    hadoop = _executable("HADOOP_HOME", "hadoop")
    java = _executable("JAVA_HOME", "java")
    mode, default_fs = _detect_execution_mode(env)

    def _first_match(cmd, prefixes):
        res = subprocess.run(
            cmd,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            check=True,
            encoding="utf-8",
            errors="replace",
        )
        for line in res.stdout.splitlines():
            low = line.strip().lower()
            if any(low.startswith(p) for p in prefixes):
                return line.strip()
        raise ValueError(f"Could not parse version output from {' '.join(cmd)}")

    return {
        "pipeline": "Hive",
        "execution_mode": mode,
        "fs_default_fs": default_fs,
        "hive": _first_match([beeline, "--version"], ("beeline version", "apache hive", "hive ")),
        "hadoop": _first_match([hadoop, "version"], ("hadoop ",)),
        "java": _first_match([java, "-version"], ("openjdk version", "java version")),
        "adapter": "pipelines/hive/adapter.py",
    }


def _prepare_inputs(inputs, work_dir):
    """Return paths ready for etl_common.staging, decompressing .gz files if supplied."""
    resolved = []
    decomp_root = work_dir / "decompressed"
    for idx, path in enumerate(inputs):
        if any(ch in path.name for ch in "\t\r\n"):
            raise ValueError(
                f"Input basename cannot contain a tab or line break: {path.name!r}"
            )
        if path.suffix.lower() == ".gz":
            out_dir = decomp_root / str(idx)
            out_dir.mkdir(parents=True, exist_ok=True)
            target = out_dir / path.stem
            with gzip.open(path, "rb") as src, target.open("wb") as dst:
                while True:
                    chunk = src.read(GZ_CHUNK_BYTES)
                    if not chunk:
                        break
                    dst.write(chunk)
            resolved.append(target)
        else:
            resolved.append(path)
    return resolved


def _render_template(template_name, params):
    text = (HQL_DIR / template_name).read_text(encoding="utf-8")
    for key, value in params.items():
        text = text.replace(f"${{hivevar:{key}}}", str(value))
    return text


def _write_hive_site(conf_dir, work_dir, warehouse_uri, local_mode):
    conf_dir.mkdir(parents=True, exist_ok=True)
    scratch = work_dir / "scratch"
    scratch.mkdir(parents=True, exist_ok=True)
    metastore_db = work_dir / "metastore_db"
    props = [
        ("javax.jdo.option.ConnectionURL", f"jdbc:derby:;databaseName={metastore_db};create=true"),
        ("hive.metastore.warehouse.dir", warehouse_uri),
        ("hive.exec.local.scratchdir", str(scratch)),
        ("hive.metastore.schema.verification", "false"),
        ("datanucleus.schema.autoCreateAll", "true"),
        ("textinputformat.record.delimiter", "__NEWLINE_ENTITY__"),
        ("hive.exec.mode.local.auto", "true" if local_mode else "false"),
        ("hive.execution.engine", "mr" if local_mode else "tez"),
    ]
    if local_mode:
        props.extend([
            ("fs.defaultFS", "file:///"),
            ("mapreduce.framework.name", "local"),
        ])
    lines = ['<?xml version="1.0" encoding="UTF-8"?>', "<configuration>"]
    for name, value in props:
        escaped = xml_escape(value).replace("__NEWLINE_ENTITY__", "&#10;")
        lines.append(f"  <property><name>{xml_escape(name)}</name><value>{escaped}</value></property>")
    lines.append("</configuration>\n")
    (conf_dir / "hive-site.xml").write_text("\n".join(lines), encoding="utf-8", newline="\n")


def _run_logged(cmd, cwd, env, log_path):
    with log_path.open("ab") as log:
        log.write(f"\n$ {' '.join(cmd)}\n".encode("utf-8"))
        log.flush()
        proc = subprocess.run(cmd, cwd=cwd, env=env, stdout=log, stderr=subprocess.STDOUT)
    if proc.returncode != 0:
        with log_path.open("rb") as log:
            size = log.seek(0, os.SEEK_END)
            log.seek(max(0, size - 3000))
            tail = log.read().decode("utf-8", errors="replace")
        raise RuntimeError(f"{Path(cmd[0]).name} exited with {proc.returncode}.\n{tail}")


def _collect_part_rows(table_dir):
    rows = []
    if not table_dir.is_dir():
        return rows
    for entry in sorted(table_dir.iterdir()):
        if not entry.is_file() or entry.name.startswith((".", "_")):
            continue
        with entry.open("rb") as f:
            for raw in f:
                line = raw.decode("utf-8").rstrip("\r\n")
                if line:
                    rows.append(json.loads(line))
    return rows


def _write_jsonl(path, rows):
    with path.open("w", encoding="utf-8", newline="\n") as f:
        for row in rows:
            f.write(json.dumps(row, ensure_ascii=False) + "\n")


def run_adapter(inputs, batch_size, output_dir, debug_parsed):
    if batch_size <= 0:
        raise ValueError("Batch size must be a positive integer.")
    missing = [str(p) for p in inputs if not p.is_file()]
    if missing:
        raise FileNotFoundError("Input file(s) not found: " + ", ".join(missing))

    output_dir.mkdir(parents=True, exist_ok=True)
    if any(output_dir.iterdir()):
        raise ValueError(f"Output directory must be empty: {output_dir}")

    work = output_dir / "_work"
    work.mkdir()
    staging_dir = work / "staging"
    out_names = REQUIRED_FILES + (["parsed_records.jsonl"] if debug_parsed else [])
    timings = []
    progress = Progress.from_env()

    try:
        t0 = time.perf_counter()
        with progress.stage("read", "Read input files and stage batches"):
            prepared_inputs = _prepare_inputs(inputs, work)
            batch_meta = write_staged_batches(prepared_inputs, batch_size, staging_dir)
        timings.append({"phase_name": "staging", "duration_seconds": time.perf_counter() - t0})

        staged_out = work / "staged_out"
        staged_out.mkdir()

        if not batch_meta:
            for name in out_names:
                (staged_out / name).write_text("", encoding="utf-8", newline="\n")
        else:
            t_setup = time.perf_counter()
            with progress.stage("hive_setup", "Configure Hive and prepare its metastore"):
                base_env = _tool_env()
                mode, _ = _detect_execution_mode(base_env)
                local_mode = mode == "local"
                beeline = _executable("HIVE_HOME", "beeline", DEFAULT_HIVE_HOME)
                schematool = _executable("HIVE_HOME", "schematool", DEFAULT_HIVE_HOME)
                hdfs = _executable("HADOOP_HOME", "hdfs") if not local_mode else None

                conf_dir = work / "conf"
                log_path = work / "engine.log"
                hive_local_root = work / "hive_tables"
                hive_local_root.mkdir()
                hdfs_root = f"/tmp/nosql-hive-{uuid4().hex}"
                table_root_uri = f"file://{hive_local_root}" if local_mode else hdfs_root
                warehouse_uri = f"{table_root_uri}/warehouse"

                _write_hive_site(conf_dir, work, warehouse_uri, local_mode)
                hive_env = _tool_env(extra_conf_dir=conf_dir)

                if not local_mode:
                    _run_logged([hdfs, "dfs", "-mkdir", "-p", f"{hdfs_root}/staging"], work, hive_env, log_path)
                    for batch_id, _ in batch_meta:
                        local_batch = staging_dir / f"batch_id={batch_id}"
                        _run_logged(
                            [hdfs, "dfs", "-put", str(local_batch), f"{hdfs_root}/staging/"],
                            work,
                            hive_env,
                            log_path,
                        )

                jdbc_url = os.environ.get("HIVE_JDBC_URL", "jdbc:hive2://")
                if not os.environ.get("HIVE_JDBC_URL"):
                    _run_logged([schematool, "-dbType", "derby", "-initSchema"], work, hive_env, log_path)
            timings.append({"phase_name": "hive_setup", "duration_seconds": time.perf_counter() - t_setup})

            hive_db = f"nosql_hive_{uuid4().hex[:12]}"
            out_dirs = {
                "HIVE_DB": hive_db,
                "RAW_LOC": f"{table_root_uri}/raw_staged",
                "PARSED_LOC": f"{table_root_uri}/parsed_logs",
                "OUT_BATCHES_LOC": f"{table_root_uri}/out_batches",
                "OUT_Q1_LOC": f"{table_root_uri}/out_q1",
                "OUT_Q2_LOC": f"{table_root_uri}/out_q2",
                "OUT_Q3_LOC": f"{table_root_uri}/out_q3",
                "OUT_MALFORMED_LOC": f"{table_root_uri}/out_malformed",
                "OUT_PARSED_LOC": f"{table_root_uri}/out_parsed",
            }
            if local_mode:
                for sub in ("warehouse", "raw_staged", "parsed_logs", "out_batches", "out_q1",
                            "out_q2", "out_q3", "out_malformed", "out_parsed"):
                    (hive_local_root / sub).mkdir(exist_ok=True)

            script_parts = [_render_template("schema.hql", out_dirs)]
            if debug_parsed:
                script_parts.append(_render_template("schema_debug.hql", out_dirs))

            for batch_id, _ in batch_meta:
                batch_uri = (
                    f"file://{staging_dir / f'batch_id={batch_id}'}"
                    if local_mode
                    else f"{hdfs_root}/staging/batch_id={batch_id}"
                )
                params = {"BATCH_ID": batch_id, "BATCH_DIR": batch_uri, "TOP_N": TOP_N}
                script_parts.append(_render_template("parse_batch.hql", params))
                script_parts.append(_render_template("queries_batch.hql", params))

            script_parts.append(
                _render_template(
                    "queries_whole.hql",
                    {"TOP_N": TOP_N, "SAMPLE_LIMIT": SAMPLE_LIMIT},
                )
            )
            if debug_parsed:
                script_parts.append(_render_template("debug_parsed.hql", {}))

            script_parts.append(f"USE default;\nDROP DATABASE IF EXISTS {hive_db} CASCADE;\n")

            run_hql = work / "run.hql"
            run_hql.write_text("\n".join(script_parts), encoding="utf-8", newline="\n")

            t_etl = time.perf_counter()
            beeline_cmd = [beeline, "-u", jdbc_url, "--silent=true", "--showHeader=false"]
            user = os.environ.get("HIVE_USER")
            if user:
                beeline_cmd += ["-n", user]
                pwd = os.environ.get("HIVE_PASSWORD")
                if pwd is not None:
                    beeline_cmd += ["-p", pwd]
            beeline_cmd += ["-f", str(run_hql)]
            with progress.stage("hive_etl", "Parse logs and calculate Q1, Q2 and Q3 in Hive"):
                _run_logged(beeline_cmd, work, hive_env, log_path)
            timings.append({"phase_name": "hive_etl", "duration_seconds": time.perf_counter() - t_etl})

            t_export = time.perf_counter()
            with progress.stage("export", "Collect and export Hive results"):
                download_root = hive_local_root
                if not local_mode:
                    download_root = work / "hdfs_out"
                    download_root.mkdir()
                    for sub in ("out_batches", "out_q1", "out_q2", "out_q3", "out_malformed") + (
                        ("out_parsed",) if debug_parsed else ()
                    ):
                        _run_logged(
                            [hdfs, "dfs", "-get", f"{hdfs_root}/{sub}", str(download_root / sub)],
                            work,
                            hive_env,
                            log_path,
                        )

                batch_rows = sorted(
                    _collect_part_rows(download_root / "out_batches"),
                    key=lambda r: r["batch_id"],
                )
                expected_batches = {b: c for b, c in batch_meta}
                got_batches = {r["batch_id"]: r["record_count"] for r in batch_rows}
                if got_batches != expected_batches:
                    raise RuntimeError(
                        f"Hive batch counts {got_batches} do not match staged counts {expected_batches}"
                    )

                q1_rows = _collect_part_rows(download_root / "out_q1")
                q2_rows = _collect_part_rows(download_root / "out_q2")
                q3_rows = _collect_part_rows(download_root / "out_q3")
                malformed_rows = sorted(
                    _collect_part_rows(download_root / "out_malformed"),
                    key=lambda r: r["record_number"],
                )

                _write_jsonl(staged_out / "batches.jsonl", batch_rows)
                _write_jsonl(staged_out / "daily_traffic.jsonl", q1_rows)
                _write_jsonl(staged_out / "top_resources.jsonl", q2_rows)
                _write_jsonl(staged_out / "hourly_errors.jsonl", q3_rows)
                _write_jsonl(staged_out / "malformed_samples.jsonl", malformed_rows)
                if debug_parsed:
                    parsed_rows = sorted(
                        _collect_part_rows(download_root / "out_parsed"),
                        key=lambda r: r["record_number"],
                    )
                    _write_jsonl(staged_out / "parsed_records.jsonl", parsed_rows)

                if not local_mode:
                    _run_logged(
                        [hdfs, "dfs", "-rm", "-r", "-skipTrash", hdfs_root],
                        work,
                        hive_env,
                        log_path,
                    )
            timings.append({"phase_name": "export", "duration_seconds": time.perf_counter() - t_export})

        _write_jsonl(staged_out / "phase_timings.jsonl", timings)
        for fname in out_names + ["phase_timings.jsonl"]:
            (staged_out / fname).replace(output_dir / fname)

        shutil.rmtree(work)
    except Exception:
        print(f"Hive diagnostics preserved in: {work}", file=sys.stderr)
        raise


def main(argv=None):
    load_dotenv()
    parser = argparse.ArgumentParser(description="NASA HTTP log Apache Hive ETL adapter")
    parser.add_argument("--batch-size", type=int, default=default_batch_size())
    parser.add_argument("--input", action="append", type=Path, help="Input file; repeat in order")
    parser.add_argument("--output-dir", type=Path, help="Fresh directory for JSONL outputs")
    parser.add_argument("--debug-parsed", action="store_true", help="Write parsed_records.jsonl")
    parser.add_argument("--engine-info", action="store_true", help="Print engine versions as JSON")
    args = parser.parse_args(argv)

    try:
        if args.engine_info:
            print(json.dumps(engine_info(), indent=2))
            return 0
        if args.output_dir is None:
            parser.error("--output-dir is required for adapter runs")
        inputs = (
            [repo_path(p) for p in args.input]
            if args.input
            else default_input_files()
        )
        run_adapter(inputs, args.batch_size, args.output_dir.resolve(), args.debug_parsed)
        return 0
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as exc:
        print(f"Hive adapter: {exc}", file=sys.stderr)
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
