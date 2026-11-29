# Apache Hive Pipeline

This adapter implements the shared NASA HTTP Web Server Log ETL and analytics workload using **Apache Hive** and **HiveQL**.

## Architecture

1. **Staging (`etl_common/staging.py`)**: Streams the configured ISO-8859-1 raw input files in order (decompressing `.gz` files on the fly if passed directly via `--input`), assigns continuous 1-based record numbers and sequential `batch_id`s, and writes UTF-8 LF-delimited staged batches (`record_number\tsource_file\traw_line`).
2. **External Table & Parsing (`hql/schema.hql`, `hql/parse_batch.hql`)**: Registers each staged batch as a partition of the external table `raw_staged` using `RegexSerDe` (with `textinputformat.record.delimiter` set to `\n`), then parses and validates every record in HiveQL into the partitioned ORC intermediate table `parsed_logs`, preserving malformed records with their reason codes and raw lines.
3. **Analytical Queries (`hql/queries_batch.hql`, `hql/queries_whole.hql`)**: Executes Q1 (Daily Traffic Summary), Q2 (Top 20 Requested Resources with binary UTF-8 tie-breaking), and Q3 (Hourly Error Analysis, status 400–599) at both per-batch (`batch_id = N`) and whole-run (`batch_id = NULL`) scopes, plus batch counts and the first 100 malformed samples, writing via `JsonSerDe`.
4. **Output Contract & Validation (`adapter.py`)**: Collects the `JsonSerDe` outputs into the shared JSONL files (`batches.jsonl`, `daily_traffic.jsonl`, `top_resources.jsonl`, `hourly_errors.jsonl`, `malformed_samples.jsonl`, `phase_timings.jsonl`, and optional `parsed_records.jsonl` for `--debug-parsed`). The shared controller (`controller/main.py`) validates the outputs and persists run metadata, batch statistics, and all query results to PostgreSQL in a single transaction.

## Prerequisites

- **Java**: OpenJDK 11 (`JAVA_HOME`); tested with Hive 4.0.1 and Hadoop 3.3.6. Hive 4.1 and later need Java 17
- **Apache Hadoop**: 3.x (`HADOOP_HOME`, `hadoop`/`hdfs` on `PATH`)
- **Apache Hive**: 4.x (`HIVE_HOME`, defaults to `/usr/local/hive` if unset; `beeline` and `schematool` on `PATH`)
- **Python**: 3.11+ with `requirements.txt` installed (`psycopg` for PostgreSQL persistence)
- **PostgreSQL**: 15+ with `database/schema.sql` applied (optional when running with `--no-db`)

Verify detected engine versions and execution mode:

```bash
python3 -m pipelines.hive.adapter --engine-info
```

## Configuration Environment Variables

| Variable | Default | Purpose |
|---|---|---|
| `HIVE_HOME` | `/usr/local/hive` | Apache Hive installation directory |
| `HADOOP_HOME` | auto-detected from `PATH` | Apache Hadoop installation directory |
| `JAVA_HOME` | auto-detected from `PATH` | JDK installation directory |
| `HADOOP_EXECUTION_MODE` | `pipelines.hadoop_execution_mode` in the config (`yarn`) | Shared with Pig and MapReduce: `local` (local file system, LocalJobRunner) or `yarn` (HDFS and YARN). In `yarn` mode the adapter fails if HDFS is unreachable instead of falling back |
| `HIVE_EXECUTION_MODE` | unset | Overrides the shared mode for Hive alone (`local`, `yarn`; `hdfs` = `yarn`). Leave unset for benchmarks so all engines run in the same mode |
| `HIVE_JDBC_URL` | `jdbc:hive2://` | Embedded Beeline by default (auto-initializes an isolated Derby metastore per run); set to connect to an external HiveServer2 (each run uses an isolated temporary database `nosql_hive_<id>` and drops it on completion) |
| `HIVE_USER`, `HIVE_PASSWORD` | unset | Optional credentials for an external HiveServer2 |
| `HADOOP_HEAPSIZE` | `2048` | JVM max heap in MB for Beeline / embedded HiveServer2 (overrides Hive's 256 MB default) |

## Running the Pipeline

### 1. Fixture verification (no database required)

```bash
python3 -m controller.fixture_runner --pipeline Hive
```

Or run a single fixture:

```bash
python3 -m controller.fixture_runner --pipeline Hive --fixture parsing
```

### 2. Via the shared controller (interactive menu)

```bash
python3 controller/main.py          # with PostgreSQL persistence
python3 controller/main.py --no-db  # validate outputs without PostgreSQL
```

Select **3. Hive** and choose a batch size (`100,000`, `500,000`, `1,000,000`, or custom).

### 3. Via the shared controller (CLI)

Place the decompressed NASA logs at `data/raw/NASA_access_log_Jul95` and `data/raw/NASA_access_log_Aug95`, then run:

```bash
# With PostgreSQL loading (requires .env and running PostgreSQL with database/schema.sql applied)
python3 controller/main.py --pipeline hive --batch-size 1000000

# Without PostgreSQL (development only; the runtime excludes the database load,
# so do not use it to compare pipelines)
python3 controller/main.py --pipeline hive --batch-size 1000000 --no-db
```

You can also pass raw `.gz` files directly using `--input`:

```bash
python3 controller/main.py --pipeline hive --batch-size 1000000 --no-db \
  --input /path/to/NASA_access_log_Jul95.gz \
  --input /path/to/NASA_access_log_Aug95.gz
```

## Troubleshooting

- If a run fails, diagnostic artifacts (generated `run.hql`, `hive-site.xml`, and Beeline/Hadoop logs in `engine.log`) are preserved under `<output_dir>/_work/`.
- If HDFS is not running, a `yarn` run stops with an error. Start HDFS and YARN, or run every engine with `HADOOP_EXECUTION_MODE=local`.
