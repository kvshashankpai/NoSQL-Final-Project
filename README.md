# NASA Log Analytics

A comparative ETL project for the NASA HTTP server logs from July and August 1995. Four adapters run the same parsing and analytics workload with Hadoop MapReduce, Apache Pig, Apache Hive, and MongoDB. A shared Python controller validates each run and stores its metadata and query results in PostgreSQL. The Streamlit frontend launches runs and displays their progress, results, and run history.

## Architecture

The figure below shows the end-to-end system flow from the NASA logs and pipeline selection through adapter execution, output validation, PostgreSQL, and the results dashboard. It is extracted from Figure 1 of the Phase 2 final report.

![System architecture: shared controller, four processing adapters, output validation, PostgreSQL, and dashboard](docs/architecture-overview.png)

## What the project does

For each configured batch size, a selected pipeline parses the logs and calculates:

- **Q1:** daily request counts and transferred bytes by HTTP status.
- **Q2:** the top 20 requested resources, including request counts, bytes, and distinct hosts.
- **Q3:** hourly request and error counts, error rates, and distinct error hosts.

All adapters follow the shared parsing and batching rules in `docs/`. Run records and query results are stored in PostgreSQL so pipeline runs can be compared using the same dataset and batch size.

## Project layout

| Path | Contents |
|---|---|
| `frontend/` | Streamlit application, charts, execution trace, and styling |
| `controller/` | Pipeline selection, orchestration, validation, persistence, and reports |
| `pipelines/mapreduce/` | Hadoop MapReduce adapter and Java jobs |
| `pipelines/pig/` | Pig adapter, Pig scripts, and Java helper UDF |
| `pipelines/hive/` | Hive adapter and HiveQL |
| `pipelines/mongodb/` | MongoDB aggregation adapter |
| `database/schema.sql` | PostgreSQL reporting schema |
| `data/raw/` | Locally supplied NASA log files (not committed) |
| `data/work/` | Temporary staging data |
| `results/` | Per-run logs and JSONL output files |
| `docs/` | Parsing, batching, database, environment, and experiment details |

## Requirements and setup

Use Python 3.11 or later and Docker Desktop (or Docker Engine with Compose). The processing engines also need Java, Hadoop, Pig, Hive, and MongoDB; setup and tested versions are described in [docs/ENVIRONMENT.md](docs/ENVIRONMENT.md) and in each pipeline's README.

From the repository root:

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements.txt
cp .env.example .env
```

Edit `.env` and set `PGPASSWORD` to a local database password. Start PostgreSQL and create the reporting tables:

```bash
docker compose up -d postgres
psql -h localhost -p 5433 -U etl -d nosql_final_project \
  -v ON_ERROR_STOP=1 -f database/schema.sql
```

Download the NASA HTTP logs from [Internet Traffic Archive](https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html), decompress them, and put them in `data/raw/` with these exact names:

```text
data/raw/NASA_access_log_Jul95
data/raw/NASA_access_log_Aug95
```

The controller reads July first, then August. You can also choose different input files in the frontend or pass them with repeated `--input` arguments.

## Run the application

Start the frontend from the repository root in the configured Python environment:

```bash
streamlit run frontend/app.py
```

Choose a pipeline, dataset, and records-per-batch setting, then select **Run pipeline**. The query fixture can be used for a small example without the full NASA logs. Completed runs remain available in the frontend's run history.

For a command-line run instead:

```bash
python3 controller/main.py
python3 controller/main.py --pipeline hive --batch-size 1000000
```

Valid pipeline names are `mapreduce`, `pig`, `hive`, and `mongodb`. The default batch size is 1,000,000 records. Use `--input PATH` more than once to supply custom files in order.

To run and validate an adapter without loading its results to PostgreSQL (development only):

```bash
python3 controller/main.py --pipeline mapreduce --batch-size 10 \
  --input tests/fixtures/parsing/input/cases.log \
  --no-db --output-dir /tmp/nosql-mapreduce-fixture
```

For fixture comparisons, run `python3 -m controller.fixture_runner --pipeline Hive` and replace `Hive` with the adapter to check. The controller also supports `--list`, `--report RUN_ID`, and `--recover RUN_ID` for stored-run history and recovery.

## Where run data is saved

Each run gets a UUID and a local directory under `results/<run-id>/`. The directory contains controller and adapter logs, progress events, and adapter output under `output/`. The JSONL outputs include batch counts, Q1–Q3 results, malformed samples, and phase timings.

With database loading enabled, the controller stores run metadata, per-batch statistics, timings, and query results in PostgreSQL. Docker keeps the database files in its `postgres_data` volume. The frontend reads completed run results from PostgreSQL.

Generated results, raw datasets, local runtimes, credentials in `.env`, and files in the local `submission/` folder are not part of the source history. Do not upload or commit `.env`; `.env.example` is the safe configuration template.

## Shared processing rules

The project uses the same batch assignment across pipelines:

```text
batch_id = floor((record_number - 1) / batch_size) + 1
```

Record numbering continues across both input files, and the final partial batch is included. Malformed lines are counted and sampled; they are excluded from Q1–Q3. Full contracts and definitions are in [docs/PARSING_RULES.md](docs/PARSING_RULES.md), [docs/BATCHING_STRATEGY.md](docs/BATCHING_STRATEGY.md), and [docs/COMMON_DATA_MODEL.md](docs/COMMON_DATA_MODEL.md).

Pig, MapReduce, and Hive use the shared `HADOOP_EXECUTION_MODE` setting (`yarn` or `local`). Compare benchmark runs only when they use the same mode. See [docs/EXPERIMENT_DESIGN.md](docs/EXPERIMENT_DESIGN.md) for comparison guidance.

## Demo video

[Watch the project demo on YouTube](https://youtu.be/rVivteV3O6E)
