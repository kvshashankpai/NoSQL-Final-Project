# Environment and Launch Instructions

## DAS 839 - NoSQL Systems End-Semester Project

## 1. Where to run

Run the whole tool (controller, adapters, engines and databases) on one Linux machine. On Windows, use **WSL2 with Ubuntu 24.04**:

- Hadoop, Pig and Hive do not run natively on Windows without extra native binaries.
- Clone the repository inside the WSL file system (for example `~/NoSQL-Final-Project`), not under `/mnt/c/...` or a OneDrive folder. Cross-file-system and sync I/O are slow, and they would distort the runtime measurements.

Use the same machine and the same engine execution mode for every benchmark run (`EXPERIMENT_DESIGN.md`).

## 2. Versions

| Component | Version | Notes |
|---|---|---|
| Python | 3.11 or later | Controller, adapters' launch scripts, tools |
| PostgreSQL | 16 (15 minimum) | `UNIQUE NULLS NOT DISTINCT` needs 15+ |
| Java for Hadoop, Pig and Hive | OpenJDK 11 | Hadoop 3.3 runs on Java 8 or 11; the committed MapReduce JAR is Java 11 bytecode (class version 55) |
| Hadoop | 3.3.6 | Single-node pseudo-distributed (HDFS + YARN); also runs the MapReduce adapter |
| Pig | 0.18.0 | Passes all fixtures on Hadoop 3.3.6 and Java 11 |
| Hive | 4.0.1 | Embedded Beeline with a per-run Derby metastore; passes all fixtures on Java 11. Hive 4.1+ needs Java 17 |
| MongoDB | 7.0 | The adapter parses with `$function` (server-side JavaScript), which MongoDB 8.0 deprecates |
| pymongo | 4.6 or later, below 5 | From `requirements.txt` |

The controller stores each adapter's `--engine-info` output, including the versions and the execution mode, in `runs.engine_info`.

Python packages are listed in `requirements.txt`:

```bash
python3 -m venv .venv
. .venv/bin/activate
pip install -r requirements.txt
```

## 3. Connection settings

Copy `.env.example` to `.env` (git-ignored) and edit it. The adapters and tools read it; real environment variables take precedence.

| Variable | Used by | Default |
|---|---|---|
| `PGHOST`, `PGPORT`, `PGUSER`, `PGPASSWORD` | PostgreSQL loading and reporting | libpq defaults |
| `PGDATABASE` | PostgreSQL loading and reporting | `nosql_final_project` (from the config) |
| `HADOOP_EXECUTION_MODE` | Pig, MapReduce and Hive adapters | `pipelines.hadoop_execution_mode` in the config (`local`) |
| `HIVE_EXECUTION_MODE` | Hive adapter only (overrides the shared mode; avoid for benchmarks) | unset |
| `HIVE_HOME` | Hive adapter | `/usr/local/hive`, or found from `beeline` on `PATH` |
| `MONGO_URI`, `MONGO_DATABASE` | MongoDB adapter | `mongodb://localhost:27017`, `nasa_log_analytics` |
| `NOSQL_RUNS_DIR` | Controller: run output directories | `results/` in the repository |
| `NOSQL_VERIFICATION_DIR` | Controller: input verification records | `verification/` in the repository |

## 4. Installing and starting services (Ubuntu 24.04)

### PostgreSQL 16

```bash
sudo apt install postgresql
sudo service postgresql start
sudo -u postgres createuser --pwprompt etl
sudo -u postgres createdb -O etl nosql_final_project
sudo -u postgres createdb -O etl nosql_test
psql -v ON_ERROR_STOP=1 -d nosql_final_project -f database/schema.sql
```

### Hadoop and Pig

Install OpenJDK 11 and unpack the release archives under `/opt`. Set `JAVA_HOME`, `HADOOP_HOME` and `PIG_HOME`, and add their `bin` directories to `PATH`. Configure Hadoop as a single-node pseudo-distributed cluster (Hadoop documentation: "Single Node Setup"), then:

```bash
hdfs namenode -format              # first time only
start-dfs.sh && start-yarn.sh
mapred --daemon start historyserver   # Pig polls it after every job; without it Pig stalls on localhost:10020
```

On WSL, start the daemons with `setsid` (for example `setsid start-yarn.sh`) so they survive the end of the launching shell.

### Hive

Unpack `apache-hive-4.0.1-bin.tar.gz` and set `HIVE_HOME` (or put its `bin` on `PATH`). The adapter runs embedded Beeline (`jdbc:hive2://`) and creates a Derby metastore inside each run's work directory, so no HiveServer2 or metastore service is needed. Set `HIVE_JDBC_URL` to use an existing HiveServer2 instead.

### MongoDB

Run MongoDB 7.0 locally, for example from the official tarball (`mongod --dbpath ~/mongodata --bind_ip 127.0.0.1 --fork --logpath ~/mongod.log`) or with Docker (`docker run -d --name nasa-mongodb -p 27017:27017 mongo:7`). Install `pymongo` from `requirements.txt`.

### Hadoop execution mode

The three Hadoop-based adapters read one shared setting, `pipelines.hadoop_execution_mode` in `config/project_config.json`, which `HADOOP_EXECUTION_MODE` overrides:

| Mode | Pig | MapReduce | Hive |
|---|---|---|---|
| `yarn` | `pig -x mapreduce`; job data in HDFS | drivers run as YARN applications; job data in HDFS | tables in HDFS; jobs on YARN |
| `local` (default) | `pig -x local`; local file system | Hadoop LocalJobRunner; local file system | local file system; LocalJobRunner |

The project brief does not require YARN, so `local` is the default and all reported results should use it. `yarn` is optional; Hive on YARN uses Tez, which must be installed separately. In `yarn` mode an adapter fails if HDFS is not reachable; it never falls back to `local` silently. MongoDB always reports `standalone`.

Each adapter reports the mode in `--engine-info` (`execution_mode`). Compare runtimes only between runs made in the same mode. In `yarn` mode every Hadoop job pays YARN application startup (tens of seconds on a single node), so the number of jobs per batch dominates the runtime.

The Pig, MapReduce and Hive adapters must set `textinputformat.record.delimiter` to `\n` (`PARSING_RULES.md` section 11).

### Windows portable setup (development checks only)

PostgreSQL can also run on Windows from its official zip archive, without installation:

```bash
# PostgreSQL 16.15 (postgresql-16.15-1-windows-x64-binaries.zip), unpacked to C:\Users\<you>\etl-services
pgsql/bin/initdb.exe -D pgdata -U postgres -A trust -E UTF8 --locale=C
pgsql/bin/pg_ctl.exe -D pgdata -l postgres.log -o "-p 55432 -c listen_addresses=localhost" -w start
pgsql/bin/createdb.exe -h localhost -p 55432 -U postgres nosql_final_project
```

with `.env`: `PGHOST=localhost`, `PGPORT=55432`, `PGUSER=postgres`. `-A trust` has no password, so use it on a single-user machine only. Do not use this setup for benchmarks; use the Linux setup above.

## 5. Running

```bash
python3 controller/main.py --pipeline mapreduce --batch-size 1000000   # one timed run, loaded into PostgreSQL
python3 controller/main.py --list                                # stored runs
python3 controller/main.py --report RUN_ID [--full]              # one run
python -m controller.fixture_runner --pipeline Pig               # adapter vs. expected fixture outputs
python -m controller.validation OUTPUT_DIR --batch-size N        # check one output directory
python -m controller.compare EXPECTED_DIR ACTUAL_DIR             # row-by-row comparison, both directions
python -m pytest                                                 # offline tests
```

The controller verifies the inputs itself before the timer starts (`scripts/verify_inputs.py` can also be run on its own). `wsl/README.md` has WSL helper scripts and measured runtimes.

## 6. Adapter launch commands

The controller runs `launcher + --batch-size N --output-dir DIR --input FILE ...` from the repository root. `{python}` is replaced by the controller's own interpreter. Fill in each launcher in `config/project_config.json` when the adapter exists; the controller refuses to run an adapter whose launcher is `null`.

| Pipeline | Launcher | Status |
|---|---|---|
| Pig | `{python} -m pipelines.pig.adapter` | Implemented; all fixtures pass |
| MapReduce | `{python} pipelines/mapreduce/adapter.py` | Implemented; all fixtures pass |
| Hive | `{python} -m pipelines.hive.adapter` | Implemented; all fixtures pass |
| MongoDB | `{python} pipelines/mongodb/adapter.py` | Implemented; all fixtures pass |

Every adapter must also support `--debug-parsed` (fixtures) and `--engine-info` (prints a JSON object with engine name, version and mode).

## 7. Optional database service configuration

compose.yaml provides a PostgreSQL 16 development service.
Set PGPASSWORD in .env (or the shell) and keep it private. The PostgreSQL
service creates user etl and database nosql_final_project to match .env.example.
Its host port is 5433 (container port 5432), bound to localhost, to avoid a
conflict with a local PostgreSQL installation.

~~~bash
docker compose up -d postgres
psql -h localhost -p 5433 -U etl -v ON_ERROR_STOP=1 -d nosql_final_project -f database/schema.sql
~~~

The Compose file only starts shared databases. It does not run adapters,
the application controller, or benchmarks. Existing native services can
be used instead. Choose one service setup to avoid port conflicts.

The schema accepts every malformed reason in the config, including NUL_BYTE.
Reapply it after updating to install the NUL_BYTE constraint migration.
Generated verification/ files are local artifacts and are excluded from Git.

Pig 0.18 Hadoop compatibility is documented by Apache:
https://pig.apache.org/releases.html

The Streamlit frontend is not implemented yet.
