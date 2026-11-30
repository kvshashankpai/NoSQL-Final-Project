# Running the pipelines on WSL

Helper scripts for one Windows machine with WSL (Ubuntu): single-node Hadoop 3.3.6,
Pig 0.18.0, Hive 4.0.1, MongoDB 7.0, OpenJDK 11 and PostgreSQL 16. `env.sh` holds every
path; edit it for your machine. All commands run inside WSL from the repository root.

```bash
bash wsl/start_services.sh             # HDFS, YARN, JobHistory, MongoDB, PostgreSQL; applies database/schema.sql
bash wsl/run.sh MapReduce local        # one timed run through controller/main.py, loaded into PostgreSQL
bash wsl/run.sh Hive yarn 500000       # pipeline, mode (default local), batch size (default 1,000,000)
bash wsl/runs.sh                       # list stored runs
bash wsl/runs.sh RUN_ID [--full]       # summary of one run, or every result row
bash wsl/fixtures.sh MongoDB           # the five test fixtures (local mode by default)
bash wsl/build.sh                      # rebuild the Pig and MapReduce JARs after Java changes
bash wsl/stop_services.sh
```

`run.sh` calls `controller/main.py`: engine check and input verification (both untimed),
adapter run, output validation, one PostgreSQL transaction, then the runtime is recorded.
Run output goes to `~/nosql-runs/<run_id>/` (`NOSQL_RUNS_DIR`), on the Linux file system,
because `/mnt/c` and OneDrive I/O would distort timings.

## Execution mode

`HADOOP_EXECUTION_MODE` (the second `run.sh` argument) applies to Pig, MapReduce and Hive;
see `docs/ENVIRONMENT.md`. MongoDB ignores it. Compare runtimes only within one mode. In
`yarn` mode every Hadoop job pays YARN startup (about 10-30 s here), so the number of jobs
per batch dominates. The fixtures use batch sizes of 2-5, so run them in `local` mode.

## One-time setup without root

- PostgreSQL: `apt-get download postgresql-16 postgresql-client-16 libpq5`, then
  `dpkg -x <each .deb> ~/pgroot` and `initdb -D ~/pgdata -U postgres -A trust -E UTF8 --locale=C`
  (trust authentication; localhost only, single-user machine).
- MongoDB: unpack `mongodb-linux-x86_64-ubuntu2204-7.0.x.tgz` to `~/mongodb`.
- Hive: unpack `apache-hive-4.0.1-bin.tar.gz` to `~/hive` (Hive 4.1+ needs Java 17).
- Python packages: `python3 -m pip install --target ~/etlpy "psycopg[binary]" "pymongo>=4.6,<5" pytest`.
- Copy the NASA logs to `~/nasa` (Linux file system).
- Hadoop on WSL: start daemons with `setsid` (the scripts do) so they outlive the shell, and
  keep the JobHistory server running; Pig waits for it after every job.
