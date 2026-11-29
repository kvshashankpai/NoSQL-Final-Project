# Pig pipeline

The Pig adapter shares the controller's input order, record numbering, batch
boundaries, parser rules, JSONL output contract, validation, runtime measurement,
and PostgreSQL reporting tables. It stages one batch at a time, parses and
aggregates each batch in Pig on Hadoop MapReduce, then reads the valid parsed
batch data to calculate the three whole-run queries. The helper UDF preserves
the shared parser's record framing and malformed-record behavior.

## This Mac's runtime

The configured local installations are Java 11, Hadoop 3.4.3, and Pig 0.18.0
(Hadoop 3 build). From the project root, activate the project's Python
environment and export the same locations used by the working MapReduce setup:

```bash
cd /Users/shashank/IIITB/sem5/NoSQL/Final_Project
source .venv/bin/activate
export JAVA_HOME=/opt/homebrew/Cellar/openjdk@11/11.0.32.1/libexec/openjdk.jdk/Contents/Home
export HADOOP_HOME=/Users/shashank/software/hadoop-3.4.3
export HADOOP_CONF_DIR="$HADOOP_HOME/etc/hadoop"
export PIG_HOME=/Users/shashank/software/pig-0.18.0
export PATH="$JAVA_HOME/bin:$HADOOP_HOME/bin:$HADOOP_HOME/sbin:$PIG_HOME/bin:$PATH"

python -m pipelines.pig.adapter --engine-info
hdfs getconf -confKey fs.defaultFS
yarn node -list
```

Use the existing HDFS NameNode data directory. If the daemons are stopped,
start HDFS and YARN (the MapReduce job-history server is needed for this local
setup):

```bash
start-dfs.sh
start-yarn.sh
mapred --daemon start historyserver
yarn node -list
```

Continue only when `yarn node -list` shows at least one `RUNNING` NodeManager.
If it shows no node, inspect `yarn node -list -all` and
`yarn node -status NODE_ID`. A node marked `UNHEALTHY` due to local/log disk
usage needs free disk space before restarting YARN. The Pig adapter now checks
for a schedulable YARN node first and exits with a clear message instead of
submitting jobs that wait in the queue.

Pig uses JSONStorage from its installed runtime. The adapter explicitly
registers the matching Jackson and commons-collections jars so YARN task
containers can load JsonStorage and the helper UDF.

## Run Pig from the project menu

The project menu order is MapReduce, Pig, Hive, MongoDB. Ensure PostgreSQL is
running and `.env` has valid connection settings for the existing project
database, then run:

```bash
python3 controller/main.py
```

Choose `2` for Pig, then choose a batch size. The controller times the complete
run, validates the shared output files, and stores a successful run in
PostgreSQL. A repeatable command-line run uses the same controller path:

```bash
python3 controller/main.py --pipeline pig --batch-size 1000000
```

To exercise the controller without PostgreSQL, use a small fixture and
`--no-db`:

```bash
python3 controller/main.py --no-db \
  --input tests/fixtures/query/input/query.log \
  --output-dir data/work/pig-controller-query
```

This still opens the interactive menu: choose `2` for Pig, then choose `4`
and enter `3` for the fixture batch size. For the complete dataset and
PostgreSQL storage, use the plain `python3 controller/main.py` command above.

## Fixture and troubleshooting

Build the Java helper before the first run. The query fixture is a small
end-to-end check of Pig, HDFS/YARN, output packaging, and contract validation:

```bash
bash pipelines/pig/build.sh
python -m controller.fixture_runner --pipeline Pig --fixture query
```

For a direct adapter run with parser diagnostics, use a fresh output directory:

```bash
python -m pipelines.pig.adapter \
  --input tests/fixtures/query/input/query.log \
  --batch-size 3 \
  --output-dir data/work/pig-query-debug \
  --debug-parsed
```

On failure, the adapter prints its local engine log and HDFS workspace. Inspect
those paths before removing the specific failed `/tmp/nosql-pig-*` directory.
Successful runs remove their HDFS workspace automatically.
