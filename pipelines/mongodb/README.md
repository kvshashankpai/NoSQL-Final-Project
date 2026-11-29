# MongoDB pipeline

This adapter runs the common NASA log workload through MongoDB's aggregation
framework, one logical batch at a time:

1. The shared record reader (`etl_common/staging.py`) streams July then August,
   numbering records continuously and assigning batch IDs.
2. For each batch, the raw lines are inserted into a run-scoped raw collection
   (in `insert_many` chunks of 5,000 documents; the chunk size does not change
   batch IDs). An aggregation with `$function` parses and validates every line
   with the shared rules and `$merge`s the documents into the run's parsed
   collection; the raw collection is then dropped.
3. Q1 daily traffic, Q2 top resources and Q3 hourly errors are computed for that
   batch with aggregation pipelines.
4. After the last batch, Q1-Q3 are recomputed over all parsed documents for the
   whole run (never merged from per-batch results).

Temporary collections are dropped at the end of every run, including failed
runs. `phase_timings.jsonl` separates ingestion, parsing and query aggregation.
The controller validates the JSONL outputs, loads PostgreSQL and reports the
total run time.

## Start MongoDB and run from the project terminal

Install the Python driver once in the project's active environment:

```bash
python3 -m pip install -r requirements.txt
```

If MongoDB is not already running locally, start a MongoDB 7.0 server, for
example with Docker:

```bash
docker run -d --name nasa-mongodb -p 27017:27017 mongo:7
```

If that container already exists but is stopped, use `docker start nasa-mongodb`.
The official tarball works too
(`mongod --dbpath ~/mongodata --bind_ip 127.0.0.1 --fork --logpath ~/mongod.log`).
Default connection settings are `mongodb://localhost:27017` and database
`nasa_log_analytics`. Override them with `MONGO_URI` and `MONGO_DATABASE`.

Run through the shared controller (interactive menu: choose **MongoDB**):

```bash
python3 controller/main.py
python3 controller/main.py --pipeline mongodb --batch-size 100000
python3 controller/main.py --pipeline mongodb --batch-size 500000
python3 controller/main.py --pipeline mongodb --batch-size 1000000
```

Use the same batch sizes and input files when comparing with the other
pipelines. Benchmark runtimes must include the PostgreSQL load, as the brief
defines the runtime from input reading until the results are committed, so do
not use `--no-db` for comparisons. `--no-db` only runs and validates the
adapter, which is useful while developing.

Check the adapter against the shared fixtures, and check driver/server
connectivity and versions:

```bash
python3 -m controller.fixture_runner --pipeline MongoDB
python3 pipelines/mongodb/adapter.py --engine-info
```

## Version note

MongoDB server-side JavaScript must be enabled because `$function` performs
the shared strict parsing rules inside the database. MongoDB 8.0 deprecates
`$function`; it still works there, but MongoDB 7.0 is the tested version.
A release that removes or disables server-side JavaScript cannot run this
adapter as written.
