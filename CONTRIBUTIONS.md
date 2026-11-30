# Contributions

DAS 839 NoSQL Systems, end semester project: Multi-Pipeline ETL and Reporting Framework for NASA web server logs.
Repository: https://github.com/parthj732005/nasa-log-analytics-multi-pipeline

Each team member built one execution pipeline in their own technology. The pipelines were then integrated into one tool
(this repository) that runs the selected pipeline, stores the results in one MySQL database and reports them.

| Member | Roll number | Pipeline |
|---|---|---|
| Charugundla Mithun Kumar | BT2024089 | Apache Hive |
| Parth Avinash Jade | BT2024034 | MongoDB |
| Alwala Abhinav Reddy | BT2024236 | Apache Pig |
| Devam Milankumar Juthani | BT2024252 | Hadoop MapReduce |

## Charugundla Mithun Kumar (BT2024089): Apache Hive

Location in this repository: `Engine/backends/hive/`

* The HiveQL pipeline: `source.sql` (external table over the raw lines), `load.sql` (ORC table with file number and line
  offset), `parse.sql` (ordinal `n`, batch id, `regexp_extract` with the shared regular expression), `q1_daily_traffic.sql`,
  `q2_top_resources.sql`, `q3_hourly_errors.sql`.
* The HiveServer2 runner `nasa_hive/runner.py` (PyHive connection, staging of the raw files, running the statements) and the
  start-up script `start_local.sh`.
* The input-order check `tests/check_input_order.py`, the implementation plan and the verification reports in `results/`.

## Parth Avinash Jade (BT2024034): MongoDB, UI part, experiments

Location in this repository: `Engine/pipelines/mongodb/`, plus the Phase 1 core in `Engine/` and the unified tool.

* The MongoDB pipeline: raw lines stored in chunks with their batch number, one aggregation pipeline that parses them with the
  shared regular expression, and the three queries as aggregation pipelines.
* The Phase 1 project that defined the common specification used by all four pipelines: the parsing patterns
  (`Engine/spec/patterns.txt`), the batching contract, the MySQL schema, the shared MySQL loader, the independent reference
  implementation and its comparison script, the parser tests, and the implementation plan.
* The UI part of the project: the unified tool in this repository that runs the selected pipeline (web UI, command-line
  interface and the integration layer), with the Docker setup and the tests.
* The experiments: the full-dataset runs of all four pipelines at the three batch sizes, their verification against the
  reference, and the results used in the report and the presentation.

## Alwala Abhinav Reddy (BT2024236): Apache Pig

Location in this repository: `Engine/backends/pig/`

* The Pig Latin scripts `parse.pig`, `q1.pig`, `q2.pig`, `q3.pig`.
* The Java parsing UDF `ParseLog.java` and the custom loader `RawBatchLoader.java`.
* The Python runner `nasa_pig/runner.py` (batch segments, running the scripts, reading the results), the Docker image
  `nasa_pig/Dockerfile` for Apache Pig 0.18.0, the end-to-end tests `tests/test_pig.py`, and the integration patches in
  `integration/`.

## Devam Milankumar Juthani (BT2024252): Hadoop MapReduce

Location in this repository: `Engine/backends/mapreduce/`

* The Java MapReduce code in `nasa_mapreduce/java/nasa/mr/` (12 classes): the ingest job, the parse and batch job, the three
  query jobs, the secondary-sort and combiner helpers, and the `Driver`.
* The Python runner `nasa_mapreduce/runner.py` (staging in HDFS, submitting the jobs, reading the results) and the Hadoop
  scripts `start_hadoop.sh` and `stop_hadoop.sh`.
* The live check `tests/check_mapreduce.py`, the experiment script `scripts/run_experiments.py`, the implementation plan, the
  report section and the verification results.

## Original code and integration

The Java, Pig Latin and HiveQL sources of the three pipelines were taken over without any change. In the Python runner of each
pipeline only the following was adapted for the unified tool (each place is marked with an `INTEGRATION` comment in the code
and summarised in the README):

* all pipelines: a `cancel()` operation and registration in the common `PipelineRunner` factory;
* MongoDB: an optional bytes group in the parsing pattern and cancellation with `killOp`;
* MapReduce: the input is streamed into HDFS through stdin (paths with spaces), and cancellation kills the YARN applications;
* Pig: live log lines, a cancellable process and a local mode (`PIG_LOCAL=1`) for the Docker image;
* Hive: asynchronous execution with polling, forwarding of HiveServer2's log, and cancellation.
