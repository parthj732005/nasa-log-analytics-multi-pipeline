# NASA Web Server Log Analytics

**Unified Multi-Pipeline ETL and Reporting Platform** (DAS 839 NoSQL Systems, end semester project)

One application that runs the same ETL and the same three analytical queries on the NASA HTTP logs
(July + August 1995, 3,461,613 lines) with **one of four execution backends**, chosen per run:

| Backend | Technology |
|---|---|
| MongoDB | aggregation pipelines |
| Hadoop MapReduce | hand-written Java jobs on HDFS + YARN |
| Apache Pig | Pig Latin scripts with a Java parsing UDF |
| Apache Hive | HiveQL on HiveServer2 |

Every run is stored in one **MySQL** database (results, batch statistics, stage timings, real logs), so you can open
earlier runs, compare backends and check the results against an independent Python reference. Two interfaces share the
same engine: a **web UI** (live terminal and metrics, results, history, comparison) and an interactive **CLI**.

## Quick start (Docker)

Requirements: Docker with Compose v2. Give Docker at least 4 GB of memory (6 GB or more for the MapReduce and Hive profiles).

```bash
git clone https://github.com/parthj732005/nasa-log-analytics-multi-pipeline.git
cd nasa-log-analytics-multi-pipeline
docker compose up -d --build          # MySQL + MongoDB + app (web UI, CLI, Apache Pig built in)
docker compose run --rm app download-data    # fetches the two NASA log files into a Docker volume (about 36 MB)
```

Open **http://localhost:8000**. In the *Run* page choose a backend and the **Quick test file** (106 lines, finishes in
seconds) or the full dataset (a few minutes per backend).

```bash
docker compose --profile mapreduce up -d --build     # adds Hadoop (HDFS + YARN) for the MapReduce backend
docker compose --profile hive up -d --build          # adds HiveServer2 for the Hive backend
docker compose --profile all up -d --build           # everything
```

| Backend | Docker setup |
|---|---|
| MongoDB | included (`mongodb` service) |
| Apache Pig | included (Pig 0.18.0 runs inside the `app` container) |
| Hadoop MapReduce | profile `mapreduce` (`hadoop` service, JDK 8, Hadoop 3.4.3) |
| Apache Hive | profile `hive` (`hive` service, JDK 17, Hive 4.1.0) |

The home page of the web UI shows which backends are available. Settings (passwords, ports) are in a `.env` file
(copy `.env.example`; everything has a default for a local test). The first build downloads about 1.5 GB of Apache
archives, each verified against its published checksum.

### CLI in Docker

```bash
docker compose run --rm app cli                                  # interactive menu
docker compose run --rm app cli check                            # which backends are available
docker compose run --rm app cli run --pipeline mongodb --batch-size 50000
docker compose run --rm app cli run --pipeline pig --batch-size 10 --files /app/Engine/tests/fixtures/edge_cases.log
docker compose run --rm app cli runs                             # history
docker compose run --rm app cli show 3 --logs                    # results and log of run 3
docker compose run --rm app cli compare 1 2 3                    # runtimes and result equivalence
docker compose run --rm app cli verify 3                         # check run 3 against the reference oracle
```

Stop with `docker compose down` (add `-v` to delete the stored runs and downloaded data).
Running without Docker: see the setup options below.

## Everything you need, by setup option

| | A. Full Docker | B. Hybrid (recommended for a quick start) | C. No Docker |
|---|---|---|---|
| Install first | Docker Desktop / Engine with Compose v2 (4 GB RAM, 6 GB+ for MapReduce/Hive) | Docker (for the databases), Python 3.10+, Node 18+ | Python 3.10+, Node 18+, MySQL 8, MongoDB, JDK 8 + 17, Hadoop 3.4.3, Hive 4.1.0, Pig 0.18.0 (WSL on Windows) |
| MySQL, MongoDB | containers | `docker compose up -d mysql mongodb` | installed locally |
| Pig | inside the `app` container | Docker image `nasa-apache-pig:0.18.0` or local Pig + `PIG_LOCAL=1` | local Pig + `PIG_LOCAL=1` |
| MapReduce, Hive | profiles `mapreduce`, `hive` (large first build) | optional, see steps 5 and 6 below | see steps 5 and 6 below |
| Data | `docker compose run --rm app download-data` | `python Engine/scripts/download_data.py` | same |
| Start | `docker compose up -d --build`, open http://localhost:8000 | `pip install -r Engine/requirements.txt -r backend/requirements.txt`, copy `Engine/.env.example` to `Engine/.env` (MySQL/Mongo values), build the UI (`cd frontend && npm ci && npm run build`), then `cd backend && python -m uvicorn app:app --port 8000` | same as B |

Every backend is optional: the UI home page shows which ones are available, and runs only need the chosen backend plus MySQL.

### Making all four backends available in the web UI (hybrid / no Docker)

Do these in order; the home page turns each backend card green when its check passes (`python CLI/nasa_cli.py check` shows the same).

1. **MySQL + MongoDB** running, values in `Engine/.env` (`MYSQL_*`, `MONGO_URI`). The schema is created on the first run. If you start
   them with `docker compose up -d mysql mongodb`, compose publishes MySQL on host port **3307** and MongoDB on **27017**, so set
   `MYSQL_PORT=3307` in `Engine/.env` (the user `etl`, password `change-me` and database `nasa_etl` already match the defaults).
2. **Data:** `python Engine/scripts/download_data.py` (or use the Quick test file in the UI).
3. **MongoDB:** nothing more.
4. **Pig:** either build the Docker image once (`Engine/backends/pig/README.md`, default `PIG_IMAGE=nasa-apache-pig:0.18.0`), or install Pig 0.18.0 + JDK 11 and set `PIG_LOCAL=1`.
5. **MapReduce:** needs JDK 8 and Hadoop 3.4.3 (install commands below). Start HDFS + YARN with `bash Engine/backends/mapreduce/start_hadoop.sh` (keep the terminal open; it writes the `env.sh` the runner uses). On Windows the Hadoop commands run inside WSL: set `MR_WSL_DISTRO=<your WSL distro name>` in `Engine/.env` (default `Ubuntu-nosql`); on Linux leave it empty.
6. **Hive:** needs JDK 17, Hadoop 3.4.3 and Hive 4.1.0. Start HiveServer2 with `bash Engine/backends/hive/start_local.sh` (keep it open). Hive reads its input from a folder both sides can see: on Windows + WSL use a path without spaces, e.g. `HIVE_STAGE_DIR=C:\nosql_hive_stage` and `HIVE_SERVER_STAGE_DIR=/mnt/c/nosql_hive_stage`; on Linux point both to the same existing folder. If HiveServer2 is unreachable from Windows, start it with `HADOOP_OPTS=-Djava.net.preferIPv4Stack=true` (WSL2 forwards only IPv4 listeners).
7. **Web UI:** build the front end once (`cd frontend && npm ci && npm run build`), then `cd backend && python -m uvicorn app:app --port 8000` and open http://127.0.0.1:8000.

One-time install of the MapReduce and Hive tools (inside WSL Ubuntu or any Linux, about 1.5 GB of downloads, no root needed for the archives):

```bash
mkdir -p ~/nosql_tools && cd ~/nosql_tools
sudo apt update && sudo apt install -y openjdk-8-jdk openjdk-17-jdk curl
ln -sfn /usr/lib/jvm/java-8-openjdk-amd64 jdk8 ; ln -sfn /usr/lib/jvm/java-17-openjdk-amd64 jdk17
curl -fLO https://archive.apache.org/dist/hadoop/common/hadoop-3.4.3/hadoop-3.4.3.tar.gz && tar -xzf hadoop-3.4.3.tar.gz
curl -fLO https://archive.apache.org/dist/hive/hive-4.1.0/apache-hive-4.1.0-bin.tar.gz && tar -xzf apache-hive-4.1.0-bin.tar.gz
# start MapReduce's HDFS + YARN
export JAVA_HOME=$HOME/nosql_tools/jdk8 HADOOP_HOME=$HOME/nosql_tools/hadoop-3.4.3
bash <repo>/Engine/backends/mapreduce/start_hadoop.sh
# start HiveServer2 (second terminal)
export JAVA_HOME=$HOME/nosql_tools/jdk17 HADOOP_HOME=$HOME/nosql_tools/hadoop-3.4.3 HIVE_HOME=$HOME/nosql_tools/apache-hive-4.1.0-bin
export HADOOP_OPTS="-Djava.net.preferIPv4Stack=true"
bash <repo>/Engine/backends/hive/start_local.sh
```

MySQL: any MySQL 8 server works. Create the database and user named in `Engine/.env`, e.g.
`CREATE DATABASE nasa_etl CHARACTER SET utf8mb4; CREATE USER 'etl'@'%' IDENTIFIED BY 'change-me'; GRANT ALL ON nasa_etl.* TO 'etl'@'%';`
The tables are created automatically on the first run. On Windows an application-control policy can intermittently block Rollup's native
binary during `npm run build`; run the build again.

With Docker instead, `docker compose --profile all up -d --build` does steps 1 to 6 for you.

## What the tool does

```
 CLI (CLI/nasa_cli.py)        Web UI (React)  <--HTTP/SSE-->  FastAPI (backend/app.py)
        \                                                      /
         +------------------>  Engine: execute_run()  <-------+     one engine, no duplicated ETL logic
                               - captures the real backend output into a run log
                               - one run at a time (process lock + MySQL GET_LOCK)
                               - timer: starts at the first input read, stops after the MySQL commit
                               - cancel stops the running backend job
                                          |
                        PipelineRunner interface (prepare / load_input / parse_and_batch / run_query / close)
        +---------------+-----------------+-----------------+
     MongoRunner    MapReduceRunner     PigRunner         HiveRunner       (original code, native technology)
                                          |
                       ResultStore (one shared MySQL layer)  ->  pipeline_runs, run_batches, stage_metrics,
                                                                  q1_daily_traffic, q2_top_resources, q3_hourly_errors
                                                                  + run_config, run_logs (history and logs)
```

**Common processing specification** (the Phase 1 MongoDB plan, followed by every backend):

* **Parsing:** one lenient Common Log Format regex (`Engine/spec/patterns.txt`) rendered into every engine. Missing request
  parts become NULL, `-` or non-numeric bytes become 0, the local timestamp is kept (no UTC conversion), malformed lines are
  counted per batch and excluded from the queries.
* **Batching:** `batch_id = ceil(ordinal / B)` over every input line (malformed included), July then August. The queries run
  **once** over all valid records; result rows carry the final batch number.
* **Queries:** Q1 daily traffic (`log_date, status_code, request_count, total_bytes`), Q2 top 20 resources (count desc, path
  asc, distinct hosts), Q3 hourly errors (status 400-599, error rate, distinct error hosts).
* **Runtime:** from the first read of the input until the results are committed to MySQL. Setup, server start-up, log saving and
  report rendering are not counted.

## Web UI

* **Home:** the four backend cards with live availability, run counters, recent executions.
* **Run:** pick a backend, batch size and dataset (full NASA logs or the 106-line quick test file). The **live terminal** (real
  backend log) and **live metrics** (progress, stage, current batch, records, runtime, query completion) appear side by side;
  **Cancel** stops the running backend job. Reopening the page shows the latest stored run.
* **Results and history:** every stored run in one filterable table; the selected run's results below it (three query tabs with
  tables, charts, sorting, filtering, pagination, CSV export; metrics and per-batch statistics; stored log; reference check).
* **Compare:** runtimes, stage runtimes, totals, result equivalence and runtime variability of repeated runs.

## Validation

Every backend was run on the complete official logs (3,461,613 lines) at three batch sizes, stored in the same MySQL database and
checked against the independent reference oracle (`Engine/scripts/compare_results.py`: totals, per-batch counts, Q1, Q2, Q3, error
rate within 1e-9) and the established acceptance values (1 malformed line, Q1 295 rows and sums 3,461,612 / 65,524,314,915, Q3 1,369
rows and 21,247 error requests, Q2 rank 1 `/images/NASA-logosmall.gif` 208,798, rank 20 `/icons/blank.xbm` 28,852). All 12 runs
and the four fixture runs pass. Total runtime in seconds (one run per cell):

| Backend | B = 10,000 (347 batches) | B = 50,000 (70 batches) | B = 250,000 (14 batches) |
|---|---|---|---|
| MongoDB | 309.9 | 423.2 | 345.6 |
| Hadoop MapReduce | 256.8 | 329.1 | 290.2 |
| Apache Pig | 410.4 | 378.6 | 480.2 |
| Apache Hive | 323.3 | 412.5 | 413.6 |

The evidence behind these numbers is in [results/experiments.csv](results/experiments.csv): run ids (as stored in the MySQL
`pipeline_runs` table), batch size, batch statistics, runtime, the six stage times and the reference-check result of each run.
These are single runs on one Windows 11 machine (Hadoop and Hive in WSL2, Pig in Docker); they are not a statistical benchmark and
differ from run to run (an earlier run of MongoDB at B = 50,000 took 335.7 s). Times in Docker will differ. The 106-line fixture
(`Engine/tests/fixtures/edge_cases.log`, 10 malformed lines, batch size 10) also passes on all four backends.
## Repository layout

| Path | Contents |
|---|---|
| `Engine/` | Shared core: configuration, `PipelineRunner` interface and factory, engine, timer, MySQL layer and schema, parsing spec, reference oracle, tests. `Engine/pipelines/mongodb` is the MongoDB backend; `Engine/backends/{hive,mapreduce,pig}` are the other three. |
| `CLI/` | The unified interactive CLI. |
| `backend/`, `frontend/` | FastAPI application and React/Vite single page application. |
| `docker/`, `Dockerfile`, `docker-compose.yml` | Container setup (app, Hadoop and Hive services). |
| `.github/workflows/ci.yml` | Unit tests, front-end build and compose validation. |

The Hive, MapReduce and Pig backends and the MongoDB prototype were developed as four separate projects by the team members and were
integrated here (see [CONTRIBUTIONS.md](CONTRIBUTIONS.md) for who built what). The Java, Pig Latin and HiveQL sources are unchanged; only the Python runner of each backend was adapted, and every
adaptation is marked with an `INTEGRATION` comment in the code:

| Backend runner | Adaptation |
|---|---|
| all | `cancel()` so a running job can be stopped; registration in the `PipelineRunner` factory |
| MongoDB | optional bytes group (`$ifNull`), `killOp` on cancel |
| MapReduce | input streamed into HDFS through stdin (`hdfs dfs -put` cannot read paths with spaces); YARN application kill on cancel |
| Pig | live log lines, cancellable process, `PIG_LOCAL=1` mode for running Pig inside the app container |
| Hive | asynchronous execute + polling to stream HiveServer2's log and allow `cursor.cancel()`; chunked input copy |
| Shared | parsing regex accepts a missing bytes field (counted as 0); `run_config` and `run_logs` tables added to the MySQL schema |

## Testing

```bash
cd Engine
python -m unittest discover -s tests -p "test_*.py" -v  # all tests (51)
python scripts/compare_results.py --run-id <id>         # one stored run against the independent reference oracle
```

| Test file | What it checks | Needs |
|---|---|---|
| `test_parser.py` | parsing rules: dash or missing bytes become 0, missing request parts become NULL, malformed lines | nothing |
| `test_reference_oracle.py` | batching (ids from 1, partial last batch, average batch size), Q1-Q3 semantics on the 106-line fixture, queries independent of batch size | nothing |
| `test_contract.py` | all four backends implement the same interface, Q1-Q3 are equivalent in the native code of each backend, shared regex, MySQL schema columns | nothing |
| `test_api_and_validation.py` | web API routes and input validation, bad batch size or backend refused | nothing |
| `test_engine.py` | engine end to end with a fake backend: stored run, failed and cancelled runs, single-run lock, history, comparison | MongoDB and MySQL (skipped when unreachable; the runs it creates are removed) |

## Known limitations

* Only one run can be active at a time (by design, so timings are not disturbed).
* Cancel stops the running backend job (MongoDB `killOp`, Pig process kill, YARN application kill, Hive operation cancel); the final
  MySQL commit cannot be interrupted. On the full dataset MapReduce takes the longest to stop (about 16 s).
* Query results are shown from MySQL after the load stage; during the run the dashboard shows each query's completion and row count.
* The batching interpretation (logical batches, global queries, final batch id on result rows) is pending instructor confirmation.
* Backend runtimes from different machines or resource limits are not comparable.
