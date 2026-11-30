# Apache Pig add-on for the NASA log project

This branch contains the Pig contribution for the team's shared ETL application. It provides an installable `nasa_pig` package, a Docker build for Apache Pig, end-to-end tests, and two small patches for the original Phase 1 checkout. The team checkout supplies the CLI, shared parsing rules, MySQL schema, reporting, and reference oracle.

> **In this repository the add-on is already integrated.** `nasa_pig` is on the engine's import path, the Pig backend is registered
> in the factory and the two patches are applied. The "Get the add-on", "Install and register" and patch steps below describe the
> original stand-alone add-on and are not needed here. The only step you need is **Build the Pig image** (run it from
> `Engine/backends/pig`), unless you use the Docker setup or `PIG_LOCAL=1`, which need no separate image.

## Get the add-on (stand-alone use only)

Clone it beside the team checkout.

```bash
git clone https://github.com/AbhinavAlwala/nasa-log-analytics-pig-addon.git pig-addon
```

## Build the Pig image

Use Docker BuildKit with Linux containers. Run these commands from the add-on directory. The build checks the official Pig archive against a pinned SHA-256 and uses Pig 0.18.0, bundled Hadoop 3.3.6, and a pinned Temurin Java 11 image. Docker needs at least 4 GiB of available memory and several GiB of disk for the image and jobs.

```powershell
New-Item -ItemType Directory -Force .pig-dist | Out-Null
curl.exe --fail --location --output .pig-dist/pig-0.18.0.tar.gz https://downloads.apache.org/pig/pig-0.18.0/pig-0.18.0.tar.gz
docker build --build-context pig_dist=.pig-dist -t nasa-apache-pig:0.18.0 nasa_pig
```

In Bash, use `mkdir -p .pig-dist` and `curl` for the first two commands. If the release is on the Apache archive, download the same filename from the [Pig 0.18.0 archive](https://archive.apache.org/dist/pig/pig-0.18.0/).

## Install and register with the team CLI

Activate the team's Python 3.10+ environment and install the package from the team checkout.

```bash
python -m pip install -r requirements.txt ../pig-addon
```

For a clean copy of the original Phase 1 project, apply the two patches from the team checkout. The first aligns missing-byte handling across Pig, MongoDB, and the reference oracle. The second registers the installed Pig package in the CLI.

```bash
git apply --check ../pig-addon/integration/phase1-missing-bytes.patch ../pig-addon/integration/phase1-register.patch
git apply ../pig-addon/integration/phase1-missing-bytes.patch ../pig-addon/integration/phase1-register.patch
```

For a team checkout that already has changes in these files, inspect the patches and port the relevant hunks:

- Add a `name == "pig"` branch to `PipelineFactory.create`. Import `PigRunner` using `from nasa_pig.runner import PigRunner` and return `PigRunner(cfg, batch_size)`. Mark `pig` as implemented in the menu using the team's existing convention. Keep all other registry entries.
- Verify that the shared `LOG_RE` accepts missing bytes as an optional eleventh capture group. An absent value, a dash, and a nonnumeric value become zero. Apply the corresponding reference and MongoDB changes only if they are still needed.
- If the team already uses the integrated Pig runner from `main`, switch the factory import to `nasa_pig.runner` to use the installed add-on. The existing CLI flags and SQL schema work with either layout.

The team application's existing MySQL configuration applies. The Pig package supports `PIG_IMAGE` to override the image tag, `PIG_WORK_DIR` for an existing host scratch directory Docker can access, and `PIG_LOG_DIR` to retain per-script logs.

## Run and verify

Run from the team checkout after configuring MySQL. Use the run ID printed by the CLI in place of `RUN_ID`.

```bash
python main.py --pipeline pig --batch-size 10 --files tests/fixtures/edge_cases.log
python scripts/compare_results.py --run-id RUN_ID --files tests/fixtures/edge_cases.log
python reporting/cli_report.py --run-id RUN_ID --batches
```

For the full run, download the [two official NASA logs](https://ita.ee.lbl.gov/html/contrib/NASA-HTTP.html) to `data/`.

```bash
python main.py --pipeline pig --batch-size 50000 --data-dir data
python scripts/compare_results.py --run-id RUN_ID --files data/NASA_access_log_Jul95.gz data/NASA_access_log_Aug95.gz
```

The add-on tests use the team's fixture and reference parser. With the Docker image built, set `RUN_PIG_TESTS=1` in your shell and run the following command from the team root. In PowerShell, set it with `$env:RUN_PIG_TESTS = '1'`.

```bash
python -m unittest discover -s ../pig-addon/tests -v
```

## How Pig handles batches and queries

The runner stages raw bytes in physical batches in input order with batch IDs starting at 1. Pig reads each segment, computes batch counts and malformed counts, and parses valid rows into nine structured fields. The three Pig Latin queries aggregate across the whole run, including global distinct-host counts and global top-20 ranking. The shared loader writes results and metadata to MySQL and records the last batch ID on the global rows. Runtime covers input staging through the results commit.

## Add-on verification

Both patches applied cleanly to the original Phase 1 checkout. A fresh Python environment installed the package as a wheel and loaded its runner through the shared CLI. All nine parser tests and both Pig integration tests passed.

| Input | Batch size | Records | Malformed | Batches | Q1 / Q2 / Q3 rows |
|---|---:|---:|---:|---:|---:|
| Team fixture, selected from the menu | 10 | 106 | 10 | 11 | 21 / 20 / 15 |
| Both official NASA archives | 50,000 | 3,461,613 | 1 | 70 | 295 / 20 / 1,369 |

Both runs loaded results into MySQL and matched the reference row for row, including per-batch counts. The full run produced result hash `4894698529` in the shared report, matching the integrated Pig and MongoDB runs.
