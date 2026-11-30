# MapReduce implementation plan for the NASA web log project

**Goal.** A user selects MapReduce in the team's shared CLI, supplies a batch size, and gets the same three MySQL reports as the MongoDB and Hive runs. Hand-written Java MapReduce jobs on Hadoop (HDFS + YARN) do the line numbering, batching, parsing, cleaning and all aggregation. Python only stages the unchanged files, submits the jobs, reads the small result files, and passes them to the shared MySQL loader.

**Environment.** Ubuntu 24.04 on WSL2, Hadoop 3.4.3 in pseudo-distributed mode (NameNode, DataNode, ResourceManager, NodeManager on loopback), JDK 8 (Temurin 8u512) for the daemons and the job jar. The shared orchestrator runs on Windows (Python 3.12) and sends each Hadoop command into WSL; it can also run inside Linux directly. MySQL 8.0 holds the reports.

## 1. How the shared contract maps onto MapReduce

| Shared rule (Phase 1 plan) | MapReduce implementation |
|---|---|
| Raw files handed over unchanged, Jul95 then Aug95 | `hdfs dfs -put` of the original `.gz` files, renamed `00_…`, `01_…` in CLI order. No decompression outside Hadoop; Hadoop's gzip codec reads them. |
| Ordinal `n` attached at ingestion, malformed lines included | **ingest** job (map-only). `OrderedTextInputFormat` never splits a file, so one mapper reads each file top to bottom and numbers its lines. The per-file line counts are published as Hadoop counters (`NASA_LINES/file_NN`). |
| `batch_id = ceil(n / B)` | **parse** job. The driver turns the counters into file offsets; the mapper computes `n = offset(file) + line_no` and `batch_id = (n − 1) / B + 1`. Batches cross the file boundary exactly as in the reference. |
| Same regex for every backend | The driver reads `LOG_RE` and `REQUEST_RE` from the shared `spec/patterns.txt` at run time and puts them in the job configuration. The month list comes from `orchestrator.spec.MONTHS`. Nothing is retyped. |
| ISO-8859-1, LF line ends, `rstrip("\r\n")` | Line delimiter forced to `\n` (`textinputformat.record.delimiter`), raw bytes kept in a `BytesWritable`, trailing CR/LF stripped, then decoded as ISO-8859-1. |
| ASCII character classes, `.` matches CR and NEL | Java's `\s \S \d` are ASCII by default. `Pattern.UNIX_LINES` makes `.` and `$` treat `\r` and U+0085 (NEL) as ordinary characters, as Python does. (Without it, the Latin-1 byte 0x85 would end `.*` early and turn valid lines into malformed ones.) |
| Bytes `-`, non-numeric or missing → 0 | `[0-9]+` test, otherwise 0; a missing capture (if the shared regex makes bytes optional) is also 0. |
| Malformed lines counted, not dropped | Counted per batch by the parse reducer, counted globally in the `NASA_PARSE/MALFORMED` counter, and written with their ordinal to `parse/malformed/` in HDFS for inspection. |
| Queries over all valid records, once | All query jobs read `parse/parsed/`, a SequenceFile of `LogRecord` (valid records only, NULL-safe binary encoding). |

## 2. Jobs

| Stage (timed) | Job(s) | Map | Combine | Shuffle key | Reduce | Reducers |
|---|---|---|---|---|---|---|
| load | put + **ingest** | raw line → `(file, line_no) → raw bytes` | – | – (map-only) | – | 0 |
| parse | **parse+batch** | ordinal, batch id, parse → side outputs `parsed/`, `malformed/`; emit `(batch, (1, malformed?))` | sum | `batch_id` | per-batch `record_count`, `malformed_count` | 1 (ordered) |
| q1 | **q1** | `date⇥status → (1, bytes)` | sum | `date⇥status` | count, bytes | 1 (ordered) |
| q2 | **q2 [1/2]** | `path⇥host → (1, bytes)` (NULL path skipped) | sum | full key; partition and group on `path` | count, bytes, distinct hosts (host changes in sorted order) | `MR_REDUCERS` (2) |
| q2 | **q2 [2/2]** | local top 20 kept in a `TreeSet`, emitted in `cleanup()` | – | `NullWritable` | global top 20 by count DESC, path ASC | 1 |
| q3 | **q3** | `date⇥HH⇥host → (1, is_error)` | sum | full key; partition and group on `date⇥HH` | total, errors, rate, distinct error hosts | 1 (ordered) |

**Why secondary sort for the distinct counts.** `COUNT(DISTINCT host)` would otherwise need a host set per path in reducer memory (the top path has tens of thousands of hosts). With the composite key the framework sorts hosts inside each group, and the reducer counts distinct hosts by watching for a host change. Memory stays constant and the combiner can still pre-sum `(path, host)` pairs. A custom raw grouping comparator (`FieldPrefix`) compares only the leading field(s) of the serialized `Text` key. Tabs cannot occur inside a host, a path, a date or an hour, so the prefix is unambiguous and every group is contiguous in sort order.

**Why the ingest job is separate from parsing.** The batch id needs the global ordinal, and the August offset is only known after July has been counted. Numbering in its own job keeps the MongoDB and Hive design (raw lines numbered first, parsed second), keeps load and parse times comparable across backends, and gives exact line counts through counters. It costs one extra pass over the data.

**Output order.** Q1 and Q3 use one reducer, so Hadoop's sort delivers them already ordered by `(date, status)` and `(date, hour)` (status is zero-padded to 3 digits and hour to 2, so byte order equals numeric order). Q2's final job sorts by count DESC, then path ASC in Java (`String.compareTo`). Paths are Latin-1, so this equals Python's code-point order. Python does not re-sort anything.

## 3. Runner (`nasa_mapreduce/runner.py`)

| Method | Responsibility |
|---|---|
| `prepare()` (not timed) | Check HDFS and a running NodeManager; compile the jar once per source hash (`javac -source 8` against `hadoop classpath`); create a unique HDFS run folder. |
| `load_input(files)` | `hdfs dfs -put` each original file, run **ingest**, return the line count from its counters. |
| `parse_and_batch()` | Run **parse+batch**, read `parse/part-r-*`, return the per-batch dictionaries. |
| `run_query(name)` | Run the query job(s), read the text result, return typed dictionaries with the exact output columns. |
| `close()` (not timed) | Remove the run's HDFS folder (`MR_KEEP_HDFS=1` keeps it). |

Job progress (job id, map/reduce %, success) is printed live for the demo. The full Hadoop client log goes to `%TEMP%/nasa-mapreduce/hadoop-*.log` (or `/tmp/...`).

## 4. Verification

1. `tests/check_mapreduce.py` runs the runner stages directly and compares every batch and every Q1/Q2/Q3 row with the shared `reference_oracle.py` (integers exact, `error_rate` within 1e-9). It covers three inputs:
   - **Crafted, B = 4:** `.gz` + empty file + plain text, so batches cross file boundaries. It includes CRLF, a lone CR inside a line, blank and duplicate lines, Latin-1 with NEL in a path, a last line without LF, `-` / non-numeric / missing bytes, a wrong-case month, request strings with 0–4 tokens, 4xx/5xx statuses, and 25 equally frequent paths, so the top-20 tie-break is exercised.
   - **Shared fixture, B = 10:** `tests/fixtures/edge_cases.log`.
   - **`--full`:** both NASA logs.
2. Through the normal entry point: `main.py --pipeline mapreduce`, then `scripts/compare_results.py --run-id N` and `reporting/cli_report.py --run-id N`.
3. Expected full-data values (same as the reference, MongoDB and Hive): 3,461,613 records, 1 malformed, 70 batches at B = 50,000 (last batch 11,613, average 49,451.6); Q1 295 rows (3,461,612 requests, 65,524,314,915 bytes); Q2 rank 1 `/images/NASA-logosmall.gif` 208,798, rank 20 `/icons/blank.xbm` 28,852; Q3 1,369 rows, 21,247 errors.

## 5. Open points shared with the team

- **Logical batching** (queries global, result rows carry the last batch id K): implemented exactly as the shared contract. Instructor confirmation is still open.
- **Missing bytes field:** the Phase 1 `LOG_RE` requires a bytes token; the Hive notes say the shared regex was later relaxed. The Java parser already maps a missing capture to 0. It picks up whichever `spec/patterns.txt` the shared project ships, with no MapReduce change.
