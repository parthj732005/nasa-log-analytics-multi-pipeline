# MapReduce pipeline: section for the Phase 2 compact report

*(Paste-ready text. A LaTeX version for the IEEE report is in `report_section_mapreduce.tex`. Numbers come from the runs listed in `results/`.)*

## Implementation

The MapReduce backend is hand-written Java MapReduce (Hadoop 3.4.3, JDK 8) running on a single-node pseudo-distributed cluster: HDFS (NameNode + DataNode) and YARN (ResourceManager + NodeManager) in Ubuntu 24.04 on WSL2. The shared Python orchestrator stays unchanged. A `MapReduceRunner` registered in its factory does three things: it stages the original `.gz` files in HDFS with `hdfs dfs -put`, submits one `Driver` sub-command per ETL stage, and reads the small text results back. Line numbering, batching, parsing, cleaning and all aggregation run inside MapReduce tasks.

**Job graph (6 jobs).**
1. **ingest** (map-only, load stage): a non-splittable `TextInputFormat` gives one mapper per file, which numbers every raw line, malformed lines included. Per-file line counts are returned as Hadoop counters.
2. **parse+batch**: the mapper computes the global ordinal `n = offset(file) + line` and `batch_id = ⌈n/B⌉`, then parses. Valid records go to a SequenceFile of `LogRecord` (`MultipleOutputs`); malformed lines go to a separate text output with their ordinal. The shuffle (key `batch_id`, with a combiner) yields the per-batch record and malformed counts.
3. **q1**: key `date⇥status`, combiner, one reducer.
4. **q2 [1/2]**: composite key `path⇥host` with a custom partitioner and grouping comparator on `path` (secondary sort). The reducer counts distinct hosts by detecting host changes in sorted order.
5. **q2 [2/2]**: top-N pattern. Each mapper keeps its local top 20 in a `TreeSet`, and one reducer merges them with count DESC, path ASC.
6. **q3**: composite key `date⇥hour⇥host`, grouped on `date⇥hour`, giving the total, the error count, `error_rate` and the distinct error hosts in one pass.

**Keeping the semantics identical.** The regex is read at run time from the shared `spec/patterns.txt`. Three Java details mattered:
- The line delimiter is forced to LF. Hadoop otherwise also splits on a lone CR.
- Lines are decoded as ISO-8859-1 from the raw bytes, not as UTF-8 by `Text`.
- The pattern is compiled with `UNIX_LINES`. Without it, Java's `.` and `$` stop at the Latin-1 byte 0x85 (NEL) and would reject valid lines that Python accepts.

Q1 and Q3 are emitted already ordered by one reducer: status is zero-padded to 3 digits and hour to 2, so byte order equals numeric order. Python never re-sorts or re-aggregates.

## Verification

`tests/check_mapreduce.py` compares every batch and every result row with the shared reference oracle on three inputs:
- **Crafted, B = 4:** three files, batches crossing file boundaries, an empty file, CRLF, a lone CR, Latin-1 with NEL, a last line without LF, every bytes and request-token variant, and a 25-way tie at the top-20 cutoff.
- **Shared 106-line fixture, B = 10.**
- **Full NASA logs.**

Runs through `main.py` were also checked with `scripts/compare_results.py`. Results: PASS on all inputs.
- Fixture, B = 10: 106 records, 10 malformed lines, 11 batches, and 21 / 20 / 15 rows for Q1 / Q2 / Q3.
- Full data, B = 10,000, 50,000, 100,000 and 3,461,613: 3,461,613 records, 1 malformed line, and 347 / 70 / 35 / 1 batches, with 295 / 20 / 1,369 rows.

| B | Batches | Median runtime (3 runs) | load | parse | Q1 | Q2 | Q3 |
|---:|---:|---:|---:|---:|---:|---:|---:|
| 10,000 | 347 | 160.8 s | 20.9 | 33.3 | 27.9 | 50.0 | 28.8 |
| 50,000 | 70 | 158.6 s | 20.9 | 33.5 | 26.8 | 49.2 | 28.8 |
| 100,000 | 35 | 159.1 s | 20.8 | 33.1 | 26.8 | 49.1 | 28.0 |
| 3,461,613 | 1 | 153.8 s | 20.1 | 32.0 | 26.7 | 47.3 | 27.9 |

Runtime runs from the first input read to the MySQL commit. Loading the results into MySQL takes 0.1–0.2 s.

## Observations

- **Correctness:** identical to the reference at every batch size tested (same result hash as MongoDB and Hive).
- **Runtime:**
  - About 159 s on the full logs at B = 50,000, with very little spread (152–163 s over all 12 runs).
  - Batch size has almost no effect, because batching is logical: each record only gets a batch id and the queries run once over all records.
  - Fixed per-job cost dominates. Six YARN jobs start, each with a container launch and JVM start-up, so the 106-line fixture alone takes 118.5 s, about three quarters of the full-data time.
  - Q2 is the slowest stage (about 49 s) because it needs two chained jobs.
- **Difficulty:** the highest of the four backends. About 790 lines of Java, not counting comments and blank lines (custom Writables, an input format, a partitioner, raw grouping comparators, a top-N pattern), do what about 55 lines of HiveQL do in the Hive backend. Distinct counts and global top-N, one keyword in SQL, need explicit secondary-sort and two-job designs. Batch numbering needs an ordered, non-splittable read plus counters.
- **Suitability for semi-structured logs:** full control over parsing, encoding and memory, and it scales linearly. But every query is a separate compiled program, and fixed per-job start-up dominates on data of this size. It suits large, stable, repeated batch workloads better than exploratory analytics.
