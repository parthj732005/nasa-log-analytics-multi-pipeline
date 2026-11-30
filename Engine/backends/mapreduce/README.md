# MapReduce backend

This directory contains the Python runner, the Java MapReduce jobs, the Hadoop start/stop scripts, the checks, and the verified results. [Setup instructions](../../../README.md) · [Implementation plan](implementation_plan.md) · [Report section](report_section_mapreduce.md)

| Path | Purpose |
|---|---|
| `nasa_mapreduce/runner.py` | `MapReduceRunner` for the shared CLI: stages files in HDFS, submits the jobs, reads results |
| `nasa_mapreduce/java/nasa/mr/` | Java MapReduce code: `Driver` (one sub-command per stage), mappers, reducers, Writables, the secondary-sort comparators |
| `start_hadoop.sh`, `stop_hadoop.sh` | single-node HDFS + YARN on loopback, configuration generated outside the Hadoop install |
| `tests/check_mapreduce.py` | live check against the shared reference oracle (crafted edge cases, shared fixture, `--full` data) |
| `scripts/run_experiments.py` | batch-size experiment through `main.py`, summary read back from MySQL (works for any backend) |
| `integration/shared_project.patch` | the small change that registers `mapreduce` in the shared project's CLI |
| `results/` | verification output, reports and experiment tables |
