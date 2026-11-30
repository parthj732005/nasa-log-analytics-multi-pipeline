REGISTER '/opt/nasa-pig/nasa-pig.jar';
DEFINE Parse nasa.pig.ParseLog('$LOG_PATTERN', '$REQUEST_PATTERN', '$MONTHS');

raw = LOAD '/run-data/batches' USING nasa.pig.RawBatchLoader()
    AS (batch_id:long, line:chararray);
records = FOREACH raw GENERATE batch_id, FLATTEN(Parse(line)) AS (
    host:chararray, timestamp:chararray, log_date:chararray, log_hour:int,
    http_method:chararray, resource_path:chararray, protocol_version:chararray,
    status_code:int, bytes_transferred:long
);

batch_flags = FOREACH records GENERATE batch_id, (host IS NULL ? 1L : 0L) AS malformed;
by_batch = GROUP batch_flags BY batch_id;
batch_counts = FOREACH by_batch GENERATE
    group AS batch_id, COUNT(batch_flags) AS record_count,
    SUM(batch_flags.malformed) AS malformed_count;
STORE batch_counts INTO '/run-data/batch_counts' USING PigStorage();

valid = FILTER records BY host IS NOT NULL;
STORE valid INTO '/tmp/nasa-parsed' USING BinStorage();
