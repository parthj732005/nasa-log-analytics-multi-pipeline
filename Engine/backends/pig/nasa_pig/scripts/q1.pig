records = LOAD '/tmp/nasa-parsed' USING BinStorage() AS (
    batch_id:long, host:chararray, timestamp:chararray, log_date:chararray, log_hour:int,
    http_method:chararray, resource_path:chararray, protocol_version:chararray,
    status_code:int, bytes_transferred:long
);
daily_groups = GROUP records BY (log_date, status_code);
daily = FOREACH daily_groups GENERATE
    FLATTEN(group) AS (log_date, status_code),
    COUNT(records) AS request_count, SUM(records.bytes_transferred) AS total_bytes;
sorted = ORDER daily BY log_date, status_code PARALLEL 1;
STORE sorted INTO '/run-data/q1' USING PigStorage();
