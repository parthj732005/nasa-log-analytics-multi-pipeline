records = LOAD '/tmp/nasa-parsed' USING BinStorage() AS (
    batch_id:long, host:chararray, timestamp:chararray, log_date:chararray, log_hour:int,
    http_method:chararray, resource_path:chararray, protocol_version:chararray,
    status_code:int, bytes_transferred:long
);
with_path = FILTER records BY resource_path IS NOT NULL;
path_inputs = FOREACH with_path GENERATE resource_path, host, bytes_transferred;
host_groups = GROUP path_inputs BY (resource_path, host);
per_host = FOREACH host_groups GENERATE
    group.resource_path AS resource_path,
    COUNT(path_inputs) AS requests, SUM(path_inputs.bytes_transferred) AS bytes;
path_groups = GROUP per_host BY resource_path;
paths = FOREACH path_groups GENERATE
    group AS resource_path, SUM(per_host.requests) AS request_count,
    SUM(per_host.bytes) AS total_bytes, COUNT(per_host) AS distinct_host_count;
ranked = ORDER paths BY request_count DESC, resource_path ASC PARALLEL 1;
top = LIMIT ranked 20;
STORE top INTO '/run-data/q2' USING PigStorage();
