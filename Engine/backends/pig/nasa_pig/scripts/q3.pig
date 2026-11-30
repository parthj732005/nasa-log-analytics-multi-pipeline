records = LOAD '/tmp/nasa-parsed' USING BinStorage() AS (
    batch_id:long, host:chararray, timestamp:chararray, log_date:chararray, log_hour:int,
    http_method:chararray, resource_path:chararray, protocol_version:chararray,
    status_code:int, bytes_transferred:long
);
hour_inputs = FOREACH records GENERATE
    log_date, log_hour, host, (status_code >= 400 AND status_code <= 599 ? 1L : 0L) AS is_error;
host_groups = GROUP hour_inputs BY (log_date, log_hour, host);
per_host = FOREACH host_groups GENERATE
    group.log_date AS log_date, group.log_hour AS log_hour,
    COUNT(hour_inputs) AS requests, SUM(hour_inputs.is_error) AS errors;
hour_inputs_by_host = FOREACH per_host GENERATE
    log_date, log_hour, requests, errors, (errors > 0L ? 1L : 0L) AS error_host;
hour_groups = GROUP hour_inputs_by_host BY (log_date, log_hour);
counts = FOREACH hour_groups GENERATE
    FLATTEN(group) AS (log_date, log_hour),
    SUM(hour_inputs_by_host.errors) AS error_request_count,
    SUM(hour_inputs_by_host.requests) AS total_request_count,
    SUM(hour_inputs_by_host.error_host) AS distinct_error_hosts;
hourly = FOREACH counts GENERATE
    log_date, log_hour, error_request_count, total_request_count,
    (double) error_request_count / total_request_count AS error_rate, distinct_error_hosts;
sorted = ORDER hourly BY log_date, log_hour PARALLEL 1;
STORE sorted INTO '/run-data/q3' USING PigStorage();
