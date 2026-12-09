WITH observed_rows AS MATERIALIZED (
    SELECT event_id, device_id, observed_at, xmin::text AS writer,
           pg_xact_commit_timestamp(xmin) AS committed_at
    FROM telemetry
    WHERE (device_id = :'device_prefix' OR starts_with(device_id, :'device_prefix' || '-'))
      AND observed_at >= :'window_start'::timestamptz
      AND observed_at < :'window_end'::timestamptz
),
measured_rows AS MATERIALIZED (
    SELECT * FROM observed_rows
    WHERE committed_at IS NULL OR committed_at <= :'drain_end'::timestamptz
),
first_commits AS (
    SELECT DISTINCT ON (event_id) event_id, observed_at, committed_at
    FROM measured_rows
    ORDER BY event_id, committed_at NULLS LAST, observed_at
),
write_sizes AS (
    SELECT count(*) AS rows_per_transaction
    FROM measured_rows
    GROUP BY writer
)
SELECT json_build_object(
    'persisted_rows', (SELECT count(*) FROM measured_rows),
    'persisted_devices', (SELECT count(DISTINCT device_id) FROM measured_rows),
    'unique_events', count(*),
    'duplicate_rows', (SELECT count(*) FROM measured_rows) - count(*),
    'committed_in_window', count(*) FILTER (WHERE committed_at >= :'window_start'::timestamptz
                                             AND committed_at < :'window_end'::timestamptz),
    'committed_after_window', count(*) FILTER (WHERE committed_at >= :'window_end'::timestamptz),
    'missing_commit_timestamps', count(*) FILTER (WHERE committed_at IS NULL),
    'negative_latency_samples', count(*) FILTER (WHERE committed_at < observed_at),
    'latency_samples', count(*) FILTER (WHERE committed_at >= observed_at),
    'latency_ms_p50_p95_p99', percentile_cont(ARRAY[0.50, 0.95, 0.99]) WITHIN GROUP (
        ORDER BY extract(epoch FROM (committed_at - observed_at)) * 1000
    ) FILTER (WHERE committed_at >= observed_at),
    'write_transactions', (SELECT count(*) FROM write_sizes),
    'mean_rows_per_transaction', (SELECT avg(rows_per_transaction) FROM write_sizes),
    'max_rows_per_transaction', (SELECT max(rows_per_transaction) FROM write_sizes)
)
FROM first_commits;
