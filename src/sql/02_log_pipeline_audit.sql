USE CATALOG IDENTIFIER(:catalog);

WITH latest_run AS (
  SELECT
    origin.update_id AS run_id,
    MAX(origin.pipeline_name) AS pipeline_name,
    MIN(timestamp) AS started_ts,
    MAX(timestamp) AS ended_ts,
    MAX(CASE WHEN level = 'ERROR' THEN LEFT(message, 1000) END) AS update_error
  FROM event_log(:pipeline_id)
  WHERE origin.update_id IS NOT NULL
  GROUP BY origin.update_id
  ORDER BY MAX(timestamp) DESC
  LIMIT 1
),
flow_stats AS (
  SELECT
    element_at(split(COALESCE(e.origin.dataset_name, e.origin.flow_name), '\\.'), -1) AS table_name,
    SUM(CASE WHEN e.event_type = 'flow_progress'
             THEN COALESCE(
                    NULLIF(CAST(e.details:flow_progress.metrics.num_output_rows AS BIGINT), 0),
                    CAST(e.details:flow_progress.metrics.num_upserted_rows AS BIGINT),
                    0
                  )
             ELSE 0 END) AS rows_written,
    SUM(CASE WHEN e.event_type = 'flow_progress'
             THEN COALESCE(CAST(e.details:flow_progress.data_quality.dropped_records AS BIGINT), 0)
             ELSE 0 END) AS rows_quarantined,
    MAX(CASE WHEN e.level = 'ERROR' OR e.details:flow_progress.status::STRING = 'FAILED' THEN 1 ELSE 0 END) AS has_error,
    MAX(CASE WHEN e.details:flow_progress.status::STRING = 'COMPLETED' THEN 1 ELSE 0 END) AS has_done,
    MAX(CASE WHEN e.level = 'ERROR' THEN LEFT(e.message, 1000) END) AS error_message
  FROM event_log(:pipeline_id) e
  JOIN latest_run r ON e.origin.update_id = r.run_id
  GROUP BY 1
),
src AS (
  SELECT
    r.run_id,
    COALESCE(r.pipeline_name, :pipeline_id) AS pipeline_name,
    d.dataset_id,
    UPPER(:layer) AS layer,
    CONCAT(:catalog, '.', :target_schema, '.', element_at(split(d.bronze_table, '\\.'), -1)) AS target_table,
    CASE
      WHEN COALESCE(f.has_error, 0) = 1 THEN 'FAILED'
      WHEN COALESCE(f.has_done, 0) = 1  THEN 'SUCCESS'
      WHEN r.update_error IS NOT NULL   THEN 'FAILED'
      ELSE 'SUCCESS'
    END AS status,
    r.started_ts,
    r.ended_ts,
    ROUND(CAST(unix_timestamp(r.ended_ts) - unix_timestamp(r.started_ts) AS DOUBLE), 2) AS duration_sec,
    COALESCE(f.rows_written, 0) AS rows_written,
    COALESCE(f.rows_quarantined, 0) AS rows_quarantined,
    COALESCE(f.error_message, r.update_error) AS error_message
  FROM latest_run r
  CROSS JOIN control.pipeline_datasets d
  LEFT JOIN flow_stats f
    ON f.table_name = element_at(split(d.bronze_table, '\\.'), -1)
  WHERE d.is_active = true
)
MERGE INTO control.pipeline_run_log AS t
USING src AS s
ON t.run_id = s.run_id AND t.dataset_id = s.dataset_id AND t.layer = s.layer
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;
