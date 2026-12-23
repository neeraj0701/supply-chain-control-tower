-- =============================================================================
-- 03_log_dq_audit.sql
-- Logs rule-level Data Quality metrics from Lakeflow event_log() into
-- control.dq_rule_results_log (reusable for SILVER & GOLD pipelines).
-- Parameters: :catalog, :pipeline_id, :layer (e.g. 'SILVER')
-- =============================================================================

USE CATALOG IDENTIFIER(:catalog);

MERGE INTO control.dq_rule_results_log AS target
USING (
  WITH raw_dq AS (
    SELECT
      origin.update_id AS run_id,
      regexp_replace(element_at(split(exp.dataset, '\\.'), -1), '^vw_|_(clean|raw)$', '') AS table_name,
      exp.name AS rule_name,
      SUM(COALESCE(exp.passed_records, 0)) AS passed_records,
      SUM(COALESCE(exp.failed_records, 0)) AS failed_records,
      MAX(timestamp) AS logged_ts
    FROM event_log(:pipeline_id)
    LATERAL VIEW explode(
      from_json(
        details:flow_progress.data_quality.expectations::string,
        'ARRAY<STRUCT<name STRING, dataset STRING, passed_records BIGINT, failed_records BIGINT>>'
      )
    ) t AS exp
    WHERE event_type = 'flow_progress'
      AND details:flow_progress.data_quality.expectations IS NOT NULL
    GROUP BY
      origin.update_id,
      regexp_replace(element_at(split(exp.dataset, '\\.'), -1), '^vw_|_(clean|raw)$', ''),
      exp.name
  ),
  rule_meta AS (
    SELECT
      d.dataset_id,
      element_at(split(d.silver_table, '\\.'), -1) AS table_name,
      r.rule_name,
      UPPER(r.on_violation) AS on_violation
    FROM control.pipeline_datasets d
    JOIN control.dataset_transforms_dq t ON d.dataset_id = t.dataset_id
    LATERAL VIEW explode(
      from_json(
        t.qa_rules_json,
        'ARRAY<STRUCT<rule_id STRING, rule_name STRING, layer STRING, sql_expression STRING, on_violation STRING, is_active BOOLEAN>>'
      )
    ) x AS r
    WHERE d.is_active = true
      AND d.silver_table IS NOT NULL
      AND UPPER(r.layer) = UPPER(:layer)
  )
  SELECT
    q.run_id,
    COALESCE(m.dataset_id, q.table_name) AS dataset_id,
    UPPER(:layer) AS layer,
    q.rule_name,
    COALESCE(m.on_violation, 'WARN') AS on_violation,
    q.passed_records,
    q.failed_records,
    CASE
      WHEN (q.passed_records + q.failed_records) > 0
        THEN ROUND(100.0 * q.passed_records / (q.passed_records + q.failed_records), 2)
      ELSE NULL
    END AS pass_rate_pct,
    CASE
      WHEN q.failed_records = 0 THEN 'PASS'
      WHEN COALESCE(m.on_violation, 'WARN') = 'FAIL' THEN 'FAILED'
      ELSE 'WARN'
    END AS rule_status,
    q.logged_ts
  FROM raw_dq q
  LEFT JOIN rule_meta m
    ON q.table_name = m.table_name
   AND q.rule_name = m.rule_name
) AS source
ON  target.run_id = source.run_id
AND target.dataset_id = source.dataset_id
AND target.layer = source.layer
AND target.rule_name = source.rule_name
WHEN MATCHED THEN UPDATE SET *
WHEN NOT MATCHED THEN INSERT *;