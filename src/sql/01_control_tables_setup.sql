-- =============================================================================
-- 01_control_tables_setup.sql
-- Creates the Metadata & Audit Control Plane schema and Delta tables inside
-- sc_control_tower.control (2 config tables + 2 observability log tables).
-- Compatible with Databricks Free Edition & Azure Databricks Unity Catalog.
-- =============================================================================

USE CATALOG IDENTIFIER(:catalog);

-- =============================================================================
-- CONFIG TABLE 1: control.pipeline_datasets (Synced from config/datasets.json)
-- =============================================================================
CREATE TABLE IF NOT EXISTS control.pipeline_datasets (
    dataset_id         STRING        NOT NULL COMMENT 'Unique source identifier (e.g., erp_shipments, telemetry_stream)',
    is_active          BOOLEAN       NOT NULL COMMENT 'Toggle to enable or pause dataset ingestion/processing',
    source_system      STRING        NOT NULL COMMENT 'Source group: ERP, IOT_STREAM, POS_STREAM, UNSTRUCTURED_DOCS, GOLD_MARTS',
    landing_path       STRING                 COMMENT 'Unity Catalog Volume landing path (NULL for Bronze/Silver -> Gold datasets)',
    source_format      STRING                 COMMENT 'Auto Loader format: parquet, text, binaryFile (NULL for Gold datasets)',
    path_glob_filter   STRING                 COMMENT 'Optional glob filter (e.g., *.pdf)',
    reader_options     MAP<STRING, STRING>    COMMENT 'Auto Loader reader options (e.g., cloudFiles.schemaEvolutionMode)',
    bronze_table       STRING                 COMMENT 'Target Bronze table (NULL for Gold-only configs)',
    silver_table       STRING                 COMMENT 'Target Silver table (NULL for Bronze-only or Gold-only configs)',
    quarantine_table   STRING                 COMMENT 'Optional quarantine table for rejected DQ records',
    gold_table         STRING                 COMMENT 'Optional target Gold table for future Gold configs (NULL for Bronze/Silver)',
    load_type          STRING        NOT NULL COMMENT 'Pattern: DEDUP_MERGE, SCD2, APPEND_ONLY, STREAM_APPEND, PDF_AI_PARSE',
    primary_keys       ARRAY<STRING>          COMMENT 'Primary/business keys (NULL/empty for append-only or keyless feeds)',
    sequence_by_col    STRING                 COMMENT 'Ordering timestamp column keeping latest record per primary key',
    updated_at         TIMESTAMP              COMMENT 'Last timestamp this config row was synced from Git',
    CONSTRAINT pk_pipeline_datasets PRIMARY KEY (dataset_id)
)
USING DELTA
COMMENT 'Metadata registry defining Bronze Auto Loader ingestion and Silver merge/CDC behavior';

-- =============================================================================
-- CONFIG TABLE 2: control.dataset_transforms_dq (Synced from config/transformer_dq.json)
-- =============================================================================
CREATE TABLE IF NOT EXISTS control.dataset_transforms_dq (
    dataset_id              STRING        NOT NULL COMMENT 'References control.pipeline_datasets.dataset_id',
    transformations_json    STRING        NOT NULL COMMENT 'JSON spec for json_extract_paths, cast_columns, derived_columns, pii_columns',
    qa_rules_json           STRING        NOT NULL COMMENT 'JSON array of DQ rules (rule_id, rule_name, layer, sql_expression, on_violation, is_active)',
    updated_at              TIMESTAMP              COMMENT 'Last timestamp this transform/DQ spec was synced from Git',
    CONSTRAINT pk_dataset_transforms_dq PRIMARY KEY (dataset_id)
)
USING DELTA
COMMENT 'Metadata registry storing per-dataset Silver/Gold transformations and QA expectation rules';

-- =============================================================================
-- AUDIT LOG TABLE 1: control.pipeline_run_log
-- =============================================================================
CREATE TABLE IF NOT EXISTS control.pipeline_run_log (
    run_id            STRING    NOT NULL COMMENT 'Databricks Job run_id or Lakeflow pipeline update_id',
    pipeline_name     STRING    NOT NULL COMMENT 'Job or Lakeflow pipeline name',
    dataset_id        STRING    NOT NULL COMMENT 'Dataset identifier from pipeline_datasets (or Gold table name)',
    layer             STRING    NOT NULL COMMENT 'BRONZE, SILVER, GOLD, or CONTROL',
    target_table      STRING    NOT NULL COMMENT 'Fully qualified or schema.table target written in this step',
    status            STRING    NOT NULL COMMENT 'RUNNING, SUCCESS, FAILED, SKIPPED',
    started_ts        TIMESTAMP NOT NULL COMMENT 'Execution start timestamp',
    ended_ts          TIMESTAMP          COMMENT 'Execution completion timestamp',
    duration_sec      DOUBLE             COMMENT 'Step duration in seconds',
    rows_written      BIGINT             COMMENT 'Net rows written or updated during this run',
    rows_quarantined  BIGINT             COMMENT 'Rows routed to quarantine_table during this run',
    error_message     STRING             COMMENT 'Failure stack/summary when status is FAILED'
)
USING DELTA
COMMENT 'Execution audit log tracking every Bronze, Silver, Gold, and Control pipeline run';

-- =============================================================================
-- AUDIT LOG TABLE 2: control.dq_rule_results_log
-- =============================================================================
CREATE TABLE IF NOT EXISTS control.dq_rule_results_log (
    run_id          STRING    NOT NULL COMMENT 'References control.pipeline_run_log.run_id',
    dataset_id      STRING    NOT NULL COMMENT 'Dataset checked by the rule',
    layer           STRING    NOT NULL COMMENT 'SILVER or GOLD',
    rule_name       STRING    NOT NULL COMMENT 'Expectation rule_name from dataset_transforms_dq',
    on_violation    STRING    NOT NULL COMMENT 'WARN, DROP, QUARANTINE, or FAIL',
    passed_records  BIGINT             COMMENT 'Count of passing records (NULL if run aborted before evaluation)',
    failed_records  BIGINT             COMMENT 'Count of failing records (NULL if run aborted before evaluation)',
    pass_rate_pct   DOUBLE             COMMENT 'Percentage of records passing (0.00 - 100.00)',
    rule_status     STRING             COMMENT 'PASS, WARN, FAILED, NOT_RUN (or NULL if run crashed mid-step)',
    logged_ts       TIMESTAMP NOT NULL COMMENT 'Timestamp when DQ expectation metrics were captured'
)
USING DELTA
COMMENT 'Rule-level Data Quality audit results across Silver and Gold runs';
