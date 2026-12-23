import json
from pyspark import pipelines as dp
from pyspark.sql import functions as F
from pyspark.sql.types import StringType

# Pipeline settings (from Databricks Pipeline UI / DABs)
CATALOG = spark.conf.get("sc.catalog", "dev_sc_control_tower")
DEFAULT_WATERMARK_DELAY = spark.conf.get("sc.watermark_delay", "2 days")

# Allowed cast types (maps config text -> safe SQL TRY_* functions)
SAFE_CASTS = {
    "timestamp": "TRY_TO_TIMESTAMP(`{c}`)",
    "try_timestamp": "TRY_TO_TIMESTAMP(`{c}`)",
    "date": "TRY_TO_DATE(`{c}`)",
    "try_date": "TRY_TO_DATE(`{c}`)",
    "int": "TRY_CAST(`{c}` AS INT)",
    "double": "TRY_CAST(`{c}` AS DOUBLE)",
}

# Databricks system columns added by Change Data Feed (not business columns)
CDF_META_COLS = ("_change_type", "_commit_version", "_commit_timestamp")


def get_table_name(full_name):
    """'silver.silver_suppliers' -> 'silver_suppliers'"""
    return full_name.split(".")[-1] if full_name else None


def get_cluster_settings(transforms):
    """Use cluster_by from metadata if provided; else let Databricks auto-cluster."""
    cols = transforms.get("cluster_by")
    if cols:
        return {"cluster_by": list(cols)}
    return {"cluster_by_auto": True}


def group_dq_rules(qa_rules):
    """Split active SILVER rules into 4 buckets by action."""
    warn, drop_rules, quarantine, fail = {}, {}, {}, {}

    for rule in qa_rules:
        if not rule.get("is_active", True):
            continue
        if rule.get("layer", "SILVER").upper() != "SILVER":
            continue

        name = rule["rule_name"]
        sql_expr = rule["sql_expression"]
        action = rule["on_violation"].upper()

        if action == "WARN":
            warn[name] = sql_expr
        elif action == "DROP":
            drop_rules[name] = sql_expr
        elif action == "QUARANTINE":
            drop_rules[name] = sql_expr   # remove bad row from valid Silver
            quarantine[name] = sql_expr   # also save bad row in quarantine table
        elif action == "FAIL":
            fail[name] = sql_expr

    return warn, drop_rules, quarantine, fail


def attach_dq_rules(fn, warn, drop_rules, fail):
    """Same as @dp.expect_all(...) decorators, just attached dynamically."""
    if warn:
        fn = dp.expect_all(warn)(fn)
    if drop_rules:
        fn = dp.expect_all_or_drop(drop_rules)(fn)
    if fail:
        fn = dp.expect_all_or_fail(fail)(fn)
    return fn


def clean_columns(df, transforms):
    # 1. Extract JSON fields from VARIANT (empty for ERP & PDF tables)
    for col_name, sql_expr in (transforms.get("json_extract_paths") or {}).items():
        df = df.withColumn(col_name, F.expr(sql_expr))

    # 2. Trim spaces + apply optional upper/lower case from metadata
    upper_cols = set(transforms.get("upper_columns") or [])
    lower_cols = set(transforms.get("lower_columns") or [])
    skip_cols = set(transforms.get("skip_trim_columns") or []) | {"_rescued_data"}

    for field in df.schema.fields:
        col_name = field.name
        if not isinstance(field.dataType, StringType) or col_name in skip_cols:
            continue
        if col_name in lower_cols:
            df = df.withColumn(col_name, F.lower(F.trim(F.col(col_name))))
        elif col_name in upper_cols:
            df = df.withColumn(col_name, F.upper(F.trim(F.col(col_name))))
        else:
            df = df.withColumn(col_name, F.trim(F.col(col_name)))

    # 3. Safe type casting (bad text becomes NULL instead of crashing)
    for col_name, cast_type in (transforms.get("cast_columns") or {}).items():
        if col_name in df.columns:
            sql_template = SAFE_CASTS.get(cast_type.lower())
            if not sql_template:
                raise ValueError(f"Unsupported cast type '{cast_type}' on '{col_name}'")
            df = df.withColumn(col_name, F.expr(sql_template.format(c=col_name)))

    # 4. Derived columns (business formulas + PDF regex extractions)
    for col_name, sql_expr in (transforms.get("derived_columns") or {}).items():
        df = df.withColumn(col_name, F.expr(sql_expr))

    return df


def mask_pii_columns(df, pii_columns):
    """Add SHA-256 hash column and mask the original value using our SQL UDF."""
    for col_name, udf_name in (pii_columns or {}).items():
        if col_name not in df.columns:
            continue
        full_udf = udf_name if udf_name.count(".") == 2 else f"{CATALOG}.{udf_name}"
        clean_val = F.lower(F.trim(F.col(col_name)))
        df = df.withColumn(f"{col_name}_hash", F.sha2(clean_val, 256))
        df = df.withColumn(col_name, F.expr(f"{full_udf}(`{col_name}`)"))
    return df


def build_quarantine_df(df, quarantine_rules):
    """Keep only rows failing >= 1 rule, with failed rule names in quarantine_reason."""
    checks = []
    for rule_name, sql_rule in quarantine_rules.items():
        is_valid = F.coalesce(F.expr(sql_rule), F.lit(False))  # treat NULL as invalid
        checks.append(F.when(~is_valid, F.lit(rule_name)))     # rule name if failed, else NULL

    return (
        df.withColumn("quarantine_reason", F.concat_ws(", ", *checks))  # skips NULLs!
          .filter("quarantine_reason != ''")
          .withColumn("quarantined_at", F.current_timestamp())
    )


def drop_columns(df, cols_to_drop):
    for col_name in cols_to_drop:
        if col_name in df.columns:
            df = df.drop(col_name)
    return df


# ---------------------------------------------------------------------------
# Pattern 1: ERP Tables -> Read CDF Stream -> Transform -> Auto CDC MERGE
# ---------------------------------------------------------------------------
def register_erp_merge(dataset, transforms, qa_rules):
    bronze_table = f"{CATALOG}.{dataset['bronze_table']}"
    silver_name = get_table_name(dataset["silver_table"])
    quarantine_name = get_table_name(dataset.get("quarantine_table"))
    raw_view = f"vw_{silver_name}_raw"
    clean_view = f"vw_{silver_name}_clean"

    warn, drop_rules, quarantine_rules, fail = group_dq_rules(qa_rules)
    pii_columns = transforms.get("pii_columns") or {}
    exclude_cols = transforms.get("select_exclude_cols") or []
    source_cols = spark.read.table(bronze_table).columns

    # Pre-clean WARN checks (run before dropping _rescued_data or masking emails)
    raw_warn = {}
    if "_rescued_data" in source_cols:
        raw_warn["no_rescued_data"] = "_rescued_data IS NULL"
    for col_name, udf_name in pii_columns.items():
        if "email" in udf_name.lower():
            raw_warn[f"valid_{col_name}_format"] = f"`{col_name}` IS NULL OR `{col_name}` LIKE '%@%'"

    def read_and_clean():
        df = (
            spark.readStream
                .option("readChangeFeed", "true")
                .table(bronze_table)
                .filter("_change_type != 'update_preimage'")
        )
        return clean_columns(df, transforms)

    read_and_clean = attach_dq_rules(read_and_clean, raw_warn, {}, {})
    dp.temporary_view(name=raw_view)(read_and_clean)

    # Optional quarantine table (ignore delete events)
    if quarantine_name and quarantine_rules:
        def build_quarantine():
            df = spark.readStream.table(raw_view).filter("_change_type != 'delete'")
            df = build_quarantine_df(df, quarantine_rules)
            return drop_columns(df, CDF_META_COLS)

        dp.table(name=quarantine_name, comment=f"Quarantine for {dataset['dataset_id']}")(build_quarantine)

    # Clean view (runs masking + DQ rules before Auto CDC MERGE)
    def build_clean():
        df = spark.readStream.table(raw_view)
        if transforms.get("filter_condition"):
            df = df.filter(transforms["filter_condition"])
        df = mask_pii_columns(df, pii_columns)
        return df.withColumn("silver_processed_at", F.current_timestamp())

    dp.temporary_view(name=clean_view)(build_clean)

    table_kwargs = get_cluster_settings(transforms)
    if warn:
        table_kwargs["expect_all"] = warn
    if drop_rules:
        table_kwargs["expect_all_or_drop"] = drop_rules
    if fail:
        table_kwargs["expect_all_or_fail"] = fail

    # Target Silver streaming table + Auto CDC SCD1 MERGE
    dp.create_streaming_table(
        name=silver_name,
        comment=f"Silver streaming MERGE for {dataset['dataset_id']}",
        **table_kwargs,
    )

    drop_in_target = list(CDF_META_COLS)
    for col_name in exclude_cols:
        if col_name in source_cols:
            drop_in_target.append(col_name)

    dp.create_auto_cdc_flow(
        target=silver_name,
        source=clean_view,
        keys=list(dataset["primary_keys"]),
        sequence_by="_commit_version",
        apply_as_deletes=F.expr("_change_type = 'delete'"),
        except_column_list=drop_in_target,
        stored_as_scd_type=1,
    )


# ---------------------------------------------------------------------------
# Pattern 2: JSON Streams -> Flatten -> Quarantine -> Watermark Dedup -> Append
# ---------------------------------------------------------------------------
def register_stream_append(dataset, transforms, qa_rules):
    bronze_table = f"{CATALOG}.{dataset['bronze_table']}"
    silver_name = get_table_name(dataset["silver_table"])
    quarantine_name = get_table_name(dataset.get("quarantine_table"))
    raw_view = f"vw_{silver_name}_raw"

    warn, drop_rules, quarantine_rules, fail = group_dq_rules(qa_rules)
    dedup_keys = list(dataset.get("primary_keys") or [])
    watermark_col = dataset.get("sequence_by_col")
    watermark_delay = transforms.get("watermark_delay") or DEFAULT_WATERMARK_DELAY
    exclude_cols = transforms.get("select_exclude_cols") or []

    def read_and_flatten():
        return clean_columns(spark.readStream.table(bronze_table), transforms)

    dp.temporary_view(name=raw_view)(read_and_flatten)

    # Quarantine reads BEFORE watermark so NULL timestamps are never lost
    if quarantine_name and quarantine_rules:
        def build_quarantine():
            df = spark.readStream.table(raw_view)
            return build_quarantine_df(df, quarantine_rules)

        dp.table(name=quarantine_name, comment=f"Quarantine for {dataset['dataset_id']}")(build_quarantine)

    def build_silver():
        df = spark.readStream.table(raw_view)
        if transforms.get("filter_condition"):
            df = df.filter(transforms["filter_condition"])
        if watermark_col and dedup_keys:
            df = (
                df.filter(F.col(watermark_col).isNotNull())
                  .withWatermark(watermark_col, watermark_delay)
                  .dropDuplicatesWithinWatermark(dedup_keys)
            )
        df = drop_columns(df, exclude_cols)
        return df.withColumn("silver_processed_at", F.current_timestamp())

    build_silver = attach_dq_rules(build_silver, warn, drop_rules, fail)
    dp.table(
        name=silver_name,
        comment=f"Silver append-only stream for {dataset['dataset_id']}",
        **get_cluster_settings(transforms),
    )(build_silver)


# ---------------------------------------------------------------------------
# Pattern 3: PDFs -> Regex Extract -> Append (no watermark column in Bronze)
# ---------------------------------------------------------------------------
def register_pdf_stream(dataset, transforms, qa_rules):
    bronze_table = f"{CATALOG}.{dataset['bronze_table']}"
    silver_name = get_table_name(dataset["silver_table"])
    warn, drop_rules, _, fail = group_dq_rules(qa_rules)
    exclude_cols = transforms.get("select_exclude_cols") or []

    def build_silver():
        df = clean_columns(spark.readStream.table(bronze_table), transforms)
        df = drop_columns(df, exclude_cols)
        return df.withColumn("silver_processed_at", F.current_timestamp())

    build_silver = attach_dq_rules(build_silver, warn, drop_rules, fail)
    dp.table(
        name=silver_name,
        comment=f"Silver PDF text & extracted fields for {dataset['dataset_id']}",
        **get_cluster_settings(transforms),
    )(build_silver)


# ---------------------------------------------------------------------------
# Main: Load metadata and register every active dataset
# ---------------------------------------------------------------------------
HANDLERS = {
    "MERGE": register_erp_merge,
    "STREAM_APPEND": register_stream_append,
    "PDF_TEXT": register_pdf_stream,
}

active_datasets = [
    row.asDict(recursive=True)
    for row in spark.read.table(f"{CATALOG}.control.pipeline_datasets")
    .filter("is_active = true AND silver_table IS NOT NULL")
    .collect()
]

transforms_by_dataset = {}
for row in spark.read.table(f"{CATALOG}.control.dataset_transforms_dq").collect():
    transforms_by_dataset[row["dataset_id"]] = (
        json.loads(row["transformations_json"]),
        json.loads(row["qa_rules_json"]),
    )

for dataset in active_datasets:
    load_type = dataset["load_type"]
    if load_type not in HANDLERS:
        raise ValueError(f"Unsupported load_type='{load_type}' for '{dataset['dataset_id']}'")
    transforms, qa_rules = transforms_by_dataset.get(dataset["dataset_id"], ({}, []))
    HANDLERS[load_type](dataset, transforms, qa_rules)