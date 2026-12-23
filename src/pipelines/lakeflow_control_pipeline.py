# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # Lakeflow Control Metadata Sync Notebook
# MAGIC Reads `config/datasets.json` and `config/transformer_dq.json`, resolves `{catalog}`,
# MAGIC and dynamically merges into `{catalog}.control.*` (auto-adding new JSON columns).

# COMMAND ----------

import json
from pathlib import Path
from pyspark.sql import functions as F

# Notebook widgets (passed by databricks.yml or editable in Databricks UI)
try:
    dbutils.widgets.text("catalog", "dev_sc_control_tower", "Target Unity Catalog")
    dbutils.widgets.dropdown("auto_evolve", "true", ["true", "false"], "Auto-Add New JSON Columns")
    CATALOG = dbutils.widgets.get("catalog").strip() or "dev_sc_control_tower"
    AUTO_EVOLVE = dbutils.widgets.get("auto_evolve").strip().lower() == "true"
except NameError:
    CATALOG = "dev_sc_control_tower"
    AUTO_EVOLVE = True

# COMMAND ----------

# Databricks sets CWD to the notebook folder (.../src/pipelines), so two levels up is the repo root
REPO_ROOT = Path.cwd() if (Path.cwd() / "config").exists() else Path.cwd().parent.parent
CONFIG_DIR = REPO_ROOT / "config"
print(f"Catalog={CATALOG} | AutoEvolve={AUTO_EVOLVE} | ConfigDir={CONFIG_DIR}")

# COMMAND ----------

def sync_json_to_delta(target_table: str, rows: list[dict]) -> None:
    """Cast known columns, auto-add any new JSON columns, and MERGE into Delta."""
    df = spark.createDataFrame(rows).withColumn("updated_at", F.current_timestamp())

    # Match existing target table column types (and fill table-only columns like gold_table as NULL)
    existing_types = {f.name: f.dataType for f in spark.table(target_table).schema.fields}
    for col_name, dtype in existing_types.items():
        if col_name in df.columns:
            df = df.withColumn(col_name, F.col(col_name).cast(dtype))
        else:
            df = df.withColumn(col_name, F.lit(None).cast(dtype))

    df.createOrReplaceTempView("_src_sync")
    evolve_clause = "WITH SCHEMA EVOLUTION " if AUTO_EVOLVE else ""
    spark.sql(f"""
        MERGE {evolve_clause}INTO {target_table} AS target
        USING _src_sync AS source
        ON target.dataset_id = source.dataset_id
        WHEN MATCHED THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

# 1. Sync config/datasets.json -> {catalog}.control.pipeline_datasets
datasets_raw = json.loads((CONFIG_DIR / "datasets.json").read_text(encoding="utf-8"))
for row in datasets_raw:
    if row.get("landing_path"):
        row["landing_path"] = row["landing_path"].replace("{catalog}", CATALOG)

datasets_table = f"{CATALOG}.control.pipeline_datasets"
sync_json_to_delta(datasets_table, datasets_raw)

# Soft-disable any dataset removed from datasets.json
active_ids = ", ".join(f"'{r['dataset_id']}'" for r in datasets_raw)
spark.sql(f"""
    UPDATE {datasets_table}
    SET is_active = false, updated_at = current_timestamp()
    WHERE is_active = true AND dataset_id NOT IN ({active_ids})
""")

# COMMAND ----------

# 2. Sync config/transformer_dq.json -> {catalog}.control.dataset_transforms_dq
transforms_raw = json.loads((CONFIG_DIR / "transformer_dq.json").read_text(encoding="utf-8"))
transform_rows = []
for dataset_id, spec in transforms_raw.items():
    row = {
        "dataset_id": dataset_id,
        "transformations_json": json.dumps(spec.get("transformations", {}), sort_keys=True),
        "qa_rules_json": json.dumps(spec.get("qa_rules", []), sort_keys=True),
    }
    # Forward any extra keys added in transformer_dq.json automatically
    for k, v in spec.items():
        if k not in ("transformations", "qa_rules"):
            row[k] = v
    transform_rows.append(row)

sync_json_to_delta(f"{CATALOG}.control.dataset_transforms_dq", transform_rows)

# COMMAND ----------

# Interactive check in Databricks UI
display(spark.sql(f"SELECT dataset_id, is_active, load_type, landing_path FROM {CATALOG}.control.pipeline_datasets ORDER BY dataset_id"))
display(spark.sql(f"SELECT dataset_id, updated_at FROM {CATALOG}.control.dataset_transforms_dq ORDER BY dataset_id"))
