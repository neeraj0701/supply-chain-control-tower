from pyspark import pipelines as dp
from pyspark.sql import functions as F
import io
from pypdf import PdfReader

# Reads from pipeline setting 'sc.catalog', defaulting to dev_sc_control_tower
CATALOG = spark.conf.get("sc.catalog", "dev_sc_control_tower")

def _build_autoloader(cfg):
    reader = (
        spark.readStream.format("cloudFiles")
        .option("cloudFiles.format", cfg["source_format"])
    )
    if cfg.get("path_glob_filter"):
        reader = reader.option("pathGlobFilter", cfg["path_glob_filter"])
    for k, v in (cfg.get("reader_options") or {}).items():
        reader = reader.option(k, v)
    return reader.load(cfg["landing_path"]).withColumn("ingested_at", F.current_timestamp())

@F.udf("string")
def _extract_pdf_text(content: bytes) -> str:
    if not content:
        return ""
    reader = PdfReader(io.BytesIO(content))
    return "\n".join(page.extract_text() or "" for page in reader.pages).strip()

def register_merge(cfg):
    """Parquet ERP tables -> Auto CDC SCD Type 1 (MERGE upsert, no SCD2 history)."""
    table_name = cfg["bronze_table"].split(".")[-1]
    view_name = f"vw_{table_name}"

    @dp.temporary_view(name=view_name)
    def _src_view():
        return _build_autoloader(cfg)

    dp.create_streaming_table(
        name=table_name,
        comment=f"Bronze MERGE table for {cfg['dataset_id']}",
        table_properties={"delta.enableChangeDataFeed": "true"},
    )
    dp.create_auto_cdc_flow(
        target=table_name,
        source=view_name,
        keys=list(cfg["primary_keys"]),
        sequence_by=cfg["sequence_by_col"],
        stored_as_scd_type=1,
    )

def register_stream_append(cfg):
    """Streaming JSON topics -> append-only native VARIANT table."""
    table_name = cfg["bronze_table"].split(".")[-1]

    @dp.table(
        name=table_name,
        comment=f"Bronze STREAM_APPEND VARIANT table for {cfg['dataset_id']}",
    )
    def _append_tbl():
        return _build_autoloader(cfg).select(
            F.expr("parse_json(value)").alias("raw_payload"),
            F.col("ingested_at"),
        )

def register_pdf_text(cfg):
    table_name = cfg["bronze_table"].split(".")[-1]

    @dp.table(name=table_name)
    def _pdf_tbl():
        return _build_autoloader(cfg).select(
            F.regexp_extract(F.col("path"), r"([^/]+)$", 1).alias("doc_id"),
            _extract_pdf_text(F.col("content")).alias("content"),
            F.col("ingested_at"),
        )

HANDLERS = {
    "MERGE": register_merge,
    "STREAM_APPEND": register_stream_append,
    "PDF_TEXT": register_pdf_text,
}

active_rows = [
    row.asDict(recursive=True)
    for row in (
        spark.read.table(f"{CATALOG}.control.pipeline_datasets")
        .filter("is_active = true AND bronze_table IS NOT NULL")
        .collect()
    )
]
if not active_rows:
    raise RuntimeError(
        f"No active rows in {CATALOG}.control.pipeline_datasets. Run lakeflow_control_pipeline first!"
    )

for cfg in active_rows:
    load_type = cfg["load_type"]
    if load_type not in HANDLERS:
        raise ValueError(f"Unsupported load_type={load_type!r} for {cfg['dataset_id']}")
    HANDLERS[load_type](cfg)