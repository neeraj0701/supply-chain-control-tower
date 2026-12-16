# Supply Chain & Retail Operations Control Tower (Metadata-Driven Databricks POC)

Metadata-driven **Lakeflow + MLOps + Agentic GenAI** Control Tower built with **Databricks Asset Bundles (DABs)** across **Databricks Free Edition** and **Azure Databricks**.

> **Note:** External synthetic data generation and daily landing uploads are kept separate in `D:\sc-source-generator`, keeping this repository focused purely on platform setup, metadata configs, pipelines, audit logging, ML/AI, tests, and CI/CD.

---

## Project Structure

```text
├── config/
│   ├── datasets.json                  # 17 Bronze/Silver dataset definitions & Auto Loader options
│   └── transformer_dq.json            # Column casts, derivations, JSON/PDF parsing & 36 DQ rules
├── src/
│   ├── sql/
│   │   ├── 00_unity_catalog_setup.sql # Catalog, schemas, raw_landing Volumes & PII masking UDF
│   │   └── 01_control_tables_setup.sql# control schema: config tables & pipeline/DQ audit log tables
│   ├── pipelines/                     # Control sync pipeline & metadata-driven Lakeflow pipelines
│   └── common/                        # Shared schema & audit helpers
├── tests/
│   └── test_control_configs.py        # Config & DQ consistency checks for CI
└── databricks.yml                     # Databricks Asset Bundle definition (free_edition & azure_prod)
```

## Quickstart

1. **Validate configuration tests locally:**
   ```powershell
   pytest tests/
   ```
2. **Validate Databricks Asset Bundle:**
   ```powershell
   databricks bundle validate -t free_edition
   ```
3. **Deploy to Databricks:**
   ```powershell
   databricks bundle deploy -t free_edition
   ```
