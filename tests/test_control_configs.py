"""Unit checks validating metadata config consistency before CI/CD deployment."""

import json
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = ROOT / "config"

VALID_LOAD_TYPES = {"DEDUP_MERGE", "SCD2", "APPEND_ONLY", "STREAM_APPEND", "PDF_AI_PARSE"}
VALID_FORMATS = {"parquet", "text", "binaryFile"}
VALID_ACTIONS = {"WARN", "DROP", "QUARANTINE", "FAIL"}


def test_configs_exist_and_align() -> None:
    datasets = json.loads((CONFIG_DIR / "datasets.json").read_text(encoding="utf-8"))
    transforms_dq = json.loads((CONFIG_DIR / "transformer_dq.json").read_text(encoding="utf-8"))

    assert isinstance(datasets, list) and len(datasets) == 17
    assert isinstance(transforms_dq, dict) and len(transforms_dq) == 17

    dataset_ids = [d["dataset_id"] for d in datasets]
    assert len(dataset_ids) == len(set(dataset_ids)), "Duplicate dataset_id in datasets.json"
    assert set(dataset_ids) == set(transforms_dq.keys()), "Mismatch between datasets.json and transformer_dq.json keys"

    for ds in datasets:
        did = ds["dataset_id"]
        assert ds["load_type"] in VALID_LOAD_TYPES, f"{did}: invalid load_type {ds['load_type']}"
        if ds["source_format"] is not None:
            assert ds["source_format"] in VALID_FORMATS, f"{did}: invalid format {ds['source_format']}"

        rules = transforms_dq[did]["qa_rules"]
        for rule in rules:
            assert rule["on_violation"] in VALID_ACTIONS, f"{did}.{rule['rule_name']}: invalid action"
            if rule["on_violation"] == "QUARANTINE":
                assert ds.get("quarantine_table"), f"{did}: QUARANTINE rule requires quarantine_table"
