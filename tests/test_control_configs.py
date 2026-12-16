"""Minimal JSON validity and ID-alignment check for metadata configs."""

import json
from pathlib import Path

CONFIG_DIR = Path(__file__).resolve().parent.parent / "config"


def test_configs_valid_json_and_aligned() -> None:
    datasets = json.loads((CONFIG_DIR / "datasets.json").read_text(encoding="utf-8"))
    transforms_dq = json.loads((CONFIG_DIR / "transformer_dq.json").read_text(encoding="utf-8"))

    ids = [d["dataset_id"] for d in datasets]
    assert len(ids) == len(set(ids)), "Duplicate dataset_id in datasets.json"
    assert set(ids) == set(transforms_dq.keys()), "dataset_id mismatch between configs"
