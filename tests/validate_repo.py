"""Repository validator for CI: config/*.json, Python, .ipynb notebooks, and Databricks SQL."""

from __future__ import annotations

import ast
import compileall
import json
import re
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
CONFIG_DIR = ROOT / "config"
SQL_DIR = ROOT / "src" / "sql"

VALID_LOAD_TYPES = {"MERGE", "STREAM_APPEND", "PDF_TEXT"}
VALID_FORMATS = {"parquet", "text", "binaryFile"}
VALID_ACTIONS = {"WARN", "DROP", "QUARANTINE", "FAIL"}
SKIP_DIRS = {".git", ".databricks", ".venv", "venv", "__pycache__"}

try:
    import sqlglot
except ImportError:
    sqlglot = None  # type: ignore[assignment]


def _check_balanced_sql(sql_text: str, filename: str) -> None:
    """Verify non-empty SQL with balanced single quotes and parentheses outside comments."""
    cleaned_lines = []
    for line in sql_text.splitlines():
        in_str = False
        i = 0
        out = []
        while i < len(line):
            ch = line[i]
            if not in_str and line[i : i + 2] == "--":
                break
            if ch == "'":
                in_str = not in_str
            out.append(ch)
            i += 1
        assert not in_str, f"{filename}: unclosed single quote on line: {line}"
        cleaned_lines.append("".join(out))

    depth = 0
    in_str = False
    for line in cleaned_lines:
        for ch in line:
            if ch == "'":
                in_str = not in_str
            elif not in_str:
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    assert depth >= 0, f"{filename}: unexpected ')'"
    assert depth == 0, f"{filename}: unclosed '(' (depth={depth})"


def validate_configs() -> None:
    json_files = sorted(CONFIG_DIR.glob("*.json"))
    assert json_files, "No JSON files found in config/"
    for jf in json_files:
        json.loads(jf.read_text(encoding="utf-8"))

    datasets = json.loads((CONFIG_DIR / "datasets.json").read_text(encoding="utf-8"))
    transforms_dq = json.loads((CONFIG_DIR / "transformer_dq.json").read_text(encoding="utf-8"))

    assert isinstance(datasets, list) and datasets, "datasets.json must be a non-empty list"
    assert isinstance(transforms_dq, dict) and transforms_dq, "transformer_dq.json must be a non-empty object"

    ids = [d["dataset_id"] for d in datasets]
    assert len(ids) == len(set(ids)), "Duplicate dataset_id in datasets.json"
    assert set(ids) == set(transforms_dq.keys()), "Mismatch between datasets.json and transformer_dq.json keys"

    for ds in datasets:
        did = ds["dataset_id"]
        assert ds["load_type"] in VALID_LOAD_TYPES, f"{did}: invalid load_type {ds['load_type']}"
        if ds["load_type"] == "MERGE":
            assert ds.get("primary_keys"), f"{did}: MERGE requires non-empty primary_keys"
            assert ds.get("sequence_by_col"), f"{did}: MERGE requires sequence_by_col"
        if ds.get("source_format") is not None:
            assert ds["source_format"] in VALID_FORMATS, f"{did}: invalid source_format {ds['source_format']}"
        if ds.get("landing_path") is not None:
            assert "{catalog}" in ds["landing_path"], f"{did}: landing_path must include {{catalog}}"

        spec = transforms_dq[did]
        for rule in spec.get("qa_rules", []):
            assert rule["on_violation"] in VALID_ACTIONS, f"{did}.{rule['rule_name']}: invalid action"
            if rule["on_violation"] == "QUARANTINE":
                assert ds.get("quarantine_table"), f"{did}: QUARANTINE rule requires quarantine_table"
            sql_expr = (rule.get("sql_expression") or "").strip()
            assert sql_expr, f"{did}.{rule['rule_name']}: empty sql_expression"
            if sqlglot is not None:
                sqlglot.parse_one(sql_expr, read="databricks")

        derived = spec.get("transformations", {}).get("derived_columns", {})
        if sqlglot is not None:
            for col_name, col_expr in derived.items():
                sqlglot.parse_one(col_expr, read="databricks")

    print(f"[OK] Validated {len(json_files)} config JSONs ({len(datasets)} datasets)")


def validate_python() -> None:
    folders = [f for f in (ROOT / "src", ROOT / "tests", ROOT / "scripts") if f.exists()]
    for folder in folders:
        ok = compileall.compile_dir(str(folder), quiet=1)
        assert ok, f"Python syntax check failed under {folder}"
    print("[OK] Validated all .py files in src/, tests/, and scripts/")


def validate_ipynb() -> None:
    notebooks = [
        p for p in ROOT.rglob("*.ipynb")
        if not any(part in SKIP_DIRS for part in p.parts)
    ]
    for nb_path in notebooks:
        nb = json.loads(nb_path.read_text(encoding="utf-8"))
        assert isinstance(nb.get("cells"), list), f"{nb_path}: missing 'cells'"
        for idx, cell in enumerate(nb["cells"]):
            if cell.get("cell_type") != "code":
                continue
            src = "".join(cell.get("source", []))
            py_lines = [
                line for line in src.splitlines()
                if not line.lstrip().startswith(("%", "!"))
            ]
            ast.parse("\n".join(py_lines), filename=f"{nb_path.name}#cell{idx}")
    print(f"[OK] Validated {len(notebooks)} .ipynb notebook(s)")


def validate_sql() -> None:
    sql_files = sorted(SQL_DIR.rglob("*.sql"))
    assert sql_files, "No SQL files found in src/sql/"
    for sf in sql_files:
        raw = sf.read_text(encoding="utf-8")
        assert raw.strip(), f"{sf.name}: empty SQL file"
        _check_balanced_sql(raw, sf.name)
        if sqlglot is not None:
            normalized = re.sub(r"IDENTIFIER\s*\(\s*:[A-Za-z_][A-Za-z0-9_]*\s*\)", "target_catalog", raw, flags=re.IGNORECASE)
            sqlglot.parse(normalized, read="databricks")
    mode = "structural + sqlglot" if sqlglot is not None else "structural only (sqlglot not installed)"
    print(f"[OK] Validated {len(sql_files)} SQL script(s) [{mode}]")


if __name__ == "__main__":
    validate_configs()
    validate_python()
    validate_ipynb()
    validate_sql()
    if sqlglot is None and "--require-sqlglot" in sys.argv:
        raise RuntimeError("sqlglot is required in CI mode (--require-sqlglot)")
