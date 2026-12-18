"""Reassign Bronze streaming table ownership to the deployed feature/dev pipeline."""

from __future__ import annotations

import argparse
import json
import subprocess
import time
from pathlib import Path

ALLOWED_TARGETS = {"feature", "dev"}
ROOT = Path(__file__).resolve().parent.parent


def _run_api(method: str, endpoint: str, payload: dict | None = None, profile: str | None = None) -> dict:
    cmd = ["databricks", "api", method, endpoint]
    if payload is not None:
        cmd.extend(["--json", json.dumps(payload)])
    if profile:
        cmd.extend(["--profile", profile])
    res = subprocess.run(cmd, capture_output=True, text=True, check=True)
    return json.loads(res.stdout)


def _exec_sql(statement: str, warehouse_id: str, profile: str | None) -> dict:
    resp = _run_api(
        "post",
        "/api/2.0/sql/statements",
        {"warehouse_id": warehouse_id, "statement": statement, "wait_timeout": "50s"},
        profile,
    )
    stmt_id = resp["statement_id"]
    deadline = time.monotonic() + 60.0
    while resp["status"]["state"] in {"PENDING", "RUNNING"}:
        if time.monotonic() > deadline:
            raise TimeoutError(f"SQL statement {stmt_id} timed out: {statement}")
        time.sleep(2)
        resp = _run_api("get", f"/api/2.0/sql/statements/{stmt_id}", profile=profile)

    if resp["status"]["state"] != "SUCCEEDED":
        err = resp["status"].get("error", {}).get("message", resp["status"])
        raise RuntimeError(f"SQL failed ({statement}): {err}")
    return resp


def _get_deployed_pipeline_id(target: str) -> str:
    resources_file = ROOT / ".databricks" / "bundle" / target / "resources.json"
    if not resources_file.exists():
        raise FileNotFoundError(
            f"Missing {resources_file}. Run `databricks bundle deploy -t {target}` first."
        )
    data = json.loads(resources_file.read_text(encoding="utf-8"))
    entry = data.get("state", {}).get("resources.pipelines.supply_chain_bronze")
    if not entry or not entry.get("__id__"):
        raise KeyError(f"supply_chain_bronze pipeline ID not found in {resources_file}")
    return entry["__id__"]


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--target", required=True, choices=["feature", "dev", "tst", "prod"])
    parser.add_argument("--profile", default=None)
    parser.add_argument("--catalog", default="dev_sc_control_tower")
    parser.add_argument("--schema", default="bronze")
    parser.add_argument("--warehouse-id", default="8764c2296605263b")
    args = parser.parse_args()

    if args.target not in ALLOWED_TARGETS:
        print(f"[SKIP] Auto-claim applies only to {sorted(ALLOWED_TARGETS)}, not target={args.target}.")
        return

    pipeline_id = _get_deployed_pipeline_id(args.target)
    show_resp = _exec_sql(f"SHOW TABLES IN `{args.catalog}`.`{args.schema}`", args.warehouse_id, args.profile)

    cols = [c["name"] for c in show_resp.get("manifest", {}).get("schema", {}).get("columns", [])]
    rows = show_resp.get("result", {}).get("data_array", [])
    name_idx = cols.index("tableName") if "tableName" in cols else 1
    temp_idx = cols.index("isTemporary") if "isTemporary" in cols else None

    tables = [
        r[name_idx]
        for r in rows
        if temp_idx is None or str(r[temp_idx]).lower() != "true"
    ]
    if not tables:
        print(f"[OK] No existing tables in {args.catalog}.{args.schema} to claim.")
        return

    claimed, dropped = 0, 0
    for tbl in tables:
        fqn = f"`{args.catalog}`.`{args.schema}`.`{tbl}`"
        try:
            _exec_sql(
                f"ALTER STREAMING TABLE {fqn} SET TBLPROPERTIES ('pipelines.pipelineId' = '{pipeline_id}')",
                args.warehouse_id,
                args.profile,
            )
            claimed += 1
        except RuntimeError as exc:
            if "PIPELINE_PERMISSION_DENIED_NOT_OWNER" not in str(exc):
                raise
            print(f"[WARN] Previous owner pipeline deleted/unavailable for {fqn}; dropping orphaned table for clean reload.")
            _exec_sql(f"DROP TABLE IF EXISTS {fqn}", args.warehouse_id, args.profile)
            dropped += 1
    print(f"[OK] {args.catalog}.{args.schema} -> pipeline {pipeline_id} ({args.target}): claimed={claimed}, dropped_orphaned={dropped}")


if __name__ == "__main__":
    main()
