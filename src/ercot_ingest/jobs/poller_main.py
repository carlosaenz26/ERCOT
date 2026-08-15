"""Databricks Job entrypoint.

The same Poller used locally writes Hive-partitioned JSONL to a UC Volume.
Auto Loader in the medallion pipeline incrementally consumes those files.
"""

from __future__ import annotations

import json
import os

from ercot_ingest.poller import Poller
from ercot_ingest.settings import Settings


def _volume_landing(catalog: str, schema: str) -> str:
    return f"/Volumes/{catalog}/{schema}/landing"


def _volume_checkpoints(catalog: str, schema: str) -> str:
    return f"/Volumes/{catalog}/{schema}/checkpoints"


def main() -> None:
    catalog = os.environ.get("ERCOT_CATALOG", "engie_ercot")
    bronze = os.environ.get("ERCOT_BRONZE_SCHEMA", "bronze")
    ops = os.environ.get("ERCOT_OPS_SCHEMA", "ops")
    if os.environ.get("ERCOT_LANDING_URI") is None:
        os.environ["ERCOT_LANDING_URI"] = _volume_landing(catalog, bronze)
    if os.environ.get("ERCOT_CHECKPOINT_URI") is None:
        os.environ["ERCOT_CHECKPOINT_URI"] = _volume_checkpoints(catalog, ops)

    settings = Settings()
    with Poller(settings) as poller:
        report = poller.poll()

    payload = [result.__dict__ for result in report.results]
    print(json.dumps({"results": payload}, default=str, indent=2))
    if report.failed:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
