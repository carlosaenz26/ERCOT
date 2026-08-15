import json
from pathlib import Path

from ercot_ingest.sources.dashboards import flatten_dashboard


def test_flatten_supply_demand(repo_root: Path) -> None:
    payload = json.loads((repo_root / "tests/fixtures/supply_demand.json").read_text())
    rows = flatten_dashboard("rt_load_supply_demand", payload)
    assert len(rows) == 3
    assert rows[0]["demand"] == 61234.1
    assert rows[0]["lastUpdated"]


def test_flatten_fuel_mix(repo_root: Path) -> None:
    payload = json.loads((repo_root / "tests/fixtures/fuel_mix.json").read_text())
    rows = flatten_dashboard("rt_fuel_mix", payload)
    fuels = {row["fuel"] for row in rows}
    assert "pwrStor" in fuels
    assert all("gen" in row for row in rows)


def test_flatten_energy_storage(repo_root: Path) -> None:
    payload = json.loads((repo_root / "tests/fixtures/energy_storage.json").read_text())
    rows = flatten_dashboard("rt_energy_storage", payload)
    assert len(rows) == 3
    assert rows[-1]["netOutput"] == 769.8
