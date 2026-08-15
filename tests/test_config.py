from ercot_ingest.config import load_registry
from ercot_ingest.settings import Settings


def test_registry_loads_bess_critical_datasets(settings: Settings) -> None:
    registry = load_registry(settings)
    ids = {dataset.id for dataset in registry.datasets}
    assert {
        "rt_lmp_settlement_point",
        "rt_as_capacity_sced",
        "rt_load_supply_demand",
        "rt_energy_storage",
        "dam_spp",
    }.issubset(ids)
    assert registry.timezone == "US/Central"
    assert all(dataset.enabled for dataset in registry.datasets)


def test_unknown_dataset_raises(settings: Settings) -> None:
    registry = load_registry(settings)
    try:
        registry.get("not_a_dataset")
    except KeyError:
        return
    raise AssertionError("expected KeyError")
