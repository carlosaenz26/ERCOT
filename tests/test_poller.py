from pathlib import Path

from ercot_ingest.hashing import sha256_json
from ercot_ingest.models import SourceKind
from ercot_ingest.poller import Poller
from ercot_ingest.settings import Settings


def test_replay_poll_writes_jsonl_and_is_idempotent(settings: Settings) -> None:
    with Poller(settings) as poller:
        first = poller.poll(
            ["rt_energy_storage"],
            source_override=SourceKind.REPLAY,
        )
        second = poller.poll(
            ["rt_energy_storage"],
            source_override=SourceKind.REPLAY,
        )

    assert first.results[0].status == "ok"
    assert first.results[0].records == 3
    assert first.results[0].landing_path
    landing = Path(first.results[0].landing_path)
    assert landing.exists()
    lines = landing.read_text(encoding="utf-8").strip().splitlines()
    assert len(lines) == 3
    assert '"dataset_id":"rt_energy_storage"' in lines[0]
    assert '"payload_json"' in lines[0]
    assert second.results[0].status == "unchanged"
    assert second.results[0].skipped is True


def test_force_rewrites_same_hash(settings: Settings) -> None:
    with Poller(settings) as poller:
        poller.poll(["rt_fuel_mix"], source_override=SourceKind.REPLAY)
        forced = poller.poll(
            ["rt_fuel_mix"],
            force=True,
            source_override=SourceKind.REPLAY,
        )
    assert forced.results[0].status == "ok"
    assert forced.results[0].landing_path


def test_content_hash_is_stable() -> None:
    rows = [{"b": 2, "a": 1}, {"a": 0, "b": 3}]
    assert sha256_json(rows) == sha256_json(rows)


def test_replay_covers_every_enabled_dataset(settings: Settings) -> None:
    with Poller(settings) as poller:
        report = poller.poll(source_override=SourceKind.REPLAY)
    assert report.failed == []
    assert {item.dataset_id for item in report.results} == {
        dataset.id for dataset in poller.registry.enabled()
    }
    assert all(item.status == "ok" and item.records > 0 for item in report.results)
