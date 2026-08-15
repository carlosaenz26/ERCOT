# ERCOT BESS platform — real-time ingest

Production path for Phase 0/1 of the [3-month implementation plan](BESS_3Month_Implementation_Plan.md): a **config-driven, landing-zone ingest** that scales from a laptop to Databricks Jobs + Auto Loader without rewriting adapters.

## Architecture

```
ERCOT Public API (api.ercot.com)  ──┐
Public dashboards (latest only)   ──┼── Poller ── JSONL landing ── Auto Loader ── Bronze
Replay fixtures (tests / offline) ──┘         │
                                              ├── Silver (typed, US/Central, units)
                                              └── Gold (latest market snapshot)
```

The poller is a thin HTTP worker. Spark never calls ERCOT. That split is the scaling rule:

| Layer | Responsibility | Scale lever |
| --- | --- | --- |
| `conf/datasets.yml` | Product catalog (EMIL, cadence, incremental keys) | Add a report without new Python |
| `ercot_ingest` | Auth, retry, watermark, idempotent JSONL | Horizontal: one Job, many datasets |
| UC Volume `bronze.landing` | Immutable extracts, Hive partitions | Auto Loader file discovery |
| SDP medallion | Bronze / Silver / Gold | Serverless incremental refresh |

Landing path contract (local or Volume):

```
{landing}/iso=ercot/dataset={id}/dt=YYYY-MM-DD/hour=HH/{extract_id}.jsonl
```

Each line is a stable envelope: `extract_id`, `dataset_id`, `source`, `extracted_at`, `payload_json`. Payload schema drift cannot break bronze.

## Datasets in v1

| id | Product | Cadence | Source |
| --- | --- | --- | --- |
| `rt_lmp_settlement_point` | NP6-788-CD SCED LMP | 5 min | Public API |
| `rt_spp_15min` | NP6-905-CD RT SPP | 15 min | Public API |
| `rt_as_capacity_sced` | NP6-332-CD RTC+B AS MCPC | 5 min | Public API |
| `rt_shadow_prices` | NP6-86-CD congestion | 5 min | Public API |
| `dam_spp` | NP4-190-CD DAM SPP | hourly | Public API |
| `rt_load_supply_demand` | System demand / capacity | 5 min | Dashboard (replay fallback) |
| `rt_fuel_mix` | Fuel mix incl. storage | 5 min | Dashboard (replay fallback) |
| `rt_energy_storage` | System ESR charge/discharge | 5 min | Dashboard (replay fallback) |

Official API credentials unlock LMP, AS, DAM, and congestion. Dashboard products work without a key when ERCOT's CDN allows the client IP. Imperva often blocks datacenter IPs; use replay locally and PubAPI in Databricks.

## Local run

```powershell
python -m pip install -e ".[dev]"
copy .env.example .env
python -m ercot_ingest doctor
python -m ercot_ingest poll --source replay
python -m pytest
```

With Public API credentials in `.env`:

```powershell
python -m ercot_ingest poll
python -m ercot_ingest backfill -d rt_lmp_settlement_point --start 2026-08-01 --end 2026-08-14
```

Register at [API Explorer](https://apiexplorer.ercot.com/), subscribe to Public API, then set `ERCOT_API_USERNAME`, `ERCOT_API_PASSWORD`, and `ERCOT_PUBLIC_API_SUBSCRIPTION_KEY`. See [ERCOT auth docs](https://developer.ercot.com/applications/pubapi/user-guide/registration-and-authentication/).

## Databricks

1. Install the CLI: `winget install Databricks.DatabricksCLI`
2. Create catalogs `engie_ercot` / `engie_ercot_dev` (see `src/sql/00_create_catalog.sql`)
3. Set `workspace_host` in `databricks.yml` or pass `-var="workspace_host=https://..."`
4. Authenticate with a profile the user chooses (`databricks auth profiles`)
5. Store API secrets in a secret scope and wire them to the Job environment
6. Deploy and unpause the 5-minute Job when ready

```powershell
databricks bundle validate --strict --target dev --profile <profile>
databricks bundle deploy -t dev --profile <profile>
databricks bundle run ercot_rt_ingest -t dev --profile <profile>
```

The Job DAG is `poll_ercot` → `refresh_medallion`. The schedule is every 5 minutes (`America/Chicago`) and **paused** until you unpause it.

## Adding a product later

1. Add a block to `conf/datasets.yml`
2. If the payload is not already flattened, extend the matching source
3. Add one Silver transformation that `from_json`s `payload_json`
4. Do not change bronze or the poller

CAISO (or any other ISO) is a new source adapter behind the same `SourceAdapter` protocol plus a second YAML registry. Landing, Auto Loader, and medallion stay.
