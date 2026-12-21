# Madrid Short-Term Rental Observatory

Data engineering semester project (Universidad San Jorge, 2026-27). Team project of four students: Mari Carmen Hurtado Lago, with JessiHu, Garmone and Ricardo-Buxton (GitHub names as they appear in the commit history). The original repository lives in my university GitHub account and was copied here with its full history.

The project studies where Airbnb accommodation is concentrated in Madrid and how its advertised availability and review activity vary across neighbourhoods and over time. It combines four related Inside Airbnb datasets for Madrid (snapshot 2026-09-17): listings, calendar, reviews and neighbourhoods.

## Technology

| Area | Choice |
|---|---|
| Main language | Python |
| Validation and transformation | DuckDB SQL, run from Python |
| Data format | Parquet |
| Data warehouse | DuckDB (local) |
| Orchestration | macOS launchd, daily at 07:00 local time (provisional) |
| Cloud storage | Azure Blob Storage, accessed through the Python SDK |
| Dashboard | To be decided |

## Pipeline

```text
Inside Airbnb -> download (data/raw) -> validate -> transform with DuckDB
  -> curated Parquet (+ rejected records) -> DuckDB warehouse -> dashboard
```

The daily run checks the Inside Airbnb index for the latest Madrid snapshot. It validates and loads a new snapshot into DuckDB, then records it in `processed_snapshots` in the same transaction. An already-loaded snapshot ends the run successfully without reprocessing files. Azure storage and managed orchestration are planned.

### Results for snapshot 2026-09-17

| Dataset | Rows read | Valid | Rejected |
|---|---:|---:|---:|
| Neighbourhoods | 128 | 128 | 0 |
| Listings | 23,109 | 23,109 | 0 |
| Calendar | 8,438,629 | 8,438,629 | 0 |
| Reviews | 1,524,765 | 1,524,765 | 0 |

The integration produces a listing-level summary of 23,109 rows and passes all 12 quality checks in about 10 seconds. Full details: [evidence/2026-09-17_integration_report.json](evidence/2026-09-17_integration_report.json).

## My contribution

- Set up the repository and wrote the [architecture and cluster design](docs/architecture.md) and the [data lifecycle mapping](docs/lifecycle.md).
- Built the daily runner that discovers the latest Madrid snapshot and skips snapshots that are already loaded ([pipeline/run_daily.py](pipeline/run_daily.py)).
- Built the warehouse load, which loads dimensions and facts from curated Parquet and registers the snapshot in the same transaction ([pipeline/warehouse.py](pipeline/warehouse.py), [sql/load_snapshot.sql](sql/load_snapshot.sql)).
- Added the provisional daily schedule on macOS ([deploy/install_launch_agent.py](deploy/install_launch_agent.py)) and updated the orchestration plan and data model docs to match.

Ingestion, integration and validation, the star schema, and logging and alerting were built by other team members (see the commit history and pull requests).

## Documentation

| Document | Content |
|---|---|
| [Data lifecycle mapping](docs/lifecycle.md) | How data moves through each lifecycle stage |
| [Architecture and cluster design](docs/architecture.md) | System components, data organisation and cluster decision |
| [Orchestration plan](docs/orchestration_plan.md) | Daily schedule, tasks, idempotency and production setup |
| [Data warehouse model](docs/data_model.md) | Star schema, design decisions and open questions (in progress) |
| [Logging and alerting](docs/logging_alerting.md) | What is logged, where, alert rules and the webhook channel |
| [Checkpoint 2 status](docs/checkpoint2_status.md) | Written status update for Checkpoint 2 |

## Project status

Checkpoint 2 follow-up (7 December 2026).

- [x] Lifecycle mapping
- [x] Architecture and cluster design
- [x] Provisional daily schedule on macOS (Airflow and Azure deployment pending)
- [x] Working ingestion and integration (Azure upload pending)
- [x] Local DuckDB warehouse loaded with the Madrid snapshot
- [x] Logging and alerting design (implemented for local runs; log upload to Azure, log retention and the missed-run alert are pending)

## Limitations

- Only one snapshot (2026-09-17) has been processed end to end.
- The Azure upload and a managed scheduler are planned but not implemented; the current schedule is a local macOS launchd job.
- There are no automated tests yet; data quality is checked by the 12 checks in the integration step.
- The dashboard has not been built.

## Repository structure

```text
README.md                 project overview (this file)
requirements.txt          Python dependencies
.env.example              template for local secrets (Azure connection string, alert webhook)
config/sources.json       Inside Airbnb URLs, files and default snapshot
pipeline/
  utils.py                shared folders, configuration and logger
  monitoring.py           task timings, run history (logs/runs.jsonl) and alert rules
  alerts.py               sends alerts to the team chat through a webhook
  ingestion.py            download and validate the raw files (tasks 2 and 4)
  integration.py          clean, combine and validate the data with DuckDB (tasks 5-7)
  run_daily.py            discover and process the latest snapshot
  warehouse.py            load the warehouse and register the snapshot atomically
deploy/install_launch_agent.py  install the provisional macOS schedule
sql/load_snapshot.sql     load dimensions and facts from curated Parquet
sql/create_tables.sql     data warehouse schema (star schema)
docs/                     lifecycle, architecture, orchestration, data model, logging and alerting, Checkpoint 2 status
evidence/
  2026-09-17_integration_report.json        validation and integration results
  benchmark_star_vs_snowflake.py            star vs snowflake measurement (data model decision)
  benchmark_star_vs_snowflake_2026-09-17.json  its results
```

Local folders `data/`, `warehouse/` and `logs/` are created by the pipeline and excluded by `.gitignore`.

## How to run

Set up the environment:

```bash
python3 -m venv .venv
source .venv/bin/activate      # Windows: .venv\Scripts\activate
pip install -r requirements.txt
```

Run discovery, ingestion, quality checks and the warehouse load:

```bash
python -m pipeline.run_daily
python -m pipeline.run_daily --force-snapshot-date 2026-09-17
```

The runner works on Windows, macOS and Linux. Each task is retried and has a
60-minute timeout, as described in the orchestration plan. Only one run at a time
is allowed: a second run exits and sends a warning.

The second command explicitly reloads that snapshot. The database is
`warehouse/airbnb.duckdb`. Query `processed_snapshots` for load history and
`vw_listing_summary` for the latest listing-level results.

To install and test the provisional schedule on macOS:

```bash
python deploy/install_launch_agent.py
launchctl kickstart "gui/$(id -u)/org.madrid-airbnb.daily"
launchctl print "gui/$(id -u)/org.madrid-airbnb.daily"
```

The agent runs at 07:00 in the Mac's local time zone while the user is logged in.
The Mac must be powered on. Check `logs/launchd.log` and `logs/runs.jsonl` for
results.

Optional: send a test alert (needs `ALERT_WEBHOOK_URL` in `.env`) and repeat the star vs snowflake measurement:

```bash
python -m pipeline.alerts --test
python evidence/benchmark_star_vs_snowflake.py
```

Each run writes its log to `logs/pipeline_<date>.log` and one summary line to `logs/runs.jsonl`.

## Data

Source data is not stored in this repository. It is downloaded from [Inside Airbnb](https://insideairbnb.com/get-the-data/). Credentials, such as the Azure connection string, are kept in a local `.env` file and are never committed.
