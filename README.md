# PostgreSQL Change Data Capture (CDC) via Debezium & Kafka

> **New here? Start with the [step-by-step guide](docs/STEP-BY-STEP.md)** and the **[hands-on walkthrough](docs/WALKTHROUGH.md).** The guide walks through prerequisites, setup, building each component, deploying, verifying, troubleshooting and adapting the project to your own.

Capture inserts, updates and deletes from PostgreSQL's write-ahead log with Debezium and replay them into Iceberg tables with correct ordering.

![Architecture](docs/architecture.svg)

## Problem

An enterprise wants zero query load on its transactional PostgreSQL while capturing every row change into a lake.

## Architecture

- PostgreSQL runs with `wal_level=logical` and a `pgoutput` publication; Debezium on Kafka Connect streams changes to `dbserver1.public.orders`.
- Events carry `before`/`after` images and the source LSN. The replay function folds an event stream into table state, ignoring stale or duplicate LSNs, so the sink is idempotent.
- A connector-config linter rejects plaintext passwords and missing replication settings before registration.

| Component | Role |
|---|---|
| `cdc/envelope.py` | Debezium envelope parsing and fold into table state |
| `cdc/connector.py` | Connector config builder and linter |
| `connect/postgres-connector.json` | Generated connector configuration (secrets via config provider) |
| `docker-compose.yml` | Postgres, Kafka, Connect for local runs |

## Operational challenges and how this design handles them

| Challenge | Approach |
|---|---|
| Impact on the OLTP database | Log-based capture; no polling queries on tables |
| Duplicates/reordering | LSN comparison makes replays harmless |
| Secrets | Config uses `${file:...}` provider references, never literal passwords |

## Getting started

Full detail, with Windows and macOS/Linux commands, expected output and troubleshooting, is in the [step-by-step guide](docs/STEP-BY-STEP.md). The short version:

1. Install Git and Python 3.11+ (add Docker Desktop and Terraform if the guide's prerequisites list them).
2. Clone and enter the repo: `git clone https://github.com/Maarioon/PostgreSQL-CDC-Debezium-Kafka-Iceberg-Lakehouse.git` then `cd` into it.
3. Create and activate a virtual environment: `python -m venv .venv` then `.\.venv\Scripts\Activate.ps1` (Windows) or `source .venv/bin/activate` (macOS/Linux).
4. Install and test:

```bash
pip install -r requirements-dev.txt && python -m pytest
```

5. Continue with *Build and understand it, step by step* in the guide to run the stack, deploy and adapt it.

## How to prove it works

- `pytest` covers envelope folding, delete tombstones, replay safety and connector linting.

## Layout

Every tracked file and what it is for (the step-by-step guide explains each one in depth):

| Path | What it is |
|---|---|
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `README.md` | Project overview |
| `cdc/connector.py` | Build and lint the Debezium PostgreSQL connector configuration. |
| `cdc/envelope.py` | Fold Debezium change events into current table state. |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `connect/postgres-connector.json` | JSON data or policy document |
| `docker-compose.yml` | Local stack: postgres, kafka, connect |
| `docs/architecture.md` | Documentation |
| `requirements-dev.txt` | Python dependencies |
| `tests/test_core.py` | Unit tests (4 test functions) |

## License

MIT
