# PostgreSQL Change Data Capture (CDC) via Debezium & Kafka: step-by-step guide

> Follow this document from top to bottom and you will have the whole project running on your own machine, understand every moving part, and know exactly what to change to build your own version. Commands are given for **Windows PowerShell** and for **macOS / Linux (bash)** wherever they differ.

## Contents

1. [What you are building](#what-you-are-building)
2. [Prerequisites](#prerequisites)
3. [Get the code](#get-the-code)
4. [Project map: what every file is for](#project-map-what-every-file-is-for)
5. [Set up your local environment](#set-up-your-local-environment)
6. [Build and understand it, step by step](#build-and-understand-it-step-by-step)
7. [Run the local stack](#run-the-local-stack)
8. [Verify it works](#verify-it-works)
9. [How the CI pipeline protects you](#how-the-ci-pipeline-protects-you)
10. [Make it your own](#make-it-your-own)
11. [Troubleshooting](#troubleshooting)
12. [Clean up](#clean-up)
13. [Further reading](#further-reading)

## What you are building

Capture inserts, updates and deletes from PostgreSQL's write-ahead log with Debezium and replay them into Iceberg tables with correct ordering.

**The problem it solves.** An enterprise wants zero query load on its transactional PostgreSQL while capturing every row change into a lake.

![Architecture](architecture.svg)

*Figure 1: the architecture you will assemble. The same diagram, with a written walkthrough of every box and arrow, is in [architecture.md](architecture.md).*

| | |
|---|---|
| Difficulty | Intermediate |
| Time to reproduce | 1 to 2 hours |
| What you need | Git, Python 3.11+, Docker Desktop (with Compose v2) |
| Cloud cost | Nothing. Everything runs locally. |

**How much has been verified.** The unit tests pass (4 tests on the last run). The Docker Compose stack is provided as a starting point for a local end-to-end run. Anything not listed here is a design described in the documentation rather than something measured.

## Prerequisites

Install each tool below, then run its check command. Every check should print a version number rather than an error.

| Tool | Windows (PowerShell) | macOS (Homebrew) | Check |
|---|---|---|---|
| Git | `winget install --id Git.Git -e` | `brew install git` | `git --version` |
| Python 3.12+ | `winget install --id Python.Python.3.12 -e` | `brew install python@3.12` | `python --version` |
| Docker Desktop (with Compose v2) | `winget install --id Docker.DockerDesktop -e` | `brew install --cask docker` | `docker compose version` |

On Linux use your package manager (`apt`, `dnf`, ...) or the vendor's download page for the same tools.

## Get the code

```bash
git clone https://github.com/Maarioon/PostgreSQL-CDC-Debezium-Kafka-Iceberg-Lakehouse.git
cd PostgreSQL-CDC-Debezium-Kafka-Iceberg-Lakehouse
```
Look around before you run anything:

```bash
ls            # macOS / Linux
dir           # Windows
```
## Project map: what every file is for

| Path | What it is |
|---|---|
| `.editorconfig` | Editor formatting rules |
| `.github/workflows/ci.yml` | GitHub Actions pipeline (lint, test, validate on every push and pull request) |
| `.gitignore` | Files Git must never track (virtualenvs, state, secrets) |
| `LICENSE` | MIT license |
| `README.md` | Project overview |
| `cdc/__init__.py` | Package marker |
| `cdc/connector.py` | Build and lint the Debezium PostgreSQL connector configuration. |
| `cdc/envelope.py` | Fold Debezium change events into current table state. |
| `conftest.py` | pytest configuration so tests can import the project from the repo root |
| `connect/postgres-connector.json` | JSON data or policy document |
| `docker-compose.yml` | Local stack: postgres, kafka, connect |
| `docs/architecture.md` | Documentation |
| `docs/architecture.svg` | Architecture diagram (vector) |
| `requirements-dev.txt` | Python dependencies |
| `tests/__init__.py` | Package marker |
| `tests/test_core.py` | Unit tests (4 test functions) |

## Set up your local environment

**Step 1. Create an isolated Python environment** so this project's packages do not mix with anything else on your machine.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```
If PowerShell refuses to run the script, run `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` once and retry.

macOS / Linux:

```bash
python3 -m venv .venv
source .venv/bin/activate
```
Your prompt now starts with `(.venv)`. Everything you install from here stays inside this folder.

**Step 2. Install the dependencies.**

```bash
pip install -r requirements-dev.txt
```
`requirements-dev.txt` lists exactly what is needed:

```text
pytest>=8
```
**Step 3. Run the tests.** This is the quickest way to prove your environment is correct.

```bash
python -m pytest -v
```
What you should see: every test line ending in `PASSED`, and a final summary like:

```text
4 passed, 1 warning in 0.05s
```
## Build and understand it, step by step

This is the heart of the guide. Each step explains **what** you are building, **why** it is designed that way, and shows the real code from this repository so you can copy the approach for your own project.

### Step 1. PostgreSQL runs with wal_level=logical and a pgoutput publication; Debezium on Kafka...

**What and why.** PostgreSQL runs with `wal_level=logical` and a `pgoutput` publication; Debezium on Kafka Connect streams changes to `dbserver1.public.orders`.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 2. Events carry before/after images and the source LSN.

**What and why.** Events carry `before`/`after` images and the source LSN. The replay function folds an event stream into table state, ignoring stale or duplicate LSNs, so the sink is idempotent.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 3. A connector-config linter rejects plaintext passwords and missing replication settings...

**What and why.** A connector-config linter rejects plaintext passwords and missing replication settings before registration.

**Status of this step.** This repository documents the step as part of the design, but does not ship a separate source file for it. To build it yourself: write the smallest module or script that does exactly this one job, give it a unit test in `tests/` that fails first, then connect it to the neighbouring steps using the data shapes shown in the surrounding code.

### Step 4. Supporting files that wire the pieces together

**What and why.** Supporting files that wire the pieces together

**Files for this step:** `cdc/connector.py`, `cdc/envelope.py`, `docker-compose.yml`

`cdc/connector.py` explained: Build and lint the Debezium PostgreSQL connector configuration.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `build` | def | `(host: str='postgres', db: str='orders_db', tables: str='public.orders') -> dict` | see source |
| `lint` | def | `(conf: dict) -> list[str]` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `build` (line 5)
  - **Takes** `host` (`str`), `db` (`str`), `tables` (`str`)
  - **Returns** `{'name': 'postgres-cdc-connector', 'config': {'connector.class': 'io.d`
- `lint` (line 15)
  - **Takes** `conf` (`dict`)
  - **Decides on** `pw and (not pw.startswith('${'))`; `c.get('plugin.name') != 'pgoutput'`; `'table.include.list' not in c`; `'slot.name' not in c`
  - **Returns** `errs`

<details>
<summary><code>cdc/connector.py</code> (26 lines) &mdash; click to read the full file</summary>

```python
"""Build and lint the Debezium PostgreSQL connector configuration."""
from __future__ import annotations


def build(host: str = "postgres", db: str = "orders_db", tables: str = "public.orders") -> dict:
    return {"name": "postgres-cdc-connector", "config": {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector", "tasks.max": "1",
        "plugin.name": "pgoutput", "publication.autocreate.mode": "filtered", "slot.name": "debezium_orders",
        "database.hostname": host, "database.port": "5432", "database.user": "${file:/secrets/db.properties:user}",
        "database.password": "${file:/secrets/db.properties:password}", "database.dbname": db,
        "topic.prefix": "dbserver1", "table.include.list": tables, "snapshot.mode": "initial",
        "tombstones.on.delete": "true"}}


def lint(conf: dict) -> list[str]:
    c, errs = conf["config"], []
    pw = c.get("database.password", "")
    if pw and not pw.startswith("${"):
        errs.append("database.password must come from a config provider, not a literal")
    if c.get("plugin.name") != "pgoutput":
        errs.append("plugin.name should be pgoutput")
    if "table.include.list" not in c:
        errs.append("table.include.list is required")
    if "slot.name" not in c:
        errs.append("slot.name should be set so the replication slot is predictable (and can be dropped)")
    return errs
```

</details>

`cdc/envelope.py` explained: Fold Debezium change events into current table state.

| Name | Kind | Signature | Notes |
|---|---|---|---|
| `parse` | def | `(event: dict) -> dict` | see source |
| `fold` | def | `(state: dict[int, dict], lsns: dict[int, int], events: list[dict], pk: str='id')` | see source |

**Reading guide.** Read the code in this order; each entry says what the function takes, what it decides, what it calls and what it gives back, so you can follow the logic before reading the lines.

- `parse` (line 5)
  - **Takes** `event` (`dict`)
  - **Returns** `{'op': p['op'], 'lsn': p['source']['lsn'], 'before': p.get('before'), `
- `fold` (line 10)
  - **Takes** `state` (`dict[int, dict]`), `lsns` (`dict[int, int]`), `events` (`list[dict]`), `pk` (`str`)
  - **Decides on** `e['lsn'] <= lsns.get(key, -1)`; `e['op'] == 'd'`
  - **Calls** `parse`, `pop`
  - **Returns** `(state, lsns)`

<details>
<summary><code>cdc/envelope.py</code> (22 lines) &mdash; click to read the full file</summary>

```python
"""Fold Debezium change events into current table state."""
from __future__ import annotations


def parse(event: dict) -> dict:
    p = event["payload"]
    return {"op": p["op"], "lsn": p["source"]["lsn"], "before": p.get("before"), "after": p.get("after")}


def fold(state: dict[int, dict], lsns: dict[int, int], events: list[dict], pk: str = "id"):
    for raw in events:
        e = parse(raw)
        row = e["after"] if e["op"] != "d" else e["before"]
        key = row[pk]
        if e["lsn"] <= lsns.get(key, -1):
            continue
        lsns[key] = e["lsn"]
        if e["op"] == "d":
            state.pop(key, None)
        else:
            state[key] = e["after"]
    return state, lsns
```

</details>

<details>
<summary><code>docker-compose.yml</code> (20 lines) &mdash; click to read the full file</summary>

```yaml
services:
  postgres:
    image: postgres:16
    command: ["postgres", "-c", "wal_level=logical"]
    environment:
      POSTGRES_PASSWORD: ${POSTGRES_PASSWORD:?set POSTGRES_PASSWORD}
      POSTGRES_DB: orders_db
  kafka:
    image: apache/kafka:3.8.0
  connect:
    image: quay.io/debezium/connect:2.7
    depends_on: [kafka, postgres]
    environment:
      BOOTSTRAP_SERVERS: kafka:9092
      GROUP_ID: connect
      CONFIG_STORAGE_TOPIC: connect_configs
      OFFSET_STORAGE_TOPIC: connect_offsets
      STATUS_STORAGE_TOPIC: connect_status
      CONNECT_CONFIG_PROVIDERS: file
      CONNECT_CONFIG_PROVIDERS_FILE_CLASS: org.apache.kafka.common.config.provider.FileConfigProvider
```

</details>

**Checkpoint 4.** Run `python -m pytest -v` again; the tests that exercise these files must still pass. If a test fails, the failure message names the exact function and the expected value.

### Environment variables this project reads

Set these in the same terminal before running the commands that need them. Never commit real values.

| Variable | Used in |
|---|---|
| `POSTGRES_PASSWORD` | `docker-compose.yml` |

Windows PowerShell:

```powershell
$env:POSTGRES_PASSWORD = "your-value-here"
```
macOS / Linux:

```bash
export POSTGRES_PASSWORD="your-value-here"
```
## Run the local stack

`docker-compose.yml` starts these containers:

| Service | Image |
|---|---|
| `postgres` | `postgres:16` |
| `kafka` | `apache/kafka:3.8.0` |
| `connect` | `quay.io/debezium/connect:2.7` |

**Step 1. Make sure Docker Desktop is running**, then start the stack in the background:

```bash
docker compose up -d
```
**Step 2. Check that every container is healthy** (wait until `STATUS` says `Up` or `healthy`):

```bash
docker compose ps
```
**Step 3. Read the logs** of any service that is not `Up`:

```bash
docker compose logs --tail=100 <service-name>
```
**Step 4. Stop and remove everything when you are done** (add `-v` to also delete stored data):

```bash
docker compose down
```
## Verify it works

The tests are the executable specification of the behaviour. Run them all, then one file or one test while you work:

```bash
python -m pytest -v
python -m pytest tests/ -k <word-in-test-name> -v
```
| Test file | Test | What it proves |
|---|---|---|
| `tests/test_core.py` | `test_fold_insert_update_delete_and_replay` | Fold insert update delete and replay. |
| `tests/test_core.py` | `test_out_of_order_stale_event_ignored` | Out of order stale event ignored. |
| `tests/test_core.py` | `test_connector_linter` | Connector linter. |
| `tests/test_core.py` | `test_committed_connector_file_matches_builder` | Committed connector file matches builder. |

To see that a test genuinely protects behaviour, break the code on purpose (for example change a threshold constant), run the tests, watch the matching test fail with a clear message, then undo the change.

**Further checks suggested by the project:**

- `pytest` covers envelope folding, delete tombstones, replay safety and connector linting.

## How the CI pipeline protects you

`.github/workflows/ci.yml` runs automatically on every push and pull request on GitHub, so nobody can merge code that breaks the checks. Its steps, in order:


Open the **Actions** tab of your fork to watch it run. A red cross means a step failed; click it to read the log, fix the cause locally with the same command, and push again.

<details>
<summary><code>.github/workflows/ci.yml</code> (18 lines) &mdash; click to read the full file</summary>

```yaml
name: ci
on:
  pull_request:
  push:
    branches: [main]

permissions:
  contents: read

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v4
      - uses: actions/setup-python@v5
        with: { python-version: "3.12", cache: pip }
      - run: pip install -r requirements-dev.txt
      - run: python -m pytest -q
```

</details>

## Make it your own

Follow this checklist to turn the project into your own, not a copy of mine:

1. **Fork or copy.** Click *Fork* on GitHub (or `git clone` then delete `.git` and run `git init`) so history starts clean.
2. **Rename identifiers.** Search for the project's resource and package names and replace them with yours: `git grep -n "<old-name>"`.
3. **Swap the inputs.** Replace sample data and config values with your own sources, keeping the data shapes the tests expect.
4. **Change one behaviour at a time.** Write or edit a test first, watch it fail, change the code until it passes.
5. **Keep the tests green.** They are your safety net when you change thresholds, schemas or rules.
6. **Update the diagram** in `docs/architecture.svg` and the notes in `docs/architecture.md` whenever the design changes, so the documentation stays true.
7. **Never commit secrets or account IDs.** Use environment variables or a secret manager; `.gitignore` already excludes common secret files.

### Design decisions you should understand before changing anything

| Challenge | Approach |
|---|---|
| Impact on the OLTP database | Log-based capture; no polling queries on tables |
| Duplicates/reordering | LSN comparison makes replays harmless |
| Secrets | Config uses `${file:...}` provider references, never literal passwords |

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `python` is not recognized | Python not on PATH | Reinstall and tick *Add python.exe to PATH*; or use `py` on Windows |
| `ModuleNotFoundError` when running tests | Virtual environment not active or dependencies not installed | Activate `.venv`, then re-run the install command |
| PowerShell: *running scripts is disabled* | Execution policy | `Set-ExecutionPolicy -Scope CurrentUser RemoteSigned` |
| `pytest` collects 0 tests | Wrong directory | Run it from the repository root, where `conftest.py` lives |
| `Cannot connect to the Docker daemon` | Docker Desktop not running | Start it and wait for the whale icon to settle |
| Port already allocated | Another program uses the port | Stop it or change the left side of the port mapping |
| Container keeps restarting | Dependency not ready or bad config | `docker compose logs <service>` |
| Consumer sees no messages | Wrong topic, offset or listener | Check the topic exists, and the consumer group's offset reset policy |

## Clean up

```bash
docker compose down -v
```
Leave the Python environment with `deactivate` and delete the `.venv` folder when you no longer need it.

## Further reading

- [Apache Kafka documentation](https://kafka.apache.org/documentation/)
- [Apache Iceberg documentation](https://iceberg.apache.org/docs/latest/)
- [Debezium documentation](https://debezium.io/documentation/)
- [pytest documentation](https://docs.pytest.org/)
- [GitHub Actions documentation](https://docs.github.com/actions)

- Architecture write-up for this repo: [architecture.md](architecture.md)

