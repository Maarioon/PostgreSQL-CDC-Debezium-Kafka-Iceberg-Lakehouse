# PostgreSQL Change Data Capture (CDC) via Debezium & Kafka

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

```bash
pip install -r requirements-dev.txt && python -m pytest
```

## How to prove it works

- `pytest` covers envelope folding, delete tombstones, replay safety and connector linting.

## Layout

```
src dirs   cdc
other       connect, docker-compose.yml
tests/      unit tests
```

## License

MIT
