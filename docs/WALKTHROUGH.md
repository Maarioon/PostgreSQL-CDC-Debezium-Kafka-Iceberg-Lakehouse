# Hands-on walkthrough: stream PostgreSQL changes through Debezium and Kafka toward an Iceberg lakehouse

PostgreSQL records every change in its **write-ahead log (WAL)**. **Debezium** reads that log and publishes one Kafka event per row change; downstream, a sink writes those events into an **Apache Iceberg** table. You get a near-real-time analytical copy of an operational database without hammering it with queries. This project contains the connector configuration (with a **linter** that catches the classic mistakes), the logic that folds change events into current state (`cdc/envelope.py`), and a Docker Compose stack for PostgreSQL, Kafka and Kafka Connect.

Time: about 90 minutes. Python 3.11+ for the tested logic; Docker Desktop for the stack. The Iceberg sink is described but is not part of the compose file.

---

## The flow

```
PostgreSQL (wal_level=logical, table public.orders)
  -> Debezium connector (replication slot "debezium_orders", plugin pgoutput) on Kafka Connect
  -> Kafka topic dbserver1.public.orders   (envelope: op, before, after, source.lsn)
  -> (sink, not included) Iceberg table: upsert/delete by primary key
```

---

## Step 1. Tests

```powershell
git clone https://github.com/Maarioon/PostgreSQL-CDC-Debezium-Kafka-Iceberg-Lakehouse.git
cd PostgreSQL-CDC-Debezium-Kafka-Iceberg-Lakehouse
python -m venv .venv; .\.venv\Scripts\Activate.ps1
pip install -r requirements-dev.txt
pytest -q
```

## Step 2. The connector config and its linter (`cdc/connector.py`)

`build(host, db, tables)` returns the Debezium connector definition; the same JSON is committed at `connect/postgres-connector.json`. Key settings to understand:

| Setting | Meaning |
|---|---|
| `plugin.name: pgoutput` | PostgreSQL's built-in logical decoding plugin: no extension to install |
| `slot.name: debezium_orders` | The **replication slot**: PostgreSQL keeps WAL until the connector has read it. A named slot is predictable and can be dropped |
| `publication.autocreate.mode: filtered` | Debezium creates a publication for only the listed tables |
| `table.include.list: public.orders` | Which tables to capture |
| `snapshot.mode: initial` | On first start, copy existing rows, then stream changes |
| `topic.prefix: dbserver1` | Topics are named `dbserver1.public.orders` |
| `tombstones.on.delete: true` | After a delete event, emit a tombstone (null value) so compacted topics can drop the key |
| `database.user` / `database.password` | `${file:/secrets/db.properties:user}` and `...:password`: read from a **file config provider**, never a literal |

`lint(conf)` flags the mistakes that hurt later. Real outputs:

```text
build()                                            -> []
password "hunter2", no slot.name, plugin decoderbufs
  -> ['database.password must come from a config provider, not a literal',
      'plugin.name should be pgoutput',
      'slot.name should be set so the replication slot is predictable (and can be dropped)']
```

An important operational danger: **an inactive replication slot makes PostgreSQL retain WAL forever and can fill the disk.** Monitor `pg_replication_slots` and drop slots for connectors you remove.

## Step 3. Fold change events into current state (`cdc/envelope.py`)

A Debezium message wraps the change in `payload`: `op` (`c` create, `u` update, `d` delete, `r` snapshot read), `before`, `after`, and `source.lsn`. `parse` normalises it, and `fold(state, lsns, events, pk="id")` applies events to a dictionary of rows, **ignoring any event whose LSN is not newer** than the last one seen for that key (replays and stale events are harmless) and removing rows on delete. Real run with five events (an out-of-date update arrives last):

```text
create id1 (lsn 10), update id1 -> paid (lsn 20), create id2 (lsn 11), delete id2 (lsn 30), stale update id1 (lsn 5)
state -> {1: {'id': 1, 's': 'paid'}}            row 2 deleted, the stale "OLD" update ignored
lsns  -> {1: 20, 2: 30}                          the delete's LSN is remembered so a late create cannot resurrect row 2
```

This is the same rule an Iceberg `MERGE INTO ... WHEN MATCHED AND s.lsn > t.lsn` implements at scale.

## Step 4. Run the stack (`docker-compose.yml`)

Services: `postgres:16` started with `-c wal_level=logical` (required for CDC) and database `orders_db`; `apache/kafka:3.8.0`; and `quay.io/debezium/connect:2.7` (Kafka Connect with Debezium) configured with the **file config provider** so `${file:...}` placeholders work. The Postgres password must be provided or Compose refuses to start:

```powershell
$env:POSTGRES_PASSWORD = "choose-a-local-password"
docker compose up -d
docker compose ps
```

What this compose file does **not** do (you add these to complete the lab): publish the Connect REST port (add `ports: ["8083:8083"]` to `connect`), mount the secrets file referenced by the connector (create `secrets/db.properties` containing `user=postgres` and `password=<the same password>` and mount it at `/secrets/db.properties`, keeping the file out of Git), and create the `orders` table.

```powershell
docker compose exec postgres psql -U postgres -d orders_db -c "CREATE TABLE public.orders (id int primary key, status text, total numeric);"
docker compose exec postgres psql -U postgres -d orders_db -c "INSERT INTO public.orders VALUES (1,'new',10.5);"
```

Register the connector (after adding the port and secrets mount):

```powershell
curl -X POST -H "Content-Type: application/json" --data "@connect/postgres-connector.json" http://localhost:8083/connectors
curl http://localhost:8083/connectors/postgres-cdc-connector/status
```

Consume the topic and watch an update appear:

```powershell
docker compose exec kafka /opt/kafka/bin/kafka-console-consumer.sh --bootstrap-server localhost:9092 --topic dbserver1.public.orders --from-beginning
docker compose exec postgres psql -U postgres -d orders_db -c "UPDATE public.orders SET status='paid' WHERE id=1;"
```

You should see an event with `"op":"u"`, a `before` image and an `after` image.

## Step 5. The Iceberg end (outline)

Add an Iceberg sink (the Apache Iceberg Kafka Connect sink, or a Flink or Spark streaming job) that reads the topic and applies upserts and deletes by `id`. Use a catalog (AWS Glue) and S3 storage; query the table with Athena. Use `fold` and the `MERGE` in the CDC project of this series as your reference for the semantics.

## Exercises

1. Add a lint rule: `snapshot.mode` must be one of the allowed values.
2. Add `heartbeat.interval.ms` to the connector (prevents idle-slot WAL growth) and lint for it.
3. Make `fold` count `applied`, `stale` and `deleted` events.
4. Capture a second table and a topic-per-table consumer.
5. Write a PostgreSQL query that alerts when a slot's retained WAL exceeds 5 GB.

## Troubleshooting

| Symptom | Cause | Fix |
|---|---|---|
| Connector fails: `logical decoding requires wal_level >= logical` | Postgres not started with logical WAL | Use the compose `command` |
| Config provider error reading `/secrets/...` | File not mounted | Mount it and restart `connect` |
| Disk growing on Postgres | Orphaned replication slot | `SELECT pg_drop_replication_slot('debezium_orders');` after stopping the connector |
| No events after an UPDATE | Table not in `table.include.list` | Fix the list and restart the connector |

## Clean up

```powershell
docker compose down -v
```
