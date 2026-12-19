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
