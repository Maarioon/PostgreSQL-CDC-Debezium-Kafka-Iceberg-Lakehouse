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
