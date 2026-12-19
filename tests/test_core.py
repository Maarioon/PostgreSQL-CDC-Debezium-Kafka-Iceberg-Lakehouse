import json
import pathlib

from cdc.connector import build, lint
from cdc.envelope import fold


def ev(op, lsn, before, after):
    return {"payload": {"op": op, "source": {"lsn": lsn}, "before": before, "after": after}}


def test_fold_insert_update_delete_and_replay():
    events = [ev("c", 1, None, {"id": 1, "s": "new"}), ev("u", 2, {"id": 1, "s": "new"}, {"id": 1, "s": "paid"}),
              ev("c", 3, None, {"id": 2, "s": "new"}), ev("d", 4, {"id": 2, "s": "new"}, None)]
    state, lsns = fold({}, {}, events)
    assert state == {1: {"id": 1, "s": "paid"}}
    state2, _ = fold(state, lsns, events)             # full replay changes nothing
    assert state2 == state


def test_out_of_order_stale_event_ignored():
    state, lsns = fold({}, {}, [ev("u", 5, None, {"id": 1, "s": "b"}), ev("u", 2, None, {"id": 1, "s": "a"})])
    assert state[1]["s"] == "b"


def test_connector_linter():
    assert lint(build()) == []
    bad = build(); bad["config"]["database.password"] = "secret"; del bad["config"]["slot.name"]
    assert len(lint(bad)) == 2


def test_committed_connector_file_matches_builder():
    p = pathlib.Path(__file__).resolve().parents[1] / "connect" / "postgres-connector.json"
    assert json.loads(p.read_text()) == build()
