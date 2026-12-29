"""Run with python e2e/check_mcp_sync.py. Uses only disposable loopback data."""

import os
import secrets
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path
from unittest.mock import patch

import pytest

from anki_connect_server import mcp_server as m
from anki_connect_server.anki_wrapper import AnkiWrapper
from anki_connect_server.auto_sync import AutoSync
from anki_connect_server.config import get_config
from anki_connect_server.sync import SyncError


def snapshot(cid):
    c = m.get_cards_info([cid])[0]
    rows = m.get_reviews_of_cards([cid])[cid]
    return [c[key] for key in ("reps", "interval", "due", "queue")], sorted(
        (r["id"], r["ease"], r["ivl"], r["lastIvl"]) for r in rows
    )


def test_pair(a, b):
    use = m.set_wrapper_for_test
    use(a)
    m.add_note("Default", "Basic", {"Front": "baseline", "Back": "old"})
    print("seed", m.sync(full_sync_direction="upload").collection)
    use(b)
    print("clone", m.sync(full_sync_direction="download").collection)
    assert m.find_cards("Front:baseline")
    use(a)
    did = m.create_deck("Tutor")
    m.add_note("Tutor", "Basic", {"Front": "probe", "Back": "example"})
    cid = m.find_cards("Front:probe")[0]
    card = m.get_cards_info([cid])[0]
    assert m.answer_card(cid, 4, card["reps"], card["review_token"])
    before = snapshot(cid)
    print("off-queue", before, "status", m.get_sync_status())
    use(b)
    assert not m.find_cards("Front:probe")
    use(a)
    worker = AutoSync(
        m._review_lock, lambda: a.sync_to_ankiweb(full_sync_direction=None), quiet=0.1
    )
    with patch.object(m, "_auto", worker):
        worker.worker.start()
        try:

            def check_published():
                for _ in range(150):
                    with worker.condition:
                        if worker.status.get("outcome") == "merged" and worker.pending is None:
                            return
                    time.sleep(0.05)
                raise AssertionError(worker.status)

            check_published()
            assert m.add_note("Default", "Basic", {"Front": "autoprobe", "Back": "secondary"})
            check_published()
            print("A auto-publishes", worker.status)
        finally:
            worker.stop()
    assert snapshot(cid) == before
    use(b)
    print("B receives", m.sync().collection)
    assert m.find_cards("Front:autoprobe")
    assert m.find_cards("Front:probe") == [cid]
    assert snapshot(cid) == before
    assert m.get_reviews_of_cards([cid])[cid][0]["usn"] >= 0
    m.add_note("Tutor", "Basic", {"Front": "reverse", "Back": "other"})
    card = m.get_next_card(did)
    assert card["cardId"] == m.find_cards("Front:reverse")[0]
    rid = card["cardId"]
    assert m.answer_card(rid, 3, card["reps"], card["review_token"])
    other = snapshot(rid)
    print("B publishes", m.sync().collection)
    use(a)
    print("A receives", m.sync().collection)
    assert m.find_cards("Front:reverse") == [rid]
    assert snapshot(rid) == other
    assert snapshot(cid) == before
    print("reverse", other, "status", m.get_sync_status())
    assert m.sync().collection.outcome == "no_changes"
    m.add_note("Tutor", "Basic", {"Front": "blocked", "Back": "example"})
    blocked = m.get_cards_info(m.find_cards("Front:blocked"))[0]
    assert m.get_next_card(1)["cardId"] != blocked["cardId"]
    from anki.errors import InvalidInput

    original = snapshot(blocked["cardId"])
    with pytest.raises(InvalidInput, match="not at top of queue"):
        m.answer_card(blocked["cardId"], 3, blocked["reps"], blocked["review_token"])
    assert snapshot(blocked["cardId"]) == original
    print("Queue mismatch rejected with unchanged history")
    # Review a card already present on both clients, then force schema divergence.
    top = m.get_next_card(1)
    target = top["cardId"]
    assert target in b.find_cards("deck:Default")
    assert m.answer_card(target, 3, top["reps"], top["review_token"])
    pending = snapshot(target)
    assert pending[0][0] == 1
    assert len(pending[1]) == 1
    assert m.get_reviews_of_cards([target])[target][0]["usn"] == -1
    m.model_add_field("Basic", "LabField")
    for direction in (None, "upload"):
        with pytest.raises(SyncError, match="FULL_SYNC requires download"):
            m.sync(full_sync_direction=direction)
        assert snapshot(target) == pending
        assert m.get_reviews_of_cards([target])[target][0]["usn"] == -1
    a._reopen_collection()
    assert snapshot(target) == pending
    print("PASS: pending review preserved after conflict and upload-only approval")
    assert snapshot(cid) == before
    use(b)
    assert "LabField" not in m.get_model_field_names("Basic")
    print("PASS: schema conflict stopped, original reviews preserved")


if __name__ == "__main__":
    with tempfile.TemporaryDirectory() as root:
        with socket.socket() as sock:
            sock.bind(("127.0.0.1", 0))
            port = sock.getsockname()[1]
        cfg = get_config()
        cfg.ANKIWEB_USER = "lab"
        cfg.ANKIWEB_PASS = secrets.token_hex(16)
        cfg.ANKIWEB_URL = f"http://127.0.0.1:{port}/"
        proc = subprocess.Popen(
            [sys.executable, "-m", "anki.syncserver"],
            env=dict(
                os.environ,
                SYNC_BASE=root + "/server",
                SYNC_HOST="127.0.0.1",
                SYNC_PORT=str(port),
                SYNC_USER1=f"lab:{cfg.ANKIWEB_PASS}",
                RUST_LOG="error",
            ),
        )
        clients = []
        try:
            for name in ("a", "b"):
                d = Path(root) / name
                d.mkdir()
                clients.append(AnkiWrapper(str(d / "collection.anki2")))
            for _ in range(100):
                if proc.poll() is not None:
                    raise RuntimeError("Server startup failed")
                try:
                    with socket.create_connection(("127.0.0.1", port), timeout=0.1):
                        break
                except OSError:
                    time.sleep(0.05)
            else:
                raise TimeoutError
            test_pair(*clients)
        finally:
            m.set_wrapper_for_test(None)
            for client in clients:
                client.close()
            proc.terminate()
            proc.wait(timeout=5)
