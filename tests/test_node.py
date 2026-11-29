"""Unit tests for jchat.node (Store, Node, HTTP endpoints, security, and receipts)."""

from __future__ import annotations

import json
import os
import sqlite3
import subprocess
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, HTTPServer, ThreadingHTTPServer
from pathlib import Path
from typing import Any

import pytest

from jchat.node import Node, RECEIPT_TTL_S, Store
from jchat.schema import AuthError, DeliveryError, Envelope, ValidationError


def _http_json(
    url: str,
    method: str = "GET",
    payload: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
) -> tuple[int, dict[str, Any]]:
    data = None if payload is None else json.dumps(payload).encode("utf-8")
    req_headers = {"Content-Type": "application/json"}
    if headers:
        req_headers.update(headers)
    req = urllib.request.Request(url, data=data, headers=req_headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=5.0) as resp:
            return resp.status, json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode("utf-8"))


class _EphemeralCallback:
    """Loopback callback server responding to /ping with echoed nonce."""

    def __init__(self, *, wrong_nonce: bool = False, get_only: bool = False) -> None:
        self.wrong_nonce = wrong_nonce
        self.get_only = get_only
        self.pings: list[dict[str, Any]] = []
        parent = self

        class Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def do_POST(self) -> None:
                if parent.get_only:
                    self.send_response(405)
                    self.end_headers()
                    return
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length) if length else b"{}"
                data = json.loads(raw.decode("utf-8"))
                parent.pings.append(data)
                nonce = "bad-nonce" if parent.wrong_nonce else data.get("nonce", "")
                out = json.dumps({"ok": True, "nonce": nonce}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

            def do_GET(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                qs = urllib.parse.parse_qs(parsed.query)
                nonce_in = qs.get("nonce", [""])[0]
                parent.pings.append({"method": "GET", "nonce": nonce_in})
                nonce = "bad-nonce" if parent.wrong_nonce else nonce_in
                out = json.dumps({"ok": True, "nonce": nonce}).encode("utf-8")
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(out)))
                self.end_headers()
                self.wfile.write(out)

        self._srv = HTTPServer(("127.0.0.1", 0), Handler)
        self.port = self._srv.server_address[1]
        self.url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self._srv.serve_forever, daemon=True)

    def __enter__(self) -> _EphemeralCallback:
        self._thread.start()
        return self

    def __exit__(self, *args: Any) -> None:
        self._srv.shutdown()
        self._srv.server_close()
        self._thread.join(timeout=2.0)


@pytest.fixture
def node(tmp_path: Path):
    db = tmp_path / "jchat.db"
    srv = Node(db_path=db, host="127.0.0.1", port=0, node_name="node-a").start()
    try:
        yield srv
    finally:
        srv.stop()


def test_send_pull_ack_ephemerality_and_receipts(node: Node) -> None:
    code, health = _http_json(f"{node.url}/health")
    assert code == 200
    assert health == {
        "ok": True,
        "version": "0.2.0",
        "node": "node-a",
        "netmode": "localhost",
    }

    secret_body = "top-secret-signal-payload"
    code, sent = _http_json(
        f"{node.url}/send",
        method="POST",
        payload={
            "sender": "agent-1",
            "recipient": "agent-2",
            "kind": "notify",
            "body": secret_body,
            "ref": "git:main@abc123",
        },
    )
    assert code == 200
    assert sent["status"] == "queued"
    msg_id = sent["id"]

    # Receipt is body-less while queued
    code, rec = _http_json(f"{node.url}/receipt/{msg_id}")
    assert code == 200
    assert rec["status"] == "queued"
    assert "body" not in rec

    # Pull leases message and updates receipt to delivered
    code, pulled = _http_json(
        f"{node.url}/pull",
        method="POST",
        payload={"agent": "agent-2"},
    )
    assert code == 200
    assert len(pulled["messages"]) == 1
    assert pulled["messages"][0]["id"] == msg_id
    assert pulled["messages"][0]["body"] == secret_body

    code, rec = _http_json(f"{node.url}/receipt/{msg_id}")
    assert code == 200
    assert rec["status"] == "delivered"
    assert "body" not in rec

    # Wrong agent cannot ack another agent's message
    code, bad_ack = _http_json(
        f"{node.url}/ack",
        method="POST",
        payload={"id": msg_id, "agent": "agent-intruder"},
    )
    assert code == 200
    assert bad_ack["deleted"] is False

    # Correct agent acks -> hard DELETE from SQLite, receipt becomes read, zero bodies in /status
    code, ack = _http_json(
        f"{node.url}/ack",
        method="POST",
        payload={"id": msg_id, "agent": "agent-2"},
    )
    assert code == 200
    assert ack == {"id": msg_id, "status": "read", "deleted": True}

    with sqlite3.connect(node.store.db_path) as conn:
        cnt = conn.execute("SELECT COUNT(*) FROM messages WHERE id = ?", (msg_id,)).fetchone()[0]
    assert cnt == 0

    code, rec = _http_json(f"{node.url}/receipt/{msg_id}")
    assert code == 200
    assert rec["status"] == "read"
    assert "body" not in rec

    code, st = _http_json(f"{node.url}/status")
    assert code == 200
    assert st["queue_depth"] == 0
    assert secret_body not in json.dumps(st)


def test_lease_expiration_recovery(node: Node) -> None:
    code, sent = _http_json(
        f"{node.url}/send",
        method="POST",
        payload={"sender": "alice", "recipient": "bob", "body": "lease-me"},
    )
    assert code == 200
    msg_id = sent["id"]

    # First pull leases for 0.1s without ack
    code, first = _http_json(
        f"{node.url}/pull",
        method="POST",
        payload={"agent": "bob", "lease_s": 0.1},
    )
    assert code == 200
    assert [m["id"] for m in first["messages"]] == [msg_id]

    # Immediate second pull returns nothing while lease is active
    code, empty = _http_json(
        f"{node.url}/pull",
        method="POST",
        payload={"agent": "bob", "lease_s": 0.1},
    )
    assert code == 200
    assert empty["messages"] == []

    # After lease expires, message returns to queue and can be pulled again
    time.sleep(0.15)
    code, recovered = _http_json(
        f"{node.url}/pull",
        method="POST",
        payload={"agent": "bob", "lease_s": 30},
    )
    assert code == 200
    assert [m["id"] for m in recovered["messages"]] == [msg_id]


def test_priority_ordering(node: Node) -> None:
    for body, prio in [
        ("n1", "normal"),
        ("n2", "normal"),
        ("u1", "urgent"),
        ("n3", "normal"),
        ("u2", "urgent"),
    ]:
        code, res = _http_json(
            f"{node.url}/send",
            method="POST",
            payload={
                "sender": "s",
                "recipient": "r",
                "body": body,
                "priority": prio,
            },
        )
        assert code == 200
        assert res["status"] == "queued"

    code, pulled = _http_json(
        f"{node.url}/pull",
        method="POST",
        payload={"agent": "r", "limit": 10},
    )
    assert code == 200
    assert [m["body"] for m in pulled["messages"]] == ["u1", "u2", "n1", "n2", "n3"]


def test_dedup_key_idempotency(node: Node) -> None:
    payload = {
        "sender": "s1",
        "recipient": "r1",
        "body": "hello once",
        "dedup_key": "k-123",
    }
    code, r1 = _http_json(f"{node.url}/send", method="POST", payload=payload)
    assert code == 200
    code, r2 = _http_json(f"{node.url}/send", method="POST", payload=payload)
    assert code == 200
    assert r1["id"] == r2["id"]

    # Pull and ack first copy; retry with same dedup_key still returns existing id without re-inserting
    _, pulled = _http_json(f"{node.url}/pull", method="POST", payload={"agent": "r1"})
    assert len(pulled["messages"]) == 1
    _http_json(f"{node.url}/ack", method="POST", payload={"id": r1["id"], "agent": "r1"})

    code, r3 = _http_json(f"{node.url}/send", method="POST", payload=payload)
    assert code == 200
    assert r3["id"] == r1["id"]
    assert r3["status"] == "read"

    _, pulled_again = _http_json(f"{node.url}/pull", method="POST", payload={"agent": "r1"})
    assert pulled_again["messages"] == []


def test_validation_limits_and_wildcard_bind_refused(tmp_path: Path, node: Node) -> None:
    # 1001-char body rejected with 400 payload_too_large
    code, err = _http_json(
        f"{node.url}/send",
        method="POST",
        payload={"sender": "a", "recipient": "b", "body": "x" * 1001},
    )
    assert code == 400
    assert err["error"] == "payload_too_large"

    # Exactly 1000 chars succeeds
    code, ok = _http_json(
        f"{node.url}/send",
        method="POST",
        payload={"sender": "a", "recipient": "b", "body": "x" * 1000},
    )
    assert code == 200
    assert ok["status"] == "queued"

    # Invalid ref rejected
    for bad_ref in ["http://example.com", "ftp://files", "https://x?token=abc", "git:a\nb"]:
        code, err = _http_json(
            f"{node.url}/send",
            method="POST",
            payload={"sender": "a", "recipient": "b", "body": "hi", "ref": bad_ref},
        )
        assert code == 400
        assert err["error"] == "validation_error"

    # Wildcard binds and non-loopback in localhost mode refused
    for bad_host in ["0.0.0.0", "::", "*", "[::]", "192.168.1.50"]:
        with pytest.raises(ValidationError):
            Node(db_path=tmp_path / "bad.db", host=bad_host, port=0)


def test_ttl_expiry_records_failed_receipt_and_deletes_row(tmp_path: Path) -> None:
    store = Store(tmp_path / "ttl.db")
    try:
        now = 1000.0
        env = Envelope(
            sender="a",
            recipient="b",
            body="ephemeral",
            ttl_s=5,
            created_ts=now,
        )
        msg_id, status, _, _ = store.enqueue(env, now=now)
        assert status == "queued"

        # Not expired yet at now + 4.9
        assert store.sweep_expired(now=now + 4.9) == 0
        assert store.get_receipt(msg_id, now=now + 4.9)["status"] == "queued"

        # Expired at now + 5.0
        swept = store.sweep_expired(now=now + 5.0)
        assert swept == 1
        rec = store.get_receipt(msg_id, now=now + 5.0)
        assert rec is not None
        assert rec["status"] == "failed"
        assert rec["reason"] == "ttl_expired"
        assert "body" not in rec

        # Row removed from SQLite and cannot be pulled
        assert store.pull("b", now=now + 5.0) == []
        with sqlite3.connect(store.db_path) as conn:
            cnt = conn.execute("SELECT COUNT(*) FROM messages WHERE id = ?", (msg_id,)).fetchone()[0]
        assert cnt == 0

        # Receipt is pruned after RECEIPT_TTL_S (3600s)
        assert store.get_receipt(msg_id, now=now + 5.0 + RECEIPT_TTL_S + 1.0) is None
    finally:
        store.close()


def test_live_handshake_ping_and_require_online(node: Node) -> None:
    with _EphemeralCallback() as cb:
        code, reg = _http_json(
            f"{node.url}/register",
            method="POST",
            payload={"agent": "worker-1", "callback_url": cb.url, "task": "lane1"},
        )
        assert code == 200
        assert reg == {"ok": True, "agent": "worker-1", "online": True}

        code, ping = _http_json(
            f"{node.url}/ping",
            method="POST",
            payload={"agent": "worker-1"},
        )
        assert code == 200
        assert ping["online"] is True
        assert isinstance(ping["rtt_ms"], float)
        assert len(cb.pings) >= 2

        # require_online=True succeeds when callback responds
        code, sent = _http_json(
            f"{node.url}/send",
            method="POST",
            payload={
                "sender": "coord",
                "recipient": "worker-1",
                "body": "go",
                "require_online": True,
            },
        )
        assert code == 200
        assert sent["status"] == "queued"

    # Callback server has stopped -> ping reports offline and require_online fails
    code, ping_off = _http_json(
        f"{node.url}/ping",
        method="POST",
        payload={"agent": "worker-1"},
    )
    assert code == 200
    assert ping_off == {"agent": "worker-1", "online": False, "rtt_ms": None}

    code, sent_off = _http_json(
        f"{node.url}/send",
        method="POST",
        payload={
            "sender": "coord",
            "recipient": "worker-1",
            "body": "go",
            "require_online": True,
        },
    )
    assert code == 200
    assert sent_off["status"] == "failed"
    assert sent_off["reason"] == "agent_offline"

    code, rec = _http_json(f"{node.url}/receipt/{sent_off['id']}")
    assert code == 200
    assert rec["status"] == "failed"
    assert rec["reason"] == "agent_offline"


def test_ping_nonce_mismatch_and_get_fallback_and_pid(node: Node) -> None:
    # Wrong nonce must be treated as offline
    with _EphemeralCallback(wrong_nonce=True) as bad_cb:
        _http_json(
            f"{node.url}/register",
            method="POST",
            payload={"agent": "bad-nonce-agent", "callback_url": bad_cb.url},
        )
        code, ping = _http_json(
            f"{node.url}/ping", method="POST", payload={"agent": "bad-nonce-agent"}
        )
        assert code == 200
        assert ping["online"] is False

    # GET-only /ping callback server works via 405 fallback
    with _EphemeralCallback(get_only=True) as get_cb:
        code, reg = _http_json(
            f"{node.url}/register",
            method="POST",
            payload={"agent": "get-agent", "callback_url": get_cb.url},
        )
        assert code == 200
        assert reg["online"] is True

    # Live PID vs exited PID
    code, reg_pid = _http_json(
        f"{node.url}/register",
        method="POST",
        payload={"agent": "pid-live", "pid": os.getpid()},
    )
    assert code == 200
    assert reg_pid["online"] is True

    proc = subprocess.Popen([sys.executable, "-c", "pass"])
    proc.wait(timeout=5)
    code, reg_dead = _http_json(
        f"{node.url}/register",
        method="POST",
        payload={"agent": "pid-dead", "pid": proc.pid},
    )
    assert code == 200
    assert reg_dead["online"] is False


def test_all_fanout_creates_independent_copies(node: Node) -> None:
    for aid in ("sender-a", "worker-x", "worker-y"):
        _http_json(f"{node.url}/register", method="POST", payload={"agent": aid})

    code, sent = _http_json(
        f"{node.url}/send",
        method="POST",
        payload={"sender": "sender-a", "recipient": "@all", "body": "sync-now"},
    )
    assert code == 200
    assert sent["status"] == "queued"
    recips = {r["agent"]: r["id"] for r in sent["recipients"]}
    assert set(recips.keys()) == {"worker-x", "worker-y"}
    assert recips["worker-x"] != recips["worker-y"]

    # sender-a did not get its own broadcast
    _, sender_msgs = _http_json(
        f"{node.url}/pull", method="POST", payload={"agent": "sender-a"}
    )
    assert sender_msgs["messages"] == []

    # worker-x pulls and acks -> only worker-x's row is deleted
    _, wx = _http_json(f"{node.url}/pull", method="POST", payload={"agent": "worker-x"})
    assert len(wx["messages"]) == 1
    _http_json(
        f"{node.url}/ack",
        method="POST",
        payload={"id": wx["messages"][0]["id"], "agent": "worker-x"},
    )

    _, wy = _http_json(f"{node.url}/pull", method="POST", payload={"agent": "worker-y"})
    assert len(wy["messages"]) == 1
    assert wy["messages"][0]["body"] == "sync-now"


def test_ingest_remote_push_and_inbound_policy_enforcement(tmp_path: Path) -> None:
    class _SpyPolicy:
        def __init__(self, *, reject_inbound: bool = False, push_error: Exception | None = None) -> None:
            self.reject_inbound = reject_inbound
            self.push_error = push_error
            self.inbound_calls: list[tuple[str, bytes]] = []
            self.pushed: list[tuple[str, dict[str, Any]]] = []

        def check_inbound(self, client_ip: str, headers: Any, raw_body: bytes) -> None:
            self.inbound_calls.append((client_ip, raw_body))
            if self.reject_inbound:
                raise AuthError("invalid HMAC")

        def push_peer(self, target_node: str, envelope_dict: dict[str, Any]) -> dict[str, Any]:
            self.pushed.append((target_node, envelope_dict))
            if self.push_error is not None:
                raise self.push_error
            return {"id": envelope_dict["id"], "status": "queued"}

    # Remote send delegates to net_policy.push_peer and records failed on DeliveryError
    policy = _SpyPolicy(push_error=DeliveryError("connection refused"))
    with Node(db_path=tmp_path / "p1.db", port=0, node_name="local", net_policy=policy) as n1:
        code, res = _http_json(
            f"{n1.url}/send",
            method="POST",
            payload={"sender": "a", "recipient": "b@peer-1", "body": "remote"},
        )
        assert code == 200
        assert res["status"] == "failed"
        assert res["reason"] == "node_unreachable"
        assert len(policy.pushed) == 1
        assert policy.pushed[0][0] == "peer-1"
        assert len(policy.inbound_calls) == 1

    # Inbound policy rejection returns 403
    reject_policy = _SpyPolicy(reject_inbound=True)
    with Node(db_path=tmp_path / "p2.db", port=0, node_name="local", net_policy=reject_policy) as n2:
        code, res = _http_json(f"{n2.url}/health")
        assert code == 403
        assert res["error"] == "auth_error"

    # Ingest rejects invalid hop_ttl (> MAX_HOP_TTL or < 0), accepts 0/1, forces hop_ttl=0, and strips @node
    with Node(db_path=tmp_path / "p3.db", port=0, node_name="node-b") as n3:
        code, bad_hop = _http_json(
            f"{n3.url}/ingest",
            method="POST",
            payload={
                "sender": "a@node-a",
                "recipient": "bob@node-b",
                "body": "hop2",
                "hop_ttl": 2,
            },
        )
        assert code == 400

        code, ok_ing = _http_json(
            f"{n3.url}/ingest",
            method="POST",
            payload={
                "sender": "a@node-a",
                "recipient": "bob@node-b",
                "body": "from-peer",
                "hop_ttl": 0,
            },
        )
        assert code == 200
        assert ok_ing["status"] == "queued"

        _, pulled = _http_json(f"{n3.url}/pull", method="POST", payload={"agent": "bob"})
        assert len(pulled["messages"]) == 1
        assert pulled["messages"][0]["hop_ttl"] == 0
        assert pulled["messages"][0]["recipient"] == "bob"


def test_wal_mode_unregister_remote_mesh_fallback_and_max_request_bytes(
    tmp_path: Path, node: Node
) -> None:
    # Verify WAL journal mode is enabled on file-backed Store
    with sqlite3.connect(node.store.db_path) as conn:
        mode = conn.execute("PRAGMA journal_mode").fetchone()[0]
    assert mode.lower() == "wal"

    # Register and unregister agent
    code, reg = _http_json(
        f"{node.url}/register",
        method="POST",
        payload={"agent": "temp-agent"},
    )
    assert code == 200 and reg["ok"] is True
    code, unreg = _http_json(
        f"{node.url}/register",
        method="POST",
        payload={"agent": "temp-agent", "unregister": True},
    )
    assert code == 200 and unreg["unregistered"] is True
    code, st = _http_json(f"{node.url}/status")
    assert all(a["agent"] != "temp-agent" for a in st["agents"])

    # Unknown receipt returns 404
    code, missing = _http_json(f"{node.url}/receipt/does-not-exist")
    assert code == 404

    # Localhost fallback refuses remote target with node_out_of_mesh failed receipt
    code, remote_res = _http_json(
        f"{node.url}/send",
        method="POST",
        payload={"sender": "a", "recipient": "b@other-node", "body": "hi"},
    )
    assert code == 200
    assert remote_res["status"] == "failed"
    assert remote_res["reason"] == "node_out_of_mesh"

    # Oversized raw HTTP request exceeds max_request_bytes (16384)
    big_payload = {"sender": "a", "recipient": "b", "body": "x", "extra": "y" * 20000}
    code, too_big = _http_json(f"{node.url}/send", method="POST", payload=big_payload)
    assert code == 400
    assert too_big["error"] == "payload_too_large"


def test_callback_ssrf_and_redirect_refused_and_bool_pid_rejected(tmp_path: Path, node: Node) -> None:
    # Non-loopback callback_url must be refused with 400
    for bad_cb in ("http://169.254.169.254/latest/meta-data/", "http://192.168.1.50:8080/ping", "http://example.com/ping"):
        code, res = _http_json(
            f"{node.url}/register",
            method="POST",
            payload={"agent": "ssrf-agent", "callback_url": bad_cb},
        )
        assert code == 400 and res["error"] == "validation_error", (bad_cb, code, res)

    # Boolean pid must be refused with 400
    code, res = _http_json(
        f"{node.url}/register",
        method="POST",
        payload={"agent": "bool-agent", "pid": True},
    )
    assert code == 400 and res["error"] == "validation_error"

    # Loopback callback returning 307 redirect must fail probe (never follow redirect)
    class RedirectHandler(BaseHTTPRequestHandler):
        def do_POST(self) -> None:
            self.send_response(307)
            self.send_header("Location", "http://169.254.169.254/")
            self.end_headers()

        def do_GET(self) -> None:
            self.do_POST()

        def log_message(self, format: str, *args: Any) -> None:
            return

    srv = ThreadingHTTPServer(("127.0.0.1", 0), RedirectHandler)
    th = threading.Thread(target=srv.serve_forever, daemon=True)
    th.start()
    try:
        cb_url = f"http://127.0.0.1:{srv.server_address[1]}/ping"
        code, reg = _http_json(
            f"{node.url}/register",
            method="POST",
            payload={"agent": "redir-agent", "callback_url": cb_url},
        )
        assert code == 200 and reg["online"] is False
    finally:
        srv.shutdown()
        srv.server_close()


def test_node_from_env_and_explicit_netmode_no_split_brain(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("JCHAT_NETMODE", "allowlist")
    monkeypatch.setenv("JCHAT_KEY", "env-key")
    monkeypatch.setenv("JCHAT_ALLOW_IPS", "127.0.0.1")
    monkeypatch.setenv("JCHAT_NODE", "env-node")
    monkeypatch.setenv("JCHAT_DB", str(tmp_path / "env.db"))

    n = Node.from_env(port=0)
    try:
        assert n.node_name == "env-node"
        assert n.netmode == "allowlist"
        assert n.net_policy.netmode == "allowlist"
    finally:
        n.stop()

    # Explicit localhost Node ignores env JCHAT_NETMODE instead of split-braining
    explicit = Node(db_path=tmp_path / "explicit.db", port=0, node_name="local", netmode="localhost")
    try:
        assert explicit.netmode == "localhost"
        assert explicit.net_policy.netmode == "localhost"
    finally:
        explicit.stop()
