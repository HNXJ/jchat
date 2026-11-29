"""jchat v0.2 HTTP node server and SQLite WAL ephemeral message store."""

from __future__ import annotations

import ipaddress
import json
import os
import secrets
import socket
import sqlite3
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from concurrent.futures import ThreadPoolExecutor
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

from .schema import (
    AuthError,
    DEFAULT_LEASE_S,
    DEFAULT_PORT,
    DeliveryError,
    Envelope,
    MAX_HOP_TTL,
    NETMODES,
    PRIORITIES,
    VERSION,
    ValidationError,
    validate_envelope,
    validate_name,
    validate_ref,
)

RECEIPT_TTL_S = 3600.0
WILDCARD_HOSTS = frozenset({"0.0.0.0", "::", "*", "[::]"})

_MESSAGES_SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    kind TEXT NOT NULL,
    body TEXT NOT NULL,
    ref TEXT NOT NULL DEFAULT '',
    priority TEXT NOT NULL DEFAULT 'normal',
    ttl_s INTEGER NOT NULL,
    dedup_key TEXT NOT NULL DEFAULT '',
    reply_to TEXT NOT NULL DEFAULT '',
    origin_node TEXT NOT NULL DEFAULT '',
    hop_ttl INTEGER NOT NULL DEFAULT 1,
    created_ts REAL NOT NULL,
    expires_at REAL NOT NULL,
    lease_until REAL NOT NULL DEFAULT 0.0
);
CREATE INDEX IF NOT EXISTS idx_messages_pull
    ON messages(recipient, expires_at, lease_until, created_ts);
CREATE INDEX IF NOT EXISTS idx_messages_dedup
    ON messages(sender, recipient, dedup_key);
"""

_AGENTS_SCHEMA = """
CREATE TABLE IF NOT EXISTS agents (
    agent_id TEXT PRIMARY KEY,
    callback_url TEXT NOT NULL DEFAULT '',
    pid INTEGER,
    task TEXT NOT NULL DEFAULT '',
    ref TEXT NOT NULL DEFAULT '',
    last_seen REAL NOT NULL,
    registered_ts REAL NOT NULL
);
"""


def _default_db_path() -> str:
    return os.environ.get("JCHAT_DB") or os.path.join(
        os.path.expanduser("~"), ".jchat", "jchat.db"
    )


def _validate_bind_host(host: str, netmode: str) -> str:
    if not isinstance(host, str) or not host.strip():
        raise ValidationError("bind host must be a non-empty string")
    clean = host.strip()
    if clean in WILDCARD_HOSTS:
        raise ValidationError(f"wildcard bind host refused: {host!r}")
    unbracketed = clean[1:-1] if clean.startswith("[") and clean.endswith("]") else clean
    try:
        ip = ipaddress.ip_address(unbracketed)
    except ValueError:
        if clean.lower() == "localhost":
            return clean
        if netmode == "localhost":
            raise ValidationError(f"localhost netmode requires loopback host, got {host!r}")
        return clean
    if ip.is_unspecified:
        raise ValidationError(f"wildcard/unspecified bind host refused: {host!r}")
    if netmode == "localhost" and not ip.is_loopback:
        raise ValidationError(f"localhost netmode requires loopback host, got {host!r}")
    return unbracketed


def _is_loopback_callback_host(hostname: str) -> bool:
    if hostname.lower() == "localhost":
        return True
    unbracketed = hostname[1:-1] if hostname.startswith("[") and hostname.endswith("]") else hostname
    try:
        return ipaddress.ip_address(unbracketed).is_loopback
    except ValueError:
        return False


def _validate_callback_url(url: str) -> str:
    if not url:
        return ""
    if not isinstance(url, str) or len(url) > 512 or "\n" in url or "\r" in url:
        raise ValidationError("invalid callback_url")
    parts = urllib.parse.urlsplit(url)
    try:
        port = parts.port
    except ValueError:
        raise ValidationError(f"invalid callback_url port: {url!r}") from None
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ValidationError(f"callback_url must be http(s)://host[:port], got {url!r}")
    if not _is_loopback_callback_host(parts.hostname):
        raise ValidationError(f"callback_url must target loopback only, got {parts.hostname!r}")
    if parts.username or parts.password:
        raise ValidationError("callback_url must not carry credentials")
    if port is not None and not (1 <= port <= 65535):
        raise ValidationError("callback_url port out of range")
    return url


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse 3xx redirects on loopback callback probes."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(newurl, code, f"redirect refused ({code})", headers, fp)


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


class _LocalhostFallbackPolicy:
    """Minimal localhost-only policy used when jchat.net is unavailable."""

    def __init__(self, node_name: str = "local") -> None:
        self.node_name = node_name
        self.netmode = "localhost"

    def check_inbound(
        self,
        client_ip: str,
        headers: Any = None,
        raw_body: bytes = b"",
        *,
        method: str = "",
        path: str = "",
    ) -> None:
        try:
            ip = ipaddress.ip_address(client_ip)
        except ValueError:
            raise AuthError(f"invalid client IP: {client_ip!r}") from None
        if not ip.is_loopback:
            raise AuthError(f"non-loopback client {client_ip!r} refused in localhost mode")

    def push_peer(self, target_node: str, envelope_dict: dict[str, Any]) -> dict[str, Any]:
        raise DeliveryError(f"node_out_of_mesh: cannot reach {target_node!r} in localhost mode")


class Store:
    """Thread-safe SQLite WAL message and agent store with ephemeral receipts."""

    def __init__(self, db_path: str | Path | None = None) -> None:
        resolved = _default_db_path() if db_path is None else str(db_path)
        self.db_path = resolved
        if resolved != ":memory:":
            parent = os.path.dirname(os.path.abspath(resolved))
            if parent:
                os.makedirs(parent, exist_ok=True)
        self._lock = threading.RLock()
        self._conn = sqlite3.connect(resolved, check_same_thread=False, timeout=30.0)
        self._conn.row_factory = sqlite3.Row
        self.receipts: dict[str, dict[str, Any]] = {}
        self._dedup_index: dict[tuple[str, str, str], tuple[str, float]] = {}
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute("PRAGMA synchronous=NORMAL")
            self._conn.executescript(_MESSAGES_SCHEMA)
            self._conn.executescript(_AGENTS_SCHEMA)
            self._conn.commit()

    def close(self) -> None:
        with self._lock:
            self._conn.close()

    def _prune_receipts(self, now: float | None = None) -> None:
        cutoff = (time.time() if now is None else now) - RECEIPT_TTL_S
        stale_ids = [mid for mid, rec in self.receipts.items() if rec["ts"] <= cutoff]
        for mid in stale_ids:
            del self.receipts[mid]
        stale_keys = [
            key for key, (_, ts) in self._dedup_index.items() if ts <= cutoff
        ]
        for key in stale_keys:
            del self._dedup_index[key]

    def record_receipt(
        self, msg_id: str, status: str, reason: str = "", now: float | None = None
    ) -> dict[str, Any]:
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._prune_receipts(ts)
            entry = {"id": msg_id, "status": status, "reason": reason, "ts": ts}
            self.receipts[msg_id] = entry
            return dict(entry)

    def get_receipt(self, msg_id: str, now: float | None = None) -> dict[str, Any] | None:
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._prune_receipts(ts)
            rec = self.receipts.get(msg_id)
            if rec is not None:
                return dict(rec)
            row = self._conn.execute(
                "SELECT id, created_ts, expires_at, lease_until FROM messages WHERE id = ?",
                (msg_id,),
            ).fetchone()
            if row is None:
                return None
            if row["expires_at"] <= ts:
                return None
            status = "delivered" if row["lease_until"] > ts else "queued"
            return {"id": row["id"], "status": status, "reason": "", "ts": row["created_ts"]}

    def sweep_expired(self, now: float | None = None) -> int:
        ts = time.time() if now is None else float(now)
        with self._lock:
            rows = self._conn.execute(
                "SELECT id FROM messages WHERE expires_at <= ?", (ts,)
            ).fetchall()
            if rows:
                self._conn.execute("DELETE FROM messages WHERE expires_at <= ?", (ts,))
                self._conn.commit()
                for row in rows:
                    self.record_receipt(row["id"], "failed", reason="ttl_expired", now=ts)
            self._prune_receipts(ts)
            return len(rows)

    def enqueue(
        self, env: Envelope, now: float | None = None
    ) -> tuple[str, str, str, bool]:
        """Insert an envelope or return an existing deduped id.

        Returns `(msg_id, status, reason, deduplicated)`.
        """
        ts = time.time() if now is None else float(now)
        expires_at = float(env.created_ts) + float(env.ttl_s)
        with self._lock:
            self.sweep_expired(now=ts)
            if env.dedup_key:
                row = self._conn.execute(
                    """
                    SELECT id, lease_until FROM messages
                    WHERE sender = ? AND recipient = ? AND dedup_key = ? AND expires_at > ?
                    LIMIT 1
                    """,
                    (env.sender, env.recipient, env.dedup_key, ts),
                ).fetchone()
                if row is not None:
                    rec = self.receipts.get(row["id"])
                    status = rec["status"] if rec else ("delivered" if row["lease_until"] > ts else "queued")
                    reason = rec["reason"] if rec else ""
                    return (row["id"], status, reason, True)
                dkey = (env.sender, env.recipient, env.dedup_key)
                if dkey in self._dedup_index:
                    existing_id, _ = self._dedup_index[dkey]
                    rec = self.receipts.get(existing_id)
                    if rec is not None:
                        return (existing_id, rec["status"], rec["reason"], True)

            if expires_at <= ts:
                self.record_receipt(env.id, "failed", reason="ttl_expired", now=ts)
                if env.dedup_key:
                    self._dedup_index[(env.sender, env.recipient, env.dedup_key)] = (env.id, ts)
                return (env.id, "failed", "ttl_expired", False)

            self._conn.execute(
                """
                INSERT INTO messages (
                    id, sender, recipient, kind, body, ref, priority, ttl_s,
                    dedup_key, reply_to, origin_node, hop_ttl, created_ts, expires_at, lease_until
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0.0)
                """,
                (
                    env.id,
                    env.sender,
                    env.recipient,
                    env.kind,
                    env.body,
                    env.ref,
                    env.priority,
                    int(env.ttl_s),
                    env.dedup_key,
                    env.reply_to,
                    env.origin_node,
                    int(env.hop_ttl),
                    float(env.created_ts),
                    expires_at,
                ),
            )
            self._conn.commit()
            self.record_receipt(env.id, "queued", reason="", now=ts)
            if env.dedup_key:
                self._dedup_index[(env.sender, env.recipient, env.dedup_key)] = (env.id, ts)
            return (env.id, "queued", "", False)

    def pull(
        self,
        agent: str,
        limit: int = 20,
        priority: str | None = None,
        lease_s: float = DEFAULT_LEASE_S,
        now: float | None = None,
    ) -> list[dict[str, Any]]:
        """Atomically select and lease unleased messages for `agent`."""
        ts = time.time() if now is None else float(now)
        new_lease = ts + float(lease_s)
        with self._lock:
            self.sweep_expired(now=ts)
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                sql = """
                    SELECT id, sender, recipient, kind, body, ref, priority, ttl_s,
                           dedup_key, reply_to, origin_node, hop_ttl, created_ts, expires_at
                    FROM messages
                    WHERE (recipient = ? OR recipient = '@all')
                      AND expires_at > ?
                      AND lease_until <= ?
                """
                params: list[Any] = [agent, ts, ts]
                if priority:
                    sql += " AND priority = ?"
                    params.append(priority)
                sql += """
                    ORDER BY CASE WHEN priority = 'urgent' THEN 0 ELSE 1 END ASC,
                             created_ts ASC
                    LIMIT ?
                """
                params.append(int(limit))
                rows = self._conn.execute(sql, params).fetchall()
                if rows:
                    ids = [row["id"] for row in rows]
                    placeholders = ",".join("?" for _ in ids)
                    self._conn.execute(
                        f"UPDATE messages SET lease_until = ? WHERE id IN ({placeholders})",
                        [new_lease, *ids],
                    )
                self._conn.commit()
            except Exception:
                self._conn.rollback()
                raise

            out: list[dict[str, Any]] = []
            for row in rows:
                self.record_receipt(row["id"], "delivered", reason="", now=ts)
                item = dict(row)
                item["lease_until"] = new_lease
                out.append(item)
            return out

    def ack_read(self, msg_id: str, agent: str, now: float | None = None) -> bool:
        """Hard-delete a message on read acknowledgment and record a body-less receipt."""
        ts = time.time() if now is None else float(now)
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM messages WHERE id = ? AND recipient = ?",
                (msg_id, agent),
            )
            self._conn.commit()
            deleted = cur.rowcount > 0
            if deleted:
                self.record_receipt(msg_id, "read", reason="", now=ts)
            return deleted

    def register_agent(
        self,
        agent_id: str,
        callback_url: str = "",
        pid: int | None = None,
        task: str = "",
        ref: str = "",
        now: float | None = None,
    ) -> dict[str, Any]:
        validate_name(agent_id, "agent")
        _validate_callback_url(callback_url)
        if ref:
            validate_ref(ref)
        if pid is not None and (not isinstance(pid, int) or isinstance(pid, bool) or pid <= 0):
            raise ValidationError("pid must be a positive integer")
        if not isinstance(task, str) or len(task) > 256:
            raise ValidationError("task must be a string <= 256 chars")
        ts = time.time() if now is None else float(now)
        with self._lock:
            self._conn.execute(
                """
                INSERT INTO agents (agent_id, callback_url, pid, task, ref, last_seen, registered_ts)
                VALUES (?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(agent_id) DO UPDATE SET
                    callback_url = excluded.callback_url,
                    pid = excluded.pid,
                    task = excluded.task,
                    ref = excluded.ref,
                    last_seen = excluded.last_seen
                """,
                (agent_id, callback_url, pid, task, ref, ts, ts),
            )
            self._conn.commit()
            row = self._conn.execute(
                "SELECT * FROM agents WHERE agent_id = ?", (agent_id,)
            ).fetchone()
            return dict(row)

    def unregister_agent(self, agent_id: str) -> bool:
        validate_name(agent_id, "agent")
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM agents WHERE agent_id = ?", (agent_id,)
            )
            self._conn.commit()
            return cur.rowcount > 0

    def get_agent(self, agent_id: str) -> dict[str, Any] | None:
        with self._lock:
            row = self._conn.execute(
                "SELECT * FROM agents WHERE agent_id = ?", (agent_id,)
            ).fetchone()
            return dict(row) if row is not None else None

    def list_agents(self, exclude: str | None = None) -> list[dict[str, Any]]:
        with self._lock:
            if exclude:
                rows = self._conn.execute(
                    "SELECT * FROM agents WHERE agent_id != ? ORDER BY agent_id ASC",
                    (exclude,),
                ).fetchall()
            else:
                rows = self._conn.execute(
                    "SELECT * FROM agents ORDER BY agent_id ASC"
                ).fetchall()
            return [dict(row) for row in rows]

    def queue_depth(self, now: float | None = None) -> int:
        ts = time.time() if now is None else float(now)
        with self._lock:
            self.sweep_expired(now=ts)
            row = self._conn.execute(
                "SELECT COUNT(*) AS cnt FROM messages WHERE expires_at > ?", (ts,)
            ).fetchone()
            return int(row["cnt"])

    def _touch_agent(self, agent_id: str, ts: float) -> None:
        with self._lock:
            self._conn.execute(
                "UPDATE agents SET last_seen = ? WHERE agent_id = ?", (ts, agent_id)
            )
            self._conn.commit()

    def ping_agent(self, agent_id: str, timeout: float = 1.5) -> dict[str, Any]:
        """Perform a live handshake against an agent's callback URL or PID."""
        agent = self.get_agent(agent_id)
        if agent is None:
            return {"agent": agent_id, "online": False, "rtt_ms": None}

        callback_url = agent.get("callback_url") or ""
        pid = agent.get("pid")

        if callback_url:
            base = callback_url.rstrip("/")
            ping_url = base if base.endswith("/ping") else f"{base}/ping"
            nonce = secrets.token_hex(12)
            t0 = time.monotonic()
            online = self._probe_callback(ping_url, agent_id, nonce, timeout)
            if online:
                rtt_ms = round((time.monotonic() - t0) * 1000.0, 2)
                self._touch_agent(agent_id, time.time())
                return {"agent": agent_id, "online": True, "rtt_ms": rtt_ms}
            return {"agent": agent_id, "online": False, "rtt_ms": None}

        if pid is not None:
            t0 = time.monotonic()
            try:
                os.kill(int(pid), 0)
            except ProcessLookupError:
                return {"agent": agent_id, "online": False, "rtt_ms": None}
            except PermissionError:
                pass
            rtt_ms = round((time.monotonic() - t0) * 1000.0, 2)
            self._touch_agent(agent_id, time.time())
            return {"agent": agent_id, "online": True, "rtt_ms": rtt_ms}

        return {"agent": agent_id, "online": False, "rtt_ms": None}

    @staticmethod
    def _probe_callback(ping_url: str, agent_id: str, nonce: str, timeout: float) -> bool:
        body = json.dumps({"agent": agent_id, "nonce": nonce}).encode("utf-8")
        req = urllib.request.Request(
            ping_url,
            data=body,
            headers={"Content-Type": "application/json"},
            method="POST",
        )
        try:
            with _NO_REDIRECT_OPENER.open(req, timeout=timeout) as resp:
                return Store._verify_ping_response(resp.status, resp.read(), nonce)
        except urllib.error.HTTPError as exc:
            if exc.code != 405:
                return False
        except (urllib.error.URLError, OSError, TimeoutError, ValueError):
            return False

        sep = "&" if "?" in ping_url else "?"
        get_req = urllib.request.Request(
            f"{ping_url}{sep}nonce={urllib.parse.quote(nonce)}",
            method="GET",
        )
        try:
            with _NO_REDIRECT_OPENER.open(get_req, timeout=timeout) as resp:
                return Store._verify_ping_response(resp.status, resp.read(), nonce)
        except (urllib.error.URLError, urllib.error.HTTPError, OSError, TimeoutError, ValueError):
            return False

    @staticmethod
    def _verify_ping_response(status: int, raw: bytes, nonce: str) -> bool:
        if not (200 <= status < 300):
            return False
        if not raw.strip():
            return True
        try:
            data = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            return True
        if isinstance(data, dict):
            if data.get("ok") is False:
                return False
            if "nonce" in data and data["nonce"] != nonce:
                return False
        return True


class _JChatHTTPServer(ThreadingHTTPServer):
    daemon_threads = True
    allow_reuse_address = True

    def __init__(self, server_address: tuple[str, int], handler_cls: type[BaseHTTPRequestHandler], node: Node) -> None:
        self.node = node
        super().__init__(server_address, handler_cls)


class _NodeHandler(BaseHTTPRequestHandler):
    """HTTP JSON request handler for a jchat Node."""

    server: _JChatHTTPServer

    def log_message(self, format: str, *args: Any) -> None:
        return

    def _send_json(self, code: int, payload: dict[str, Any]) -> None:
        raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
        self.send_response(code)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(raw)))
        self.end_headers()
        self.wfile.write(raw)

    def _read_raw_body(self) -> bytes:
        cl_header = self.headers.get("Content-Length")
        if cl_header is None:
            return b""
        try:
            length = int(cl_header)
        except ValueError:
            raise ValidationError("invalid Content-Length") from None
        if length < 0:
            raise ValidationError("negative Content-Length")
        if length > self.server.node.max_request_bytes:
            raise ValidationError(
                f"payload_too_large: request {length} bytes exceeds {self.server.node.max_request_bytes}"
            )
        if length == 0:
            return b""
        data = self.rfile.read(length)
        if len(data) > self.server.node.max_request_bytes:
            raise ValidationError("payload_too_large")
        return data

    def _check_policy(self, raw_body: bytes, method: str = "", path: str = "") -> None:
        policy = self.server.node.net_policy
        if policy is not None:
            client_ip = self.client_address[0]
            try:
                policy.check_inbound(
                    client_ip, self.headers, raw_body, method=method, path=path
                )
            except TypeError:
                policy.check_inbound(client_ip, self.headers, raw_body)

    def _parse_json_object(self, raw_body: bytes) -> dict[str, Any]:
        if not raw_body:
            raise ValidationError("request body required")
        try:
            obj = json.loads(raw_body.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError) as exc:
            raise ValidationError(f"invalid json: {exc}") from None
        if not isinstance(obj, dict):
            raise ValidationError("JSON body must be an object")
        return obj

    def _handle_error(self, exc: Exception) -> None:
        if isinstance(exc, AuthError):
            self._send_json(403, {"error": "auth_error", "detail": str(exc)})
            return
        if isinstance(exc, ValidationError):
            msg = str(exc)
            code_name = "payload_too_large" if "payload_too_large" in msg else "validation_error"
            self._send_json(400, {"error": code_name, "detail": msg})
            return
        if isinstance(exc, (ValueError, TypeError)):
            self._send_json(400, {"error": "bad_request", "detail": str(exc)})
            return
        self._send_json(500, {"error": "internal_error", "detail": str(exc)})

    def do_GET(self) -> None:
        try:
            path = urllib.parse.urlsplit(self.path).path
            self._check_policy(b"", method="GET", path=path)
            if path == "/health":
                self._send_json(200, self.server.node.health())
                return
            if path == "/status":
                self._send_json(200, self.server.node.status())
                return
            if path.startswith("/receipt/"):
                msg_id = urllib.parse.unquote(path[len("/receipt/"):])
                if not msg_id:
                    self._send_json(404, {"error": "not_found"})
                    return
                rec = self.server.node.store.get_receipt(msg_id)
                if rec is None:
                    self._send_json(404, {"error": "not_found", "id": msg_id})
                    return
                self._send_json(200, rec)
                return
            self._send_json(404, {"error": "not_found"})
        except Exception as exc:
            self._handle_error(exc)

    def do_POST(self) -> None:
        try:
            path = urllib.parse.urlsplit(self.path).path
            raw_body = self._read_raw_body()
            self._check_policy(raw_body, method="POST", path=path)
            payload = self._parse_json_object(raw_body)
            node = self.server.node

            if path == "/register":
                self._send_json(200, node.handle_register(payload))
                return
            if path == "/ping":
                self._send_json(200, node.handle_ping(payload))
                return
            if path == "/send":
                self._send_json(200, node.handle_send(payload))
                return
            if path == "/ingest":
                self._send_json(200, node.handle_ingest(payload))
                return
            if path == "/pull":
                self._send_json(200, node.handle_pull(payload))
                return
            if path == "/ack":
                self._send_json(200, node.handle_ack(payload))
                return
            self._send_json(404, {"error": "not_found"})
        except Exception as exc:
            self._handle_error(exc)


class Node:
    """Decentralized jchat v0.2 HTTP node."""

    def __init__(
        self,
        db_path: str | Path | None = None,
        host: str = "127.0.0.1",
        port: int = DEFAULT_PORT,
        node_name: str = "local",
        netmode: str = "localhost",
        net_policy: Any = None,
        max_request_bytes: int = 16384,
    ) -> None:
        if netmode not in NETMODES:
            raise ValidationError(f"invalid netmode {netmode!r}; expected {NETMODES}")
        validate_name(node_name, "node_name")
        self.host = _validate_bind_host(host, netmode)
        if not isinstance(port, int) or isinstance(port, bool) or not (0 <= port <= 65535):
            raise ValidationError(f"invalid port: {port!r}")
        self.port = port
        self.node_name = node_name
        self.netmode = netmode
        if max_request_bytes <= 0:
            raise ValidationError("max_request_bytes must be positive")
        self.max_request_bytes = int(max_request_bytes)
        self.store = Store(db_path)

        if net_policy is None:
            self.net_policy = self._default_net_policy(self.host, node_name, netmode)
        else:
            self.net_policy = net_policy
            self.netmode = getattr(net_policy, "netmode", netmode)

        self._lock = threading.Lock()
        self._server: _JChatHTTPServer | None = None
        self._thread: threading.Thread | None = None

    @classmethod
    def from_env(
        cls,
        db_path: str | Path | None = None,
        port: int | None = None,
        max_request_bytes: int = 16384,
    ) -> Node:
        """Construct a Node configured from JCHAT_* environment variables."""
        from .net import NetPolicy

        policy = NetPolicy.from_env()
        resolved_port = (
            int(port) if port is not None else int(os.environ.get("JCHAT_PORT", str(DEFAULT_PORT)))
        )
        resolved_db = db_path if db_path is not None else os.environ.get("JCHAT_DB")
        return cls(
            db_path=resolved_db,
            host=policy.bind_host,
            port=resolved_port,
            node_name=policy.node,
            netmode=policy.netmode,
            net_policy=policy,
            max_request_bytes=max_request_bytes,
        )

    @staticmethod
    def _default_net_policy(host: str, node_name: str, netmode: str) -> Any:
        try:
            from .net import NetPolicy
        except ImportError:
            if netmode != "localhost":
                raise AuthError(f"netmode {netmode!r} requires jchat.net") from None
            return _LocalhostFallbackPolicy(node_name=node_name)
        if netmode == "localhost":
            return NetPolicy(netmode="localhost", bind_host=host, node=node_name)
        env = {**os.environ, "JCHAT_NETMODE": netmode, "JCHAT_BIND": host, "JCHAT_NODE": node_name}
        return NetPolicy.from_env(env)

    @property
    def url(self) -> str:
        host_fmt = f"[{self.host}]" if ":" in self.host else self.host
        return f"http://{host_fmt}:{self.port}"

    def _create_server(self) -> _JChatHTTPServer:
        family = socket.AF_INET6 if ":" in self.host else socket.AF_INET

        class _FamilyServer(_JChatHTTPServer):
            address_family = family

        srv = _FamilyServer((self.host, self.port), _NodeHandler, self)
        self.port = int(srv.server_address[1])
        return srv

    def start(self) -> Node:
        with self._lock:
            if self._server is not None:
                return self
            self._server = self._create_server()
            self._thread = threading.Thread(
                target=self._server.serve_forever,
                name=f"jchat-node-{self.node_name}",
                daemon=True,
            )
            self._thread.start()
            return self

    def serve_forever(self) -> None:
        with self._lock:
            if self._server is None:
                self._server = self._create_server()
            srv = self._server
            th = self._thread
        if th is not None:
            th.join()
        else:
            srv.serve_forever()

    def stop(self) -> None:
        with self._lock:
            srv = self._server
            th = self._thread
            self._server = None
            self._thread = None
        if srv is not None:
            srv.shutdown()
            srv.server_close()
        if th is not None and th.is_alive():
            th.join(timeout=2.0)
        self.store.close()

    def __enter__(self) -> Node:
        return self.start()

    def __exit__(self, *args: Any) -> None:
        self.stop()

    def health(self) -> dict[str, Any]:
        return {
            "ok": True,
            "version": VERSION,
            "node": self.node_name,
            "netmode": self.netmode,
        }

    def status(self) -> dict[str, Any]:
        depth = self.store.queue_depth()
        agents = self.store.list_agents()
        agent_statuses: list[dict[str, Any]] = []
        if len(agents) <= 1:
            probes = [self.store.ping_agent(ag["agent_id"]) for ag in agents]
        else:
            with ThreadPoolExecutor(max_workers=min(8, len(agents))) as pool:
                probes = list(pool.map(lambda ag: self.store.ping_agent(ag["agent_id"]), agents))
        for ag, probe in zip(agents, probes):
            agent_statuses.append(
                {
                    "agent": ag["agent_id"],
                    "online": probe["online"],
                    "rtt_ms": probe["rtt_ms"],
                    "task": ag["task"],
                    "ref": ag["ref"],
                    "last_seen": ag["last_seen"],
                    "registered_ts": ag["registered_ts"],
                }
            )
        return {
            "node": self.node_name,
            "netmode": self.netmode,
            "queue_depth": depth,
            "agents": agent_statuses,
        }

    def handle_register(self, payload: dict[str, Any]) -> dict[str, Any]:
        agent = validate_name(payload.get("agent", ""), "agent")
        if payload.get("unregister"):
            removed = self.store.unregister_agent(agent)
            return {"ok": True, "agent": agent, "online": False, "unregistered": removed}
        callback_url = str(payload.get("callback_url") or "")
        pid_raw = payload.get("pid")
        if isinstance(pid_raw, bool):
            raise ValidationError("pid must be an integer, not bool")
        pid = int(pid_raw) if pid_raw is not None else None
        task = str(payload.get("task") or "")
        ref = str(payload.get("ref") or "")
        self.store.register_agent(
            agent, callback_url=callback_url, pid=pid, task=task, ref=ref
        )
        probe = self.store.ping_agent(agent) if (callback_url or pid is not None) else {"online": False}
        return {"ok": True, "agent": agent, "online": bool(probe["online"])}

    def handle_ping(self, payload: dict[str, Any]) -> dict[str, Any]:
        agent = validate_name(payload.get("agent", ""), "agent")
        return self.store.ping_agent(agent)

    def handle_send(self, payload: dict[str, Any]) -> dict[str, Any]:
        require_online = bool(payload.get("require_online", False))
        raw = dict(payload)
        if not raw.get("origin_node"):
            raw["origin_node"] = self.node_name
        env = validate_envelope(raw)

        if "@" in env.recipient and not env.recipient.startswith("@"):
            target_agent, target_node = env.recipient.rsplit("@", 1)
            validate_name(target_agent, "recipient_agent")
            validate_name(target_node, "recipient_node")
            if target_node != self.node_name:
                return self._push_remote(target_node, env)
            env.recipient = target_agent

        if env.recipient == "@all":
            return self._fanout_all(env, require_online=require_online)

        if require_online:
            probe = self.store.ping_agent(env.recipient)
            if not probe["online"]:
                self.store.record_receipt(env.id, "failed", reason="agent_offline")
                return {"id": env.id, "status": "failed", "reason": "agent_offline"}

        msg_id, status, reason, _ = self.store.enqueue(env)
        return {"id": msg_id, "status": status, "reason": reason}

    def _push_remote(self, target_node: str, env: Envelope) -> dict[str, Any]:
        if self.net_policy is None:
            self.store.record_receipt(env.id, "failed", reason="node_out_of_mesh")
            return {"id": env.id, "status": "failed", "reason": "node_out_of_mesh"}
        try:
            res = self.net_policy.push_peer(target_node, env.to_dict())
        except AuthError as exc:
            msg = str(exc)
            reason = "node_out_of_mesh" if "node_out_of_mesh" in msg else "auth_error"
            self.store.record_receipt(env.id, "failed", reason=reason)
            return {"id": env.id, "status": "failed", "reason": reason}
        except DeliveryError as exc:
            msg = str(exc)
            reason = "node_out_of_mesh" if "node_out_of_mesh" in msg else "node_unreachable"
            self.store.record_receipt(env.id, "failed", reason=reason)
            return {"id": env.id, "status": "failed", "reason": reason}
        status = str((res or {}).get("status", "queued"))
        reason = str((res or {}).get("reason", ""))
        self.store.record_receipt(env.id, status, reason=reason)
        return {"id": env.id, "status": status, "reason": reason}

    def _fanout_all(self, env: Envelope, require_online: bool) -> dict[str, Any]:
        agents = self.store.list_agents(exclude=env.sender)
        if not agents:
            self.store.record_receipt(env.id, "failed", reason="no_recipients")
            return {"id": env.id, "status": "failed", "reason": "no_recipients", "recipients": []}

        recipients_out: list[dict[str, Any]] = []
        any_ok = False
        for ag in agents:
            aid = ag["agent_id"]
            if require_online:
                probe = self.store.ping_agent(aid)
                if not probe["online"]:
                    recipients_out.append(
                        {"agent": aid, "id": None, "status": "failed", "reason": "agent_offline"}
                    )
                    continue
            copy_env = Envelope(
                id=uuid.uuid4().hex,
                sender=env.sender,
                recipient=aid,
                kind=env.kind,
                body=env.body,
                ref=env.ref,
                priority=env.priority,
                ttl_s=env.ttl_s,
                dedup_key=env.dedup_key,
                reply_to=env.reply_to,
                origin_node=env.origin_node,
                hop_ttl=env.hop_ttl,
                created_ts=env.created_ts,
            )
            msg_id, status, reason, _ = self.store.enqueue(copy_env)
            if status != "failed":
                any_ok = True
            recipients_out.append(
                {"agent": aid, "id": msg_id, "status": status, "reason": reason}
            )

        overall_status = "queued" if any_ok else "failed"
        overall_reason = "" if any_ok else "agent_offline"
        self.store.record_receipt(env.id, overall_status, reason=overall_reason)
        return {
            "id": env.id,
            "status": overall_status,
            "reason": overall_reason,
            "recipients": recipients_out,
        }

    def handle_ingest(self, payload: dict[str, Any]) -> dict[str, Any]:
        env = validate_envelope(payload)
        if env.hop_ttl < 0 or env.hop_ttl > MAX_HOP_TTL:
            raise ValidationError("hop_ttl exhausted or invalid")
        env.hop_ttl = 0  # ingested envelopes stay local; never forward again

        if "@" in env.recipient and not env.recipient.startswith("@"):
            target_agent, target_node = env.recipient.rsplit("@", 1)
            validate_name(target_agent, "recipient_agent")
            validate_name(target_node, "recipient_node")
            if target_node != self.node_name:
                raise ValidationError(f"ingest target node {target_node!r} != {self.node_name!r}")
            env.recipient = target_agent

        if env.recipient == "@all":
            res = self._fanout_all(env, require_online=False)
            return {"id": res["id"], "status": res["status"]}

        msg_id, status, _, _ = self.store.enqueue(env)
        return {"id": msg_id, "status": status}

    def handle_pull(self, payload: dict[str, Any]) -> dict[str, Any]:
        agent = validate_name(payload.get("agent", ""), "agent")
        limit_raw = payload.get("limit")
        limit = 20 if limit_raw is None else int(limit_raw)
        if limit < 1 or limit > 1000:
            raise ValidationError("limit must be between 1 and 1000")
        priority = payload.get("priority")
        if priority is not None and priority != "":
            if priority not in PRIORITIES:
                raise ValidationError(f"invalid priority {priority!r}; expected {PRIORITIES}")
        else:
            priority = None
        lease_raw = payload.get("lease_s")
        lease_s = float(DEFAULT_LEASE_S) if lease_raw is None else float(lease_raw)
        if lease_s <= 0 or lease_s > 86400:
            raise ValidationError("lease_s must be > 0 and <= 86400")
        msgs = self.store.pull(agent, limit=limit, priority=priority, lease_s=lease_s)
        return {"messages": msgs}

    def handle_ack(self, payload: dict[str, Any]) -> dict[str, Any]:
        msg_id = str(payload.get("id") or "")
        if not msg_id:
            raise ValidationError("id is required")
        agent = validate_name(payload.get("agent", ""), "agent")
        status = str(payload.get("status") or "read")
        if status != "read":
            raise ValidationError(f"unsupported ack status {status!r}")
        deleted = self.store.ack_read(msg_id, agent)
        return {"id": msg_id, "status": "read", "deleted": deleted}
