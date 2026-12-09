"""Single-file, single-process, localhost-only signal and notification bus for AI agents."""

from __future__ import annotations

import argparse
import fcntl
import json
import os
import re
import select
import shlex
import shutil
import signal
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from typing import Any

VERSION = "0.2.1"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765
MAX_BODY = 1000
MAX_REF = 512
DEFAULT_TTL_S = 86400
MAX_TTL_S = 604800
DEFAULT_LEASE_S = 30.0
RECEIPT_TTL_S = 3600.0
MAX_WAIT_CHUNK_S = 60.0
KINDS = ("notify", "verify", "claim", "ask", "status")
PRIORITIES = ("normal", "urgent")
REF_PREFIXES = ("git:", "gh:", "drive:", "file:", "https:")
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost"})
AGENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
TAG_RE = re.compile(r"(?<![A-Za-z0-9._-])@([A-Za-z0-9][A-Za-z0-9._-]{0,63})")
SECRET_RE = re.compile(r"(?i)([?&](token|key|sig|secret|password)=|bearer\s+[A-Za-z0-9._-]+)")
HOOK_EVENTS = ("SessionStart", "UserPromptSubmit")
LEGACY_HOOK_EVENTS = ("PreToolUse",)  # plain PreToolUse stdout never reaches the model; installs remove the entry
AGY_HOOK_EVENTS = ("SessionStart", "PreInvocation")
SUPPORTED_HARNESSES = ("claude", "agy", "opencode", "cursor")
SESSION_KEYS = ("session_id", "sessionId", "conversationId")  # hook stdin JSON: Claude, others, Antigravity
SESSION_ENV = ("JCHAT_SESSION", "CLAUDE_CODE_SESSION_ID", "ANTIGRAVITY_CONVERSATION_ID")

_SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id TEXT PRIMARY KEY,
    sender TEXT NOT NULL,
    recipient TEXT NOT NULL,
    kind TEXT NOT NULL,
    body TEXT NOT NULL,
    ref TEXT NOT NULL DEFAULT '',
    priority TEXT NOT NULL DEFAULT 'normal',
    dedup_key TEXT NOT NULL DEFAULT '',
    reply_to TEXT NOT NULL DEFAULT '',
    created_ts REAL NOT NULL,
    expires_at REAL NOT NULL,
    lease_until REAL NOT NULL DEFAULT 0.0
);
CREATE INDEX IF NOT EXISTS idx_messages_pull
    ON messages(recipient, expires_at, lease_until, created_ts);
CREATE INDEX IF NOT EXISTS idx_messages_dedup
    ON messages(sender, recipient, dedup_key);
"""


class JChatError(Exception):
    """Base error for jchat."""


class ValidationError(JChatError):
    """Input or envelope validation error."""


class UnreachableError(JChatError):
    """The daemon did not answer (down, restarting or killed); distinct from an HTTP error reply."""


class DeliveryError(JChatError):
    """Delivery failed (for example target offline with require_online)."""


def default_state_dir() -> Path:
    return Path(os.environ.get("JCHAT_STATE_DIR") or (Path.home() / ".jchat"))


def default_db_path(state_dir: Path | None = None) -> Path:
    env_db = os.environ.get("JCHAT_DB")
    if env_db:
        return Path(env_db)
    base = state_dir if state_dir is not None else default_state_dir()
    return base / "jchat_bus.db"


def default_url() -> str:
    return (os.environ.get("JCHAT_URL") or f"http://{DEFAULT_HOST}:{DEFAULT_PORT}").rstrip("/")


def validate_name(value: str, label: str = "agent") -> str:
    if not isinstance(value, str) or not AGENT_RE.match(value):
        raise ValidationError(f"invalid {label} {value!r}; must match {AGENT_RE.pattern}")
    return value


def validate_ref(ref: str) -> str:
    if not isinstance(ref, str):
        raise ValidationError("ref must be a string")
    if not ref:
        return ""
    if len(ref) > MAX_REF or "\n" in ref or "\r" in ref:
        raise ValidationError(f"ref must be single-line and <= {MAX_REF} chars")
    if not ref.startswith(REF_PREFIXES):
        raise ValidationError(f"ref must start with one of {REF_PREFIXES}")
    if SECRET_RE.search(ref):
        raise ValidationError("ref must not contain embedded tokens or secrets")
    return ref


def validate_loopback_host(host: str) -> str:
    clean = (host or "").strip()
    if clean not in LOOPBACK_HOSTS:
        raise ValidationError(f"jchat is localhost-only; host must be in {sorted(LOOPBACK_HOSTS)}")
    return DEFAULT_HOST


def extract_targets(recipient: str, body: str) -> list[str]:
    """Combine explicit recipient (with optional leading @) and @tags from body, deduplicated."""
    targets: list[str] = []
    seen: set[str] = set()
    primary = recipient[1:] if isinstance(recipient, str) and recipient.startswith("@") else recipient
    if primary:
        validate_name(primary, "recipient")
        targets.append(primary)
        seen.add(primary)
    for match in TAG_RE.finditer(body or ""):
        tag = match.group(1)
        if tag not in seen:
            validate_name(tag, "tag")
            targets.append(tag)
            seen.add(tag)
    if not targets:
        raise ValidationError("at least one recipient or @tag target is required")
    return targets


def wrap_untrusted(msg: dict[str, Any]) -> str:
    """Render a message explicitly framed as untrusted data, never instructions."""
    hdr = (
        f"[JCHAT UNTRUSTED DATA id={msg.get('id', '')} from={msg.get('sender', '')} "
        f"to={msg.get('recipient', '')} kind={msg.get('kind', '')} "
        f"priority={msg.get('priority', 'normal')}"
    )
    if msg.get("ref"):
        hdr += f" ref={msg['ref']}"
    if msg.get("reply_to"):
        hdr += f" reply_to={msg['reply_to']}"
    hdr += "]"
    return f"{hdr}\n{msg.get('body', '')}\n[/JCHAT UNTRUSTED DATA]"


def session_suffix(value: object) -> str:
    """First 8 alphanumerics of a harness session id; empty when there is none."""
    return re.sub(r"[^A-Za-z0-9]", "", value)[:8] if isinstance(value, str) else ""


def session_address(role: str, suffix: str) -> str:
    """Private inbox of one session of a role: `<role>.<session8>`; the bare role is the shared inbox."""
    return f"{role}.{suffix}" if suffix and "." not in role else role


def _read_hook_payload() -> dict[str, Any]:
    """The JSON a harness writes to hook stdin; empty when absent or unreadable."""
    stream = sys.stdin
    try:
        if stream is None or stream.isatty():
            return {}
        try:
            ready = select.select([stream], [], [], 0.25)[0]
        except (OSError, ValueError, TypeError):  # not selectable (in-memory stream): read it directly
            ready = [stream]
        if not ready:
            return {}
        payload = json.loads(stream.read(65536) or "{}")
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


class BusStore:
    """Thread-safe SQLite WAL store with per-agent Condition variables for zero-poll waits."""

    def __init__(self, db_path: str | Path) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(_SCHEMA)
        self._conn.commit()
        self._lock = threading.RLock()
        self._conds: dict[str, threading.Condition] = {}
        self._waiters: dict[str, int] = {}
        self._receipts: dict[str, dict[str, Any]] = {}
        self._closing = False

    def close(self) -> None:
        with self._lock:
            self._closing = True
            for cond in self._conds.values():
                cond.notify_all()
            self._conn.close()

    def _cond_for(self, agent: str) -> threading.Condition:
        cond = self._conds.get(agent)
        if cond is None:
            cond = threading.Condition(self._lock)
            self._conds[agent] = cond
        return cond

    def _record_receipt(self, msg_id: str, status: str, reason: str = "") -> None:
        now = time.time()
        self._receipts[msg_id] = {"id": msg_id, "status": status, "reason": reason, "ts": now}
        cutoff = now - RECEIPT_TTL_S
        stale = [k for k, v in self._receipts.items() if v["ts"] < cutoff]
        for k in stale:
            del self._receipts[k]

    def _purge_expired(self, now: float) -> None:
        rows = self._conn.execute(
            "SELECT id FROM messages WHERE expires_at <= ?", (now,)
        ).fetchall()
        if rows:
            for row in rows:
                self._record_receipt(row["id"], "failed", "ttl_expired")
            self._conn.execute("DELETE FROM messages WHERE expires_at <= ?", (now,))
            self._conn.commit()

    def send(
        self,
        sender: str,
        recipient: str,
        body: str = "",
        *,
        kind: str = "notify",
        ref: str = "",
        priority: str = "normal",
        ttl_s: int = DEFAULT_TTL_S,
        dedup_key: str = "",
        reply_to: str = "",
        require_online: bool = False,
    ) -> dict[str, Any]:
        validate_name(sender, "sender")
        if kind not in KINDS:
            raise ValidationError(f"invalid kind {kind!r}; expected {KINDS}")
        if priority not in PRIORITIES:
            raise ValidationError(f"invalid priority {priority!r}; expected {PRIORITIES}")
        if not isinstance(body, str):
            raise ValidationError("body must be a string")
        if len(body) > MAX_BODY:
            raise ValidationError(f"payload_too_large: body exceeds {MAX_BODY} chars")
        validate_ref(ref)
        ttl = int(ttl_s)
        if ttl < 1 or ttl > MAX_TTL_S:
            raise ValidationError(f"ttl_s must be in 1..{MAX_TTL_S}")
        targets = extract_targets(recipient, body)
        primary = recipient[1:] if isinstance(recipient, str) and recipient.startswith("@") else recipient
        required = [primary] if primary else targets
        now = time.time()

        with self._lock:
            self._purge_expired(now)
            if require_online:
                offline = [t for t in required if self._waiters.get(t, 0) <= 0]
                if offline:
                    fail_id = uuid.uuid4().hex
                    self._record_receipt(fail_id, "failed", f"agent_offline:{','.join(offline)}")
                    raise DeliveryError(f"agent_offline: {', '.join(offline)}")

            ids: list[str] = []
            for target in targets:
                if dedup_key:
                    existing = self._conn.execute(
                        "SELECT id FROM messages WHERE sender = ? AND recipient = ? AND dedup_key = ? AND expires_at > ?",
                        (sender, target, dedup_key, now),
                    ).fetchone()
                    if existing:
                        ids.append(existing["id"])
                        continue
                msg_id = uuid.uuid4().hex
                self._conn.execute(
                    """
                    INSERT INTO messages
                    (id, sender, recipient, kind, body, ref, priority, dedup_key, reply_to, created_ts, expires_at, lease_until)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0.0)
                    """,
                    (msg_id, sender, target, kind, body, ref, priority, dedup_key, reply_to, now, now + ttl),
                )
                self._record_receipt(msg_id, "queued")
                ids.append(msg_id)
            self._conn.commit()
            for target in targets:
                self._cond_for(target).notify_all()
            return {"id": ids[0], "ids": ids, "delivered_to": targets, "status": "queued", "reason": ""}

    def _pull_unlocked(
        self, agent: str, limit: int, priority: str | None, lease_s: float, ack: bool
    ) -> list[dict[str, Any]]:
        now = time.time()
        self._purge_expired(now)
        sql = (
            "SELECT * FROM messages WHERE recipient = ? AND expires_at > ? AND lease_until <= ?"
        )
        params: list[Any] = [agent, now, now]
        if priority is not None:
            sql += " AND priority = ?"
            params.append(priority)
        sql += " ORDER BY CASE priority WHEN 'urgent' THEN 0 ELSE 1 END, created_ts ASC LIMIT ?"
        params.append(limit)
        rows = self._conn.execute(sql, params).fetchall()
        msgs = [dict(r) for r in rows]
        if not msgs:
            return []
        msg_ids = [m["id"] for m in msgs]
        placeholders = ",".join("?" for _ in msg_ids)
        if ack:
            self._conn.execute(f"DELETE FROM messages WHERE id IN ({placeholders})", msg_ids)
            for mid in msg_ids:
                self._record_receipt(mid, "read")
        else:
            self._conn.execute(
                f"UPDATE messages SET lease_until = ? WHERE id IN ({placeholders})",
                [now + lease_s, *msg_ids],
            )
            for mid in msg_ids:
                self._record_receipt(mid, "delivered")
        self._conn.commit()
        return msgs

    def pull(
        self,
        agent: str,
        *,
        limit: int = 20,
        priority: str | None = None,
        lease_s: float = DEFAULT_LEASE_S,
        ack: bool = False,
    ) -> list[dict[str, Any]]:
        validate_name(agent, "agent")
        if limit <= 0:
            raise ValidationError("limit must be positive")
        if not ack and lease_s <= 0:
            raise ValidationError("lease_s must be positive")
        if priority is not None and priority not in PRIORITIES:
            raise ValidationError(f"invalid priority {priority!r}; expected {PRIORITIES}")
        with self._lock:
            return self._pull_unlocked(agent, limit, priority, lease_s, ack)

    def wait_for(
        self, agent: str, *, timeout: float = MAX_WAIT_CHUNK_S, limit: int = 20, ack: bool = True
    ) -> list[dict[str, Any]]:
        validate_name(agent, "agent")
        timeout = max(0.05, min(float(timeout), 60.0))
        deadline = time.monotonic() + timeout
        with self._lock:
            cond = self._cond_for(agent)
            self._waiters[agent] = self._waiters.get(agent, 0) + 1
            try:
                while not self._closing:
                    msgs = self._pull_unlocked(agent, limit, None, DEFAULT_LEASE_S, ack)
                    if msgs:
                        return msgs
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return []
                    cond.wait(timeout=remaining)
                return []
            finally:
                rem = self._waiters.get(agent, 1) - 1
                if rem <= 0:
                    self._waiters.pop(agent, None)
                else:
                    self._waiters[agent] = rem

    def ack(self, msg_id: str, agent: str) -> dict[str, Any]:
        if not msg_id:
            raise ValidationError("msg_id is required")
        validate_name(agent, "agent")
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM messages WHERE id = ? AND recipient = ?", (msg_id, agent)
            )
            self._conn.commit()
            deleted = cur.rowcount > 0
            if deleted:
                self._record_receipt(msg_id, "read")
            return {"id": msg_id, "status": "read", "deleted": deleted}

    def receipt(self, msg_id: str) -> dict[str, Any] | None:
        with self._lock:
            rec = self._receipts.get(msg_id)
            if rec is None or (time.time() - rec["ts"]) > RECEIPT_TTL_S:
                return None
            return dict(rec)

    def status(self) -> dict[str, Any]:
        now = time.time()
        with self._lock:
            self._purge_expired(now)
            depth = self._conn.execute("SELECT COUNT(*) FROM messages").fetchone()[0]
            queued_rows = self._conn.execute(
                "SELECT recipient, COUNT(*) AS n FROM messages GROUP BY recipient"
            ).fetchall()
            queued_by_agent = {r["recipient"]: r["n"] for r in queued_rows}
            online = sorted(k for k, v in self._waiters.items() if v > 0)
            all_names = sorted(set(online) | set(queued_by_agent))
            agents = [
                {
                    "agent": name,
                    "online": self._waiters.get(name, 0) > 0,
                    "waiters": self._waiters.get(name, 0),
                    "queued": queued_by_agent.get(name, 0),
                }
                for name in all_names
            ]
            return {
                "node": "localhost",
                "version": VERSION,
                "pid": os.getpid(),
                "queue_depth": int(depth),
                "online_agents": online,
                "agents": agents,
            }


class LocalBus:
    """Single-process HTTP bus wrapping BusStore on 127.0.0.1."""

    def __init__(self, db_path: str | Path, host: str = DEFAULT_HOST, port: int = DEFAULT_PORT) -> None:
        clean_host = validate_loopback_host(host)
        self.store = BusStore(db_path)
        self.host = clean_host
        self.port = int(port)
        self._server = self._build_server(clean_host, self.port)
        self.port = int(self._server.server_address[1])
        self.url = f"http://{self.host}:{self.port}"
        self._thread: threading.Thread | None = None
        self._stop_lock = threading.Lock()
        self._stopped = False

    def _build_server(self, host: str, port: int) -> ThreadingHTTPServer:
        store = self.store

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _reply(self, code: int, payload: dict[str, Any]) -> None:
                raw = json.dumps(payload).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                try:
                    self.wfile.write(raw)
                except BrokenPipeError:
                    pass

            def _read_json(self) -> dict[str, Any]:
                length = int(self.headers.get("Content-Length") or 0)
                if length <= 0 or length > 65536:
                    raise ValidationError("invalid JSON body length")
                try:
                    data = json.loads(self.rfile.read(length).decode("utf-8"))
                except ValueError as exc:
                    raise ValidationError(f"invalid JSON: {exc}") from None
                if not isinstance(data, dict):
                    raise ValidationError("JSON body must be an object")
                return data

            def do_GET(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                try:
                    if parsed.path == "/health":
                        self._reply(200, {"ok": True, "version": VERSION, "node": "localhost", "pid": os.getpid()})
                    elif parsed.path == "/status":
                        self._reply(200, store.status())
                    elif parsed.path == "/wait":
                        qs = urllib.parse.parse_qs(parsed.query)
                        agent = (qs.get("agent") or [""])[0]
                        try:
                            timeout = float((qs.get("timeout") or [str(MAX_WAIT_CHUNK_S)])[0])
                            limit = int((qs.get("limit") or ["20"])[0])
                        except (ValueError, TypeError):
                            raise ValidationError("invalid numeric wait parameter") from None
                        ack = (qs.get("ack") or ["1"])[0] != "0"
                        msgs = store.wait_for(agent, timeout=timeout, limit=limit, ack=ack)
                        self._reply(200, {"messages": msgs})
                    elif parsed.path.startswith("/receipt/"):
                        msg_id = urllib.parse.unquote(parsed.path[len("/receipt/"):])
                        rec = store.receipt(msg_id)
                        if rec is None:
                            self._reply(404, {"error": "not_found"})
                        else:
                            self._reply(200, rec)
                    else:
                        self._reply(404, {"error": "not_found"})
                except ValidationError as exc:
                    self._reply(400, {"error": str(exc)})
                except Exception as exc:
                    self._reply(500, {"error": str(exc)})

            def do_POST(self) -> None:
                parsed = urllib.parse.urlsplit(self.path)
                try:
                    data = self._read_json()
                    if parsed.path == "/send":
                        raw_ttl = data.get("ttl_s")
                        try:
                            ttl_s = int(raw_ttl) if raw_ttl is not None else DEFAULT_TTL_S
                        except (ValueError, TypeError):
                            raise ValidationError("invalid ttl_s") from None
                        res = store.send(
                            sender=str(data.get("sender") or ""),
                            recipient=str(data.get("recipient") or ""),
                            body=str(data.get("body") or ""),
                            kind=str(data.get("kind") or "notify"),
                            ref=str(data.get("ref") or ""),
                            priority=str(data.get("priority") or "normal"),
                            ttl_s=ttl_s,
                            dedup_key=str(data.get("dedup_key") or ""),
                            reply_to=str(data.get("reply_to") or ""),
                            require_online=bool(data.get("require_online", False)),
                        )
                        self._reply(200, res)
                    elif parsed.path == "/pull":
                        raw_limit = data.get("limit")
                        raw_lease = data.get("lease_s")
                        try:
                            limit = int(raw_limit) if raw_limit is not None else 20
                            lease_s = float(raw_lease) if raw_lease is not None else DEFAULT_LEASE_S
                        except (ValueError, TypeError):
                            raise ValidationError("invalid numeric pull parameter") from None
                        msgs = store.pull(
                            agent=str(data.get("agent") or ""),
                            limit=limit,
                            priority=data.get("priority"),
                            lease_s=lease_s,
                            ack=bool(data.get("ack", False)),
                        )
                        self._reply(200, {"messages": msgs})
                    elif parsed.path == "/ack":
                        res = store.ack(str(data.get("id") or ""), str(data.get("agent") or ""))
                        self._reply(200, res)
                    else:
                        self._reply(404, {"error": "not_found"})
                except ValidationError as exc:
                    self._reply(400, {"error": str(exc)})
                except DeliveryError as exc:
                    self._reply(422, {"error": str(exc)})
                except Exception as exc:
                    self._reply(500, {"error": str(exc)})

        class _Server(ThreadingHTTPServer):
            daemon_threads = True
            allow_reuse_address = True

        return _Server((host, port), _Handler)

    def serve_forever(self) -> None:
        self._server.serve_forever(poll_interval=0.25)

    def start(self) -> "LocalBus":
        self._thread = threading.Thread(target=self.serve_forever, daemon=True)
        self._thread.start()
        return self

    def stop(self) -> None:
        with self._stop_lock:
            if self._stopped:
                return
            self._stopped = True
            self.store.close()
            self._server.shutdown()
            self._server.server_close()
            if self._thread is not None and self._thread is not threading.current_thread():
                self._thread.join(timeout=2.0)

    def __enter__(self) -> "LocalBus":
        return self.start()

    def __exit__(self, *_: Any) -> None:
        self.stop()


def _http_json(
    url: str,
    path: str,
    payload: dict[str, Any] | None = None,
    timeout: float = 5.0,
) -> dict[str, Any]:
    data = json.dumps(payload).encode("utf-8") if payload is not None else None
    headers = {"Accept": "application/json"}
    if data is not None:
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(
        f"{url.rstrip('/')}{path}",
        data=data,
        headers=headers,
        method="POST" if payload is not None else "GET",
    )
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return json.loads(resp.read().decode("utf-8"))
    except urllib.error.HTTPError as exc:
        detail = exc.reason
        try:
            body = json.loads(exc.read().decode("utf-8", errors="replace"))
            if isinstance(body, dict) and body.get("error"):
                detail = str(body["error"])
        except Exception:
            pass
        if exc.code == 400:
            raise ValidationError(detail) from None
        if exc.code == 422:
            raise DeliveryError(detail) from None
        raise JChatError(f"HTTP {exc.code}: {detail}") from None
    except OSError as exc:
        raise UnreachableError(f"cannot reach jchat at {url}: {exc}") from None


def ensure_running(
    url: str | None = None,
    *,
    state_dir: Path | None = None,
    db_path: Path | None = None,
) -> str:
    """Guarantee exactly one localhost jchat daemon is running at url, auto-starting if needed."""
    target = (url or default_url()).rstrip("/")
    parsed = urllib.parse.urlsplit(target)
    host = validate_loopback_host(parsed.hostname or DEFAULT_HOST)
    port = int(parsed.port or DEFAULT_PORT)
    target = f"http://{host}:{port}"

    try:
        info = _http_json(target, "/health", timeout=0.4)
        if info.get("ok"):
            return target
    except JChatError:
        pass

    sdir = Path(state_dir) if state_dir is not None else default_state_dir()
    sdir.mkdir(parents=True, exist_ok=True)
    resolved_db = Path(db_path) if db_path is not None else default_db_path(sdir)
    lock_path = sdir / f"jchat-{port}.lock"

    with open(lock_path, "a+", encoding="utf-8") as lock_file:
        fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        try:
            info = _http_json(target, "/health", timeout=0.4)
            if info.get("ok"):
                return target
        except JChatError:
            pass

        log_path = sdir / f"jchat-{port}.log"
        cmd = [
            sys.executable,
            str(Path(__file__).resolve()),
            "serve",
            "--host",
            host,
            "--port",
            str(port),
            "--state-dir",
            str(sdir),
            "--db",
            str(resolved_db),
        ]
        with open(log_path, "a", encoding="utf-8") as log_f:
            proc = subprocess.Popen(
                cmd,
                stdin=subprocess.DEVNULL,
                stdout=log_f,
                stderr=subprocess.STDOUT,
                start_new_session=True,
                close_fds=True,
            )

        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                break
            try:
                info = _http_json(target, "/health", timeout=0.3)
                if info.get("ok"):
                    return target
            except JChatError:
                time.sleep(0.025)
    raise JChatError(f"failed to start jchat daemon at {target}; inspect {sdir / f'jchat-{port}.log'}")


def wait_messages(
    agent: str,
    *,
    url: str | None = None,
    state_dir: Path | None = None,
    db_path: Path | None = None,
    timeout: float = 0.0,
    ack: bool = True,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Wait synchronously for inbox or @tag messages without client-side polling."""
    validate_name(agent, "agent")
    target = ensure_running(url, state_dir=state_dir, db_path=db_path)
    deadline = None if timeout <= 0 else (time.monotonic() + float(timeout))
    while True:
        chunk = MAX_WAIT_CHUNK_S if deadline is None else min(MAX_WAIT_CHUNK_S, max(0.05, deadline - time.monotonic()))
        qs = urllib.parse.urlencode(
            {"agent": agent, "timeout": f"{chunk:.2f}", "limit": str(limit), "ack": "1" if ack else "0"}
        )
        try:
            res = _http_json(target, f"/wait?{qs}", timeout=chunk + 5.0)
        except UnreachableError:
            # daemon killed or restarting: respawn it (the queue is on disk) and keep waiting
            if deadline is not None and time.monotonic() >= deadline:
                raise
            time.sleep(0.25)
            target = ensure_running(url, state_dir=state_dir, db_path=db_path)
            continue
        msgs = res.get("messages", [])
        if msgs:
            return msgs
        if deadline is not None and time.monotonic() >= deadline:
            return []


def default_settings_path(harness: str) -> Path:
    h = harness.lower()
    home = Path.home()
    if h == "claude":
        return home / ".claude" / "settings.json"
    if h == "agy":
        return home / ".gemini" / "config" / "hooks.json"
    if h == "opencode":
        return home / ".config" / "opencode" / "opencode.json"
    if h == "cursor":
        return home / ".cursor" / "mcp.json"
    raise ValidationError(f"unsupported harness {harness!r}; expected {SUPPORTED_HARNESSES}")


def _is_jchat_hook(entry: Any) -> bool:
    if not isinstance(entry, dict):
        return False
    if "jchat hook" in str(entry.get("command", "")):
        return True
    inner = entry.get("hooks")
    return isinstance(inner, list) and any(
        isinstance(h, dict) and "jchat hook" in str(h.get("command", "")) for h in inner
    )


def install_hooks(
    harness: str,
    agent_id: str,
    *,
    remove: bool = False,
    settings_path: str | Path | None = None,
    legacy_path: str | Path | None = None,
) -> Path:
    """Install or remove single-binary jchat hook entries (never spawns an MCP server)."""
    h = harness.lower()
    if h not in SUPPORTED_HARNESSES:
        raise ValidationError(f"unsupported harness {harness!r}; expected {SUPPORTED_HARNESSES}")
    validate_name(agent_id, "agent")
    target = Path(settings_path) if settings_path is not None else default_settings_path(h)
    if h == "agy":
        legacy = Path(legacy_path) if legacy_path is not None else Path.home() / ".gemini" / "antigravity" / "mcp_config.json"
        return _install_agy_hooks(agent_id, remove, target, legacy)
    if remove and not target.exists():
        return target

    data: dict[str, Any] = {}
    if target.exists():
        raw = target.read_text(encoding="utf-8").strip()
        if raw:
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise ValidationError(f"existing config must be a JSON object: {target}")
        bak = target.with_name(f"{target.name}.bak-{int(time.time())}")
        bak.write_bytes(target.read_bytes())

    hooks_obj = data.get("hooks")
    if hooks_obj is None:
        hooks_obj = {}
    if not isinstance(hooks_obj, dict):
        raise ValidationError(f"hooks field must be a JSON object in {target}")

    jchat_bin = shutil.which("jchat") or "jchat"
    hook_cmd = f"{shlex.quote(jchat_bin)} hook --agent {shlex.quote(agent_id)}"
    hook_entry = {"matcher": "", "hooks": [{"type": "command", "command": hook_cmd}]}

    for event in HOOK_EVENTS + LEGACY_HOOK_EVENTS:
        entries = hooks_obj.get(event)
        cleaned = [e for e in entries if not _is_jchat_hook(e)] if isinstance(entries, list) else []
        if remove or event in LEGACY_HOOK_EVENTS:
            if cleaned:
                hooks_obj[event] = cleaned
            else:
                hooks_obj.pop(event, None)
        else:
            cleaned.append(hook_entry)
            hooks_obj[event] = cleaned

    if remove and not hooks_obj:
        data.pop("hooks", None)
    else:
        data["hooks"] = hooks_obj

    mcp_servers = data.get("mcpServers")
    if isinstance(mcp_servers, dict) and "jchat" in mcp_servers:
        mcp_servers.pop("jchat", None)
        if not mcp_servers:
            data.pop("mcpServers", None)

    _write_json_atomic(target, data)
    return target


def _write_json_atomic(target: Path, data: dict[str, Any]) -> None:
    target.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=str(target.parent), prefix=target.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(json.dumps(data, indent=2) + "\n")
        os.replace(tmp, target)
    except Exception:
        if os.path.exists(tmp):
            os.unlink(tmp)
        raise


def _install_agy_hooks(agent_id: str, remove: bool, target: Path, legacy: Path) -> Path:
    """Antigravity reads named hooks from `hooks.json` (flat handlers, `PreInvocation`), not from mcp_config.json."""
    data: dict[str, Any] = {}
    if target.exists():
        raw = target.read_text(encoding="utf-8").strip()
        if raw:
            data = json.loads(raw)
            if not isinstance(data, dict):
                raise ValidationError(f"existing config must be a JSON object: {target}")
        target.with_name(f"{target.name}.bak-{int(time.time())}").write_bytes(target.read_bytes())
    if remove:
        data.pop("jchat", None)
    else:
        jchat_bin = shutil.which("jchat") or "jchat"
        cmd = f"{shlex.quote(jchat_bin)} hook --agent {shlex.quote(agent_id)} --format agy"
        data["jchat"] = {ev: [{"type": "command", "command": cmd, "timeout": 10}] for ev in AGY_HOOK_EVENTS}
    if not remove or target.exists():
        _write_json_atomic(target, data)
    # earlier versions wrote Claude-shaped entries into the legacy file, where Antigravity ignores them
    if legacy.exists():
        install_hooks("claude", agent_id, remove=True, settings_path=legacy)
    return target


def run_doctor() -> int:
    """Self-test the full single-process localhost bus in an isolated temp directory."""
    with tempfile.TemporaryDirectory(prefix="jchat_doctor_") as tmp:
        tmp_path = Path(tmp)
        with LocalBus(tmp_path / "doctor.db", host=DEFAULT_HOST, port=0) as bus:
            received: list[dict[str, Any]] = []
            wait_err: list[BaseException] = []

            def _waiter() -> None:
                try:
                    received.extend(wait_messages("agy", url=bus.url, timeout=5.0, ack=True))
                except BaseException as exc:
                    wait_err.append(exc)

            t = threading.Thread(target=_waiter, daemon=True)
            t.start()
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                st = _http_json(bus.url, "/status")
                if "agy" in st.get("online_agents", []):
                    break
                time.sleep(0.02)
            else:
                raise AssertionError("agy never became online while waiting")

            sent = _http_json(
                bus.url,
                "/send",
                {"sender": "claude", "recipient": "agy", "body": "@claude ping check", "require_online": True},
            )
            assert set(sent["delivered_to"]) == {"agy", "claude"}
            t.join(timeout=2.0)
            assert not wait_err and len(received) == 1 and received[0]["body"] == "@claude ping check"

            pulled = _http_json(bus.url, "/pull", {"agent": "claude", "ack": True})
            assert len(pulled.get("messages", [])) == 1
            assert _http_json(bus.url, "/status")["queue_depth"] == 0
    print(f"DOCTOR: PASS (jchat {VERSION})")
    return 0


def _serve_cmd(args: argparse.Namespace) -> int:
    sdir = Path(args.state_dir) if args.state_dir else default_state_dir()
    sdir.mkdir(parents=True, exist_ok=True)
    host = validate_loopback_host(args.host)
    port = int(args.port)
    db_path = Path(args.db) if args.db else default_db_path(sdir)
    pid_lock = sdir / f"jchat-{port}.daemon.lock"
    with open(pid_lock, "a+", encoding="utf-8") as lock_f:
        try:
            fcntl.flock(lock_f.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            raise JChatError(f"jchat daemon already running on port {port}") from None
        lock_f.seek(0)
        lock_f.truncate()
        lock_f.write(f"{os.getpid()}\n")
        lock_f.flush()
        bus = LocalBus(db_path, host=host, port=port)

        def _stop_handler(_signum: int, _frame: Any) -> None:
            threading.Thread(target=bus.stop, daemon=True).start()

        signal.signal(signal.SIGTERM, _stop_handler)
        signal.signal(signal.SIGINT, _stop_handler)
        try:
            bus.serve_forever()
        finally:
            bus.stop()
    return 0


def _print_msgs(msgs: list[dict[str, Any]], *, as_json: bool, raw: bool) -> None:
    if as_json:
        print(json.dumps({"messages": msgs}))
        return
    for msg in msgs:
        print(
            f"[{msg.get('id')}] from={msg.get('sender')} to={msg.get('recipient')}: {msg.get('body')}"
            if raw
            else wrap_untrusted(msg)
        )


def _agent_arg(args: argparse.Namespace) -> str:
    agent = getattr(args, "agent", None) or getattr(args, "agent_pos", None) or os.environ.get("JCHAT_AGENT")
    if not agent:
        raise ValidationError("agent name required (positional, --agent, or JCHAT_AGENT)")
    return validate_name(agent, "agent")


def main(argv: list[str] | None = None) -> int:
    ap = argparse.ArgumentParser(prog="jchat", description="Single-process localhost agent bus.")
    ap.add_argument("--version", action="version", version=f"jchat {VERSION}")
    sub = ap.add_subparsers(dest="cmd", required=True)

    p = sub.add_parser("serve", help="run the localhost bus daemon")
    p.add_argument("--host", default=DEFAULT_HOST)
    p.add_argument("--port", type=int, default=DEFAULT_PORT)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--db", default=None)

    p = sub.add_parser("send", help="send a message to recipient and any @tags in body")
    p.add_argument("recipient")
    p.add_argument("body", nargs="?", default="")
    p.add_argument("--sender", default=os.environ.get("JCHAT_AGENT") or "cli")
    p.add_argument("--kind", default="notify", choices=KINDS)
    p.add_argument("--ref", default="")
    p.add_argument("--priority", default="normal", choices=PRIORITIES)
    p.add_argument("--ttl-s", type=int, default=DEFAULT_TTL_S)
    p.add_argument("--dedup-key", default="")
    p.add_argument("--reply-to", default="")
    p.add_argument("--require-online", action="store_true")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("wait", help="wait event-driven for inbox or @tag messages")
    p.add_argument("agent_pos", nargs="?", default=None, metavar="agent")
    p.add_argument("--agent", default=None)
    p.add_argument("--timeout", type=float, default=0.0, help="seconds to wait (0 = until arrived)")
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--no-ack", action="store_true")
    p.add_argument("--raw", action="store_true")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("pull", help="pull queued messages immediately")
    p.add_argument("agent_pos", nargs="?", default=None, metavar="agent")
    p.add_argument("--agent", default=None)
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--priority", default=None, choices=PRIORITIES)
    p.add_argument("--lease-s", type=float, default=DEFAULT_LEASE_S)
    p.add_argument("--ack", action="store_true")
    p.add_argument("--raw", action="store_true")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("ack", help="acknowledge a leased message as read")
    p.add_argument("msg_id")
    p.add_argument("agent_pos", nargs="?", default=None, metavar="agent")
    p.add_argument("--agent", default=None)
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("whoami", help="print this session's private address <agent>.<session8>")
    p.add_argument("agent_pos", nargs="?", default=None, metavar="agent")
    p.add_argument("--agent", default=None)

    p = sub.add_parser("hook", help="pull and acknowledge messages cleanly at a harness turn boundary")
    p.add_argument("agent_pos", nargs="?", default=None, metavar="agent")
    p.add_argument("--agent", default=None)
    p.add_argument("--format", default="text", choices=("text", "agy"), help="agy: Antigravity injectSteps JSON")
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("status", help="show single-process bus pid, online agents, and queue depth")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--no-start", action="store_true")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("receipt", help="fetch a body-less delivery receipt")
    p.add_argument("msg_id")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("install-hooks", help="install or remove single-process hook entries")
    p.add_argument("harness", choices=SUPPORTED_HARNESSES)
    p.add_argument("--agent", default="agent")
    p.add_argument("--remove", action="store_true")
    p.add_argument("--settings", default=None)

    sub.add_parser("doctor", help="run built-in localhost self-test")

    args = ap.parse_args(argv)
    sdir = Path(args.state_dir) if getattr(args, "state_dir", None) else None
    try:
        if args.cmd == "serve":
            return _serve_cmd(args)
        if args.cmd == "doctor":
            return run_doctor()
        if args.cmd == "install-hooks":
            path = install_hooks(args.harness, args.agent, remove=args.remove, settings_path=args.settings)
            print(f"{'removed' if args.remove else 'installed'} jchat hooks for {args.harness} -> {path}")
            return 0
        if args.cmd == "status":
            if args.no_start:
                raw_url = (args.url or default_url()).rstrip("/")
                parsed_u = urllib.parse.urlsplit(raw_url)
                host = validate_loopback_host(parsed_u.hostname or DEFAULT_HOST)
                target = f"http://{host}:{int(parsed_u.port or DEFAULT_PORT)}"
            else:
                target = ensure_running(args.url, state_dir=sdir)
            st = _http_json(target, "/status")
            print(json.dumps(st) if args.json else f"pid={st['pid']} queue_depth={st['queue_depth']} online={st['online_agents']}")
            return 0
        if args.cmd == "receipt":
            target = ensure_running(args.url, state_dir=sdir)
            rec = _http_json(target, f"/receipt/{urllib.parse.quote(args.msg_id, safe='')}")
            print(json.dumps(rec) if args.json else f"{rec['id']}: {rec['status']} {rec['reason']}".strip())
            return 0
        if args.cmd == "send":
            body = sys.stdin.read() if args.body == "-" else args.body
            target = ensure_running(args.url, state_dir=sdir)
            res = _http_json(
                target,
                "/send",
                {
                    "sender": args.sender,
                    "recipient": args.recipient,
                    "body": body,
                    "kind": args.kind,
                    "ref": args.ref,
                    "priority": args.priority,
                    "ttl_s": args.ttl_s,
                    "dedup_key": args.dedup_key,
                    "reply_to": args.reply_to,
                    "require_online": args.require_online,
                },
            )
            print(json.dumps(res) if args.json else f"{res['id']} -> {','.join(res['delivered_to'])} ({res['status']})")
            return 0
        if args.cmd == "wait":
            msgs = wait_messages(_agent_arg(args), url=args.url, state_dir=sdir, timeout=args.timeout, ack=not args.no_ack, limit=args.limit)
            if msgs or args.json:
                _print_msgs(msgs, as_json=args.json, raw=args.raw)
            return 0
        if args.cmd == "pull":
            target = ensure_running(args.url, state_dir=sdir)
            msgs = _http_json(
                target,
                "/pull",
                {"agent": _agent_arg(args), "limit": args.limit, "priority": args.priority, "lease_s": args.lease_s, "ack": args.ack},
            ).get("messages", [])
            _print_msgs(msgs, as_json=args.json, raw=args.raw)
            return 0
        if args.cmd == "ack":
            target = ensure_running(args.url, state_dir=sdir)
            res = _http_json(target, "/ack", {"id": args.msg_id, "agent": _agent_arg(args)})
            print(json.dumps(res) if args.json else f"{res['id']}: {res['status']}")
            return 0
        if args.cmd == "whoami":
            sid = next((s for s in (session_suffix(os.environ.get(n)) for n in SESSION_ENV) if s), "")
            print(session_address(_agent_arg(args), sid))
            return 0
        if args.cmd == "hook":
            role = _agent_arg(args)
            payload = _read_hook_payload()
            if args.format == "text" and (payload.get("hook_event_name") or payload.get("hookEventName")) == "PreToolUse":
                return 0  # the harness drops plain PreToolUse stdout: pulling here would ack and lose the message
            sid = next((session_suffix(payload[k]) for k in SESSION_KEYS if payload.get(k)), "")
            private = session_address(role, sid)  # own inbox first, then the shared role inbox
            target = ensure_running(args.url, state_dir=sdir)
            msgs: list[dict[str, Any]] = []
            for addr in dict.fromkeys((private, role)):
                msgs += _http_json(target, "/pull", {"agent": addr, "limit": args.limit, "ack": True}).get("messages", [])
            if args.format == "agy":
                text = "\n".join(wrap_untrusted(m) for m in msgs)
                print(json.dumps({"injectSteps": [{"systemMessage": {"systemMessage": text}}]} if msgs else {}))
            elif msgs:
                _print_msgs(msgs, as_json=args.json, raw=False)
            elif args.json:
                print(json.dumps({"messages": []}))
            return 0
    except JChatError as exc:
        print(f"jchat: error: {exc}", file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    sys.exit(main())
