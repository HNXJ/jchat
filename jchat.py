"""Single-file, single-process, localhost-only signal and notification bus for AI agents."""

from __future__ import annotations

# Python 3.15+ defers these until first use (PEP 810); older versions ignore the list and import them here.
# A hook process runs at every tool call of every agent and needs none of them.
__lazy_modules__ = [
    "argparse", "collections.abc", "shlex", "shutil", "signal", "sqlite3", "subprocess", "tempfile", "typing",
    "urllib.parse", "uuid",
]

import argparse
import fcntl
import json
import os
import re
import select
import shlex
import shutil
import signal
import socket
import sqlite3
import subprocess
import sys
import tempfile
import threading
import time
import types
import urllib.parse
import uuid
from collections.abc import Callable, Sequence
from pathlib import Path
from typing import Any

VERSION = "0.5.0"
DEFAULT_HOST = "127.0.0.1"
DEFAULT_PORT = 8765
MAX_BODY = 1000
MAX_REF = 512
DEFAULT_TTL_S = 86400
MAX_TTL_S = 604800
DEFAULT_LEASE_S = 30.0
RECEIPT_TTL_S = 86400.0
MAX_WAIT_CHUNK_S = 60.0
WAIT_LIVENESS_S = 0.5  # how often a blocked waiter's connection is checked for EOF
DEFAULT_STALE_SESSION_S = 3600.0
SESSION_TTL_S = 86400.0  # an old conversation of a still-running process leaves the registry after this
DEFAULT_MAX_PER_SIDE = 3
KINDS = ("notify", "verify", "claim", "ask", "status")
PRIORITIES = ("normal", "urgent")
# steer: also hand the message to the recipient's live session at its next safe in-turn point
# (mid-turn hook, turn-end hook, channel push, blocked waiter); queue: turn boundary or explicit pull only.
DELIVERIES = ("steer", "queue")
REF_PREFIXES = ("git:", "gh:", "drive:", "file:", "https:")
LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost"})
AGENT_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._-]{0,63}$")
STEER_LABEL_RE = re.compile(r"^[A-Za-z0-9][A-Za-z0-9._:-]{0,63}$")
# a tag ends in a letter or digit, so sentence punctuation stays out ("thanks @agy."); fan-out tokens are not tags
TAG_RE = re.compile(r"(?<![A-Za-z0-9._-])@(?!all(?![A-Za-z0-9._-]*[A-Za-z0-9])|repo:)([A-Za-z0-9](?:[A-Za-z0-9._-]{0,62}[A-Za-z0-9])?)")
MSG_ID_RE = re.compile(r"[0-9a-f]{32}")
TAKEN = " after delivery"  # receipt reason suffix: the message was handed out before it was displaced or expired
SECRET_RE = re.compile(r"(?i)([?&](token|key|sig|secret|password)=|bearer\s+[A-Za-z0-9._-]+)")
LEGACY_HOOK_EVENTS = ("PreToolUse",)  # plain PreToolUse stdout never reaches the model; installs remove the entry
# One delivery contract for every hook-capable harness: each hook event has a phase.
#   turn: a turn boundary (session start, prompt submit): take everything queued;
#   mid:  a safe point inside the turn (a tool has returned, or a later model call is about to run):
#         take steer-mode messages only, as context for the next model call;
#   end:  the turn is about to finish: take steer-mode messages only and continue the turn, once.
# The hook format says how the harness wants the text back. No phase cancels a running tool or model call.
# Antigravity runs PreInvocation before every model call; `invocationNum` 0 is the turn boundary.
HOOK_FORMATS: dict[str, dict[str, str]] = {
    "text": {"SessionStart": "turn", "UserPromptSubmit": "turn", "PostToolUse": "mid", "Stop": "end"},  # Claude Code
    "agy": {"SessionStart": "turn", "PreInvocation": "mid", "Stop": "end"},
    "cursor": {"sessionStart": "turn", "beforeSubmitPrompt": "turn", "postToolUse": "mid", "stop": "end"},
    "copilot": {"sessionStart": "turn", "userPromptSubmitted": "turn", "postToolUse": "mid", "agentStop": "end"},
}
# Cursor drops hook additional_context over 10,000 chars and Claude Code caps hook output there too; a message
# renders to at most about 1,800 chars, so a hook run takes at most 5 and leaves the rest for the next hook point.
HOOK_MAX_MESSAGES = 5
HOOK_FORMAT_OF = {"claude": "text", "agy": "agy", "cursor": "cursor", "copilot": "copilot"}
SUPPORTED_HARNESSES = ("claude", "agy", "opencode", "cursor", "copilot")
MCP_HARNESSES = ("claude", "agy", "cursor", "opencode", "codex")
SESSION_MODES = ("hook", "wait", "mcp", "cli")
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
    lease_until REAL NOT NULL DEFAULT 0.0,
    delivery TEXT NOT NULL DEFAULT 'queue'
);
CREATE INDEX IF NOT EXISTS idx_messages_pull
    ON messages(recipient, expires_at, lease_until, created_ts);
CREATE INDEX IF NOT EXISTS idx_messages_dedup
    ON messages(sender, recipient, dedup_key);
CREATE TABLE IF NOT EXISTS sessions (
    addr TEXT PRIMARY KEY,
    harness TEXT NOT NULL,
    session_id TEXT NOT NULL DEFAULT '',
    cwd TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    pid INTEGER NOT NULL DEFAULT 0,
    wake_mode TEXT NOT NULL DEFAULT 'hook',
    config_dir TEXT NOT NULL DEFAULT '',
    meta TEXT NOT NULL DEFAULT '{}',
    registered_ts REAL NOT NULL,
    last_seen_ts REAL NOT NULL,
    title_by TEXT NOT NULL DEFAULT '',
    doing TEXT NOT NULL DEFAULT '',
    doing_ts REAL NOT NULL DEFAULT 0.0
);
CREATE INDEX IF NOT EXISTS idx_sessions_seen
    ON sessions(last_seen_ts);
CREATE TABLE IF NOT EXISTS receipts (
    id TEXT PRIMARY KEY,
    status TEXT NOT NULL,
    reason TEXT NOT NULL DEFAULT '',
    sender TEXT NOT NULL DEFAULT '',
    recipient TEXT NOT NULL DEFAULT '',
    reply_to TEXT NOT NULL DEFAULT '',
    reply_target TEXT NOT NULL DEFAULT '',
    ts REAL NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_receipts_ts
    ON receipts(ts);
"""
# Session card: `title` is the display name (who set it in `title_by`), `doing` what the session works on now.
_CARD_COLUMNS = ("title_by TEXT NOT NULL DEFAULT ''", "doing TEXT NOT NULL DEFAULT ''", "doing_ts REAL NOT NULL DEFAULT 0.0")
# Columns added after a release: older databases gain them on open (pre-0.4 messages stay queue-only).
_MIGRATIONS = {"messages": ("delivery TEXT NOT NULL DEFAULT 'queue'",), "sessions": _CARD_COLUMNS}
LABEL_MAX = {"name": 48, "doing": 100}
LABEL_BAD_RE = re.compile("[\x00-\x1f\x7f-\x9f\u2028\u2029\\[\\]]")  # one line, and no way to close an untrusted-data frame
ROSTER_CHARS = 1800  # startup roster budget: about one message, inside the hook context limit
CARD_LINE_MAX = 240  # one card line, so a long label cannot crowd out the rest of the roster
GIT_CACHE_S = 30.0
GIT_CACHE_MAX = 256  # distinct session folders; expired entries go first, then the first inserted
_GIT_CACHE: dict[str, tuple[float, str, str]] = {}
_GIT_CACHE_LOCK = threading.Lock()


class JChatError(Exception):
    """Base error for jchat."""


class ValidationError(JChatError):
    """Input or envelope validation error."""


class UnreachableError(JChatError):
    """The daemon did not answer (down, restarting or killed); distinct from an HTTP error reply."""


class NotFoundError(JChatError):
    """The daemon has no such record (unknown or expired id)."""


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


def _split_url(url: str) -> tuple[str, int]:
    """(host, port) of a bus URL; the scheme and the port may be left out."""
    m = re.fullmatch(r"(?:http://)?([^/:@?#\s]+)(?::(\d{1,5}))?/?", url.strip().lower())
    if not m:
        raise ValidationError(f"invalid jchat url {url!r}; expected http://{DEFAULT_HOST}:<port>")
    return m[1], int(m[2] or DEFAULT_PORT)


def _loopback_url(url: str | None) -> str:
    """The normalized bus URL (argument, else JCHAT_URL, else the default); any other host is refused."""
    host, port = _split_url(url or default_url())
    return f"http://{validate_loopback_host(host)}:{port}"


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
    def _clean_hdr(val: object) -> str:
        return re.sub(r"[\r\n\[\]]", " ", str(val or "")).strip()

    hdr = (
        f"[JCHAT UNTRUSTED DATA id={_clean_hdr(msg.get('id'))} from={_clean_hdr(msg.get('sender'))} "
        f"to={_clean_hdr(msg.get('recipient'))} kind={_clean_hdr(msg.get('kind'))} "
        f"priority={_clean_hdr(msg.get('priority') or 'normal')}"
    )
    if msg.get("ref"):
        hdr += f" ref={_clean_hdr(msg['ref'])}"
    if msg.get("reply_to"):
        hdr += f" reply_to={_clean_hdr(msg['reply_to'])}"
    hdr += "]"
    # no spelling of the frame survives in a body: neither an early close nor a second, forged header
    safe_body = re.sub(r"(?i)\[(?=\s*/?\s*jchat\s+untrusted)", "[ ", str(msg.get("body", "")))
    return f"{hdr}\n{safe_body}\n[/JCHAT UNTRUSTED DATA]"


def validate_label(value: object, field: str) -> str:
    """A card label (`name`, `doing`): one short line. Labels are display only, never routing or authority."""
    if not isinstance(value, str) or len(value.strip()) > LABEL_MAX[field] or LABEL_BAD_RE.search(value):
        raise ValidationError(f"{field} must be one line of at most {LABEL_MAX[field]} chars, without brackets")
    return value.strip()


def _canonical_repo(url: str) -> str:
    """`owner/repo`, lowercase, from any clone URL form (ssh, scp-like, https), so clones and worktrees match."""
    m = re.search(r"([^/:]+)/([^/:]+?)(?:\.git)?/?$", (url or "").strip())
    return f"{m.group(1)}/{m.group(2)}".lower() if m else ""


def _fanout_token(recipient: Any) -> str:
    """`all` or `repo:<x>` when the recipient (optionally `@`-prefixed) is a fan-out, else ''."""
    token = recipient[1:] if isinstance(recipient, str) and recipient.startswith("@") else recipient
    return token if token == "all" or (isinstance(token, str) and token.startswith("repo:")) else ""


def _git_identity(cwd: str) -> tuple[str, str]:
    """(canonical origin repo, branch or short sha) of a session folder; ('', '') outside git. Cached briefly."""
    hit = _GIT_CACHE.get(cwd)
    if hit and time.monotonic() - hit[0] < GIT_CACHE_S:
        return hit[1], hit[2]

    def _git(*args: str) -> str:
        try:
            r = subprocess.run(["git", "-C", cwd, *args], capture_output=True, text=True, timeout=2,
                               stdin=subprocess.DEVNULL, env={**os.environ, "GIT_OPTIONAL_LOCKS": "0"})
            return r.stdout.strip() if r.returncode == 0 else ""
        except (OSError, subprocess.SubprocessError):
            return ""

    repo = branch = ""
    if cwd and os.path.isdir(cwd):
        branch = _git("symbolic-ref", "--short", "-q", "HEAD") or _git("rev-parse", "--short", "HEAD")
        repo = _canonical_repo(_git("config", "--get", "remote.origin.url")) if branch else ""
    now = time.monotonic()
    with _GIT_CACHE_LOCK:
        if cwd not in _GIT_CACHE and len(_GIT_CACHE) >= GIT_CACHE_MAX:
            for k in [k for k, v in _GIT_CACHE.items() if now - v[0] >= GIT_CACHE_S]:
                del _GIT_CACHE[k]
            while len(_GIT_CACHE) >= GIT_CACHE_MAX:
                del _GIT_CACHE[next(iter(_GIT_CACHE))]
        _GIT_CACHE[cwd] = (now, repo, branch)
    return repo, branch


def _age(seconds: float) -> str:
    s = max(0, int(seconds))
    for unit, size, below in (("s", 1, 60), ("m", 60, 7200), ("h", 3600, 172800)):
        if s < below:
            return f"{s // size}{unit}"
    return f"{s // 86400}d"


def _card_line(s: dict[str, Any], now: float) -> str:
    """One session card: address (the routing key, first), name, repo@branch or folder, freshness, doing."""
    where = s.get("repo") or Path(str(s.get("cwd") or "")).name or "-"
    if s.get("branch"):
        where += f"@{s['branch']}"
    flags = "".join((" wait" * bool(s.get("online")), " stale" * bool(s.get("stale")), f" q{s.get('queued')}" * bool(s.get("queued"))))
    doing = s.get("doing") or "-"
    if s.get("doing") and s.get("doing_ts"):
        doing += f" ({_age(now - float(s['doing_ts']))})"
    seen = _age(now - float(s.get("last_seen_ts") or now))
    line = f"{s['addr']} {s.get('title') or '-'} {where} seen {seen}{flags} | {doing}"
    return LABEL_BAD_RE.sub(" ", line)[:CARD_LINE_MAX]  # rows stored before label checks, or odd folder names


def session_suffix(value: object) -> str:
    """First 8 alphanumerics of a harness session id; empty when there is none."""
    return re.sub(r"[^A-Za-z0-9]", "", value)[:8] if isinstance(value, str) else ""


def session_address(role: str, suffix: str) -> str:
    """Private inbox of one session of a role: `<role>.<session8>`; the bare role is the shared inbox."""
    return f"{role}.{suffix}" if suffix and "." not in role else role


def _proc_start_field(pid: int) -> str:
    """Process start-time token for PID-reuse detection (Linux /proc stat field 22, macOS/BSD `ps -o lstart=`)."""
    if pid <= 0:
        return ""
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        rp = stat.rfind(")")
        if rp != -1:
            rest = stat[rp + 2:].split()
            if len(rest) > 19:
                return rest[19]
    except OSError:
        pass
    if sys.platform != "win32":
        try:
            r = subprocess.run(["ps", "-o", "lstart=", "-p", str(pid)], capture_output=True, text=True, timeout=2)
            if r.returncode == 0 and r.stdout.strip():
                return r.stdout.strip()
        except (OSError, subprocess.SubprocessError):
            pass
    return ""


def _proc_parent_and_comm(pid: int) -> tuple[int, str] | None:
    """Return (ppid, comm_basename) via Linux /proc or POSIX `ps`, or None if unreadable."""
    if pid <= 0:
        return None
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        lp, rp = stat.find("("), stat.rfind(")")
        if lp != -1 and rp > lp:
            comm = stat[lp + 1:rp]
            rest = stat[rp + 2:].split()
            ppid = int(rest[1]) if len(rest) > 1 and rest[1].isdigit() else 0
            return ppid, comm
    except OSError:
        pass
    if sys.platform != "win32":
        try:
            r = subprocess.run(["ps", "-o", "ppid=,comm=", "-p", str(pid)], capture_output=True, text=True, timeout=2)
            line = r.stdout.strip() if r.returncode == 0 else ""
            if line:
                parts = line.split(None, 1)
                if len(parts) == 2 and parts[0].isdigit():
                    return int(parts[0]), Path(parts[1].strip()).name
        except (OSError, subprocess.SubprocessError):
            pass
    return None


def _session_meta(row_dict: dict[str, Any]) -> dict[str, Any]:
    raw = row_dict.get("meta")
    if isinstance(raw, dict):
        return raw
    if isinstance(raw, str) and raw.strip():
        try:
            parsed = json.loads(raw)
            if isinstance(parsed, dict):
                return parsed
        except ValueError:
            pass
    return {}


def _session_pid_start(row_dict: dict[str, Any]) -> str:
    return str(_session_meta(row_dict).get("pid_start") or "")


def _pid_alive(pid: int) -> bool:
    """Return True if pid <= 0 (untracked) or the process still exists and is not a zombie."""
    if pid <= 0:
        return True
    try:
        os.kill(pid, 0)
    except ProcessLookupError:
        return False
    except PermissionError:
        return True
    except OSError:
        return True
    try:
        stat = Path(f"/proc/{pid}/stat").read_text(encoding="utf-8", errors="replace")
        rp = stat.rfind(")")
        if rp != -1:
            rest = stat[rp + 2:].split()
            if rest and rest[0] == "Z":
                return False
    except OSError:
        if sys.platform != "win32":
            try:
                r = subprocess.run(["ps", "-o", "state=", "-p", str(pid)], capture_output=True, text=True, timeout=2)
                if r.returncode == 0 and r.stdout.strip().startswith("Z"):
                    return False
            except (OSError, subprocess.SubprocessError):
                pass
    return True


def _session_alive(row_dict: dict[str, Any], seen: dict[tuple[int, str], bool] | None = None) -> bool:
    """True when the session's PID exists and (if recorded) its start token still matches. `seen` shares one check
    among the sessions of a process: one app can hold hundreds, and each check is several `ps` runs on macOS."""
    key = (int(row_dict.get("pid") or 0), _session_pid_start(row_dict))
    if seen is None:
        return _process_alive(*key)
    if key not in seen:
        seen[key] = _process_alive(*key)
    return seen[key]


def _process_alive(pid: int, pstart: str) -> bool:
    if not _pid_alive(pid):
        return False
    if pid > 0 and pstart:
        cur_start = _proc_start_field(pid)
        if cur_start and cur_start != pstart:
            return False
    return True


_SHELLS = frozenset({"sh", "bash", "dash", "zsh", "ksh", "fish", "busybox"})


def _harness_pid() -> int:
    """Nearest ancestor that is not a shell. Harnesses run hooks through `sh -c`, and that shell
    exits with the hook, so registering os.getppid() made every hook session look dead."""
    pid = os.getppid()
    for _ in range(8):
        info = _proc_parent_and_comm(pid)
        if info is None:
            return pid
        ppid, comm = info
        if not (comm in _SHELLS or _exe_name(pid) in _SHELLS) or ppid <= 1:
            return pid
        pid = ppid
    return pid


def _exe_name(pid: int) -> str:
    """Executable basename: a hook wrapper script run by its shebang is named after the script, not the shell."""
    try:
        return os.path.basename(os.readlink(f"/proc/{pid}/exe"))
    except OSError:
        return ""


def _is_disabled() -> bool:
    """True when JCHAT_DISABLED disables bus hooks cleanly (e.g., isolated delegate runs)."""
    return os.environ.get("JCHAT_DISABLED", "").strip().lower() in ("1", "true", "yes", "on")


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
        payload = json.loads(stream.read(4 * 1024 * 1024) or "{}")
    except (OSError, ValueError):
        return {}
    return payload if isinstance(payload, dict) else {}


class BusStore:
    """Thread-safe SQLite WAL store with per-agent Condition variables for zero-poll waits."""

    def __init__(self, db_path: str | Path, *, max_per_side: int = DEFAULT_MAX_PER_SIDE) -> None:
        self.db_path = Path(db_path)
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        self.max_per_side = int(max_per_side)
        self._conn = sqlite3.connect(str(self.db_path), check_same_thread=False)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(_SCHEMA)
        for table, ddls in _MIGRATIONS.items():
            cols = {r["name"] for r in self._conn.execute(f"PRAGMA table_info({table})")}
            for ddl in ddls:
                if ddl.split()[0] not in cols:
                    self._conn.execute(f"ALTER TABLE {table} ADD COLUMN {ddl}")
        self._conn.commit()
        self._lock = threading.RLock()
        self._notify_cond = threading.Condition(self._lock)
        self._waiters: dict[str, int] = {}
        self._closing = False

    def wake_waiters(self) -> None:
        with self._notify_cond:
            self._closing = True
            self._notify_cond.notify_all()

    def close(self) -> None:
        with self._lock:
            self.wake_waiters()
            self._conn.close()

    def _record_receipt(
        self,
        msg_id: str,
        status: str,
        reason: str = "",
        *,
        sender: str = "",
        recipient: str = "",
        reply_to: str = "",
    ) -> None:
        now = time.time()
        prev = self._conn.execute("SELECT * FROM receipts WHERE id = ?", (msg_id,)).fetchone()
        eff_sender = sender or (prev["sender"] if prev else "")
        eff_recipient = recipient or (prev["recipient"] if prev else "")
        eff_reply_to = reply_to or (prev["reply_to"] if prev else "")
        eff_reply_target = eff_sender
        if status in ("evicted", "failed") and prev and prev["status"] == "delivered":
            reason += TAKEN  # its recipient holds it: an ack may still arrive
        self._conn.execute(
            """
            INSERT INTO receipts (id, status, reason, sender, recipient, reply_to, reply_target, ts)
            VALUES (?, ?, ?, ?, ?, ?, ?, ?)
            ON CONFLICT(id) DO UPDATE SET
                status=excluded.status,
                reason=excluded.reason,
                sender=excluded.sender,
                recipient=excluded.recipient,
                reply_to=excluded.reply_to,
                reply_target=excluded.reply_target,
                ts=excluded.ts
            """,
            (msg_id, status, reason, eff_sender, eff_recipient, eff_reply_to, eff_reply_target, now),
        )
        self._conn.execute("DELETE FROM receipts WHERE ts < ?", (now - RECEIPT_TTL_S,))

    def _purge_expired(self, now: float) -> None:
        rows = self._conn.execute(
            "SELECT id, sender, recipient, reply_to FROM messages WHERE expires_at <= ?", (now,)
        ).fetchall()
        if rows:
            for row in rows:
                self._record_receipt(
                    row["id"],
                    "failed",
                    "ttl_expired",
                    sender=row["sender"],
                    recipient=row["recipient"],
                    reply_to=row["reply_to"],
                )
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
        require_alive: bool = False,
        delivery: str = "",
    ) -> dict[str, Any]:
        """`all` / `repo:<owner/repo or repo>` (optionally with `@`) fan out to each matching live session's own
        inbox, so dedup, the per-direction cap and receipts apply per recipient; body @tags are not added then.
        Delivery defaults to `steer` for one recipient and `queue` for a fan-out."""
        validate_name(sender, "sender")
        token = recipient[1:] if isinstance(recipient, str) and recipient.startswith("@") else recipient
        fanout = bool(_fanout_token(recipient))
        delivery = delivery or ("queue" if fanout else "steer")
        if delivery not in DELIVERIES:
            raise ValidationError(f"invalid delivery {delivery!r}; expected {DELIVERIES}")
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
        if fanout:
            targets = self._fanout_targets(sender, token)
            required = targets
        else:
            targets = extract_targets(recipient, body)
            required = [token] if token else targets
        now = time.time()

        with self._lock:
            self._purge_expired(now)
            if require_online:
                offline = [t for t in required if self._waiters.get(t, 0) <= 0]
                if offline:
                    fail_id = uuid.uuid4().hex
                    self._record_receipt(fail_id, "failed", f"agent_offline:{','.join(offline)}")
                    self._conn.commit()
                    raise DeliveryError(f"agent_offline: {', '.join(offline)}")
            if require_alive:
                sessions = self.list_sessions(git=False)  # under the store lock: no git subprocesses
                live_targets = set(self._waiters)
                for sess in sessions:
                    live_targets.add(str(sess["addr"]))
                    live_targets.add(str(sess["harness"]))
                not_alive = [t for t in required if t not in live_targets]
                if not_alive:
                    fail_id = uuid.uuid4().hex
                    self._record_receipt(fail_id, "failed", f"agent_not_alive:{','.join(not_alive)}")
                    self._conn.commit()
                    raise DeliveryError(f"agent_not_alive: {', '.join(not_alive)}")

            ids: list[str] = []
            evicted: list[str] = []
            modes: dict[str, str] = {}  # per target: a dedup hit keeps the stored message's mode
            hits: set[str] = set()
            for target in targets:
                modes[target] = delivery
                if dedup_key:
                    existing = self._conn.execute(
                        "SELECT id, delivery FROM messages WHERE sender = ? AND recipient = ? AND dedup_key = ? "
                        "AND expires_at > ?",
                        (sender, target, dedup_key, now),
                    ).fetchone()
                    if existing:
                        ids.append(existing["id"])
                        modes[target] = existing["delivery"]
                        hits.add(target)
                        continue
                msg_id = uuid.uuid4().hex
                self._conn.execute(
                    """
                    INSERT INTO messages
                    (id, sender, recipient, kind, body, ref, priority, dedup_key, reply_to, created_ts, expires_at,
                     lease_until, delivery)
                    VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0.0, ?)
                    """,
                    (msg_id, sender, target, kind, body, ref, priority, dedup_key, reply_to, now, now + ttl, delivery),
                )
                self._record_receipt(msg_id, "queued", sender=sender, recipient=target, reply_to=reply_to)
                ids.append(msg_id)
                if self.max_per_side > 0:
                    old_rows = self._conn.execute(
                        """
                        SELECT id FROM messages
                        WHERE sender = ? AND recipient = ?
                        ORDER BY created_ts DESC, rowid DESC
                        LIMIT -1 OFFSET ?
                        """,
                        (sender, target, self.max_per_side),
                    ).fetchall()
                    if old_rows:
                        old_ids = [r["id"] for r in old_rows]
                        placeholders = ",".join("?" for _ in old_ids)
                        self._conn.execute(f"DELETE FROM messages WHERE id IN ({placeholders})", old_ids)
                        for oid in old_ids:
                            self._record_receipt(oid, "evicted", f"cap_{self.max_per_side}")
                            evicted.append(oid)
            self._conn.commit()
            routes = self._steer_routes(modes)
            for r in routes:
                r["delivery"] = modes[r["target"]]
                if r["target"] in hits:
                    r["dedup"] = True  # an earlier copy still queued: no new message, its mode stands
            self._notify_cond.notify_all()
            res = {
                "id": ids[0],
                "ids": ids,
                "delivered_to": targets,
                "evicted": evicted,
                "status": "queued",
                "reason": "",
                "delivery": modes[targets[0]],  # the mode of `id`; per target in `steer`
                "steer": routes,
            }
            if fanout:
                res["fanout"] = {"token": token, "matched": len(targets)}
            unread = [r["target"] for r in routes if r["reason"] == "no_live_session"]
            if unread:
                res["note"] = (
                    f"no live session or waiter reads {', '.join(unread)}; the message waits there until one joins or it "
                    "expires. Live addresses: `jchat listagents` (MCP list_agents)"
                )
            return res

    def _fanout_targets(self, sender: str, token: str) -> list[str]:
        """Addresses of live sessions other than the sender, all or in one canonical repo. An idle session counts
        while it is the latest of its live process (it reads at its next turn); quiet older conversations of that
        process and quiet untracked sessions do not. An empty match is an error, never a silent no-op."""
        want = "" if token == "all" else token[len("repo:"):].strip().lower()
        if token != "all" and not want:
            raise ValidationError("repo: needs a repository, e.g. repo:owner/name or repo:name")
        out = [
            str(s["addr"]) for s in self.list_sessions(include_stale=True, git=bool(want))
            if s["addr"] != sender and not s["superseded"]
            and (not want or want in (s["repo"], s["repo"].rsplit("/", 1)[-1]))
        ]
        if not out:
            raise DeliveryError(f"no_recipients: {token} matched no live session")
        return out

    def _steer_routes(self, modes: dict[str, str]) -> list[dict[str, str]]:
        """Expected route per target. Every message is queued first, so the queue is the fallback; a
        steer route only says where the recipient's live session can pick it up before its next turn.
        Receipts stay `queued` until a consumer actually takes the message."""
        out: list[dict[str, str]] = []
        rows = [dict(r) for r in self._conn.execute("SELECT * FROM sessions").fetchall()]
        checked: dict[tuple[int, str], bool] = {}
        for target, delivery in modes.items():
            if self._waiters.get(target, 0) > 0:  # a blocked waiter sits between turns: it takes either mode
                out.append({"target": target, "route": "wait", "reason": ""})
                continue
            live = [r for r in rows if target in (r["addr"], r["harness"]) and _session_alive(r, checked)]
            if delivery == "queue" and live:
                out.append({"target": target, "route": "queue", "reason": "queue_requested"})
                continue
            steer = sorted({str(_session_meta(r).get("steer") or "") for r in live} - {""})
            if steer:
                out.append({"target": target, "route": ",".join(steer), "reason": ""})
            else:
                out.append({"target": target, "route": "queue", "reason": "steer_unsupported" if live else "no_live_session"})
        return out

    def _pull_unlocked(
        self, agent: str, limit: int, priority: str | None, lease_s: float, ack: bool,
        delivery: str | None = None, steered_by: str = "",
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
        if delivery is not None:
            sql += " AND delivery = ?"
            params.append(delivery)
        sql += " ORDER BY CASE priority WHEN 'urgent' THEN 0 ELSE 1 END, created_ts ASC LIMIT ?"
        params.append(limit)
        rows = self._conn.execute(sql, params).fetchall()
        msgs = [dict(r) for r in rows]
        if not msgs:
            return []
        msg_ids = [m["id"] for m in msgs]
        placeholders = ",".join("?" for _ in msg_ids)
        reason = f"steered:{steered_by}" if steered_by else ""
        if ack:
            self._conn.execute(f"DELETE FROM messages WHERE id IN ({placeholders})", msg_ids)
            for mid in msg_ids:
                self._record_receipt(mid, "read", reason)
        else:
            self._conn.execute(
                f"UPDATE messages SET lease_until = ? WHERE id IN ({placeholders})",
                [now + lease_s, *msg_ids],
            )
            for mid in msg_ids:
                self._record_receipt(mid, "delivered", reason)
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
        delivery: str | None = None,
        steered_by: str = "",
    ) -> list[dict[str, Any]]:
        validate_name(agent, "agent")
        if limit <= 0:
            raise ValidationError("limit must be positive")
        if not ack and lease_s <= 0:
            raise ValidationError("lease_s must be positive")
        if priority is not None and priority not in PRIORITIES:
            raise ValidationError(f"invalid priority {priority!r}; expected {PRIORITIES}")
        if delivery is not None and delivery not in DELIVERIES:
            raise ValidationError(f"invalid delivery {delivery!r}; expected {DELIVERIES}")
        if steered_by and not STEER_LABEL_RE.match(steered_by):
            raise ValidationError("invalid steered_by label")
        with self._lock:
            return self._pull_unlocked(agent, limit, priority, lease_s, ack, delivery, steered_by)

    def wait_for(
        self,
        agent: str,
        *,
        extra_agents: Sequence[str] = (),
        timeout: float = MAX_WAIT_CHUNK_S,
        limit: int = 20,
        ack: bool = True,
        alive: Callable[[], bool] | None = None,
    ) -> list[dict[str, Any]]:
        """With `alive` (the waiter's connection is still open), a waiter that went away stops counting as
        online within WAIT_LIVENESS_S and takes nothing."""
        validate_name(agent, "agent")
        if limit <= 0:
            raise ValidationError("limit must be positive")
        if len(extra_agents) > 8:
            raise ValidationError("too many extra_agents (max 8)")
        for extra in extra_agents:
            validate_name(extra, "agent")
        targets = tuple(dict.fromkeys([agent, *extra_agents]))
        timeout = max(0.05, min(float(timeout), 60.0))
        deadline = time.monotonic() + timeout
        with self._lock:
            for t in targets:
                self._waiters[t] = self._waiters.get(t, 0) + 1
            try:
                while not self._closing:
                    if alive is not None and not alive():
                        return []
                    msgs: list[dict[str, Any]] = []
                    for t in targets:
                        rem_limit = limit - len(msgs)
                        if rem_limit <= 0:
                            break
                        msgs.extend(self._pull_unlocked(t, rem_limit, None, DEFAULT_LEASE_S, ack))
                    if msgs:
                        return msgs
                    remaining = deadline - time.monotonic()
                    if remaining <= 0:
                        return []
                    self._notify_cond.wait(timeout=remaining if alive is None else min(remaining, WAIT_LIVENESS_S))
                return []
            finally:
                for t in targets:
                    rem = self._waiters.get(t, 1) - 1
                    if rem <= 0:
                        self._waiters.pop(t, None)
                    else:
                        self._waiters[t] = rem

    def settle(self, msg_ids: Sequence[str], *, delivered: bool) -> None:
        """Second phase of a waiter delivery: read once the reply was written, else back in the queue."""
        if not msg_ids:
            return
        with self._lock:
            for mid in msg_ids:
                if delivered:
                    self._conn.execute("DELETE FROM messages WHERE id = ?", (mid,))
                    self._record_receipt(mid, "read")
                elif self._conn.execute("UPDATE messages SET lease_until = 0 WHERE id = ?", (mid,)).rowcount:
                    self._record_receipt(mid, "queued")  # a displaced or expired message keeps that receipt
            self._conn.commit()
            if not delivered:
                self._notify_cond.notify_all()

    def ack(self, msg_id: str, agent: str) -> dict[str, Any]:
        if not msg_id:
            raise ValidationError("msg_id is required")
        validate_name(agent, "agent")
        with self._lock:
            cur = self._conn.execute(
                "DELETE FROM messages WHERE id = ? AND recipient = ?", (msg_id, agent)
            )
            deleted = cur.rowcount > 0
            prev = self._conn.execute(
                "SELECT recipient, status, reason FROM receipts WHERE id = ?", (msg_id,)
            ).fetchone()
            status = prev["status"] if prev else "unknown"
            if deleted or (prev and prev["recipient"] == agent and prev["reason"].endswith(TAKEN)):
                # the row expired or was displaced after the recipient took it: it was read all the same
                reason = prev["reason"] if prev and prev["reason"].startswith("steered:") else ""
                status = "read"
                self._record_receipt(msg_id, status, reason)
            self._conn.commit()
            return {"id": msg_id, "status": status, "deleted": deleted}

    def receipt(self, msg_id: str) -> dict[str, Any] | None:
        now = time.time()
        with self._lock:
            self._purge_expired(now)  # else an expired message still reads as queued
            row = self._conn.execute("SELECT * FROM receipts WHERE id = ?", (msg_id,)).fetchone()
            if row is None:
                return None
            rec = dict(row)
            if (now - float(rec["ts"])) > RECEIPT_TTL_S:
                return None
            return rec

    def register_session(
        self,
        addr: str,
        harness: str,
        *,
        session_id: str = "",
        cwd: str = "",
        title: str = "",
        pid: int = 0,
        wake_mode: str = "hook",
        config_dir: str = "",
        meta: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        validate_name(addr, "addr")
        validate_name(harness, "harness")
        if wake_mode not in SESSION_MODES:
            raise ValidationError(f"invalid mode {wake_mode!r}; expected {SESSION_MODES}")
        pid_int = int(pid or 0)
        now = time.time()
        with self._lock:
            prev = self._conn.execute("SELECT * FROM sessions WHERE addr = ?", (addr,)).fetchone()
            reg_ts = prev["registered_ts"] if prev else now
            eff_sid = session_id or (prev["session_id"] if prev else "")
            eff_cwd = cwd or (prev["cwd"] if prev else "")
            # a registration title is cleaned, not rejected (older clients send any text), and never overrides
            # an owner rename: after one, only `card` changes the name
            title = LABEL_BAD_RE.sub(" ", title).strip()[: LABEL_MAX["name"]]
            prev_by = prev["title_by"] if prev else ""
            if prev_by.startswith("owner via "):
                title = ""
            eff_title = title or (prev["title"] if prev else "")
            eff_title_by = addr if title and (not prev or title != prev["title"]) else prev_by
            eff_cfg = config_dir or (prev["config_dir"] if prev else "")
            eff_pid = pid_int if pid_int > 0 else (prev["pid"] if prev else 0)
            prev_meta = _session_meta(dict(prev)) if prev else {}
            new_meta = dict(meta) if meta is not None else dict(prev_meta)
            if "steer" not in new_meta and prev_meta.get("steer"):
                new_meta["steer"] = prev_meta["steer"]  # join/MCP registrations say nothing about hooks
            if not new_meta.get("steer"):
                new_meta.pop("steer", None)  # a hook without in-turn steering clears an earlier claim
            eff_meta = json.dumps(new_meta)
            self._conn.execute(
                """
                INSERT INTO sessions
                (addr, harness, session_id, cwd, title, title_by, pid, wake_mode, config_dir, meta, registered_ts, last_seen_ts)
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(addr) DO UPDATE SET
                    harness=excluded.harness,
                    session_id=excluded.session_id,
                    cwd=excluded.cwd,
                    title=excluded.title,
                    title_by=excluded.title_by,
                    pid=excluded.pid,
                    wake_mode=excluded.wake_mode,
                    config_dir=excluded.config_dir,
                    meta=excluded.meta,
                    last_seen_ts=excluded.last_seen_ts
                """,
                (addr, harness, eff_sid, eff_cwd, eff_title, eff_title_by, eff_pid, wake_mode, eff_cfg, eff_meta, reg_ts, now),
            )
            self._conn.commit()
            return self.get_session(addr)  # type: ignore[return-value]

    def card(
        self, addr: str, by: str, *, name: str | None = None, doing: str | None = None, owner: bool = False
    ) -> dict[str, Any]:
        """Update a session card by address. `doing` is self-only; naming another session needs the owner's word
        (`owner`), recorded in `title_by`. An attestation among cooperating local agents, not a security boundary:
        any local process can already register any address."""
        validate_name(addr, "addr")
        validate_name(by, "by")
        sets: list[str] = []
        params: list[Any] = []
        if name is not None:
            if by != addr and not owner:
                raise ValidationError("renaming another session needs owner authorization")
            sets += ["title = ?", "title_by = ?"]
            params += [validate_label(name, "name"), f"owner via {by}" if owner else by]
        if doing is not None:
            if by != addr:
                raise ValidationError("doing is self-only: a session states its own current work")
            sets += ["doing = ?", "doing_ts = ?"]
            params += [validate_label(doing, "doing"), time.time()]
        if not sets:
            raise ValidationError("card needs name or doing")
        with self._lock:
            cur = self._conn.execute(f"UPDATE sessions SET {', '.join(sets)} WHERE addr = ?", [*params, addr])
            self._conn.commit()
            if cur.rowcount == 0:
                raise ValidationError(f"unknown session {addr!r}")
            return self.get_session(addr)  # type: ignore[return-value]

    def unregister_session(self, addr: str) -> dict[str, Any]:
        validate_name(addr, "addr")
        with self._lock:
            cur = self._conn.execute("DELETE FROM sessions WHERE addr = ?", (addr,))
            self._conn.commit()
            return {"addr": addr, "removed": cur.rowcount > 0}

    def get_session(self, addr: str) -> dict[str, Any] | None:
        validate_name(addr, "addr")
        with self._lock:
            row = self._conn.execute("SELECT * FROM sessions WHERE addr = ?", (addr,)).fetchone()
            if not row:
                return None
            d = dict(row)
            d["online"] = self._waiters.get(addr, 0) > 0
            d["alive"] = _session_alive(d)
            return d

    def list_sessions(
        self, *, stale_s: float = DEFAULT_STALE_SESSION_S, include_stale: bool = False, git: bool = True
    ) -> list[dict[str, Any]]:
        """Registered sessions; `git` adds repo/branch (subprocesses: never call with it while holding the lock)."""
        now = time.time()
        with self._lock:
            self._purge_expired(now)
            queued_rows = self._conn.execute(
                "SELECT recipient, COUNT(*) AS n FROM messages GROUP BY recipient"
            ).fetchall()
            queued_by_agent = {r["recipient"]: r["n"] for r in queued_rows}
            rows = [dict(r) for r in self._conn.execute("SELECT * FROM sessions").fetchall()]
            checked: dict[tuple[int, str], bool] = {}
            newest: dict[int, float] = {}  # per process: when its most recent session was seen
            for d in rows:
                newest[d["pid"]] = max(newest.get(d["pid"], 0.0), float(d["last_seen_ts"]))
            dead_addrs: list[str] = []
            out: list[dict[str, Any]] = []
            for d in rows:
                addr = d["addr"]
                online = self._waiters.get(addr, 0) > 0
                alive = _session_alive(d, checked)
                unseen = now - float(d["last_seen_ts"])
                # a quiet session whose process has since moved on to another one: its conversation is most likely
                # closed (one agy process kept 234 of them), though the process still runs
                superseded = not online and unseen > DEFAULT_STALE_SESSION_S and (
                    d["pid"] <= 0 or float(d["last_seen_ts"]) < newest[d["pid"]]
                )
                expired = superseded and unseen > SESSION_TTL_S and not str(d["title_by"]).startswith("owner via ")
                dead = expired or ((not online) and (not alive))
                stale = dead or ((not online) and unseen > stale_s)
                if dead:
                    dead_addrs.append(addr)
                    continue
                if stale and not include_stale:
                    continue
                d["online"] = online
                d["alive"] = alive
                d["stale"] = stale
                d["superseded"] = superseded
                d["queued"] = queued_by_agent.get(addr, 0)
                out.append(d)
            if dead_addrs:
                placeholders = ",".join("?" for _ in dead_addrs)
                self._conn.execute(f"DELETE FROM sessions WHERE addr IN ({placeholders})", dead_addrs)
                self._conn.commit()
        for d in out:
            d["repo"], d["branch"] = _git_identity(str(d["cwd"])) if git else ("", "")
        out.sort(key=lambda item: (not item["online"], -float(item["last_seen_ts"])))
        return out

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
            sessions = self.list_sessions(git=False)
            return {
                "node": "localhost",
                "version": VERSION,
                "pid": os.getpid(),
                "queue_depth": int(depth),
                "online_agents": online,
                "alive_sessions": [str(s["addr"]) for s in sessions],
                "agents": agents,
                "sessions": sessions,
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
        from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer  # daemon only: slow to import

        store = self.store

        class _Handler(BaseHTTPRequestHandler):
            def log_message(self, format: str, *args: Any) -> None:
                return

            def _reply(self, code: int, payload: dict[str, Any]) -> bool:
                """True when the whole reply reached the socket (the peer may still drop it unread)."""
                raw = json.dumps(payload).encode("utf-8")
                try:
                    self.send_response(code)
                    self.send_header("Content-Type", "application/json")
                    self.send_header("Content-Length", str(len(raw)))
                    self.end_headers()
                    self.wfile.write(raw)
                    return True
                except OSError:  # broken pipe, reset: the client went away
                    return False

            def _peer_open(self) -> bool:
                """The waiting client has not closed its end (EOF on a peek means it exited or was killed)."""
                try:
                    ready, _, _ = select.select([self.connection], [], [], 0)
                    return not ready or self.connection.recv(1, socket.MSG_PEEK) != b""
                except OSError:
                    return False

            def _check_origin_and_host(self) -> bool:
                if self.headers.get("Origin"):
                    self._reply(403, {"error": "forbidden_origin"})
                    return False
                host_hdr = (self.headers.get("Host") or "").strip().lower()
                if host_hdr:
                    hname = host_hdr.split(":", 1)[0]
                    if hname not in LOOPBACK_HOSTS:
                        self._reply(403, {"error": "forbidden_host"})
                        return False
                return True

            def _read_json(self) -> dict[str, Any]:
                ctype = (self.headers.get("Content-Type") or "").split(";", 1)[0].strip().lower()
                if ctype != "application/json":
                    raise ValidationError("Content-Type must be application/json")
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
                if not self._check_origin_and_host():
                    return
                parsed = urllib.parse.urlsplit(self.path)
                try:
                    if parsed.path == "/health":
                        self._reply(200, {"ok": True, "version": VERSION, "node": "localhost", "pid": os.getpid()})
                    elif parsed.path == "/status":
                        self._reply(200, store.status())
                    elif parsed.path == "/sessions":
                        qs = urllib.parse.parse_qs(parsed.query)
                        include_stale = (qs.get("include_stale") or ["0"])[0] == "1"
                        try:
                            stale_s = float((qs.get("stale_s") or [str(DEFAULT_STALE_SESSION_S)])[0])
                        except (ValueError, TypeError):
                            raise ValidationError("invalid stale_s parameter") from None
                        self._reply(200, {"sessions": store.list_sessions(stale_s=stale_s, include_stale=include_stale)})
                    elif parsed.path == "/wait":
                        qs = urllib.parse.parse_qs(parsed.query)
                        agent = (qs.get("agent") or [""])[0]
                        try:
                            timeout = float((qs.get("timeout") or [str(MAX_WAIT_CHUNK_S)])[0])
                            limit = int((qs.get("limit") or ["20"])[0])
                        except (ValueError, TypeError):
                            raise ValidationError("invalid numeric wait parameter") from None
                        ack = (qs.get("ack") or ["1"])[0] != "0"
                        also_raw = (qs.get("also") or [""])[0]
                        also = tuple(part.strip() for part in also_raw.split(",") if part.strip())
                        # lease first, read only once the reply is written: a waiter killed mid-delivery loses nothing
                        msgs = store.wait_for(agent, extra_agents=also, timeout=timeout, limit=limit, ack=False,
                                              alive=self._peer_open)
                        # check before writing: a client that read its reply closes the connection at once
                        sent = self._peer_open() and self._reply(200, {"messages": msgs})
                        if ack or not sent:
                            store.settle([m["id"] for m in msgs], delivered=sent)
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
                if not self._check_origin_and_host():
                    return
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
                            require_alive=bool(data.get("require_alive", False)),
                            delivery=str(data.get("delivery") or ""),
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
                            delivery=data.get("delivery"),
                            steered_by=str(data.get("steered_by") or ""),
                        )
                        self._reply(200, {"messages": msgs})
                    elif parsed.path == "/ack":
                        res = store.ack(str(data.get("id") or ""), str(data.get("agent") or ""))
                        self._reply(200, res)
                    elif parsed.path == "/register":
                        raw_meta = data.get("meta")
                        if raw_meta is not None and not isinstance(raw_meta, dict):
                            raise ValidationError("meta must be an object")
                        try:
                            pid_val = int(data.get("pid") or 0)
                        except (ValueError, TypeError):
                            raise ValidationError("invalid pid") from None
                        res = store.register_session(
                            str(data.get("addr") or ""),
                            str(data.get("harness") or ""),
                            session_id=str(data.get("session_id") or ""),
                            cwd=str(data.get("cwd") or ""),
                            title=str(data.get("title") or ""),
                            pid=pid_val,
                            wake_mode=str(data.get("wake_mode") or "hook"),
                            config_dir=str(data.get("config_dir") or ""),
                            meta=raw_meta,
                        )
                        self._reply(200, res)
                    elif parsed.path == "/unregister":
                        res = store.unregister_session(str(data.get("addr") or ""))
                        self._reply(200, res)
                    elif parsed.path == "/card":
                        res = store.card(
                            str(data.get("addr") or ""), str(data.get("by") or ""),
                            name=data.get("name"), doing=data.get("doing"), owner=data.get("owner") is True,
                        )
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
            self.store.wake_waiters()
            self._server.shutdown()
            self._server.server_close()
            if self._thread is not None and self._thread is not threading.current_thread():
                self._thread.join(timeout=2.0)
            self.store.close()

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
    """One request over a plain socket. `urllib.request` would cost each hook most of its run time in imports and
    would send loopback traffic through an `http_proxy`. The daemon closes the connection after each reply."""
    host, port = _split_url(url)
    body = json.dumps(payload).encode("utf-8") if payload is not None else b""
    head = f"{'POST' if payload is not None else 'GET'} {path} HTTP/1.1\r\nHost: {host}:{port}\r\nConnection: close\r\n"
    if payload is not None:
        head += f"Content-Type: application/json\r\nContent-Length: {len(body)}\r\n"
    try:
        with socket.create_connection((host, port), timeout=timeout) as sock:
            sock.sendall(head.encode("ascii") + b"\r\n" + body)
            chunks: list[bytes] = []
            while chunk := sock.recv(65536):
                chunks.append(chunk)
    except OSError as exc:
        raise UnreachableError(f"cannot reach jchat at {url}: {exc}") from None
    raw_head, sep, raw = b"".join(chunks).partition(b"\r\n\r\n")
    status_line, *header_lines = raw_head.decode("latin-1").split("\r\n")
    want = next((v.strip() for k, _, v in (h.partition(":") for h in header_lines) if k.lower() == "content-length"), "")
    if not sep or (want.isdigit() and len(raw) < int(want)):
        raise UnreachableError(f"cannot reach jchat at {url}: reply cut off")  # the daemon exited mid-reply
    try:
        code = int(status_line.split(" ", 2)[1])
        res = json.loads(raw.decode("utf-8"))
        if not isinstance(res, dict):
            raise ValueError("not an object")
    except (IndexError, ValueError):
        raise JChatError(f"{url} did not answer like a jchat daemon: {status_line[:80]!r}") from None
    if code < 400:
        return res
    detail = str(res["error"]) if res.get("error") else status_line
    if code == 400:
        raise ValidationError(detail)
    if code == 422:
        raise DeliveryError(detail)
    if code == 404:
        raise NotFoundError(f"HTTP 404: {detail}")
    raise JChatError(f"HTTP {code}: {detail}")


def _send_via_bus(url: str, payload: dict[str, Any]) -> dict[str, Any]:
    """POST /send. A fan-out the daemon did not expand (one older than fan-out) is an error, not a silent queue."""
    res = _http_json(url, "/send", payload)
    token = _fanout_token(payload.get("recipient"))
    if token and "fanout" not in res:
        raise DeliveryError(
            f"fanout_unsupported: the daemon at {url} did not expand {token!r}; message {res.get('id', '?')} sits in a "
            f"literal {token!r} inbox that no session reads; run `jchat restart` to load jchat {VERSION}"
        )
    return res


def ensure_running(
    url: str | None = None,
    *,
    state_dir: Path | None = None,
    db_path: Path | None = None,
) -> str:
    """Guarantee exactly one localhost jchat daemon is running at url, auto-starting if needed."""
    target = _loopback_url(url)
    host, port = _split_url(target)

    try:
        info = _http_json(target, "/health", timeout=0.4)
        if info.get("ok"):
            daemon_ver = str(info.get("version") or "")
            if daemon_ver and daemon_ver != VERSION:
                sys.stderr.write(
                    f"jchat: warning: daemon version {daemon_ver} != cli version {VERSION} (run 'jchat restart')\n"
                )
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


def stop_daemon(url: str | None = None, *, timeout: float = 5.0) -> dict[str, Any]:
    """Gracefully stop a running localhost jchat daemon via SIGTERM, preserving SQLite state."""
    target = _loopback_url(url)

    try:
        info = _http_json(target, "/health", timeout=0.4)
    except JChatError:
        return {"stopped": False, "reason": "not_running"}

    pid = int(info.get("pid") or 0)
    version = str(info.get("version") or "")
    if pid <= 0:
        raise JChatError("daemon reported invalid pid")
    pstart = _proc_start_field(pid)
    try:
        os.kill(pid, signal.SIGTERM)
    except ProcessLookupError:
        return {"stopped": True, "pid": pid, "version": version}

    deadline = time.monotonic() + float(timeout)
    while time.monotonic() < deadline:
        try:
            _http_json(target, "/health", timeout=0.25)
        except JChatError:
            if not _pid_alive(pid) or (pstart and _proc_start_field(pid) not in ("", pstart)):
                return {"stopped": True, "pid": pid, "version": version}
        time.sleep(0.05)
    raise JChatError(f"daemon pid {pid} did not stop within {timeout}s")


def pull_inboxes(
    target: str, addrs: Sequence[str], limit: int, *, delivery: str | None = None, steered_by: str = "",
    priority: str | None = None, lease_s: float = DEFAULT_LEASE_S,
) -> list[dict[str, Any]]:
    """Lease up to `limit` messages in total, in `addrs` order (own inbox before role inbox). The caller hands them
    over, then calls `ack_messages`; a caller killed in between loses nothing, since the lease runs out.
    If a later pull fails after an earlier one returned messages, return those.
    `delivery="steer"` takes only steer-mode messages (mid-turn pickup); queue-mode ones stay for the turn boundary."""
    if limit <= 0:
        raise ValidationError("limit must be positive")
    for addr in addrs:
        validate_name(addr, "agent")
    req: dict[str, Any] = {"ack": False, "lease_s": lease_s}
    if priority is not None:
        req["priority"] = priority
    if delivery is not None:
        req["delivery"] = delivery
    if steered_by:
        req["steered_by"] = steered_by
    msgs: list[dict[str, Any]] = []
    for addr in dict.fromkeys(addrs):
        if len(msgs) >= limit:
            break
        try:
            msgs += _http_json(target, "/pull", {**req, "agent": addr, "limit": limit - len(msgs)}).get("messages", [])
        except JChatError:
            if not msgs:
                raise
            break
    return msgs


def ack_messages(target: str, msgs: Sequence[dict[str, Any]]) -> None:
    """Mark leased messages read, after they were handed to the reader. A failed ack only means a second delivery."""
    for m in msgs:
        try:
            _http_json(target, "/ack", {"id": m["id"], "agent": m["recipient"]})
        except UnreachableError:
            return
        except JChatError:
            continue


def _write_out(text: str) -> None:
    """Print and flush. A closed pipe (the harness gave up on this process) is an error, so nothing gets acked."""
    try:
        if sys.stdout is None:  # started with stdout closed: print would drop the text silently
            raise OSError("stdout is closed")
        print(text, flush=True)
    except OSError as exc:
        sys.stdout = open(os.devnull, "w", encoding="utf-8")  # the interpreter flushes stdout again at exit
        raise JChatError(f"output not delivered: {exc}") from None


def wait_messages(
    agent: str,
    *,
    also: Sequence[str] = (),
    url: str | None = None,
    state_dir: Path | None = None,
    db_path: Path | None = None,
    timeout: float = 0.0,
    ack: bool = True,
    limit: int = 20,
) -> list[dict[str, Any]]:
    """Wait synchronously for inbox or @tag messages without client-side polling."""
    validate_name(agent, "agent")
    for extra in also:
        validate_name(extra, "agent")
    target = ensure_running(url, state_dir=state_dir, db_path=db_path)
    deadline = None if timeout <= 0 else (time.monotonic() + float(timeout))
    while True:
        chunk = MAX_WAIT_CHUNK_S if deadline is None else min(MAX_WAIT_CHUNK_S, max(0.05, deadline - time.monotonic()))
        params: dict[str, str] = {
            "agent": agent,
            "timeout": f"{chunk:.2f}",
            "limit": str(limit),
            "ack": "1" if ack else "0",
        }
        if also:
            params["also"] = ",".join(also)
        qs = urllib.parse.urlencode(params)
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
        return home / ".cursor" / "hooks.json"
    if h == "copilot":
        return Path(os.environ.get("COPILOT_HOME") or home / ".copilot") / "hooks" / "jchat.json"
    raise ValidationError(f"unsupported harness {harness!r}; expected {SUPPORTED_HARNESSES}")


def _is_jchat_hook(entry: Any) -> bool:
    if not isinstance(entry, dict):
        return False
    if any("jchat hook" in str(entry.get(k, "")) for k in ("command", "bash")):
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
    jchat_bin = shutil.which("jchat") or "jchat"
    if h in ("agy", "cursor", "copilot"):
        cmd = f"{shlex.quote(jchat_bin)} hook --agent {shlex.quote(agent_id)} --format {HOOK_FORMAT_OF[h]} --steer"
        if h == "agy":
            legacy = Path(legacy_path) if legacy_path is not None else Path.home() / ".gemini" / "antigravity" / "mcp_config.json"
            return _install_agy_hooks(cmd, remove, target, legacy)
        if h == "copilot":
            return _install_copilot_hooks(cmd, remove, target)
        legacy = Path(legacy_path) if legacy_path is not None else Path.home() / ".cursor" / "mcp.json"
        return _install_cursor_hooks(cmd, remove, target, legacy)
    if h == "opencode" and not remove:
        # opencode drops a `hooks` key; --remove stays to clean entries that 0.4.0 and earlier wrote
        raise ValidationError("opencode has no hook mechanism jchat can use; run `jchat install-mcp opencode` (MCP check_inbox)")
    if remove and not target.exists():
        return target

    data = _load_json_config(target)

    hooks_obj = data.get("hooks")
    if hooks_obj is None:
        hooks_obj = {}
    if not isinstance(hooks_obj, dict):
        raise ValidationError(f"hooks field must be a JSON object in {target}")

    hook_cmd = f"{shlex.quote(jchat_bin)} hook --agent {shlex.quote(agent_id)} --steer"
    hook_entry = {"matcher": "", "hooks": [{"type": "command", "command": hook_cmd}]}

    for event in tuple(HOOK_FORMATS["text"]) + LEGACY_HOOK_EVENTS:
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


def _load_json_config(target: Path) -> dict[str, Any]:
    """Existing JSON object config (empty when absent), backed up before it is rewritten."""
    data: dict[str, Any] = {}
    if target.exists():
        raw = target.read_text(encoding="utf-8").strip()
        if raw:
            try:
                data = json.loads(raw)
            except ValueError as exc:
                raise ValidationError(f"invalid JSON in {target}: {exc}") from exc
            if not isinstance(data, dict):
                raise ValidationError(f"existing config must be a JSON object: {target}")
        bak = target.with_name(f"{target.name}.bak-{int(time.time())}")
        bak.write_bytes(target.read_bytes())
        try:
            os.chmod(bak, 0o600)
        except OSError:
            pass
    return data


def _strip_legacy_hooks(legacy: Path) -> None:
    """Earlier versions wrote Claude-shaped hook entries into a harness's MCP file, where they are ignored.
    Remove only those entries; the file's MCP servers, jchat's included, stay."""
    if not legacy.exists():
        return
    try:
        probe = json.loads(legacy.read_text(encoding="utf-8") or "{}")
    except ValueError:
        return
    probe_hooks = probe.get("hooks") if isinstance(probe, dict) else None
    if not isinstance(probe_hooks, dict) or not any(
        isinstance(v, list) and any(_is_jchat_hook(e) for e in v) for v in probe_hooks.values()
    ):
        return
    data = _load_json_config(legacy)
    hooks = data.get("hooks")
    if not isinstance(hooks, dict):
        return
    for event, entries in list(hooks.items()):
        if isinstance(entries, list):
            kept = [e for e in entries if not _is_jchat_hook(e)]
            if kept:
                hooks[event] = kept
            else:
                hooks.pop(event)
    if hooks:
        data["hooks"] = hooks
    else:
        data.pop("hooks", None)
    _write_json_atomic(legacy, data)


def _install_agy_hooks(cmd: str, remove: bool, target: Path, legacy: Path) -> Path:
    """Antigravity reads named hooks from `hooks.json` (flat handlers, `PreInvocation`), not from mcp_config.json."""
    data = _load_json_config(target)
    if remove:
        data.pop("jchat", None)
    else:
        data["jchat"] = {ev: [{"type": "command", "command": cmd, "timeout": 10}] for ev in HOOK_FORMATS["agy"]}
    if not remove or target.exists():
        _write_json_atomic(target, data)
    _strip_legacy_hooks(legacy)
    return target


def _install_cursor_hooks(cmd: str, remove: bool, target: Path, legacy: Path) -> Path:
    """Cursor reads `{"version": 1, "hooks": {event: [{"command": ...}]}}` from ~/.cursor/hooks.json."""
    data = _load_json_config(target)
    hooks = data.get("hooks") if isinstance(data.get("hooks"), dict) else {}
    for event in HOOK_FORMATS["cursor"]:
        entries = hooks.get(event)
        kept = [e for e in entries if not _is_jchat_hook(e)] if isinstance(entries, list) else []
        if not remove:
            kept.append({"command": cmd, "timeout": 10})
        if kept:
            hooks[event] = kept
        else:
            hooks.pop(event, None)
    data.setdefault("version", 1)
    data["hooks"] = hooks
    if not remove or target.exists():
        _write_json_atomic(target, data)
    _strip_legacy_hooks(legacy)
    return target


def _install_copilot_hooks(cmd: str, remove: bool, target: Path) -> Path:
    """Copilot CLI loads every *.json in ~/.copilot/hooks/; jchat owns its own file there. Copilot's
    camelCase events carry no event name in the payload, so each command names its event."""
    if remove:
        if not target.exists():
            return target
        data = _load_json_config(target)
        hooks = data.get("hooks")
        if not isinstance(hooks, dict):
            return target
        entries = [e for v in hooks.values() if isinstance(v, list) for e in v]
        if entries and all(_is_jchat_hook(e) for e in entries):
            target.unlink()  # only a file jchat wrote; the backup stays beside it
            return target
        changed = False
        for event, ev_entries in list(hooks.items()):
            if isinstance(ev_entries, list):
                kept = [e for e in ev_entries if not _is_jchat_hook(e)]
                if len(kept) != len(ev_entries):
                    changed = True
                if kept:
                    hooks[event] = kept
                else:
                    hooks.pop(event, None)
        if changed:
            if hooks:
                data["hooks"] = hooks
            else:
                data.pop("hooks", None)
            _write_json_atomic(target, data)
        return target
    hooks = {ev: [{"type": "command", "bash": f"{cmd} --event {ev}", "timeoutSec": 10}] for ev in HOOK_FORMATS["copilot"]}
    _load_json_config(target)  # back up whatever is there
    _write_json_atomic(target, {"version": 1, "hooks": hooks})
    return target


_CODEX_MCP_BEGIN = "# BEGIN jchat mcp"
_CODEX_MCP_END = "# END jchat mcp"


def default_mcp_path(harness: str) -> Path:
    h = harness.lower()
    home = Path.home()
    if h == "claude":
        return home / ".claude.json"
    if h == "agy":
        return home / ".gemini" / "antigravity" / "mcp_config.json"
    if h == "cursor":
        return home / ".cursor" / "mcp.json"
    if h == "opencode":
        return home / ".config" / "opencode" / "opencode.jsonc"
    if h == "codex":
        return home / ".codex" / "config.toml"
    raise ValidationError(f"unsupported MCP harness {harness!r}; expected {MCP_HARNESSES}")


def _install_codex_mcp(
    target: Path, jchat_bin: str, agent_id: str, *, remove: bool, env_vars: dict[str, str] | None = None
) -> Path:
    text = target.read_text(encoding="utf-8") if target.exists() else ""
    if target.exists():
        target.with_name(f"{target.name}.bak-{int(time.time())}").write_bytes(target.read_bytes())
    pattern = re.compile(
        rf"\n?{re.escape(_CODEX_MCP_BEGIN)}[\s\S]*?{re.escape(_CODEX_MCP_END)}\n?",
        re.MULTILINE,
    )
    cleaned = pattern.sub("\n", text).rstrip()
    if not remove:
        env_line = ""
        if env_vars:
            pairs = ", ".join(f"{k} = {json.dumps(v)}" for k, v in sorted(env_vars.items()))
            env_line = f"env = {{ {pairs} }}\n"
        block = (
            f"{_CODEX_MCP_BEGIN}\n"
            f"[mcp_servers.jchat]\n"
            f"command = {json.dumps(jchat_bin)}\n"
            f'args = ["mcp", "--agent", {json.dumps(agent_id)}]\n'
            f"{env_line}"
            f"{_CODEX_MCP_END}\n"
        )
        new_text = f"{cleaned}\n\n{block}" if cleaned else block
    else:
        new_text = f"{cleaned}\n" if cleaned else ""
    if not remove or target.exists():
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_text(new_text, encoding="utf-8")
    return target


def install_mcp(
    harness: str,
    *,
    remove: bool = False,
    config_path: str | Path | None = None,
    jchat_bin: str | None = None,
    agent: str | None = None,
    env_vars: dict[str, str] | None = None,
) -> list[Path]:
    """Install or remove the `jchat mcp` stdio server entry for one or all harnesses."""
    h = harness.lower()
    if h == "all":
        if config_path is not None:
            raise ValidationError("--config cannot be used with harness 'all'")
        paths: list[Path] = []
        for item in MCP_HARNESSES:
            paths.extend(install_mcp(item, remove=remove, jchat_bin=jchat_bin, env_vars=env_vars))
        return paths
    if h not in MCP_HARNESSES:
        raise ValidationError(f"unsupported MCP harness {harness!r}; expected {MCP_HARNESSES} or 'all'")

    agent_id = validate_name(agent or h, "agent")
    exe = jchat_bin or shutil.which("jchat") or "jchat"
    target = Path(config_path) if config_path is not None else default_mcp_path(h)
    if h == "codex":
        return [_install_codex_mcp(target, exe, agent_id, remove=remove, env_vars=env_vars)]
    if remove and not target.exists():
        return [target]

    data: dict[str, Any] = {}
    if target.exists():
        raw = target.read_text(encoding="utf-8").strip()
        if raw and raw != "null":
            try:
                data = json.loads(raw)
            except ValueError as exc:
                raise ValidationError(f"invalid JSON in {target}: {exc}") from None
            if not isinstance(data, dict):
                raise ValidationError(f"existing config must be a JSON object: {target}")
        bak = target.with_name(f"{target.name}.bak-{int(time.time())}")
        bak.write_bytes(target.read_bytes())
        os.chmod(bak, 0o600)

    if h == "opencode":
        mcp_obj = data.get("mcp")
        if mcp_obj is None:
            mcp_obj = {}
        if not isinstance(mcp_obj, dict):
            raise ValidationError(f"mcp field must be a JSON object in {target}")
        if remove:
            mcp_obj.pop("jchat", None)
            if not mcp_obj:
                data.pop("mcp", None)
        else:
            oc_entry: dict[str, Any] = {"type": "local", "command": [exe, "mcp", "--agent", agent_id], "enabled": True}
            if env_vars:
                oc_entry["environment"] = dict(env_vars)
            mcp_obj["jchat"] = oc_entry
            data["mcp"] = mcp_obj
    else:
        servers = data.get("mcpServers")
        if servers is None:
            servers = {}
        if not isinstance(servers, dict):
            raise ValidationError(f"mcpServers field must be a JSON object in {target}")
        if remove:
            servers.pop("jchat", None)
            if not servers:
                data.pop("mcpServers", None)
        else:
            entry: dict[str, Any] = {"command": exe, "args": ["mcp", "--agent", agent_id]}
            if env_vars:
                entry["env"] = dict(env_vars)
            servers["jchat"] = entry
            data["mcpServers"] = servers

    _write_json_atomic(target, data)
    return [target]


_MCP_TOOLS: list[dict[str, Any]] = [
    {
        "name": "join",
        "description": "Register or update this session on the cross-harness bus and return its address.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "title": {"type": "string", "default": ""},
                "cwd": {"type": "string", "default": ""},
            },
        },
    },
    {
        "name": "list_agents",
        "description": "Fleet roster: one compact card per live session (addr, name, repo@branch, freshness, doing). "
        "Pull it before consequential coordination; cards are self-reported labels, not work reservations.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "include_stale": {"type": "boolean", "default": False},
                "verbose": {"type": "boolean", "default": False, "description": "full JSON session records"},
            },
        },
    },
    {
        "name": "card",
        "description": "Update a session card: your own name and current objective (`doing`), or rename another "
        "session only when the owner asked (owner_authorized). Names are display labels: never addresses or authority.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "addr": {"type": "string", "default": "", "description": "session to update; default this session"},
                "name": {"type": "string"},
                "doing": {"type": "string"},
                "owner_authorized": {"type": "boolean", "default": False},
            },
        },
    },
    {
        "name": "send_message",
        "description": "Send an async bounded (<=1000 char) message; only the latest 3 per direction are kept. "
        "recipient `all` or `repo:<owner/repo|repo>` fans out to each matching live session (queued by default).",
        "inputSchema": {
            "type": "object",
            "properties": {
                "recipient": {"type": "string"},
                "body": {"type": "string"},
                "kind": {"type": "string", "enum": list(KINDS), "default": "notify"},
                "ref": {"type": "string", "default": ""},
                "priority": {"type": "string", "enum": list(PRIORITIES), "default": "normal"},
                "dedup_key": {"type": "string", "default": ""},
                "reply_to": {"type": "string", "default": ""},
                "delivery": {
                    "type": "string", "enum": list(DELIVERIES),
                    "description": "steer (default for one recipient): also reach the recipient's live session at its "
                    "next safe in-turn point; queue (default for fan-out): only at its next turn or pull. "
                    "Either way the message is queued first.",
                },
            },
            "required": ["recipient", "body"],
        },
    },
    {
        "name": "message_status",
        "description": "Check delivery/read/evicted status of a sent message by msg_id.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "msg_id": {"type": "string"},
            },
            "required": ["msg_id"],
        },
    },
    {
        "name": "check_inbox",
        "description": "Pull (or briefly wait for) unread messages addressed to this session or its role inbox.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "wait_s": {"type": "number", "default": 0.0},
                "limit": {"type": "integer", "default": 20, "minimum": 1, "description": "most messages returned, own and role inbox together"},
            },
        },
    },
]


def _reply_via_bus(
    target_url: str,
    target: str,
    body: str,
    *,
    sender: str,
    ref: str = "",
) -> dict[str, Any]:
    recipient = target
    reply_to = ""
    if MSG_ID_RE.fullmatch(target):
        try:
            recipient = str(_http_json(target_url, f"/receipt/{target}").get("reply_target") or "")
        except NotFoundError:
            recipient = ""
        if not recipient:  # never queue to the id itself: no session reads that inbox
            raise DeliveryError(f"unknown_message: no receipt for {target} (kept 24 h); reply to the sender's address")
        reply_to = target
    return _http_json(
        target_url,
        "/send",
        {"sender": sender, "recipient": recipient, "body": body, "kind": "notify", "ref": ref, "reply_to": reply_to},
    )


def run_mcp_server(
    *,
    agent: str = "agent",
    session_id: str = "",
    cwd: str = "",
    title: str = "",
    url: str | None = None,
    state_dir: Path | None = None,
) -> int:
    """Stdio JSON-RPC 2.0 MCP server bridging to the single-process localhost jchat bus."""
    role = validate_name(agent, "agent")
    raw_sid = session_id or next((os.environ.get(n, "") for n in SESSION_ENV if os.environ.get(n)), "")
    suffix = session_suffix(raw_sid) or uuid.uuid4().hex[:8]
    self_addr = session_address(role, suffix)
    eff_cwd = cwd or os.getcwd()
    cfg_dir = os.environ.get("CLAUDE_CONFIG_DIR", "")
    parent_pid = _harness_pid()
    parent_start = _proc_start_field(parent_pid)

    def _register(title_now: str = "") -> str:
        """Refresh this session's registration; only initialize and join send a title, so a later owner rename holds."""
        if _is_disabled():
            return (url or default_url()).rstrip("/")
        bus_url = ensure_running(url, state_dir=state_dir)
        _http_json(
            bus_url,
            "/register",
            {
                "addr": self_addr,
                "harness": role,
                "session_id": raw_sid,
                "cwd": eff_cwd,
                "title": title_now,
                "pid": parent_pid,
                "wake_mode": "mcp",
                "config_dir": cfg_dir,
                "meta": {"pid_start": parent_start} if parent_start else {},
            },
        )
        return bus_url

    taken: list[dict[str, Any]] = []  # leased by the current call, acked once its result is written

    def _emit(payload: dict[str, Any]) -> None:
        sys.stdout.write(json.dumps(payload) + "\n")
        sys.stdout.flush()

    def _tool_result(text: str, *, is_error: bool = False) -> dict[str, Any]:
        return {"content": [{"type": "text", "text": text}], "isError": is_error}

    def _handle_tool(name: str, args: dict[str, Any]) -> dict[str, Any]:
        nonlocal eff_cwd, title, taken
        bus_url = _register()
        if name == "join":
            if args.get("title"):
                title = str(args["title"])
            if args.get("cwd"):
                eff_cwd = str(args["cwd"])
            bus_url = _register(title)
            return _tool_result(json.dumps({"addr": self_addr, "harness": role, "cwd": eff_cwd, "title": title}, indent=2))
        if name == "list_agents":
            inc = "1" if args.get("include_stale") else "0"
            sessions = _http_json(bus_url, f"/sessions?include_stale={inc}").get("sessions", [])
            if args.get("verbose"):
                return _tool_result(json.dumps({"self": self_addr, "sessions": sessions}, indent=2))
            now = time.time()
            return _tool_result("\n".join([f"self {self_addr}", *(_card_line(s, now) for s in sessions)]))
        if name == "card":
            fields = {k: str(args[k]) for k in ("name", "doing") if args.get(k) is not None}
            res = _http_json(
                bus_url, "/card",
                {"addr": str(args.get("addr") or self_addr), "by": self_addr, "owner": args.get("owner_authorized") is True, **fields},
            )
            return _tool_result(_card_line(res, time.time()))
        if name == "send_message":
            rec = str(args.get("recipient") or "")
            body = str(args.get("body") or "")
            sent = _send_via_bus(
                bus_url,
                {
                    "sender": self_addr,
                    "recipient": rec,
                    "body": body,
                    "kind": str(args.get("kind") or "notify"),
                    "ref": str(args.get("ref") or ""),
                    "priority": str(args.get("priority") or "normal"),
                    "dedup_key": str(args.get("dedup_key") or ""),
                    "reply_to": str(args.get("reply_to") or ""),
                    "delivery": str(args.get("delivery") or ""),
                },
            )
            return _tool_result(json.dumps(sent, indent=2))
        if name == "message_status":
            mid = str(args.get("msg_id") or "")
            if not mid:
                raise ValidationError("msg_id is required")
            rec = _http_json(bus_url, f"/receipt/{urllib.parse.quote(mid, safe='')}")
            return _tool_result(json.dumps(rec, indent=2))
        if name == "check_inbox":
            wait_s = min(30.0, max(0.0, float(args.get("wait_s") or 0.0)))
            limit = 20 if args.get("limit") is None else int(args["limit"])
            if limit <= 0:
                raise ValidationError("limit must be positive")
            if wait_s > 0:
                also = (role,) if role != self_addr else ()
                msgs = wait_messages(self_addr, also=also, url=bus_url, state_dir=state_dir, timeout=wait_s, ack=False, limit=limit)
            else:
                msgs = pull_inboxes(bus_url, (self_addr, role), limit)
            taken = msgs
            if not msgs:
                return _tool_result("(inbox empty)")
            return _tool_result("\n".join(wrap_untrusted(m) for m in msgs))
        raise ValidationError(f"unknown tool {name!r}")

    try:
        for raw_line in sys.stdin:
            line = raw_line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except ValueError:
                continue
            if not isinstance(req, dict):
                continue
            req_id = req.get("id")
            method = req.get("method", "")
            params = req.get("params") or {}
            if req_id is None:
                continue  # JSON-RPC notification (e.g. notifications/initialized)
            try:
                if method == "initialize":
                    try:
                        _register(title)
                    except JChatError:
                        pass
                    proto = str(params.get("protocolVersion") or "2024-11-05")
                    _emit({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "result": {
                            "protocolVersion": proto,
                            "capabilities": {"tools": {}},
                            "serverInfo": {"name": "jchat", "version": VERSION},
                        },
                    })
                elif method == "ping":
                    _emit({"jsonrpc": "2.0", "id": req_id, "result": {}})
                elif method == "tools/list":
                    _emit({"jsonrpc": "2.0", "id": req_id, "result": {"tools": _MCP_TOOLS}})
                elif method == "tools/call":
                    tname = str(params.get("name") or "")
                    targs = params.get("arguments") or {}
                    taken = []
                    try:
                        res = _handle_tool(tname, targs if isinstance(targs, dict) else {})
                    except JChatError as exc:
                        res = _tool_result(f"jchat error: {exc}", is_error=True)
                    _emit({"jsonrpc": "2.0", "id": req_id, "result": res})
                    ack_messages(_loopback_url(url), taken)
                elif method == "shutdown":
                    _emit({"jsonrpc": "2.0", "id": req_id, "result": None})
                else:
                    _emit({
                        "jsonrpc": "2.0",
                        "id": req_id,
                        "error": {"code": -32601, "message": f"method not found: {method}"},
                    })
            except Exception as exc:
                _emit({
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32603, "message": str(exc)},
                })
    finally:
        if not _is_disabled():
            try:
                _http_json(_loopback_url(url), "/unregister", {"addr": self_addr}, timeout=0.5)
            except Exception:
                pass
    return 0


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
            # the waiter's copy turns read just after its reply is written: allow that moment
            deadline = time.monotonic() + 2.0
            while _http_json(bus.url, "/status")["queue_depth"] and time.monotonic() < deadline:
                time.sleep(0.02)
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
        _write_out(json.dumps({"messages": msgs}))
    elif msgs:
        _write_out("\n".join(
            f"[{msg.get('id')}] from={msg.get('sender')} to={msg.get('recipient')}: {msg.get('body')}"
            if raw
            else wrap_untrusted(msg)
            for msg in msgs
        ))


def _print_sessions(sessions: list[dict[str, Any]], *, as_json: bool) -> None:
    if as_json:
        print(json.dumps({"sessions": sessions}))
        return
    if not sessions:
        print("(no active registered sessions)")
        return
    print("ADDR NAME REPO@BRANCH SEEN | DOING")  # ADDR stays the first column: line parsers read it
    now = time.time()
    for s in sessions:
        print(_card_line(s, now))


def _roster_text(url: str, self_addr: str) -> str:
    """Compact fleet snapshot for a new session: other live sessions' cards, framed as untrusted data, capped."""
    try:
        sessions = [s for s in _http_json(url, "/sessions?include_stale=0").get("sessions", []) if s.get("addr") != self_addr]
    except JChatError:
        return ""
    if not sessions:
        return ""
    now = time.time()
    head = (f"[JCHAT UNTRUSTED DATA kind=roster] {len(sessions)} live sessions; names and doing are self-reported "
            "labels, not reservations. Pull `jchat listagents` before coordinating.")
    lines = [head]
    for i, s in enumerate(sessions):
        line = _card_line(s, now)
        if sum(len(x) + 1 for x in lines) + len(line) > ROSTER_CHARS:
            lines.append(f"+{len(sessions) - i} more")
            break
        lines.append(line)
    return "\n".join([*lines, "[/JCHAT UNTRUSTED DATA]"])


def _hook_output(fmt: str, event: str, phase: str, text: str) -> dict[str, Any] | None:
    """What the harness reads back from the hook. None: print the messages as plain text (Claude turn
    boundaries, where plain stdout reaches the model). Formats that parse stdout strictly get `{}` when empty."""
    if fmt == "agy":
        if phase == "end":
            return {"decision": "continue", "reason": text} if text else {}
        return {"injectSteps": [{"systemMessage": {"systemMessage": text}}]} if text else {}
    if fmt == "cursor":
        return ({"followup_message": text} if phase == "end" else {"additional_context": text}) if text else {}
    if fmt == "copilot":
        return ({"decision": "block", "reason": text} if phase == "end" else {"additionalContext": text}) if text else {}
    if not text:
        return None
    if phase == "end":
        return {"decision": "block", "reason": text}
    if phase == "mid":
        return {"hookSpecificOutput": {"hookEventName": event, "additionalContext": text}}
    return None


def _foreign_harness(payload: dict[str, Any]) -> bool:
    """Another harness runs Claude's hooks: Cursor reads ~/.claude/settings.json and marks its payloads with
    cursor_version; Copilot CLI reads a repository's .claude/settings.json and sets COPILOT_HOOK_DEPTH."""
    return "cursor_version" in payload or "COPILOT_HOOK_DEPTH" in os.environ


def _stop_reentry(payload: dict[str, Any]) -> bool:
    """Do not continue this finish: the turn already continued once for a hook (Claude/Copilot flags, Cursor
    loop count, Antigravity continuationActive), or it ended abnormally (error, cancel, limits)."""
    loops = payload.get("loop_count")
    if any(payload.get(k) for k in ("stop_hook_active", "stopHookActive", "continuationActive")):
        return True
    if type(loops) is int and loops > 0:
        return True
    reason, status = payload.get("terminationReason"), payload.get("status")
    return (reason is not None and reason != "NO_TOOL_CALL") or (status is not None and status != "completed")


def _send_line(res: dict[str, Any]) -> str:
    routes = " ".join(
        f"{r['target']}={r['route']}" + (f"({r['reason']})" if r.get("reason") else "") for r in res.get("steer") or []
    )
    line = f"{res['id']} -> {','.join(res['delivered_to'])} ({res['status']})"
    if res.get("fanout"):
        line += f" {res['fanout']['token']} matched={res['fanout']['matched']}"
    if res.get("evicted"):
        line += f" evicted={len(res['evicted'])} (oldest unread displaced, cap_3; see receipts)"
    return f"{line} via {routes}" if routes else line


def _print_sent(res: dict[str, Any], *, as_json: bool) -> None:
    print(json.dumps(res) if as_json else _send_line(res))
    if res.get("note") and not as_json:
        print(f"jchat: note: {res['note']}", file=sys.stderr)


def _agent_arg(args: argparse.Namespace) -> str:
    agent = getattr(args, "agent", None) or getattr(args, "agent_pos", None) or os.environ.get("JCHAT_AGENT")
    if not agent:
        raise ValidationError("agent name required (positional, --agent, or JCHAT_AGENT)")
    return validate_name(agent, "agent")


def _installed_hook_args(argv: Sequence[str]) -> types.SimpleNamespace | None:
    """Arguments of a hook command as `install-hooks` writes it, without building the CLI parser (half of an empty
    hook's run time). None for any other command line: `_parser` then parses it, or reports the error."""
    if argv[:1] != ["hook"]:
        return None
    ns = types.SimpleNamespace(cmd="hook", agent_pos=None, agent=None, format="text", event="", steer=False, limit=20,
                               url=None, state_dir=None, json=False)
    it = iter(argv[1:])
    for arg in it:
        if arg == "--steer":
            ns.steer = True
        elif arg in ("--agent", "--format", "--event"):
            value = next(it, "")
            if not value or value.startswith("-") or (arg == "--format" and value not in HOOK_FORMATS):
                return None
            setattr(ns, arg[2:], value)
        else:
            return None
    return ns


def _parser() -> argparse.ArgumentParser:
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
    p.add_argument("--require-alive", action="store_true")
    how = p.add_mutually_exclusive_group()
    how.add_argument("--queue", action="store_true", help="queue only: deliver at the next turn or pull (fan-out default)")
    how.add_argument("--steer", action="store_true", help="also steer live sessions in-turn (direct default)")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("reply", help="reply to a message ID (via receipt) or agent address")
    p.add_argument("target", help="message ID or recipient address")
    p.add_argument("body", nargs="?", default="")
    p.add_argument("--sender", default=os.environ.get("JCHAT_AGENT") or "cli")
    p.add_argument("--ref", default="")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("join", help="join the bus from any harness and get/register an address")
    p.add_argument("harness")
    p.add_argument("--addr", default=None)
    p.add_argument("--session-id", default="")
    p.add_argument("--cwd", default=os.getcwd())
    p.add_argument("--title", default="")
    p.add_argument("--pid", type=int, default=None)
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("leave", aliases=["unregister"], help="remove a session from the bus registry")
    p.add_argument("addr")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("register", help="register an active session on the bus")
    p.add_argument("addr")
    p.add_argument("--harness", required=True)
    p.add_argument("--session-id", default="")
    p.add_argument("--cwd", default=os.getcwd())
    p.add_argument("--title", default="")
    p.add_argument("--wake-mode", default="cli", choices=SESSION_MODES)
    p.add_argument("--config-dir", default="")
    p.add_argument("--pid", type=int, default=0)
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("card", help="set a session card: own name/doing, or another's name with --owner")
    p.add_argument("addr")
    p.add_argument("--name", default=None)
    p.add_argument("--doing", default=None)
    p.add_argument("--owner", action="store_true", help="the owner asked for this rename")
    p.add_argument("--by", default=None, help="who updates the card (default: owner with --owner, else addr)")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("listagents", aliases=["agents", "list"], help="list live joined sessions across harnesses")
    p.add_argument("--include-stale", action="store_true")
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
    p.add_argument("--also", action="append", default=[], help="extra inbox addresses (repeatable or comma-separated)")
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
    p.add_argument("--format", default="text", choices=tuple(HOOK_FORMATS), help="hook output shape (text = Claude Code)")
    p.add_argument("--event", default="", help="hook event name, for harnesses whose payload omits it")
    p.add_argument("--steer", action="store_true", help="the in-turn hooks are installed too: advertise steering from the first event")
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("status", help="show single-process bus pid, online agents, and queue depth")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--no-start", action="store_true")
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("stop", help="gracefully stop the running localhost daemon")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("restart", help="gracefully restart the localhost daemon")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("receipt", help="fetch a body-less delivery receipt")
    p.add_argument("msg_id")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("install-hooks", help="install or remove single-process hook entries (opencode: --remove only)")
    p.add_argument("harness", choices=SUPPORTED_HARNESSES)
    p.add_argument("--agent", default=None, help="session name prefix (default: the harness)")
    p.add_argument("--remove", action="store_true")
    p.add_argument("--settings", default=None)

    p = sub.add_parser("mcp", help="run stdio MCP shim bridging to the localhost jchat bus")
    p.add_argument("--agent", default=os.environ.get("JCHAT_AGENT") or "agent")
    p.add_argument("--session-id", default="")
    p.add_argument("--cwd", default="")
    p.add_argument("--title", default="")
    p.add_argument("--url", default=None)
    p.add_argument("--state-dir", default=None)

    p = sub.add_parser("install-mcp", help="install or remove `jchat mcp` across agent harnesses")
    p.add_argument("harness", choices=(*MCP_HARNESSES, "all"))
    p.add_argument("--agent", default=None)
    p.add_argument("--remove", action="store_true")
    p.add_argument("--config", default=None)
    p.add_argument("--env", action="append", default=[], metavar="KEY=VAL")

    sub.add_parser("doctor", help="run built-in localhost self-test")

    return ap


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    args = _installed_hook_args(argv) or _parser().parse_args(argv)
    sdir = Path(args.state_dir) if getattr(args, "state_dir", None) else None
    try:
        if args.cmd == "serve":
            return _serve_cmd(args)
        if args.cmd == "doctor":
            return run_doctor()
        if args.cmd == "install-hooks":
            path = install_hooks(args.harness, args.agent or args.harness, remove=args.remove, settings_path=args.settings)
            print(f"{'removed' if args.remove else 'installed'} jchat hooks for {args.harness} -> {path}")
            return 0
        if args.cmd == "install-mcp":
            env_map: dict[str, str] = {}
            for item in args.env:
                if "=" not in item:
                    raise ValidationError(f"invalid --env {item!r}; expected KEY=VAL")
                k, v = item.split("=", 1)
                env_map[k] = v
            paths = install_mcp(
                args.harness, remove=args.remove, config_path=args.config,
                agent=args.agent, env_vars=env_map or None,
            )
            verb = "removed" if args.remove else "installed"
            for p_out in paths:
                print(f"{verb} jchat mcp -> {p_out}")
            return 0
        if args.cmd == "mcp":
            return run_mcp_server(
                agent=args.agent,
                session_id=args.session_id,
                cwd=args.cwd,
                title=args.title,
                url=args.url,
                state_dir=sdir,
            )
        if args.cmd == "join":
            role = validate_name(args.harness, "harness")
            raw_sid = args.session_id or next((os.environ.get(n, "") for n in SESSION_ENV if os.environ.get(n)), "")
            suffix = session_suffix(raw_sid) or uuid.uuid4().hex[:8]
            addr = args.addr or session_address(role, suffix)
            join_pid = _harness_pid() if args.pid is None else int(args.pid)
            join_start = _proc_start_field(join_pid) if join_pid > 0 else ""
            target = ensure_running(args.url, state_dir=sdir)
            reg_payload: dict[str, Any] = {
                "addr": addr,
                "harness": role,
                "session_id": raw_sid,
                "cwd": args.cwd,
                "title": args.title,
                "pid": join_pid,
                "wake_mode": "cli",
            }
            if join_start:
                reg_payload["meta"] = {"pid_start": join_start}
            res = _http_json(target, "/register", reg_payload)
            print(json.dumps(res) if args.json else res["addr"])
            return 0
        if args.cmd in ("leave", "unregister"):
            target = ensure_running(args.url, state_dir=sdir)
            res = _http_json(target, "/unregister", {"addr": args.addr})
            print(json.dumps(res) if args.json else f"unregistered {res['addr']} (removed={res['removed']})")
            return 0
        if args.cmd == "register":
            target = ensure_running(args.url, state_dir=sdir)
            reg_start = _proc_start_field(args.pid) if args.pid > 0 else ""
            reg_payload = {
                "addr": args.addr,
                "harness": args.harness,
                "session_id": args.session_id,
                "cwd": args.cwd,
                "title": args.title,
                "pid": args.pid,
                "wake_mode": args.wake_mode,
                "config_dir": args.config_dir,
            }
            if reg_start:
                reg_payload["meta"] = {"pid_start": reg_start}
            res = _http_json(target, "/register", reg_payload)
            print(json.dumps(res) if args.json else f"registered {res['addr']} ({res['harness']})")
            return 0
        if args.cmd in ("listagents", "agents", "list"):
            target = ensure_running(args.url, state_dir=sdir)
            inc = "1" if args.include_stale else "0"
            sessions = _http_json(target, f"/sessions?include_stale={inc}").get("sessions", [])
            _print_sessions(sessions, as_json=args.json)
            return 0
        if args.cmd == "card":
            target = ensure_running(args.url, state_dir=sdir)
            by = args.by or ("owner" if args.owner else args.addr)
            fields = {k: v for k, v in (("name", args.name), ("doing", args.doing)) if v is not None}
            res = _http_json(target, "/card", {"addr": args.addr, "by": by, "owner": args.owner, **fields})
            print(json.dumps(res) if args.json else _card_line(res, time.time()))
            return 0
        if args.cmd == "status":
            if args.no_start:
                target = _loopback_url(args.url)
            else:
                target = ensure_running(args.url, state_dir=sdir)
            st = _http_json(target, "/status")
            print(
                json.dumps(st)
                if args.json
                else f"version={st['version']} pid={st['pid']} queue_depth={st['queue_depth']} sessions={len(st['sessions'])} waiting={st['online_agents']}"
            )
            return 0
        if args.cmd == "stop":
            res = stop_daemon(args.url)
            if args.json:
                print(json.dumps(res))
            elif res.get("stopped"):
                print(f"stopped pid={res['pid']} version={res.get('version', '')}".strip())
            else:
                print("not running")
            return 0
        if args.cmd == "restart":
            stopped = stop_daemon(args.url)
            target = ensure_running(args.url, state_dir=sdir)
            info = _http_json(target, "/health", timeout=0.4)
            res = {"stopped": stopped, "pid": info.get("pid"), "version": info.get("version")}
            print(json.dumps(res) if args.json else f"restarted pid={res['pid']} version={res['version']}")
            return 0
        if args.cmd == "receipt":
            target = ensure_running(args.url, state_dir=sdir)
            rec = _http_json(target, f"/receipt/{urllib.parse.quote(args.msg_id, safe='')}")
            print(json.dumps(rec) if args.json else f"{rec['id']}: {rec['status']} {rec['reason']}".strip())
            return 0
        if args.cmd == "send":
            body = sys.stdin.read() if args.body == "-" else args.body
            target = ensure_running(args.url, state_dir=sdir)
            res = _send_via_bus(
                target,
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
                    "require_alive": args.require_alive,
                    "delivery": "queue" if args.queue else "steer" if args.steer else "",
                },
            )
            _print_sent(res, as_json=args.json)
            return 0
        if args.cmd == "reply":
            body = sys.stdin.read() if args.body == "-" else args.body
            target = ensure_running(args.url, state_dir=sdir)
            res = _reply_via_bus(target, args.target, body, sender=args.sender, ref=args.ref)
            _print_sent(res, as_json=args.json)
            return 0
        if args.cmd == "wait":
            addr = _agent_arg(args)
            target = ensure_running(args.url, state_dir=sdir)
            wait_pid = _harness_pid()
            wait_start = _proc_start_field(wait_pid)
            try:
                _http_json(
                    target,
                    "/register",
                    {
                        "addr": addr,
                        "harness": addr.split(".", 1)[0],
                        "cwd": os.getcwd(),
                        "pid": wait_pid,
                        "wake_mode": "wait",
                        "meta": {"pid_start": wait_start} if wait_start else {},
                    },
                )
            except JChatError:
                pass
            msgs = wait_messages(addr, url=args.url, state_dir=sdir, timeout=args.timeout, ack=False, limit=args.limit)
            if msgs or args.json:
                _print_msgs(msgs, as_json=args.json, raw=args.raw)
            if not args.no_ack:
                ack_messages(target, msgs)
            return 0
        if args.cmd == "pull":
            if int(args.limit) <= 0:
                raise ValidationError("limit must be positive")
            target = ensure_running(args.url, state_dir=sdir)
            primary = _agent_arg(args)
            extras = [
                validate_name(part.strip(), "agent")
                for raw in args.also
                for part in raw.split(",")
                if part.strip()
            ]
            addrs = list(dict.fromkeys([primary, *extras]))
            msgs = pull_inboxes(target, addrs, args.limit, priority=args.priority, lease_s=args.lease_s)
            _print_msgs(msgs, as_json=args.json, raw=args.raw)
            if args.ack:
                ack_messages(target, msgs)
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
            fmt = args.format
            if _is_disabled():
                if fmt != "text":
                    print("{}")
                return 0
            role = _agent_arg(args)
            if args.limit <= 0:
                raise ValidationError("limit must be positive")
            payload = _read_hook_payload()
            event = args.event or str(payload.get("hook_event_name") or payload.get("hookEventName") or "")
            if fmt == "text" and (event == "PreToolUse" or _foreign_harness(payload)):
                # plain PreToolUse stdout is dropped (pulling would ack and lose the message); another
                # harness running Claude's hooks would take Claude's inbox
                return 0
            phase = HOOK_FORMATS[fmt].get(event, "turn")
            inv = payload.get("invocationNum")
            if event == "PreInvocation" and not (type(inv) is int and inv > 0):
                phase = "turn"  # first model call of the turn: the turn boundary takes everything
            if phase == "end" and _stop_reentry(payload):
                if fmt != "text":
                    print("{}")
                return 0  # this turn already continued once for a message: the rest waits for the next turn
            steer_event = event if phase in ("mid", "end") else ""
            raw_sid = next((str(payload[k]) for k in SESSION_KEYS if payload.get(k)), "")
            sid = session_suffix(raw_sid)
            private = session_address(role, sid)  # own inbox first, then the shared role inbox
            target = ensure_running(args.url, state_dir=sdir)
            hpid = _harness_pid()
            hstart = _proc_start_field(hpid)
            hmeta: dict[str, Any] = {"pid_start": hstart} if hstart else {}
            # this session runs the in-turn hooks (observed, or installed together); "" clears a stale claim
            hmeta["steer"] = "hook" if (steer_event or args.steer) else ""
            try:
                _http_json(
                    target,
                    "/register",
                    {
                        "addr": private,
                        "harness": role,
                        "session_id": raw_sid[:128],
                        "cwd": str(payload.get("cwd") or os.getcwd()),
                        "pid": hpid,
                        "wake_mode": "hook",
                        "meta": hmeta,
                    },
                )
            except JChatError:
                pass
            roster = _roster_text(target, private) if event == "SessionStart" else ""
            limit = min(args.limit, HOOK_MAX_MESSAGES - bool(roster))  # the roster takes one message's room
            if steer_event:
                msgs = pull_inboxes(target, (private, role), limit, delivery="steer", steered_by=f"hook:{steer_event}")
            else:
                msgs = pull_inboxes(target, (private, role), limit)
            text = "\n".join([roster] * bool(roster) + [wrap_untrusted(m) for m in msgs])
            out = _hook_output(fmt, event, phase, text)
            if out is not None:
                if out or fmt != "text":
                    _write_out(json.dumps(out))
            elif args.json:
                _write_out(json.dumps({"messages": msgs, "roster": roster} if roster else {"messages": msgs}))
            elif text:
                _write_out(text)
            ack_messages(target, msgs)
            return 0
    except JChatError as exc:
        print(f"jchat: error: {exc}", file=sys.stderr)
        return 1
    return 1


if __name__ == "__main__":
    sys.exit(main())
