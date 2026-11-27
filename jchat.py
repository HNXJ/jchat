#!/usr/bin/env python3
"""jchat: a minimal localhost message bus for coordinating agents.

Standard library only. Messages live in one SQLite file and are exposed
through a small JSON HTTP API. Network settings come only from environment
variables. See README.md for details.
"""

from __future__ import annotations

import argparse
import hmac
import json
import os
import re
import socketserver
import sqlite3
import sys
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

__version__ = "0.1.0"

LOOPBACK = "127.0.0.1"
WILDCARD_ADDRESSES = frozenset({"0" + ".0" * 3, "::"})
DEFAULT_PORT = 8765
DEFAULT_URL = f"http://{LOOPBACK}:{DEFAULT_PORT}"
MAX_BODY_BYTES = 64 * 1024
MAX_REQUEST_BYTES = 128 * 1024
MAX_NAME_LEN = 64
MAX_READ_LIMIT = 1000
PEER_BATCH = MAX_READ_LIMIT
ENV_KEY = "JCHAT_KEY"
ENV_BIND = "JCHAT_BIND"
ENV_ALLOW_IPS = "JCHAT_ALLOW_IPS"
ENV_PEERS = "JCHAT_PEERS"
_NAME_RE = re.compile(r"[A-Za-z0-9_.:-]+")

SCHEMA = """
CREATE TABLE IF NOT EXISTS messages (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL,
    channel TEXT,
    sender TEXT,
    role TEXT,
    body TEXT
);
"""


class ConfigError(Exception):
    """A refused configuration, such as a malformed peer URL."""


class JChatError(Exception):
    """Client-side failure: server unreachable or an error reply."""


class HttpError(Exception):
    def __init__(self, status, message):
        super().__init__(message)
        self.status = status
        self.message = message


def default_db_path():
    return os.environ.get("JCHAT_DB") or os.path.join(
        os.path.expanduser("~"), ".jchat", "jchat.db")


def parse_list(text):
    """Split a comma-separated setting into its non-empty, stripped items."""
    return [item.strip() for item in (text or "").split(",") if item.strip()]


def source_allowed(addr, allow_list):
    """Loopback clients are always allowed; others must be listed."""
    return addr == LOOPBACK or addr in allow_list


def settings_from_env(environ=None):
    """Read the network settings from the environment, as make_server keywords."""
    env = os.environ if environ is None else environ
    return {
        "key": env.get(ENV_KEY) or None,
        "bind": env.get(ENV_BIND) or LOOPBACK,
        "allow_ips": parse_list(env.get(ENV_ALLOW_IPS)),
        "peers": parse_list(env.get(ENV_PEERS)),
    }


def check_name(value, field):
    if (not isinstance(value, str) or len(value) > MAX_NAME_LEN
            or not _NAME_RE.fullmatch(value)):
        raise HttpError(400, f"{field} must be 1-{MAX_NAME_LEN} characters from A-Za-z0-9_.:-")
    return value


def _check_peer_url(peer):
    try:
        parts = urllib.parse.urlsplit(peer)
        parts.port  # raises ValueError for a malformed port
    except ValueError:
        raise ConfigError(f"{ENV_PEERS} entry is not a valid URL: {peer!r}") from None
    if parts.scheme not in ("http", "https") or not parts.hostname:
        raise ConfigError(f"{ENV_PEERS} entry must look like http://host:port, got {peer!r}")


def _check_config(bind, key, allow_ips, peers):
    if bind in WILDCARD_ADDRESSES:
        raise ConfigError(f"{ENV_BIND} must not be a wildcard address")
    if bind != LOOPBACK and not (key and allow_ips):
        raise ConfigError(f"{ENV_BIND}={bind} needs both {ENV_KEY} and {ENV_ALLOW_IPS} set")
    for peer in peers:
        _check_peer_url(peer)


class Store:
    """One SQLite connection guarded by a lock."""

    def __init__(self, path):
        self.path = path
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        self._lock = threading.Lock()
        self._conn = sqlite3.connect(path, check_same_thread=False, timeout=30)
        self._conn.row_factory = sqlite3.Row
        with self._lock:
            self._conn.execute("PRAGMA journal_mode=WAL")
            self._conn.execute(SCHEMA)
            self._conn.commit()

    def insert(self, channel, sender, role, body, ts=None):
        ts = time.time() if ts is None else ts
        with self._lock:
            cur = self._conn.execute(
                "INSERT INTO messages (ts, channel, sender, role, body) VALUES (?, ?, ?, ?, ?)",
                (ts, channel, sender, role, body))
            self._conn.commit()
            return cur.lastrowid, ts

    def insert_relayed(self, channel, sender, role, body, ts):
        """Insert a message pulled from a peer unless it is already stored."""
        with self._lock:
            hit = self._conn.execute(
                "SELECT 1 FROM messages WHERE ts=? AND channel=? AND sender=? AND body=? LIMIT 1",
                (ts, channel, sender, body)).fetchone()
            if hit:
                return False
            self._conn.execute(
                "INSERT INTO messages (ts, channel, sender, role, body) VALUES (?, ?, ?, ?, ?)",
                (ts, channel, sender, role, body))
            self._conn.commit()
            return True

    def read(self, channel, since, limit):
        sql = "SELECT id, ts, channel, sender, role, body FROM messages WHERE id > ?"
        args = [since]
        if channel is not None:
            sql += " AND channel = ?"
            args.append(channel)
        sql += " ORDER BY id ASC LIMIT ?"
        args.append(limit)
        with self._lock:
            rows = self._conn.execute(sql, args).fetchall()
        return [dict(r) for r in rows]

    def channels(self):
        with self._lock:
            rows = self._conn.execute(
                "SELECT channel AS name, COUNT(*) AS count, MAX(id) AS last_id "
                "FROM messages GROUP BY channel ORDER BY channel").fetchall()
        return [dict(r) for r in rows]

    def close(self):
        with self._lock:
            self._conn.close()


class _Handler(BaseHTTPRequestHandler):
    server_version = f"jchat/{__version__}"

    def log_message(self, fmt, *args):
        if self.server.verbose:
            sys.stderr.write(f"{self.address_string()} {fmt % args}\n")

    def do_GET(self):
        self._dispatch("GET")

    def do_POST(self):
        self._dispatch("POST")

    def _dispatch(self, method):
        if not source_allowed(self.client_address[0], self.server.allow_ips):
            self._reply(403, {"error": "source address not allowed"})
            return
        if not self._authorized():
            self._reply(401, {"error": "unauthorized"},
                        {"WWW-Authenticate": 'Bearer realm="jchat"'})
            return
        parts = urllib.parse.urlsplit(self.path)
        query = urllib.parse.parse_qs(parts.query, keep_blank_values=True)
        try:
            status, payload = self._route(method, parts.path, query)
        except HttpError as exc:
            status, payload = exc.status, {"error": exc.message}
        self._reply(status, payload)

    def _authorized(self):
        key = self.server.key
        if key is None:
            return True
        header = self.headers.get("Authorization", "")
        if not header.startswith("Bearer "):
            return False
        presented = header[len("Bearer "):].encode("utf-8")
        return hmac.compare_digest(presented, key.encode("utf-8"))

    def _route(self, method, path, query):
        routes = {
            "/health": {"GET": self._health},
            "/channels": {"GET": self._channels},
            "/read": {"GET": self._read},
            "/send": {"POST": self._send},
        }
        if path not in routes:
            raise HttpError(404, "not found")
        handler = routes[path].get(method)
        if handler is None:
            raise HttpError(405, "method not allowed")
        return handler(query)

    def _health(self, query):
        return 200, {"ok": True, "version": __version__}

    def _channels(self, query):
        return 200, {"channels": self.server.store.channels()}

    def _read(self, query):
        channel = _opt_param(query, "channel")
        if channel is not None:
            check_name(channel, "channel")
        since = _int_param(query, "since", 0, 0, None)
        limit = _int_param(query, "limit", 100, 1, MAX_READ_LIMIT)
        return 200, {"messages": self.server.store.read(channel, since, limit)}

    def _send(self, query):
        obj = self._read_json()
        channel = check_name(obj.get("channel"), "channel")
        sender = check_name(obj.get("sender"), "sender")
        role = obj.get("role") or ""
        if not isinstance(role, str) or len(role) > MAX_NAME_LEN:
            raise HttpError(400, f"role must be a string of at most {MAX_NAME_LEN} characters")
        body = obj.get("body")
        try:
            size = len(body.encode("utf-8")) if isinstance(body, str) else -1
        except UnicodeEncodeError:
            raise HttpError(400, "body is not valid UTF-8")
        if size < 0 or size > MAX_BODY_BYTES:
            raise HttpError(400, "body must be a string of at most 64 KiB")
        msg_id, ts = self.server.store.insert(channel, sender, role, body)
        return 200, {"id": msg_id, "ts": ts}

    def _read_json(self):
        length_hdr = self.headers.get("Content-Length")
        if length_hdr is None:
            raise HttpError(411, "Content-Length required")
        try:
            length = int(length_hdr)
        except ValueError:
            raise HttpError(400, "bad Content-Length")
        if length < 0:
            raise HttpError(400, "bad Content-Length")
        if length > MAX_REQUEST_BYTES:
            raise HttpError(413, "request body too large")
        raw = self.rfile.read(length)
        try:
            obj = json.loads(raw.decode("utf-8"))
        except (UnicodeDecodeError, ValueError):
            raise HttpError(400, "body is not valid JSON")
        if not isinstance(obj, dict):
            raise HttpError(400, "body must be a JSON object")
        return obj

    def _reply(self, status, payload, headers=None):
        data = json.dumps(payload).encode("utf-8")
        self.send_response(status)
        self.send_header("Content-Type", "application/json; charset=utf-8")
        self.send_header("Content-Length", str(len(data)))
        for key, value in (headers or {}).items():
            self.send_header(key, value)
        self.end_headers()
        self.wfile.write(data)


def _opt_param(query, name):
    values = query.get(name)
    return values[0] if values else None


def _int_param(query, name, default, lo, hi):
    raw = _opt_param(query, name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError:
        raise HttpError(400, f"{name} must be an integer")
    if value < lo:
        raise HttpError(400, f"{name} must be >= {lo}")
    if hi is not None:
        value = min(value, hi)
    return value


class JChatServer(ThreadingHTTPServer):
    daemon_threads = True

    def __init__(self, bind, port, store, key=None, allow_ips=(), verbose=False):
        self.store = store
        self.key = key
        self.allow_ips = tuple(allow_ips)
        self.verbose = verbose
        self.peer_links = []
        super().__init__((bind, port), _Handler)

    def server_bind(self):
        # Skip HTTPServer's getfqdn() lookup, which can stall on some hosts.
        socketserver.TCPServer.server_bind(self)
        self.server_name = str(self.server_address[0])
        self.server_port = self.server_address[1]

    def server_close(self):
        for link in self.peer_links:
            link.stop()
        for link in self.peer_links:
            link.join(timeout=0.5)
        super().server_close()
        self.store.close()


class PeerLink(threading.Thread):
    """Polls one peer's /read and copies new messages into the local store."""

    def __init__(self, url, store, key=None, interval=2.0):
        super().__init__(name=f"jchat-peer-{url}", daemon=True)
        self.url = url.rstrip("/")
        self.label = urllib.parse.urlsplit(self.url).netloc.rsplit("@", 1)[-1]
        self.store = store
        self.key = key
        self.interval = interval
        self.cursor = 0
        self._stop = threading.Event()
        self._last_error = None

    def stop(self):
        self._stop.set()

    def run(self):
        while not self._stop.is_set():
            try:
                fetched = self.poll_once()
                self._last_error = None
            except Exception as exc:  # keep the link alive; report changes only
                fetched = 0
                message = str(exc)
                if message != self._last_error:
                    sys.stderr.write(f"jchat: peer {self.label}: {message}\n")
                    self._last_error = message
            if fetched < PEER_BATCH:
                self._stop.wait(self.interval)

    def poll_once(self):
        params = {"since": self.cursor, "limit": PEER_BATCH}
        url = _url(self.url, "/read", params)
        messages = _call("GET", url, self.key)["messages"]
        for msg in messages:
            self.cursor = max(self.cursor, msg["id"])
            if "@" in msg["sender"]:
                continue  # already relayed once; never re-relay
            self.store.insert_relayed(msg["channel"], f"{msg['sender']}@{self.label}",
                                      msg["role"], msg["body"], msg["ts"])
        return len(messages)


def make_server(port=DEFAULT_PORT, db_path=None, *, key=None, bind=LOOPBACK,
                allow_ips=(), peers=(), verbose=False, peer_interval=2.0):
    """Create (and bind) a server. Call serve_forever(), then server_close().

    All settings are checked before the database is opened or a socket is bound.
    """
    key = key or None
    bind = bind or LOOPBACK
    if isinstance(allow_ips, str):
        allow_ips = parse_list(allow_ips)
    if isinstance(peers, str):
        peers = parse_list(peers)
    allow_ips = tuple(allow_ips)
    peers = tuple(peers)
    _check_config(bind, key, allow_ips, peers)
    store = Store(db_path or default_db_path())
    try:
        server = JChatServer(bind, port, store, key, allow_ips, verbose)
    except OSError:
        store.close()
        raise
    for peer in peers:
        link = PeerLink(peer, store, key, peer_interval)
        server.peer_links.append(link)
        link.start()
    return server


# ---- client -----------------------------------------------------------------

def _base(url):
    return (url or os.environ.get("JCHAT_URL") or DEFAULT_URL).rstrip("/")


def _key():
    return os.environ.get(ENV_KEY) or None


def _url(base, path, params=None):
    url = base.rstrip("/") + path
    if params:
        url += "?" + urllib.parse.urlencode(params)
    return url


def _error_text(exc):
    try:
        return json.loads(exc.read().decode("utf-8")).get("error", exc.reason)
    except (ValueError, AttributeError, UnicodeDecodeError):
        return str(exc.reason)


def _call(method, url, key, payload=None, timeout=10.0):
    headers = {"Accept": "application/json"}
    data = None
    if payload is not None:
        data = json.dumps(payload).encode("utf-8")
        headers["Content-Type"] = "application/json"
    if key:
        headers["Authorization"] = "Bearer " + key
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
    except urllib.error.HTTPError as exc:
        raise JChatError(f"server returned HTTP {exc.code}: {_error_text(exc)}") from None
    except OSError as exc:  # URLError and timeouts are OSError subclasses
        reason = getattr(exc, "reason", exc)
        raise JChatError(f"cannot reach jchat at {url}: {reason}") from None
    try:
        return json.loads(raw.decode("utf-8"))
    except ValueError:
        raise JChatError("server sent a non-JSON reply") from None


def health(url=None):
    return _call("GET", _url(_base(url), "/health"), _key())


def send(channel, sender, body, role="", url=None):
    payload = {"channel": channel, "sender": sender, "role": role, "body": body}
    return _call("POST", _url(_base(url), "/send"), _key(), payload)


def read(channel=None, since=0, limit=100, url=None):
    params = {"since": since, "limit": limit}
    if channel is not None:
        params["channel"] = channel
    return _call("GET", _url(_base(url), "/read", params), _key())["messages"]


def channels(url=None):
    return _call("GET", _url(_base(url), "/channels"), _key())["channels"]


# ---- command line -----------------------------------------------------------

def format_message(msg):
    who = f"{msg['sender']}({msg['role']})" if msg["role"] else msg["sender"]
    return f"#{msg['id']} [{msg['channel']}] {who}: {msg['body']}"


def _env(name):
    return os.environ.get(name) or None


def _add_client_args(parser):
    parser.add_argument("--url", default=None,
                        help=f"server URL (default env JCHAT_URL or {DEFAULT_URL})")


def build_parser():
    parser = argparse.ArgumentParser(prog="jchat", description="Minimal localhost message bus for agents.")
    parser.add_argument("--version", action="version", version=f"jchat {__version__}")
    sub = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    s = sub.add_parser("serve", help="run the message server (network settings come from JCHAT_KEY, "
                                     "JCHAT_BIND, JCHAT_ALLOW_IPS and JCHAT_PEERS)")
    s.add_argument("--port", type=int, default=DEFAULT_PORT)
    s.add_argument("--db", default=None, help="SQLite path (default env JCHAT_DB or ~/.jchat/jchat.db)")
    s.add_argument("--verbose", action="store_true", help="log each request")

    s = sub.add_parser("send", help="post a message")
    s.add_argument("channel")
    s.add_argument("body", help="message text, or - to read stdin")
    s.add_argument("--sender", default=None, help="sender name (default env JCHAT_SENDER or anon)")
    s.add_argument("--role", default="")
    _add_client_args(s)

    s = sub.add_parser("read", help="print messages")
    s.add_argument("channel", nargs="?", default=None, help="channel (default all)")
    s.add_argument("--since", type=int, default=0, help="only ids greater than this")
    s.add_argument("--limit", type=int, default=100)
    s.add_argument("--json", action="store_true", help="print raw JSON")
    _add_client_args(s)

    s = sub.add_parser("tail", help="print new messages as they arrive")
    s.add_argument("channel", nargs="?", default=None, help="channel (default all)")
    s.add_argument("--since", type=int, default=0)
    s.add_argument("--interval", type=float, default=1.0, help="poll seconds")
    _add_client_args(s)

    s = sub.add_parser("channels", help="list channels")
    _add_client_args(s)
    return parser


def cmd_serve(args):
    server = make_server(args.port, args.db, verbose=args.verbose, **settings_from_env())
    host, port = server.server_address[0], server.server_address[1]
    print(f"jchat {__version__} serving http://{host}:{port} db={server.store.path} "
          f"auth={'on' if server.key else 'off'} allow_ips={len(server.allow_ips)} "
          f"peers={len(server.peer_links)}",
          file=sys.stderr, flush=True)
    try:
        server.serve_forever()
    finally:
        server.server_close()
    return 0


def cmd_send(args):
    body = args.body
    if body == "-":
        body = sys.stdin.read()
        if body.endswith("\n"):
            body = body[:-1]
    sender = args.sender or _env("JCHAT_SENDER") or "anon"
    res = send(args.channel, sender, body, role=args.role, url=args.url)
    print(f"sent #{res['id']}")
    return 0


def cmd_read(args):
    msgs = read(args.channel, args.since, args.limit, url=args.url)
    if args.json:
        print(json.dumps({"messages": msgs}))
    else:
        for msg in msgs:
            print(format_message(msg))
    return 0


def cmd_tail(args):
    if args.interval <= 0:
        raise JChatError("--interval must be positive")
    cursor = args.since
    try:
        while True:
            for msg in read(args.channel, cursor, MAX_READ_LIMIT, url=args.url):
                print(format_message(msg), flush=True)
                cursor = max(cursor, msg["id"])
            time.sleep(args.interval)
    except KeyboardInterrupt:
        pass
    return 0


def cmd_channels(args):
    chans = channels(url=args.url)
    if not chans:
        print("no channels")
    for chan in chans:
        print(f"{chan['name']:<24} {chan['count']:>8}  last_id={chan['last_id']}")
    return 0


COMMANDS = {"serve": cmd_serve, "send": cmd_send, "read": cmd_read,
            "tail": cmd_tail, "channels": cmd_channels}


def main(argv=None):
    args = build_parser().parse_args(argv)
    try:
        return COMMANDS[args.command](args)
    except ConfigError as exc:
        print(f"jchat: {exc}", file=sys.stderr)
        return 2
    except (JChatError, sqlite3.Error, OSError) as exc:
        print(f"jchat: error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
