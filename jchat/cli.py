"""Command-line interface and built-in doctor self-test for jchat v0.2."""

from __future__ import annotations

import argparse
import importlib
import json
import os
import sqlite3
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

from .client import Client
from .hooks import SUPPORTED_HARNESSES, install_hooks, run_hook_pull
from .mcp import _make_callback_server, serve_mcp
from .schema import (
    DEFAULT_LEASE_S,
    DEFAULT_PORT,
    DEFAULT_TTL_S,
    JChatError,
    KINDS,
    MAX_BODY,
    PRIORITIES,
    VERSION,
    ValidationError,
    wrap_untrusted,
)


def _resolve_agent(positional: str | None, flag: str | None) -> str:
    agent = flag or positional or os.environ.get("JCHAT_AGENT")
    if not agent:
        raise ValidationError("agent is required (pass positional/flag or set JCHAT_AGENT)")
    return agent


def _node_url_and_start(node: Any) -> str:
    if hasattr(node, "start") and callable(node.start):
        node.start()
    elif hasattr(node, "serve_forever") and callable(node.serve_forever):
        t = threading.Thread(target=node.serve_forever, daemon=True)
        t.start()

    url = getattr(node, "url", None)
    if isinstance(url, str) and url:
        return url.rstrip("/")
    port = getattr(node, "port", None)
    if not port and hasattr(node, "server_address"):
        port = node.server_address[1]
    elif not port and hasattr(node, "server") and hasattr(node.server, "server_address"):
        port = node.server.server_address[1]
    if not port:
        raise RuntimeError("could not determine bound port from Node")
    return f"http://127.0.0.1:{port}"


def _shutdown_node(node: Any) -> None:
    for method in ("stop", "shutdown", "close", "server_close"):
        fn = getattr(node, method, None)
        if callable(fn):
            try:
                fn()
            except Exception:
                pass


def _cmd_serve(args: argparse.Namespace) -> int:
    node_mod = importlib.import_module("jchat.node")
    Node = getattr(node_mod, "Node")
    port = args.port if args.port is not None else None
    node = Node.from_env(db_path=args.db, port=port) if hasattr(Node, "from_env") else Node(
        db_path=args.db, port=args.port or DEFAULT_PORT
    )
    try:
        if hasattr(node, "serve_forever") and callable(node.serve_forever):
            url = getattr(node, "url", None) or f"http://127.0.0.1:{getattr(node, 'port', args.port)}"
            print(f"jchat {VERSION} serving {url}", file=sys.stderr, flush=True)
            node.serve_forever()
        elif hasattr(node, "start") and callable(node.start):
            url = _node_url_and_start(node)
            print(f"jchat {VERSION} serving {url}", file=sys.stderr, flush=True)
            stop_event = threading.Event()
            try:
                stop_event.wait()
            except KeyboardInterrupt:
                pass
        else:
            raise RuntimeError("Node exposes neither serve_forever() nor start()")
    finally:
        _shutdown_node(node)
    return 0


def _cmd_send(args: argparse.Namespace) -> int:
    body = args.body
    if body == "-":
        body = sys.stdin.read()
        if body.endswith("\n"):
            body = body[:-1]
    sender = args.sender or os.environ.get("JCHAT_SENDER") or os.environ.get("JCHAT_AGENT") or "anon"
    client = Client(url=args.url)
    res = client.send(
        sender,
        args.recipient,
        body,
        kind=args.kind,
        ref=args.ref,
        priority=args.priority,
        ttl_s=args.ttl_s,
        dedup_key=args.dedup_key,
        reply_to=args.reply_to,
        require_online=args.require_online,
    )
    if args.json:
        print(json.dumps(res))
    else:
        print(f"sent {res.get('id', '?')} status={res.get('status', '?')}")
    return 0


def _cmd_pull(args: argparse.Namespace) -> int:
    agent = _resolve_agent(args.agent_pos, args.agent)
    client = Client(url=args.url)
    msgs = client.pull(agent, limit=args.limit, priority=args.priority, lease_s=args.lease_s)
    if args.json:
        print(json.dumps({"messages": msgs}))
    elif args.raw:
        for msg in msgs:
            print(f"[{msg.get('id', '?')}] {msg.get('sender', '?')} ({msg.get('kind', 'notify')}): {msg.get('body', '')}")
    else:
        for msg in msgs:
            print(wrap_untrusted(msg))
    if args.ack:
        for msg in msgs:
            mid = msg.get("id")
            if mid:
                client.ack_read(str(mid), agent)
    return 0


def _cmd_ack(args: argparse.Namespace) -> int:
    agent = _resolve_agent(args.agent_pos, args.agent)
    client = Client(url=args.url)
    res = client.ack_read(args.msg_id, agent)
    if args.json:
        print(json.dumps(res))
    else:
        print(f"acked {res.get('id', args.msg_id)} status={res.get('status', 'read')} deleted={res.get('deleted', False)}")
    return 0


def _cmd_status(args: argparse.Namespace) -> int:
    client = Client(url=args.url)
    res = client.status()
    if args.json:
        print(json.dumps(res))
    else:
        print(
            f"node={res.get('node', '?')} netmode={res.get('netmode', '?')} "
            f"queue_depth={res.get('queue_depth', 0)}"
        )
        for ag in res.get("agents", []):
            state = "online" if ag.get("online") else "offline"
            task = f" task={ag['task']}" if ag.get("task") else ""
            print(f"  {ag.get('agent', '?')}: {state}{task}")
    return 0


def _cmd_register(args: argparse.Namespace) -> int:
    client = Client(url=args.url)
    res = client.register(
        args.agent,
        callback_url=args.callback or "",
        pid=args.pid,
        task=args.task or "",
        ref=args.ref or "",
        unregister=bool(args.unregister),
    )
    if args.json:
        print(json.dumps(res))
    else:
        print(f"agent={res.get('agent', args.agent)} online={res.get('online', False)}")
    return 0


def _cmd_ping(args: argparse.Namespace) -> int:
    agent = _resolve_agent(args.agent_pos, args.agent)
    client = Client(url=args.url)
    res = client.ping(agent)
    if args.json:
        print(json.dumps(res))
    else:
        print(f"agent={res.get('agent', agent)} online={res.get('online', False)} rtt_ms={res.get('rtt_ms')}")
    return 0


def _cmd_receipt(args: argparse.Namespace) -> int:
    client = Client(url=args.url)
    res = client.receipt(args.msg_id)
    if args.json:
        print(json.dumps(res))
    else:
        print(
            f"id={res.get('id', args.msg_id)} status={res.get('status', '?')} "
            f"reason={res.get('reason', '')}"
        )
    return 0


def _cmd_mcp(args: argparse.Namespace) -> int:
    agent = _resolve_agent(None, args.agent)
    return serve_mcp(agent, url=args.url, register_on_start=not args.no_register)


def _cmd_hook(args: argparse.Namespace) -> int:
    agent = _resolve_agent(None, args.agent)
    return run_hook_pull(
        agent,
        url=args.url,
        priority=args.priority,
        auto_ack=not args.no_ack,
        strict=args.strict,
    )


def _cmd_install_hooks(args: argparse.Namespace) -> int:
    agent = _resolve_agent(None, args.agent)
    path = install_hooks(
        args.harness,
        agent,
        url=args.url,
        remove=args.remove,
        settings_path=args.settings_path,
    )
    action = "removed" if args.remove else "installed"
    print(f"{action} {args.harness} hooks for {agent}: {path}")
    return 0


def _cmd_doctor(args: argparse.Namespace) -> int:
    try:
        if sys.version_info < (3, 15):
            raise RuntimeError(f"Python >= 3.15 required, got {sys.version.split()[0]}")

        node_mod = importlib.import_module("jchat.node")
        importlib.import_module("jchat.net")
        client_mod = importlib.import_module("jchat.client")
        Node = getattr(node_mod, "Node")
        ClientCls = getattr(client_mod, "Client")

        with tempfile.TemporaryDirectory(prefix="jchat-doctor-") as tmpdir:
            db_path = Path(tmpdir) / "doctor.db"
            node = Node(db_path=str(db_path), port=0)
            cb_srv = _make_callback_server("doctor-agent")
            cb_thread = threading.Thread(target=cb_srv.serve_forever, daemon=True)
            cb_thread.start()
            cb_url = f"http://127.0.0.1:{cb_srv.server_address[1]}/ping"

            try:
                node_url = _node_url_and_start(node)
                client = ClientCls(url=node_url, timeout=5.0)

                deadline = time.monotonic() + 3.0
                while True:
                    try:
                        h = client.health()
                        if h.get("ok"):
                            break
                    except Exception:
                        if time.monotonic() >= deadline:
                            raise
                        time.sleep(0.05)

                reg = client.register("doctor-agent", callback_url=cb_url, pid=os.getpid())
                if not reg.get("ok"):
                    raise AssertionError(f"register failed: {reg}")

                pong = client.ping("doctor-agent")
                if pong.get("online") is not True:
                    raise AssertionError(f"expected online=True, got {pong}")

                sent = client.send("doctor-sender", "doctor-agent", "doctor self-test")
                msg_id = sent.get("id")
                if not msg_id:
                    raise AssertionError(f"send returned no id: {sent}")

                pulled = client.pull("doctor-agent")
                if len(pulled) != 1 or pulled[0].get("id") != msg_id:
                    raise AssertionError(f"unexpected pull result: {pulled}")

                ack = client.ack_read(msg_id, "doctor-agent")
                if ack.get("status") != "read" or not ack.get("deleted"):
                    raise AssertionError(f"unexpected ack result: {ack}")

                with sqlite3.connect(db_path) as conn:
                    row = conn.execute(
                        "SELECT COUNT(*) FROM messages WHERE id = ?",
                        (msg_id,),
                    ).fetchone()
                if not row or row[0] != 0:
                    raise AssertionError(f"message row {msg_id} was not hard-deleted")

                rejected = False
                try:
                    client.send("doctor-sender", "doctor-agent", "x" * (MAX_BODY + 1))
                except ValidationError:
                    rejected = True
                if not rejected:
                    raise AssertionError("1001-char body was not rejected")
            finally:
                try:
                    cb_srv.shutdown()
                finally:
                    cb_srv.server_close()
                _shutdown_node(node)

        print("DOCTOR: PASS")
        return 0
    except Exception as exc:
        print(f"DOCTOR: FAIL: {exc}", file=sys.stderr)
        return 1


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="jchat",
        description="Decentralized signal & notification bus for coordinating AI agents.",
    )
    parser.add_argument("--version", action="version", version=f"jchat {VERSION}")
    sub = parser.add_subparsers(dest="command", required=True, metavar="COMMAND")

    p = sub.add_parser("serve", help="run a jchat v0.2 node server")
    p.add_argument("--port", type=int, default=None)
    p.add_argument("--db", default=None, help="SQLite path (default env JCHAT_DB or ~/.jchat/jchat.db)")
    p.add_argument("--verbose", action="store_true")

    p = sub.add_parser("register", help="register or unregister a live agent")
    p.add_argument("agent")
    p.add_argument("--callback", default="")
    p.add_argument("--pid", type=int, default=None)
    p.add_argument("--task", default="")
    p.add_argument("--ref", default="")
    p.add_argument("--unregister", action="store_true")
    p.add_argument("--url", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("send", help="send a signal or pointer message")
    p.add_argument("recipient")
    p.add_argument("body", nargs="?", default="", help="message body (<= 1000 chars) or '-' for stdin")
    p.add_argument("--sender", default=None)
    p.add_argument("--kind", default="notify", choices=KINDS)
    p.add_argument("--ref", default="")
    p.add_argument("--priority", default="normal", choices=PRIORITIES)
    p.add_argument("--ttl-s", type=int, default=DEFAULT_TTL_S)
    p.add_argument("--dedup-key", default="")
    p.add_argument("--reply-to", default="")
    p.add_argument("--require-online", action="store_true")
    p.add_argument("--url", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("pull", help="pull queued messages for an agent")
    p.add_argument("agent_pos", nargs="?", default=None, metavar="agent")
    p.add_argument("--agent", default=None)
    p.add_argument("--limit", type=int, default=20)
    p.add_argument("--priority", default=None, choices=PRIORITIES)
    p.add_argument("--lease-s", type=float, default=float(DEFAULT_LEASE_S))
    p.add_argument("--ack", action="store_true", help="acknowledge read after printing")
    p.add_argument("--raw", action="store_true", help="print plain summary without untrusted wrapper")
    p.add_argument("--url", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("ack", help="acknowledge a leased message as read (hard-deletes row)")
    p.add_argument("msg_id")
    p.add_argument("agent_pos", nargs="?", default=None, metavar="agent")
    p.add_argument("--agent", default=None)
    p.add_argument("--url", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("status", help="show node status, queue depth, and agent state")
    p.add_argument("--url", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("ping", help="probe live agent status")
    p.add_argument("agent_pos", nargs="?", default=None, metavar="agent")
    p.add_argument("--agent", default=None)
    p.add_argument("--url", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("receipt", help="fetch a body-less delivery receipt")
    p.add_argument("msg_id")
    p.add_argument("--url", default=None)
    p.add_argument("--json", action="store_true")

    p = sub.add_parser("mcp", help="run stdio MCP server with live loopback callback")
    p.add_argument("--agent", default=None)
    p.add_argument("--url", default=None)
    p.add_argument("--no-register", action="store_true")

    p = sub.add_parser("hook", help="pull messages for a harness hook invocation")
    p.add_argument("--agent", default=None)
    p.add_argument("--url", default=None)
    p.add_argument("--priority", default=None, choices=PRIORITIES)
    p.add_argument("--no-ack", action="store_true")
    p.add_argument("--strict", action="store_true")

    p = sub.add_parser("install-hooks", help="install or remove harness hook/MCP wiring")
    p.add_argument("harness", choices=SUPPORTED_HARNESSES)
    p.add_argument("--agent", default=None)
    p.add_argument("--url", default=f"http://127.0.0.1:{DEFAULT_PORT}")
    p.add_argument("--remove", action="store_true")
    p.add_argument("--settings-path", default=None)

    sub.add_parser("doctor", help="run built-in loopback self-test")
    return parser


_DISPATCH = {
    "serve": _cmd_serve,
    "register": _cmd_register,
    "send": _cmd_send,
    "pull": _cmd_pull,
    "ack": _cmd_ack,
    "status": _cmd_status,
    "ping": _cmd_ping,
    "receipt": _cmd_receipt,
    "mcp": _cmd_mcp,
    "hook": _cmd_hook,
    "install-hooks": _cmd_install_hooks,
    "doctor": _cmd_doctor,
}


def main(argv: list[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    try:
        return _DISPATCH[args.command](args)
    except (JChatError, ValueError, OSError) as exc:
        print(f"jchat: error: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    sys.exit(main())
