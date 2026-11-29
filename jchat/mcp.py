"""Stdlib-only JSON-RPC 2.0 MCP stdio server and live loopback /ping callback."""

from __future__ import annotations

import json
import os
import sys
import threading
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any, TextIO

from .client import Client
from .schema import (
    DEFAULT_LEASE_S,
    DEFAULT_TTL_S,
    JChatError,
    KINDS,
    MAX_BODY,
    PRIORITIES,
    VERSION,
    validate_name,
    wrap_untrusted,
)

MCP_PROTOCOL_VERSION = "2024-11-05"


def _make_callback_server(agent_id: str) -> ThreadingHTTPServer:
    """Create a loopback HTTP server on 127.0.0.1:0 answering GET/POST /ping."""

    class _PingHandler(BaseHTTPRequestHandler):
        def log_message(self, format: str, *args: Any) -> None:
            return

        def _handle_ping(self, nonce: str | None = None) -> None:
            payload: dict[str, Any] = {"ok": True, "agent": agent_id}
            if nonce:
                payload["nonce"] = nonce
            body = json.dumps(payload).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def do_GET(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            if parsed.path != "/ping":
                self.send_error(404)
                return
            qs = urllib.parse.parse_qs(parsed.query)
            nonce = (qs.get("nonce") or [None])[0]
            self._handle_ping(nonce=nonce)

        def do_POST(self) -> None:
            parsed = urllib.parse.urlsplit(self.path)
            if parsed.path != "/ping":
                self.send_error(404)
                return
            nonce: str | None = None
            try:
                length = int(self.headers.get("Content-Length") or 0)
            except ValueError:
                length = 0
            if length > 0:
                raw = self.rfile.read(min(length, 4096))
                try:
                    data = json.loads(raw.decode("utf-8"))
                    if isinstance(data, dict) and data.get("nonce"):
                        nonce = str(data["nonce"])
                except Exception:
                    pass
            self._handle_ping(nonce=nonce)

    class _LoopbackHTTPServer(ThreadingHTTPServer):
        daemon_threads = True
        allow_reuse_address = True

    return _LoopbackHTTPServer(("127.0.0.1", 0), _PingHandler)


def _tool_definitions() -> list[dict[str, Any]]:
    return [
        {
            "name": "jchat_send",
            "description": "Send a signal/pointer message (body <= 1000 chars) to a jchat agent.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "recipient": {"type": "string", "description": "Target agent name."},
                    "body": {"type": "string", "maxLength": MAX_BODY, "default": ""},
                    "sender": {"type": "string", "description": "Sender name (defaults to this MCP agent)."},
                    "kind": {"type": "string", "enum": list(KINDS), "default": "notify"},
                    "ref": {"type": "string", "default": ""},
                    "priority": {"type": "string", "enum": list(PRIORITIES), "default": "normal"},
                    "ttl_s": {"type": "integer", "default": DEFAULT_TTL_S},
                    "dedup_key": {"type": "string", "default": ""},
                    "reply_to": {"type": "string", "default": ""},
                    "require_online": {"type": "boolean", "default": False},
                },
                "required": ["recipient"],
            },
        },
        {
            "name": "jchat_pull",
            "description": "Pull queued messages for an agent, wrapped as untrusted data.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "agent": {"type": "string", "description": "Agent to pull for (defaults to this MCP agent)."},
                    "limit": {"type": "integer", "default": 20},
                    "priority": {"type": "string", "enum": list(PRIORITIES)},
                    "lease_s": {"type": "integer", "default": DEFAULT_LEASE_S},
                    "auto_ack": {"type": "boolean", "default": True},
                },
            },
        },
        {
            "name": "jchat_ack_read",
            "description": "Acknowledge a leased message as read (hard-deletes from queue).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "id": {"type": "string", "description": "Message ID to acknowledge."},
                    "agent": {"type": "string", "description": "Agent acknowledging the message."},
                },
                "required": ["id"],
            },
        },
        {
            "name": "jchat_status",
            "description": "Get node status, netmode, queue depth, and agent online state.",
            "inputSchema": {
                "type": "object",
                "properties": {},
            },
        },
        {
            "name": "jchat_ping",
            "description": "Probe whether an agent is live/online via callback handshake or PID.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "agent": {"type": "string", "description": "Target agent name."},
                },
                "required": ["agent"],
            },
        },
    ]


class MCPDispatcher:
    """JSON-RPC 2.0 dispatcher for jchat MCP tools."""

    def __init__(self, agent_id: str, client: Client) -> None:
        self.agent_id = validate_name(agent_id, "agent_id")
        self.client = client

    def _call_tool(self, name: str, args: dict[str, Any]) -> dict[str, Any]:
        if name == "jchat_send":
            sender = str(args.get("sender") or self.agent_id)
            recipient = str(args.get("recipient") or "")
            res = self.client.send(
                sender,
                recipient,
                str(args.get("body", "")),
                kind=str(args.get("kind") or "notify"),
                ref=str(args.get("ref") or ""),
                priority=str(args.get("priority") or "normal"),
                ttl_s=int(args["ttl_s"]) if args.get("ttl_s") is not None else DEFAULT_TTL_S,
                dedup_key=str(args.get("dedup_key") or ""),
                reply_to=str(args.get("reply_to") or ""),
                require_online=bool(args.get("require_online", False)),
            )
            return {
                "content": [{"type": "text", "text": json.dumps(res)}],
                "isError": False,
            }

        if name == "jchat_pull":
            target = str(args.get("agent") or self.agent_id)
            limit = int(args["limit"]) if args.get("limit") is not None else 20
            priority = str(args["priority"]) if args.get("priority") is not None else None
            lease_s = float(args["lease_s"]) if args.get("lease_s") is not None else float(DEFAULT_LEASE_S)
            auto_ack = True if args.get("auto_ack") is None else bool(args["auto_ack"])

            msgs = self.client.pull(target, limit=limit, priority=priority, lease_s=lease_s)
            if msgs:
                wrapped = [wrap_untrusted(m) for m in msgs]
                text = "\n\n".join(wrapped)
            else:
                text = "No messages."

            # Prepare complete tool output BEFORE acknowledging read (hard delete).
            result = {
                "content": [{"type": "text", "text": text}],
                "isError": False,
            }
            if auto_ack and msgs:
                for m in msgs:
                    mid = m.get("id")
                    if mid:
                        self.client.ack_read(str(mid), target)
            return result

        if name == "jchat_ack_read":
            mid = str(args.get("id") or args.get("msg_id") or "")
            target = str(args.get("agent") or self.agent_id)
            res = self.client.ack_read(mid, target)
            return {
                "content": [{"type": "text", "text": json.dumps(res)}],
                "isError": False,
            }

        if name == "jchat_status":
            res = self.client.status()
            return {
                "content": [{"type": "text", "text": json.dumps(res)}],
                "isError": False,
            }

        if name == "jchat_ping":
            target = str(args.get("agent") or self.agent_id)
            res = self.client.ping(target)
            return {
                "content": [{"type": "text", "text": json.dumps(res)}],
                "isError": False,
            }

        raise KeyError(name)

    def handle_message(self, req: dict[str, Any]) -> dict[str, Any] | None:
        req_id = req.get("id")
        is_notification = "id" not in req
        method = req.get("method")
        params = req.get("params")
        if params is None:
            params = {}

        if method == "notifications/initialized" or (
            isinstance(method, str) and method.startswith("notifications/") and is_notification
        ):
            return None

        if not isinstance(method, str):
            if is_notification:
                return None
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "error": {"code": -32600, "message": "Invalid Request"},
            }

        if method == "initialize":
            proto = MCP_PROTOCOL_VERSION
            if isinstance(params, dict) and isinstance(params.get("protocolVersion"), str):
                proto = params["protocolVersion"]
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {
                    "protocolVersion": proto,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "jchat", "version": VERSION},
                },
            }

        if method == "ping":
            return {"jsonrpc": "2.0", "id": req_id, "result": {}}

        if method == "tools/list":
            return {
                "jsonrpc": "2.0",
                "id": req_id,
                "result": {"tools": _tool_definitions()},
            }

        if method == "tools/call":
            if not isinstance(params, dict) or not isinstance(params.get("name"), str):
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "Invalid params"},
                }
            tool_name = params["name"]
            tool_args = params.get("arguments") or {}
            if not isinstance(tool_args, dict):
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": "Tool arguments must be an object"},
                }
            try:
                tool_result = self._call_tool(tool_name, tool_args)
            except KeyError:
                return {
                    "jsonrpc": "2.0",
                    "id": req_id,
                    "error": {"code": -32602, "message": f"Unknown tool: {tool_name}"},
                }
            except (JChatError, ValueError, TypeError) as exc:
                tool_result = {
                    "content": [{"type": "text", "text": f"Error: {exc}"}],
                    "isError": True,
                }
            return {"jsonrpc": "2.0", "id": req_id, "result": tool_result}

        if is_notification:
            return None
        return {
            "jsonrpc": "2.0",
            "id": req_id,
            "error": {"code": -32601, "message": f"Method not found: {method}"},
        }


def serve_mcp(
    agent_id: str,
    url: str | None = None,
    key: str | None = None,
    *,
    stdin: TextIO | None = None,
    stdout: TextIO | None = None,
    register_on_start: bool = True,
) -> int:
    """Run the MCP stdio server with a live loopback /ping callback server."""
    validate_name(agent_id, "agent_id")
    in_stream = sys.stdin if stdin is None else stdin
    out_stream = sys.stdout if stdout is None else stdout
    client = Client(url=url, key=key)

    httpd = _make_callback_server(agent_id)
    port = httpd.server_address[1]
    callback_url = f"http://127.0.0.1:{port}/ping"
    srv_thread = threading.Thread(target=httpd.serve_forever, daemon=True)
    srv_thread.start()

    if register_on_start:
        try:
            client.register(agent_id, callback_url=callback_url, pid=os.getpid())
        except Exception:
            # Best-effort so MCP stdio still starts if the local node boots later.
            pass

    dispatcher = MCPDispatcher(agent_id, client)
    try:
        for raw_line in in_stream:
            line = raw_line.strip()
            if not line:
                continue
            try:
                req = json.loads(line)
            except ValueError:
                err = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32700, "message": "Parse error"},
                }
                out_stream.write(json.dumps(err) + "\n")
                out_stream.flush()
                continue

            if not isinstance(req, dict):
                err = {
                    "jsonrpc": "2.0",
                    "id": None,
                    "error": {"code": -32600, "message": "Invalid Request"},
                }
                out_stream.write(json.dumps(err) + "\n")
                out_stream.flush()
                continue

            resp = dispatcher.handle_message(req)
            if resp is not None:
                out_stream.write(json.dumps(resp) + "\n")
                out_stream.flush()
    finally:
        if register_on_start:
            try:
                client.register(agent_id, unregister=True)
            except Exception:
                pass
        try:
            httpd.shutdown()
        finally:
            httpd.server_close()
    return 0


def main(argv: list[str] | None = None) -> int:
    import argparse

    ap = argparse.ArgumentParser(description="Run the jchat MCP stdio server.")
    ap.add_argument("--agent", default=None)
    ap.add_argument("--url", default=None)
    ap.add_argument("--no-register", action="store_true")
    args = ap.parse_args(argv)
    agent = args.agent or os.environ.get("JCHAT_AGENT") or "mcp-agent"
    return serve_mcp(agent, url=args.url, register_on_start=not args.no_register)


if __name__ == "__main__":
    sys.exit(main())
