"""Stdlib-only HTTP client for jchat v0.2 with optional HMAC-SHA256 signing."""

from __future__ import annotations

import hashlib
import hmac
import json
import os
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from typing import Any

from .schema import (
    AuthError,
    DEFAULT_LEASE_S,
    DEFAULT_PORT,
    DEFAULT_TTL_S,
    DeliveryError,
    Envelope,
    JChatError,
    PRIORITIES,
    ValidationError,
    validate_envelope,
    validate_name,
    validate_ref,
)


def _extract_error(exc: urllib.error.HTTPError) -> str:
    try:
        raw = exc.read().decode("utf-8", errors="replace")
        data = json.loads(raw)
        if isinstance(data, dict):
            return str(data.get("error") or data.get("reason") or data.get("detail") or exc.reason)
    except Exception:
        pass
    return str(exc.reason)


class Client:
    """HTTP client for a jchat v0.2 node."""

    def __init__(
        self,
        url: str | None = None,
        key: str | None = None,
        timeout: float = 10.0,
    ) -> None:
        resolved_url = url if url is not None else os.environ.get("JCHAT_URL")
        if not resolved_url:
            resolved_url = f"http://127.0.0.1:{DEFAULT_PORT}"
        self.url = resolved_url.rstrip("/")
        resolved_key = key if key is not None else os.environ.get("JCHAT_KEY")
        self.key: str | None = resolved_key or None
        self.timeout = float(timeout)

    def _sign_headers(self, body: bytes, method: str = "", path: str = "") -> dict[str, str]:
        if not self.key:
            return {}
        ts = str(int(time.time()))
        nonce = uuid.uuid4().hex
        if method or path:
            msg = f"{ts}.{nonce}.{method.upper()}.{path}.".encode("utf-8") + body
        else:
            msg = f"{ts}.{nonce}.".encode("utf-8") + body
        sig = hmac.new(self.key.encode("utf-8"), msg, hashlib.sha256).hexdigest()
        return {
            "X-JChat-Ts": ts,
            "X-JChat-Nonce": nonce,
            "X-JChat-Sig": sig,
        }

    def _request(
        self,
        method: str,
        path: str,
        payload: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        target = f"{self.url}{path}"
        headers: dict[str, str] = {"Accept": "application/json"}
        data: bytes | None = None
        if payload is not None:
            data = json.dumps(payload).encode("utf-8")
            headers["Content-Type"] = "application/json"
        body_bytes = data if data is not None else b""
        clean_path = urllib.parse.urlsplit(path).path
        headers.update(self._sign_headers(body_bytes, method=method, path=clean_path))

        req = urllib.request.Request(target, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=self.timeout) as resp:
                raw = resp.read()
        except urllib.error.HTTPError as exc:
            detail = _extract_error(exc)
            if exc.code in (401, 403):
                raise AuthError(f"HTTP {exc.code}: {detail}") from None
            if exc.code == 400:
                raise ValidationError(f"HTTP {exc.code}: {detail}") from None
            if exc.code in (422, 502, 503, 504):
                raise DeliveryError(f"HTTP {exc.code}: {detail}") from None
            raise JChatError(f"HTTP {exc.code}: {detail}") from None
        except OSError as exc:
            reason = getattr(exc, "reason", exc)
            raise JChatError(f"cannot reach jchat at {target}: {reason}") from None

        try:
            parsed = json.loads(raw.decode("utf-8"))
        except ValueError:
            raise JChatError("server sent a non-JSON reply") from None
        if not isinstance(parsed, dict):
            raise JChatError("server sent a non-object JSON reply")
        return parsed

    def health(self) -> dict[str, Any]:
        return self._request("GET", "/health")

    def register(
        self,
        agent: str,
        callback_url: str = "",
        pid: int | None = None,
        task: str = "",
        ref: str = "",
        unregister: bool = False,
    ) -> dict[str, Any]:
        validate_name(agent, "agent")
        if ref:
            validate_ref(ref)
        payload: dict[str, Any] = {
            "agent": agent,
            "callback_url": callback_url,
            "task": task,
            "ref": ref,
            "unregister": bool(unregister),
        }
        if pid is not None:
            payload["pid"] = int(pid)
        return self._request("POST", "/register", payload)

    def ping(self, agent: str) -> dict[str, Any]:
        validate_name(agent, "agent")
        return self._request("POST", "/ping", {"agent": agent})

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
        env = validate_envelope(
            Envelope(
                sender=sender,
                recipient=recipient,
                kind=kind,
                body=body,
                ref=ref,
                priority=priority,
                ttl_s=ttl_s,
                dedup_key=dedup_key,
                reply_to=reply_to,
            )
        )
        payload = env.to_dict()
        payload["require_online"] = bool(require_online)
        return self._request("POST", "/send", payload)

    def pull(
        self,
        agent: str,
        limit: int = 20,
        priority: str | None = None,
        lease_s: float = DEFAULT_LEASE_S,
    ) -> list[dict[str, Any]]:
        validate_name(agent, "agent")
        if limit <= 0:
            raise ValidationError("limit must be positive")
        if lease_s <= 0:
            raise ValidationError("lease_s must be positive")
        if priority is not None and priority not in PRIORITIES:
            raise ValidationError(f"invalid priority {priority!r}; expected {PRIORITIES}")
        payload: dict[str, Any] = {
            "agent": agent,
            "limit": int(limit),
            "lease_s": float(lease_s),
        }
        if priority is not None:
            payload["priority"] = priority
        res = self._request("POST", "/pull", payload)
        msgs = res.get("messages", [])
        if not isinstance(msgs, list):
            raise JChatError("server returned invalid messages list")
        return msgs

    def ack_read(self, msg_id: str, agent: str) -> dict[str, Any]:
        if not isinstance(msg_id, str) or not msg_id:
            raise ValidationError("msg_id must be a non-empty string")
        validate_name(agent, "agent")
        return self._request("POST", "/ack", {"id": msg_id, "agent": agent, "status": "read"})

    def receipt(self, msg_id: str) -> dict[str, Any]:
        if not isinstance(msg_id, str) or not msg_id:
            raise ValidationError("msg_id must be a non-empty string")
        quoted = urllib.parse.quote(msg_id, safe="")
        return self._request("GET", f"/receipt/{quoted}")

    def status(self) -> dict[str, Any]:
        return self._request("GET", "/status")
