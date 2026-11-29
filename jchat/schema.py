"""Shared envelope schema, constants, validation, and untrusted-data wrapping for jchat v0.2."""

from __future__ import annotations

import math
import re
import time
import uuid
from dataclasses import asdict, dataclass, field
from typing import Any

VERSION = "0.2.0"
MAX_BODY = 1000
DEFAULT_PORT = 8765
DEFAULT_TTL_S = 86400
DEFAULT_LEASE_S = 30
MAX_HOP_TTL = 1

REF_PREFIXES = ("git:", "gh:", "drive:", "file:", "https:")
KINDS = ("notify", "verify", "claim", "ask", "status")
PRIORITIES = ("normal", "urgent")
STATES = ("queued", "delivered", "read", "failed")
NETMODES = ("localhost", "allowlist", "tailscale", "cloud")

NAME_RE = re.compile(r"^[A-Za-z0-9_.:@-]{1,96}\Z")
_SECRET_RE = re.compile(r"(?i)(?:bearer\s+[A-Za-z0-9._-]+|[?&](?:token|key|secret|auth)=[^\s&]+)")


class JChatError(Exception):
    """Base error for jchat."""


class ValidationError(JChatError):
    """Raised when an envelope, name, bind address, or ref fails validation."""


class AuthError(JChatError):
    """Raised when HMAC authentication, key, or mesh allowlist checks fail."""


class DeliveryError(JChatError):
    """Raised when message delivery fails (offline, unreachable, TTL expired)."""


def validate_name(value: str, label: str = "name") -> str:
    """Validate an agent, node, or target name."""
    if not isinstance(value, str) or not NAME_RE.match(value):
        raise ValidationError(f"invalid {label}: {value!r}")
    return value


def validate_ref(ref: str) -> str:
    """Validate an optional resource pointer (`git:`, `gh:`, `drive:`, `file:`, `https:`)."""
    if ref == "":
        return ""
    if not isinstance(ref, str) or len(ref) > 512 or "\n" in ref or "\r" in ref:
        raise ValidationError("invalid ref length or newline")
    if not ref.startswith(REF_PREFIXES):
        raise ValidationError(f"ref must start with one of {REF_PREFIXES}")
    if _SECRET_RE.search(ref):
        raise ValidationError("ref must not carry embedded tokens or secrets")
    return ref


@dataclass(slots=True)
class Envelope:
    """Signal-only jchat message envelope (`body <= 1000` chars)."""

    sender: str
    recipient: str
    kind: str = "notify"
    body: str = ""
    ref: str = ""
    priority: str = "normal"
    ttl_s: int = DEFAULT_TTL_S
    dedup_key: str = ""
    reply_to: str = ""
    origin_node: str = ""
    hop_ttl: int = MAX_HOP_TTL
    id: str = field(default_factory=lambda: uuid.uuid4().hex)
    created_ts: float = field(default_factory=time.time)

    def to_dict(self) -> dict[str, Any]:
        return asdict(self)

    @classmethod
    def from_dict(cls, raw: dict[str, Any]) -> Envelope:
        if not isinstance(raw, dict):
            raise ValidationError("envelope payload must be a JSON object")
        return cls(
            id=str(raw.get("id") or uuid.uuid4().hex),
            sender=str(raw.get("sender") or ""),
            recipient=str(raw.get("recipient") or ""),
            kind=str(raw.get("kind") or "notify"),
            body=raw.get("body", ""),
            ref=str(raw.get("ref") or ""),
            priority=str(raw.get("priority") or "normal"),
            ttl_s=int(raw.get("ttl_s") if raw.get("ttl_s") is not None else DEFAULT_TTL_S),
            dedup_key=str(raw.get("dedup_key") or ""),
            reply_to=str(raw.get("reply_to") or ""),
            origin_node=str(raw.get("origin_node") or ""),
            hop_ttl=int(raw.get("hop_ttl") if raw.get("hop_ttl") is not None else MAX_HOP_TTL),
            created_ts=float(raw.get("created_ts") or time.time()),
        )


def validate_envelope(raw: Envelope | dict[str, Any]) -> Envelope:
    """Validate and normalize an Envelope or dict."""
    env = raw if isinstance(raw, Envelope) else Envelope.from_dict(raw)
    validate_name(env.sender, "sender")
    validate_name(env.recipient, "recipient")
    if env.kind not in KINDS:
        raise ValidationError(f"invalid kind {env.kind!r}; expected {KINDS}")
    if env.priority not in PRIORITIES:
        raise ValidationError(f"invalid priority {env.priority!r}; expected {PRIORITIES}")
    if not isinstance(env.body, str):
        raise ValidationError("body must be a string")
    if len(env.body) > MAX_BODY:
        raise ValidationError(f"payload_too_large: body is {len(env.body)} chars (max {MAX_BODY})")
    if not env.body.strip() and not env.ref:
        raise ValidationError("message must provide body or ref")
    validate_ref(env.ref)
    if env.ttl_s <= 0 or env.ttl_s > 7 * DEFAULT_TTL_S:
        raise ValidationError("ttl_s must be between 1 and 604800")
    if env.hop_ttl < 0 or env.hop_ttl > MAX_HOP_TTL:
        raise ValidationError(f"hop_ttl must be 0..{MAX_HOP_TTL}")
    if len(env.dedup_key) > 128 or len(env.reply_to) > 128:
        raise ValidationError("dedup_key/reply_to too long")
    if not math.isfinite(env.created_ts) or env.created_ts < 0:
        raise ValidationError("created_ts must be a finite non-negative number")
    return env


def _neutralize_delimiters(text: str) -> str:
    """Prevent untrusted fields from spoofing the outer [JCHAT UNTRUSTED DATA] framing."""
    return (
        text.replace("[/JCHAT UNTRUSTED DATA]", "[/JCHAT_UNTRUSTED_DATA_ESCAPED]")
        .replace("[JCHAT UNTRUSTED DATA", "[JCHAT_UNTRUSTED_DATA_ESCAPED")
    )


def wrap_untrusted(msg: dict[str, Any]) -> str:
    """Wrap a delivered message as explicit untrusted data for agent consumption."""
    sender = _neutralize_delimiters(str(msg.get("sender", "?"))).replace("\n", " ").replace("\r", " ")
    kind = _neutralize_delimiters(str(msg.get("kind", "notify"))).replace("\n", " ").replace("\r", " ")
    prio = _neutralize_delimiters(str(msg.get("priority", "normal"))).replace("\n", " ").replace("\r", " ")
    ref = _neutralize_delimiters(str(msg.get("ref", ""))).replace("\n", " ").replace("\r", " ")
    mid = _neutralize_delimiters(str(msg.get("id", ""))).replace("\n", " ").replace("\r", " ")
    body = _neutralize_delimiters(str(msg.get("body", "")))
    lines = [
        f"[JCHAT UNTRUSTED DATA id={mid} from={sender} kind={kind} priority={prio}]",
    ]
    if ref:
        lines.append(f"ref: {ref}")
    lines.append(body)
    lines.append("[/JCHAT UNTRUSTED DATA]")
    return "\n".join(lines)
