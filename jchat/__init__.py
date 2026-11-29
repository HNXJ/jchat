"""jchat v0.2: decentralized signal & notification bus for coordinating AI agents."""

from __future__ import annotations

from .schema import (
    AuthError,
    DEFAULT_LEASE_S,
    DEFAULT_PORT,
    DEFAULT_TTL_S,
    DeliveryError,
    Envelope,
    JChatError,
    KINDS,
    MAX_BODY,
    NETMODES,
    PRIORITIES,
    REF_PREFIXES,
    STATES,
    VERSION,
    ValidationError,
    validate_envelope,
    validate_name,
    validate_ref,
    wrap_untrusted,
)

__version__ = VERSION

__all__ = [
    "AuthError",
    "Client",
    "DEFAULT_LEASE_S",
    "DEFAULT_PORT",
    "DEFAULT_TTL_S",
    "DeliveryError",
    "Envelope",
    "JChatError",
    "KINDS",
    "MAX_BODY",
    "NETMODES",
    "NetPolicy",
    "Node",
    "PRIORITIES",
    "REF_PREFIXES",
    "STATES",
    "VERSION",
    "ValidationError",
    "__version__",
    "validate_envelope",
    "validate_name",
    "validate_ref",
    "wrap_untrusted",
]


def __getattr__(name: str):
    if name == "Node":
        from .node import Node
        return Node
    if name == "Client":
        from .client import Client
        return Client
    if name == "NetPolicy":
        from .net import NetPolicy
        return NetPolicy
    raise AttributeError(f"module 'jchat' has no attribute {name!r}")
