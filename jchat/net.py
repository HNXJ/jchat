"""Network policies, IP/DNS mesh enforcement, HMAC-SHA256 signing, and peer push for jchat v0.2."""

from __future__ import annotations

import hashlib
import hmac
import http.client
import ipaddress
import json
import math
import os
import secrets
import socket
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any

from .schema import AuthError, DeliveryError, NETMODES, ValidationError

TS_V4_NET = ipaddress.ip_network("100.64.0.0/10")
TS_V6_NET = ipaddress.ip_network("fd7a:115c:a1e0::/48")

HEADER_TS = "X-JChat-Ts"
HEADER_NONCE = "X-JChat-Nonce"
HEADER_SIG = "X-JChat-Sig"

MAX_CLOCK_SKEW_S = 30.0
NONCE_TTL_S = 60.0
MAX_NONCE_CACHE = 10_000
RETRY_BACKOFFS_S = (0.1, 0.2)

IPAddr = ipaddress.IPv4Address | ipaddress.IPv6Address
IPNet = ipaddress.IPv4Network | ipaddress.IPv6Network


def _parse_ip(value: str) -> IPAddr | None:
    """Parse an IPv4/IPv6 string (stripping brackets/zone ID and unwrapping v4-mapped v6)."""
    cleaned = value.strip()
    if cleaned.startswith("[") and cleaned.endswith("]"):
        cleaned = cleaned[1:-1]
    if "%" in cleaned:
        cleaned = cleaned.split("%", 1)[0]
    try:
        ip = ipaddress.ip_address(cleaned)
    except ValueError:
        return None
    if isinstance(ip, ipaddress.IPv6Address) and ip.ipv4_mapped is not None:
        return ip.ipv4_mapped
    return ip


def _is_tailscale_ip(ip: IPAddr) -> bool:
    """Return True if *ip* lies within Tailscale CGNAT IPv4 or ULA IPv6 ranges."""
    if isinstance(ip, ipaddress.IPv4Address):
        return ip in TS_V4_NET
    return ip in TS_V6_NET


def _is_loopback_host(host: str) -> bool:
    """Return True if *host* is a loopback literal or 'localhost'."""
    ip = _parse_ip(host)
    if ip is not None:
        return ip.is_loopback
    return host.strip().lower() == "localhost"


class _NoRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Refuse HTTP 3xx redirects so HMAC headers are never forwarded to unvalidated hosts."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        raise urllib.error.HTTPError(newurl, code, f"redirect refused ({code})", headers, fp)


_NO_REDIRECT_OPENER = urllib.request.build_opener(_NoRedirectHandler())


def _hmac_message(ts: str, nonce: str, raw_body: bytes, method: str = "", path: str = "") -> bytes:
    if method or path:
        prefix = f"{ts}.{nonce}.{method.upper()}.{path}.".encode("utf-8")
    else:
        prefix = f"{ts}.{nonce}.".encode("utf-8")
    return prefix + raw_body


@dataclass(slots=True)
class NetPolicy:
    """Network mode policy, IP/DNS mesh allowlist, HMAC auth, and peer forwarding."""

    netmode: str = "localhost"
    bind_host: str = "127.0.0.1"
    key: str = ""
    allow_ips: tuple[str, ...] | Sequence[str] = ()
    peers: dict[str, str] = field(default_factory=dict)
    cloud_url: str = ""
    node: str = field(default_factory=socket.gethostname)
    timeout_s: float = 5.0

    _allow_networks: tuple[IPNet, ...] = field(init=False, repr=False, compare=False)
    _allow_hostnames: tuple[str, ...] = field(init=False, repr=False, compare=False)
    _replay_cache: dict[str, float] = field(init=False, repr=False, compare=False)
    _replay_lock: threading.Lock = field(init=False, repr=False, compare=False)

    def __post_init__(self) -> None:
        self.netmode = (self.netmode or "localhost").strip().lower()
        if self.netmode not in NETMODES:
            raise ValidationError(f"invalid JCHAT_NETMODE {self.netmode!r}; expected {NETMODES}")

        self.bind_host = self.bind_host.strip() if isinstance(self.bind_host, str) else ""
        if not self.bind_host or self.bind_host == "*":
            raise ValidationError(f"wildcard or empty bind address refused: {self.bind_host!r}")
        bind_ip = _parse_ip(self.bind_host)
        if bind_ip is not None and bind_ip.is_unspecified:
            raise ValidationError(f"wildcard bind address refused: {self.bind_host!r}")

        if not isinstance(self.key, str):
            raise ValidationError("JCHAT_KEY must be a string")
        self.cloud_url = self.cloud_url.strip() if isinstance(self.cloud_url, str) else ""
        self.node = (self.node or socket.gethostname()).strip()

        if isinstance(self.allow_ips, str):
            raw_allow = tuple(p.strip() for p in self.allow_ips.split(",") if p.strip())
        else:
            raw_allow = tuple(str(p).strip() for p in self.allow_ips if str(p).strip())
        self.allow_ips = raw_allow

        networks: list[IPNet] = []
        hostnames: list[str] = []
        for entry in raw_allow:
            try:
                networks.append(ipaddress.ip_network(entry, strict=False))
            except ValueError as exc:
                if "/" in entry or any(ch.isspace() for ch in entry):
                    raise ValidationError(f"invalid allowlist entry: {entry!r}") from exc
                hostnames.append(entry)
        self._allow_networks = tuple(networks)
        self._allow_hostnames = tuple(hostnames)

        self.peers = dict(self.peers) if self.peers else {}
        self._replay_cache = {}
        self._replay_lock = threading.Lock()

        is_loopback_bind = (bind_ip is not None and bind_ip.is_loopback) or self.bind_host.lower() == "localhost"

        if self.netmode == "localhost":
            if not is_loopback_bind:
                raise ValidationError(f"localhost mode requires loopback bind_host, got {self.bind_host!r}")
        elif self.netmode == "allowlist":
            if not self.key.strip():
                raise ValidationError("allowlist mode requires non-empty JCHAT_KEY")
            if not self.allow_ips:
                raise ValidationError("allowlist mode requires non-empty JCHAT_ALLOW_IPS")
        elif self.netmode == "tailscale":
            if not self.key.strip():
                raise ValidationError("tailscale mode requires non-empty JCHAT_KEY")
            if not is_loopback_bind and (bind_ip is None or not _is_tailscale_ip(bind_ip)):
                raise ValidationError(
                    f"tailscale mode requires loopback or Tailscale bind_host, got {self.bind_host!r}"
                )
        elif self.netmode == "cloud":
            if not self.key.strip():
                raise ValidationError("cloud mode requires non-empty JCHAT_KEY")
            parsed_cloud = urllib.parse.urlparse(self.cloud_url)
            if parsed_cloud.scheme != "https" or not parsed_cloud.hostname:
                raise ValidationError(f"cloud mode requires https:// JCHAT_CLOUD_URL, got {self.cloud_url!r}")
            if not is_loopback_bind and (bind_ip is None or not self._matches_allowlist(bind_ip)):
                raise ValidationError(
                    f"cloud mode requires loopback bind_host unless explicitly allowed, got {self.bind_host!r}"
                )

    @classmethod
    def from_env(cls, environ: Mapping[str, str] | None = None) -> NetPolicy:
        """Build a NetPolicy from environment variables (defaults to ``os.environ``)."""
        env = os.environ if environ is None else environ
        netmode = env.get("JCHAT_NETMODE", "localhost")
        bind_host = env.get("JCHAT_BIND", "127.0.0.1")
        key = env.get("JCHAT_KEY", "")
        raw_allow = env.get("JCHAT_ALLOW_IPS", "")
        allow_ips = tuple(part.strip() for part in raw_allow.split(",") if part.strip())

        peers: dict[str, str] = {}
        raw_peers = env.get("JCHAT_PEERS", "")
        for entry in raw_peers.split(","):
            item = entry.strip()
            if not item:
                continue
            if item.startswith(("http://", "https://")):
                parsed = urllib.parse.urlparse(item)
                key_name = parsed.hostname or item
                peers.setdefault(key_name, item)
                peers[item] = item
            elif "=" in item:
                name, url = item.split("=", 1)
                name, url = name.strip(), url.strip()
                if not name or not url:
                    raise ValidationError(f"invalid JCHAT_PEERS entry: {item!r}")
                peers[name] = url
            else:
                raise ValidationError(f"invalid JCHAT_PEERS entry: {item!r}")

        cloud_url = env.get("JCHAT_CLOUD_URL", "")
        node = env.get("JCHAT_NODE") or socket.gethostname()
        return cls(
            netmode=netmode,
            bind_host=bind_host,
            key=key,
            allow_ips=allow_ips,
            peers=peers,
            cloud_url=cloud_url,
            node=node,
        )

    def _matches_allowlist(self, ip: IPAddr) -> bool:
        """Return True if *ip* matches any configured network or resolved hostname in allow_ips."""
        for net in self._allow_networks:
            if ip.version == net.version and ip in net:
                return True
        for host in self._allow_hostnames:
            try:
                infos = socket.getaddrinfo(host, None)
            except OSError:
                continue
            for info in infos:
                resolved = _parse_ip(info[4][0])
                if resolved is not None and resolved == ip:
                    return True
        return False

    def is_ip_allowed(self, ip_str: str) -> bool:
        """Return True if *ip_str* is permitted under the active netmode."""
        ip = _parse_ip(ip_str)
        if ip is None:
            return False
        if ip.is_loopback:
            return True
        if self.netmode == "localhost":
            return False
        if self.netmode == "allowlist":
            return self._matches_allowlist(ip)
        if self.netmode == "tailscale":
            if not _is_tailscale_ip(ip):
                return False
            if self.allow_ips:
                return self._matches_allowlist(ip)
            return True
        if self.netmode == "cloud":
            if self.allow_ips:
                return self._matches_allowlist(ip)
            return False
        return False

    def validate_peer_url(self, url: str) -> str:
        """Validate scheme, resolve DNS, and enforce anti-rebinding mesh IP checks on *url*."""
        parsed = urllib.parse.urlparse(url)
        if parsed.scheme not in ("http", "https") or not parsed.hostname:
            raise ValidationError(f"invalid peer URL: {url!r}")

        hostname = parsed.hostname
        if self.netmode == "localhost" and not _is_loopback_host(hostname):
            raise AuthError("node_out_of_mesh: localhost mode")

        port = parsed.port or (443 if parsed.scheme == "https" else 80)
        try:
            infos = socket.getaddrinfo(hostname, port)
        except OSError as exc:
            raise DeliveryError(f"node_unreachable: {hostname}") from exc

        if not infos:
            raise DeliveryError(f"node_unreachable: {hostname}")

        resolved_ips: list[str] = []
        for info in infos:
            sockaddr = info[4]
            if sockaddr and sockaddr[0]:
                resolved_ips.append(str(sockaddr[0]))

        if not resolved_ips:
            raise DeliveryError(f"node_unreachable: {hostname}")

        if self.netmode == "cloud":
            cloud_parsed = urllib.parse.urlparse(self.cloud_url)
            is_cloud_relay = parsed.scheme == "https" and parsed.netloc == cloud_parsed.netloc
            for ip_str in resolved_ips:
                ip = _parse_ip(ip_str)
                if ip is None or ip.is_unspecified:
                    raise AuthError(f"node_out_of_mesh: invalid resolved IP {ip_str!r}")
                if is_cloud_relay:
                    if self.allow_ips and not (ip.is_loopback or self._matches_allowlist(ip)):
                        raise AuthError(f"node_out_of_mesh: {hostname} resolved to disallowed IP {ip_str}")
                elif not self.is_ip_allowed(ip_str):
                    raise AuthError(f"node_out_of_mesh: {hostname} resolved to disallowed IP {ip_str}")
            return url

        for ip_str in resolved_ips:
            if not self.is_ip_allowed(ip_str):
                if self.netmode == "localhost":
                    raise AuthError("node_out_of_mesh: localhost mode")
                raise AuthError(f"node_out_of_mesh: {hostname} resolved to disallowed IP {ip_str}")
        return url

    def sign_headers(self, raw_body: bytes, *, method: str = "", path: str = "") -> dict[str, str]:
        """Return HMAC-SHA256 authentication headers for *raw_body* (empty in keyless localhost)."""
        if self.netmode == "localhost" and not self.key:
            return {}
        if not self.key:
            raise AuthError("missing shared secret key")
        ts = f"{time.time():.6f}"
        nonce = secrets.token_hex(16)
        payload = _hmac_message(ts, nonce, raw_body, method=method, path=path)
        sig = hmac.new(self.key.encode("utf-8"), payload, hashlib.sha256).hexdigest()
        return {
            HEADER_TS: ts,
            HEADER_NONCE: nonce,
            HEADER_SIG: sig,
        }

    def verify_headers(
        self, headers: Mapping[str, str], raw_body: bytes, *, method: str = "", path: str = ""
    ) -> None:
        """Verify HMAC-SHA256 headers, timestamp skew (±30s), and nonce replay cache."""
        if self.netmode == "localhost" and not self.key:
            return
        if not self.key:
            raise AuthError("missing shared secret key")

        lowered = {str(k).lower(): str(v) for k, v in headers.items()}
        ts_str = lowered.get(HEADER_TS.lower(), "").strip()
        nonce = lowered.get(HEADER_NONCE.lower(), "").strip()
        sig = lowered.get(HEADER_SIG.lower(), "").strip()

        if not ts_str or not nonce or not sig:
            raise AuthError("missing HMAC authentication headers")
        if len(nonce) > 128 or any(ch.isspace() for ch in nonce):
            raise AuthError("invalid nonce format")

        try:
            ts_val = float(ts_str)
        except ValueError as exc:
            raise AuthError("invalid X-JChat-Ts timestamp") from exc
        if not math.isfinite(ts_val):
            raise AuthError("invalid X-JChat-Ts timestamp")

        now = time.time()
        if abs(now - ts_val) > MAX_CLOCK_SKEW_S:
            raise AuthError("timestamp skew exceeded")

        expected = hmac.new(
            self.key.encode("utf-8"),
            _hmac_message(ts_str, nonce, raw_body, method=method, path=path),
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(sig, expected):
            raise AuthError("invalid HMAC signature")

        with self._replay_lock:
            cutoff = now - NONCE_TTL_S
            stale = [k for k, seen_ts in self._replay_cache.items() if seen_ts < cutoff]
            for k in stale:
                del self._replay_cache[k]
            if nonce in self._replay_cache:
                raise AuthError("replayed nonce")
            while len(self._replay_cache) >= MAX_NONCE_CACHE:
                oldest_key = next(iter(self._replay_cache))
                del self._replay_cache[oldest_key]
            self._replay_cache[nonce] = now

    def check_inbound(
        self,
        client_ip: str,
        headers: Mapping[str, str],
        raw_body: bytes,
        *,
        method: str = "",
        path: str = "",
    ) -> None:
        """Enforce mesh IP allowlist and HMAC authentication on an inbound request."""
        if not self.is_ip_allowed(client_ip):
            if self.netmode == "localhost":
                raise AuthError("node_out_of_mesh: localhost mode")
            raise AuthError(f"node_out_of_mesh: {client_ip}")
        self.verify_headers(headers, raw_body, method=method, path=path)

    def _resolve_target_url(self, target_node: str) -> str:
        """Resolve a node name or direct URL to its base HTTP(S) URL."""
        if target_node.startswith(("http://", "https://")):
            return target_node
        if target_node in self.peers:
            return self.peers[target_node]
        if self.netmode == "localhost":
            raise AuthError("node_out_of_mesh: localhost mode")
        if self.netmode == "cloud" and self.cloud_url:
            return self.cloud_url
        raise DeliveryError(f"node_unreachable: unknown peer {target_node!r}")

    def push_peer(self, target_node: str, envelope: dict[str, Any]) -> dict[str, Any]:
        """Forward *envelope* to *target_node*'s ``/ingest`` endpoint with 1-hop anti-loop and retries."""
        hop_ttl = envelope.get("hop_ttl", 1)
        if not isinstance(hop_ttl, int) or isinstance(hop_ttl, bool) or hop_ttl < 1:
            raise ValidationError("hop_ttl must be >= 1 to forward")

        base_url = self._resolve_target_url(target_node)

        forwarded = dict(envelope)
        forwarded["hop_ttl"] = 0
        raw_body = json.dumps(forwarded, separators=(",", ":"), sort_keys=True).encode("utf-8")
        endpoint = base_url.rstrip("/") + "/ingest"

        last_err: Exception | None = None
        for attempt in range(len(RETRY_BACKOFFS_S) + 1):
            self.validate_peer_url(base_url)
            headers = {
                "Content-Type": "application/json",
                **self.sign_headers(raw_body, method="POST", path="/ingest"),
            }
            req = urllib.request.Request(endpoint, data=raw_body, headers=headers, method="POST")
            try:
                with _NO_REDIRECT_OPENER.open(req, timeout=self.timeout_s) as resp:
                    body = resp.read().decode("utf-8")
                    return json.loads(body) if body else {}
            except urllib.error.HTTPError as exc:
                if exc.code in (401, 403):
                    raise AuthError(f"peer rejected auth ({exc.code})") from exc
                if 300 <= exc.code < 400:
                    raise AuthError(f"peer redirect refused ({exc.code})") from exc
                if 400 <= exc.code < 500:
                    raise ValidationError(f"peer rejected payload ({exc.code})") from exc
                last_err = exc
            except (urllib.error.URLError, http.client.HTTPException, TimeoutError, OSError) as exc:
                last_err = exc

            if attempt < len(RETRY_BACKOFFS_S):
                time.sleep(RETRY_BACKOFFS_S[attempt])

        raise DeliveryError(f"node_unreachable: {last_err}") from last_err
