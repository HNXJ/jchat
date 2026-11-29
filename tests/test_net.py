"""Tests for jchat.net (NetPolicy, IP/DNS mesh checks, HMAC auth, and peer push)."""

from __future__ import annotations

import hashlib
import hmac
import json
import socket
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import Any

import pytest

from jchat import NetPolicy as ExportedNetPolicy
from jchat.net import HEADER_NONCE, HEADER_SIG, HEADER_TS, NetPolicy
from jchat.schema import AuthError, DeliveryError, ValidationError


def _fake_addrinfo(*ips: str) -> list[tuple[Any, ...]]:
    out = []
    for ip in ips:
        fam = socket.AF_INET6 if ":" in ip else socket.AF_INET
        sockaddr = (ip, 8765, 0, 0) if fam == socket.AF_INET6 else (ip, 8765)
        out.append((fam, socket.SOCK_STREAM, socket.IPPROTO_TCP, "", sockaddr))
    return out


class TestBindAndConstruction:
    @pytest.mark.parametrize("bad_bind", ["0.0.0.0", "::", "[::]", "::0", "0:0:0:0:0:0:0:0", "*", "", "   "])
    def test_refuses_wildcard_and_empty_binds(self, bad_bind: str) -> None:
        with pytest.raises(ValidationError):
            NetPolicy(netmode="allowlist", bind_host=bad_bind, key="secret", allow_ips=("10.0.0.1",))

        with pytest.raises(ValidationError):
            NetPolicy.from_env(
                {
                    "JCHAT_NETMODE": "allowlist",
                    "JCHAT_BIND": bad_bind,
                    "JCHAT_KEY": "secret",
                    "JCHAT_ALLOW_IPS": "10.0.0.1",
                }
            )

    def test_invalid_netmode_rejected(self) -> None:
        with pytest.raises(ValidationError):
            NetPolicy(netmode="bogus")

    def test_from_env_defaults_to_localhost(self) -> None:
        policy = NetPolicy.from_env({})
        assert policy.netmode == "localhost"
        assert policy.bind_host == "127.0.0.1"
        assert policy.node

    def test_from_env_parses_peers(self) -> None:
        policy = NetPolicy.from_env(
            {
                "JCHAT_NETMODE": "allowlist",
                "JCHAT_KEY": "k",
                "JCHAT_ALLOW_IPS": "10.0.0.0/24",
                "JCHAT_PEERS": "alpha=http://10.0.0.2:8765, http://10.0.0.3:8765",
                "JCHAT_NODE": "node-a",
            }
        )
        assert policy.node == "node-a"
        assert policy.peers["alpha"] == "http://10.0.0.2:8765"
        assert policy.peers["10.0.0.3"] == "http://10.0.0.3:8765"


class TestLocalhostMode:
    def test_rejects_non_loopback_bind(self) -> None:
        with pytest.raises(ValidationError):
            NetPolicy(netmode="localhost", bind_host="192.168.1.10")

    def test_allows_ipv6_loopback_bind(self) -> None:
        policy = NetPolicy(netmode="localhost", bind_host="::1")
        assert policy.is_ip_allowed("127.0.0.1")
        assert policy.is_ip_allowed("::1")

    def test_rejects_non_loopback_inbound_and_outbound(self) -> None:
        policy = NetPolicy(netmode="localhost")
        assert not policy.is_ip_allowed("192.168.1.5")
        assert not policy.is_ip_allowed("100.64.0.5")

        with pytest.raises(AuthError, match="node_out_of_mesh"):
            policy.check_inbound("192.168.1.5", {}, b"{}")

        with pytest.raises(AuthError, match="node_out_of_mesh"):
            policy.validate_peer_url("http://192.168.1.5:8765")

        with pytest.raises(AuthError, match="node_out_of_mesh"):
            policy.validate_peer_url("http://remote-peer.example:8765")

        with pytest.raises(AuthError, match="node_out_of_mesh"):
            policy.push_peer("remote-node", {"id": "1", "hop_ttl": 1})

    def test_keyless_localhost_skips_hmac(self) -> None:
        policy = NetPolicy(netmode="localhost")
        assert policy.sign_headers(b'{"a":1}') == {}
        policy.verify_headers({}, b'{"a":1}')
        policy.check_inbound("127.0.0.1", {}, b'{"a":1}')


class TestTailscaleMode:
    def test_requires_key(self) -> None:
        with pytest.raises(ValidationError):
            NetPolicy(netmode="tailscale", key="")

    def test_bind_host_restrictions(self) -> None:
        NetPolicy(netmode="tailscale", bind_host="127.0.0.1", key="k")
        NetPolicy(netmode="tailscale", bind_host="100.64.0.1", key="k")
        NetPolicy(netmode="tailscale", bind_host="fd7a:115c:a1e0::1", key="k")
        with pytest.raises(ValidationError):
            NetPolicy(netmode="tailscale", bind_host="192.168.1.5", key="k")

    def test_allows_tailscale_ips_and_rejects_others(self) -> None:
        policy = NetPolicy(netmode="tailscale", key="ts-secret")
        assert policy.is_ip_allowed("127.0.0.1")
        assert policy.is_ip_allowed("100.64.0.5")
        assert policy.is_ip_allowed("100.127.255.254")
        assert policy.is_ip_allowed("fd7a:115c:a1e0::1")
        assert policy.is_ip_allowed("::ffff:100.64.0.5")

        assert not policy.is_ip_allowed("192.168.1.5")
        assert not policy.is_ip_allowed("8.8.8.8")
        assert not policy.is_ip_allowed("100.63.255.255")
        assert not policy.is_ip_allowed("100.128.0.1")
        assert not policy.is_ip_allowed("fd7a:115c:a1e1::1")

    def test_tailscale_allowlist_intersection(self) -> None:
        policy = NetPolicy(
            netmode="tailscale",
            key="ts-secret",
            allow_ips=("100.64.0.5", "192.168.1.5"),
        )
        assert policy.is_ip_allowed("127.0.0.1")
        assert policy.is_ip_allowed("100.64.0.5")
        assert not policy.is_ip_allowed("100.64.0.6")
        assert not policy.is_ip_allowed("192.168.1.5")

    def test_blocks_dns_rebinding_mixed_ips(self, monkeypatch: pytest.MonkeyPatch) -> None:
        policy = NetPolicy(netmode="tailscale", key="ts-secret")
        monkeypatch.setattr(
            socket,
            "getaddrinfo",
            lambda host, port: _fake_addrinfo("100.64.0.5", "8.8.8.8"),
        )
        with pytest.raises(AuthError, match="node_out_of_mesh"):
            policy.validate_peer_url("http://rebind.ts.net:8765")

    def test_dns_failure_raises_delivery_error(self, monkeypatch: pytest.MonkeyPatch) -> None:
        policy = NetPolicy(netmode="tailscale", key="ts-secret")

        def fail_dns(host: str, port: int) -> list[Any]:
            raise socket.gaierror("Name or service not known")

        monkeypatch.setattr(socket, "getaddrinfo", fail_dns)
        with pytest.raises(DeliveryError, match="node_unreachable"):
            policy.validate_peer_url("http://missing.ts.net:8765")


class TestAllowlistMode:
    def test_requires_key_and_allow_ips(self) -> None:
        with pytest.raises(ValidationError):
            NetPolicy(netmode="allowlist", key="", allow_ips=("10.0.0.1",))
        with pytest.raises(ValidationError):
            NetPolicy(netmode="allowlist", key="secret", allow_ips=())

    def test_allows_ip_cidr_and_rejects_unlisted(self) -> None:
        policy = NetPolicy(
            netmode="allowlist",
            key="secret",
            allow_ips=("10.20.0.0/24", "192.168.50.10"),
        )
        assert policy.is_ip_allowed("127.0.0.1")
        assert policy.is_ip_allowed("10.20.0.42")
        assert policy.is_ip_allowed("192.168.50.10")
        assert not policy.is_ip_allowed("10.21.0.42")
        assert not policy.is_ip_allowed("8.8.8.8")

    def test_allowlist_hostname_and_rebinding(self, monkeypatch: pytest.MonkeyPatch) -> None:
        assert ExportedNetPolicy is NetPolicy
        policy = NetPolicy(netmode="allowlist", key="secret", allow_ips=("10.20.0.0/24", "trusted.mesh"))
        monkeypatch.setattr(
            socket,
            "getaddrinfo",
            lambda host, port: _fake_addrinfo("10.30.0.9") if host == "trusted.mesh" else _fake_addrinfo("10.20.0.5", "198.51.100.2"),
        )
        assert policy.is_ip_allowed("10.30.0.9")
        assert not policy.is_ip_allowed("10.30.0.10")
        with pytest.raises(AuthError, match="node_out_of_mesh"):
            policy.validate_peer_url("http://peer.internal:8765")


class TestCloudMode:
    def test_requires_https_cloud_url_and_key(self) -> None:
        with pytest.raises(ValidationError):
            NetPolicy(netmode="cloud", key="", cloud_url="https://relay.example.com")
        with pytest.raises(ValidationError):
            NetPolicy(netmode="cloud", key="k", cloud_url="http://relay.example.com")
        with pytest.raises(ValidationError):
            NetPolicy(netmode="cloud", key="k", cloud_url="")

    def test_bind_stays_loopback_unless_allowed(self) -> None:
        NetPolicy(netmode="cloud", key="k", cloud_url="https://relay.example.com")
        with pytest.raises(ValidationError):
            NetPolicy(
                netmode="cloud",
                bind_host="192.168.1.10",
                key="k",
                cloud_url="https://relay.example.com",
            )
        NetPolicy(
            netmode="cloud",
            bind_host="192.168.1.10",
            key="k",
            allow_ips=("192.168.1.10",),
            cloud_url="https://relay.example.com",
        )

    def test_cloud_url_validation(self, monkeypatch: pytest.MonkeyPatch) -> None:
        policy = NetPolicy(netmode="cloud", key="k", cloud_url="https://relay.example.com")
        monkeypatch.setattr(
            socket,
            "getaddrinfo",
            lambda host, port: _fake_addrinfo("203.0.113.10"),
        )
        assert policy.validate_peer_url("https://relay.example.com") == "https://relay.example.com"
        with pytest.raises(AuthError, match="node_out_of_mesh"):
            policy.validate_peer_url("http://relay.example.com")


class TestHmacAuthAndReplay:
    def test_sign_and_verify_valid_and_tamper_checks(self) -> None:
        policy = NetPolicy(netmode="allowlist", key="supersecret", allow_ips=("10.0.0.0/8",))
        body = b'{"msg":"hello"}'
        headers = policy.sign_headers(body)
        assert set(headers) == {HEADER_TS, HEADER_NONCE, HEADER_SIG}

        policy.verify_headers(headers, body)

        # Replay of identical nonce must fail
        with pytest.raises(AuthError, match="replayed"):
            policy.verify_headers(headers, body)

        # Case-insensitive header lookup works
        headers2 = policy.sign_headers(body)
        lowered = {k.lower(): v for k, v in headers2.items()}
        policy.verify_headers(lowered, body)

        # Tampered body fails
        headers3 = policy.sign_headers(body)
        with pytest.raises(AuthError, match="signature"):
            policy.verify_headers(headers3, b'{"msg":"tampered"}')

        # Wrong signature fails
        headers4 = policy.sign_headers(body)
        headers4[HEADER_SIG] = "0" * 64
        with pytest.raises(AuthError, match="signature"):
            policy.verify_headers(headers4, body)

        # Missing headers fail
        with pytest.raises(AuthError):
            policy.verify_headers({}, body)

    def test_timestamp_skew_rejected(self, monkeypatch: pytest.MonkeyPatch) -> None:
        policy = NetPolicy(netmode="allowlist", key="supersecret", allow_ips=("10.0.0.0/8",))
        body = b"{}"
        base_now = 1_700_000_000.0
        monkeypatch.setattr(time, "time", lambda: base_now)

        for offset in (-35.0, 35.0):
            ts = f"{base_now + offset:.6f}"
            nonce = f"n{offset}"
            sig = hmac.new(b"supersecret", f"{ts}.{nonce}.".encode() + body, hashlib.sha256).hexdigest()
            with pytest.raises(AuthError, match="skew"):
                policy.verify_headers({HEADER_TS: ts, HEADER_NONCE: nonce, HEADER_SIG: sig}, body)

        # NaN / inf rejected
        with pytest.raises(AuthError):
            policy.verify_headers({HEADER_TS: "nan", HEADER_NONCE: "n1", HEADER_SIG: "00"}, body)

    def test_replay_cache_prunes_entries_older_than_60s(self, monkeypatch: pytest.MonkeyPatch) -> None:
        policy = NetPolicy(netmode="allowlist", key="supersecret", allow_ips=("10.0.0.0/8",))
        body = b"{}"
        now = 1_700_000_000.0
        monkeypatch.setattr(time, "time", lambda: now)

        h1 = policy.sign_headers(body)
        policy.verify_headers(h1, body)
        assert h1[HEADER_NONCE] in policy._replay_cache

        # Advance 65s and send a new request -> old nonce is pruned
        now += 65.0
        h2 = policy.sign_headers(body)
        policy.verify_headers(h2, body)
        assert h1[HEADER_NONCE] not in policy._replay_cache
        assert h2[HEADER_NONCE] in policy._replay_cache

    def test_check_inbound_enforces_ip_before_hmac(self) -> None:
        policy = NetPolicy(netmode="allowlist", key="k", allow_ips=("10.0.0.1",))
        body = b"{}"
        headers = policy.sign_headers(body)
        with pytest.raises(AuthError, match="node_out_of_mesh"):
            policy.check_inbound("8.8.8.8", headers, body)
        policy.check_inbound("10.0.0.1", headers, body)


class TestPushPeer:
    def test_push_peer_decrements_hop_ttl_verifies_hmac_and_retries(self) -> None:
        receiver_policy = NetPolicy(
            netmode="allowlist",
            key="mesh-key",
            allow_ips=("127.0.0.1",),
        )
        attempts: list[dict[str, Any]] = []
        fail_first = [True]

        class Handler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                if self.path != "/ingest":
                    self.send_response(404)
                    self.end_headers()
                    return
                length = int(self.headers.get("Content-Length", "0"))
                raw = self.rfile.read(length)
                if fail_first[0]:
                    fail_first[0] = False
                    self.send_response(503)
                    self.end_headers()
                    self.wfile.write(b'{"error":"busy"}')
                    return
                receiver_policy.check_inbound(
                    self.client_address[0], self.headers, raw, method="POST", path="/ingest"
                )
                payload = json.loads(raw.decode("utf-8"))
                attempts.append(payload)
                self.send_response(200)
                self.send_header("Content-Type", "application/json")
                self.end_headers()
                self.wfile.write(json.dumps({"id": payload["id"], "status": "queued"}).encode("utf-8"))

            def log_message(self, format: str, *args: Any) -> None:
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            sender = NetPolicy(
                netmode="allowlist",
                key="mesh-key",
                allow_ips=("127.0.0.1",),
                peers={"peer-b": f"http://127.0.0.1:{port}"},
            )
            env = {
                "id": "msg-123",
                "sender": "agent-a",
                "recipient": "agent-b",
                "body": "ping",
                "hop_ttl": 1,
            }
            resp = sender.push_peer("peer-b", env)
            assert resp == {"id": "msg-123", "status": "queued"}
            assert env["hop_ttl"] == 1  # caller dict not mutated
            assert len(attempts) == 1
            assert attempts[0]["hop_ttl"] == 0

            # Direct URL target also works
            resp2 = sender.push_peer(f"http://127.0.0.1:{port}", env)
            assert resp2 == {"id": "msg-123", "status": "queued"}
            assert len(attempts) == 2

            # Refuses hop_ttl < 1
            with pytest.raises(ValidationError, match="hop_ttl"):
                sender.push_peer("peer-b", {"id": "msg-124", "hop_ttl": 0})
        finally:
            server.shutdown()
            server.server_close()

    def test_push_peer_401_raises_auth_error_without_retry(self) -> None:
        calls = [0]

        class RejectHandler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                calls[0] += 1
                self.send_response(401)
                self.end_headers()
                self.wfile.write(b'{"error":"unauthorized"}')

            def log_message(self, format: str, *args: Any) -> None:
                return

        server = ThreadingHTTPServer(("127.0.0.1", 0), RejectHandler)
        port = server.server_address[1]
        thread = threading.Thread(target=server.serve_forever, daemon=True)
        thread.start()
        try:
            sender = NetPolicy(netmode="allowlist", key="k", allow_ips=("127.0.0.1",))
            with pytest.raises(AuthError, match="401"):
                sender.push_peer(f"http://127.0.0.1:{port}", {"id": "m1", "hop_ttl": 1})
            assert calls[0] == 1
        finally:
            server.shutdown()
            server.server_close()

    def test_push_peer_exhausted_retries_raises_node_unreachable(self) -> None:
        # Reserve and close a port so connection is immediately refused
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.bind(("127.0.0.1", 0))
        port = sock.getsockname()[1]
        sock.close()

        sender = NetPolicy(
            netmode="allowlist",
            key="mesh-key",
            allow_ips=("127.0.0.1",),
            peers={"dead": f"http://127.0.0.1:{port}"},
        )
        with pytest.raises(DeliveryError, match="node_unreachable"):
            sender.push_peer("dead", {"id": "msg-999", "hop_ttl": 1})

    def test_push_peer_refuses_redirects_and_binds_method_path(self) -> None:
        class RedirectHandler(BaseHTTPRequestHandler):
            def do_POST(self) -> None:
                self.send_response(307)
                self.send_header("Location", "http://169.254.169.254/")
                self.end_headers()

            def log_message(self, format: str, *args: Any) -> None:
                return

        srv = ThreadingHTTPServer(("127.0.0.1", 0), RedirectHandler)
        th = threading.Thread(target=srv.serve_forever, daemon=True)
        th.start()
        try:
            sender = NetPolicy(netmode="allowlist", key="mesh-key", allow_ips=("127.0.0.1",))
            with pytest.raises(AuthError, match="redirect"):
                sender.push_peer(f"http://127.0.0.1:{srv.server_address[1]}", {"id": "m1", "hop_ttl": 1})
        finally:
            srv.shutdown()
            srv.server_close()

        # Method/path bound HMAC cannot be replayed across endpoints
        policy = NetPolicy(netmode="allowlist", key="mesh-key", allow_ips=("127.0.0.1",))
        hdrs = policy.sign_headers(b"", method="GET", path="/health")
        policy.verify_headers(hdrs, b"", method="GET", path="/health")
        with pytest.raises(AuthError, match="signature"):
            policy.verify_headers(hdrs, b"", method="GET", path="/status")
