"""Smoke tests for jchat. Run with: python3 test_jchat.py -v"""

import http.client
import json
import os
import shutil
import tempfile
import threading
import time
import unittest
import urllib.parse
from unittest import mock

import jchat

LOOPBACK = "127.0.0.1"
SHARED_KEY = "test-shared-key"
ENV_NAMES = ("JCHAT_KEY", "JCHAT_BIND", "JCHAT_ALLOW_IPS", "JCHAT_PEERS", "JCHAT_URL")


def env_key(value):
    """Context manager that sets JCHAT_KEY for client calls."""
    return mock.patch.dict(os.environ, {"JCHAT_KEY": value})


def raw(url, method, path, payload=None, key=None, raw_body=None, length=None):
    """Send a request without the client helpers; returns (status, body bytes)."""
    parsed = urllib.parse.urlsplit(url)
    conn = http.client.HTTPConnection(parsed.hostname, parsed.port, timeout=10)
    headers = {}
    if key:
        headers["Authorization"] = f"Bearer {key}"
    data = None
    if raw_body is not None:
        data = raw_body
    elif payload is not None:
        data = json.dumps(payload).encode("utf-8")
    if length is not None:
        headers["Content-Length"] = str(length)  # header only, no body sent
    elif data is not None:
        headers["Content-Length"] = str(len(data))
        headers["Content-Type"] = "application/json"
    conn.request(method, path, body=data, headers=headers)
    resp = conn.getresponse()
    status, body = resp.status, resp.read()
    conn.close()
    return status, body


class ServerTestCase(unittest.TestCase):
    def setUp(self):
        self.tmpdir = tempfile.mkdtemp(prefix="jchat-test-")
        self.servers = []
        env = mock.patch.dict(os.environ)
        env.start()
        self.addCleanup(env.stop)
        for name in ENV_NAMES:
            os.environ.pop(name, None)

    def tearDown(self):
        for srv in self.servers:
            srv.shutdown()
            srv.server_close()
        shutil.rmtree(self.tmpdir, ignore_errors=True)

    def start(self, name="test.db", **kwargs):
        srv = jchat.make_server(0, os.path.join(self.tmpdir, name), **kwargs)
        threading.Thread(target=srv.serve_forever, daemon=True).start()
        self.servers.append(srv)
        port = srv.server_address[1]
        return srv, f"http://{LOOPBACK}:{port}"


class SmokeTests(ServerTestCase):
    def test_health(self):
        _, url = self.start()
        health = jchat.health(url=url)
        self.assertTrue(health["ok"])
        self.assertEqual(health["version"], jchat.__version__)

    def test_send_read_channels(self):
        _, url = self.start()
        a1 = jchat.send("a", "alice", "one", url=url)
        a2 = jchat.send("a", "bob", "two", role="assistant", url=url)
        jchat.send("b", "alice", "three", url=url)

        msgs = jchat.read("a", url=url)
        self.assertEqual([m["body"] for m in msgs], ["one", "two"])
        self.assertEqual(msgs[1]["role"], "assistant")
        self.assertEqual(len(jchat.read(url=url)), 3)

        after_first = jchat.read("a", since=a1["id"], url=url)
        self.assertEqual([m["body"] for m in after_first], ["two"])

        chans = {c["name"]: c for c in jchat.channels(url=url)}
        self.assertEqual(sorted(chans), ["a", "b"])
        self.assertEqual(chans["a"]["count"], 2)
        self.assertEqual(chans["b"]["count"], 1)
        self.assertEqual(chans["a"]["last_id"], a2["id"])

    def test_bad_input_and_routes(self):
        _, url = self.start()
        good = {"channel": "ok", "sender": "x", "body": "y"}
        bad_cases = [
            {**good, "channel": "bad name"},
            {**good, "channel": ""},
            {**good, "sender": ""},
            {**good, "sender": "x" * 65},
            {**good, "body": 123},
            {**good, "body": "z" * (64 * 1024 + 1)},
            {**good, "role": 5},
        ]
        for payload in bad_cases:
            status, _ = raw(url, "POST", "/send", payload)
            self.assertEqual(status, 400, payload.keys())
        self.assertEqual(raw(url, "POST", "/send", raw_body=b"not json")[0], 400)
        self.assertEqual(raw(url, "POST", "/send", raw_body=b"[1, 2]")[0], 400)
        self.assertEqual(raw(url, "GET", "/read?limit=0")[0], 400)
        self.assertEqual(raw(url, "GET", "/nope")[0], 404)
        self.assertEqual(raw(url, "GET", "/send")[0], 405)
        self.assertEqual(raw(url, "POST", "/send", length=200000)[0], 413)
        self.assertEqual(jchat.read(url=url), [])  # nothing was stored

    def test_key_required(self):
        _, url = self.start("secure.db", key="s3cret")
        self.assertEqual(raw(url, "GET", "/health")[0], 401)
        self.assertEqual(raw(url, "GET", "/health", key="wrong")[0], 401)
        self.assertEqual(raw(url, "GET", "/health", key="s3cret")[0], 200)
        with env_key("s3cret"):
            jchat.send("a", "t", "hi", url=url)
        with env_key("nope"), self.assertRaises(jchat.JChatError) as ctx:
            jchat.send("a", "t", "hi", url=url)
        self.assertIn("401", str(ctx.exception))

    def test_source_allowed(self):
        self.assertTrue(jchat.source_allowed(LOOPBACK, []))
        self.assertFalse(jchat.source_allowed("example.invalid", []))
        self.assertTrue(jchat.source_allowed("example.invalid", ["example.invalid"]))

    def test_settings_from_env(self):
        defaults = jchat.settings_from_env({})
        self.assertEqual(defaults, {"key": None, "bind": LOOPBACK,
                                    "allow_ips": [], "peers": []})
        env = {"JCHAT_KEY": "k", "JCHAT_BIND": "example.invalid",
               "JCHAT_ALLOW_IPS": " a.invalid , b.invalid,",
               "JCHAT_PEERS": "http://example.invalid:8765"}
        settings = jchat.settings_from_env(env)
        self.assertEqual(settings["key"], "k")
        self.assertEqual(settings["bind"], "example.invalid")
        self.assertEqual(settings["allow_ips"], ["a.invalid", "b.invalid"])
        self.assertEqual(settings["peers"], ["http://example.invalid:8765"])

    def test_bind_defaults_to_loopback(self):
        db = os.path.join(self.tmpdir, "bind.db")
        srv = jchat.make_server(0, db)
        try:
            self.assertEqual(srv.server_address[0], LOOPBACK)
        finally:
            srv.server_close()

    def test_non_loopback_bind_refused_before_binding(self):
        db = os.path.join(self.tmpdir, "refused.db")
        with mock.patch.object(jchat, "JChatServer",
                               side_effect=AssertionError("must not bind")):
            with self.assertRaises(jchat.ConfigError):
                jchat.make_server(0, db, bind="example.invalid")
            with self.assertRaises(jchat.ConfigError):
                jchat.make_server(0, db, bind="example.invalid", key=SHARED_KEY)
            with self.assertRaises(jchat.ConfigError):
                jchat.make_server(0, db, bind="example.invalid", allow_ips=["example.invalid"])
            for wildcard in jchat.WILDCARD_ADDRESSES:
                with self.assertRaises(jchat.ConfigError):
                    jchat.make_server(0, db, bind=wildcard, key=SHARED_KEY,
                                      allow_ips=["example.invalid"])

    def test_bad_peer_url_refused_before_binding(self):
        db = os.path.join(self.tmpdir, "peers.db")
        with mock.patch.object(jchat, "JChatServer",
                               side_effect=AssertionError("must not bind")):
            for peer in ["example.invalid", "ftp://example.invalid:8765",
                         "http://:8765", "http://example.invalid:notaport"]:
                with self.assertRaises(jchat.ConfigError):
                    jchat.make_server(0, db, peers=[peer])

    def test_peer_relay_and_no_duplicates_on_restart(self):
        srv_a, url_a = self.start("a.db", key=SHARED_KEY)
        port_a = srv_a.server_address[1]
        srv_b, url_b = self.start("b.db", key=SHARED_KEY, peers=[url_a], peer_interval=0.05)
        self.assertEqual(raw(url_a, "GET", "/read")[0], 401)  # peer key is required
        with env_key(SHARED_KEY):
            jchat.send("p", "alice", "from A", url=url_a)
            got = self._wait_for(url_b, "p")
            self.assertEqual(len(got), 1)
            self.assertEqual(got[0]["body"], "from A")
            self.assertEqual(got[0]["sender"], f"alice@{LOOPBACK}:{port_a}")

            # Restart B on the same database: its peer cursor starts over, but
            # the copies already stored must not be inserted again.
            srv_b.shutdown()
            srv_b.server_close()
            self.servers.remove(srv_b)
            _, url_b2 = self.start("b.db", key=SHARED_KEY, peers=[url_a], peer_interval=0.05)
            time.sleep(0.5)
            self.assertEqual(len(jchat.read("p", url=url_b2)), 1)

    def _wait_for(self, url, channel, timeout=5.0):
        deadline = time.time() + timeout
        while time.time() < deadline:
            msgs = jchat.read(channel, url=url)
            if msgs:
                return msgs
            time.sleep(0.05)
        return []


if __name__ == "__main__":
    unittest.main()
