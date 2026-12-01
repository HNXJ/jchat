"""Tests for single-file, single-process localhost jchat 0.2.1."""

from __future__ import annotations

import json
import os
import signal
import socket
import subprocess
import sys
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parent.parent))
import jchat  # noqa: E402


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_localhost_only_rejects_wildcard() -> None:
    with pytest.raises(jchat.ValidationError):
        jchat.validate_loopback_host("0.0.0.0")
    with pytest.raises(jchat.ValidationError):
        jchat.validate_loopback_host("::")
    assert jchat.validate_loopback_host("localhost") == "127.0.0.1"


def test_concurrent_cold_start_spawns_single_process(tmp_path: Path) -> None:
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    pid: int | None = None
    try:
        with ThreadPoolExecutor(max_workers=10) as pool:
            urls = list(
                pool.map(
                    lambda _i: jchat.ensure_running(url, state_dir=tmp_path, db_path=tmp_path / "bus.db"),
                    range(10),
                )
            )
        assert all(u == url for u in urls)
        st = jchat._http_json(url, "/status")
        pid = int(st["pid"])
        assert pid > 0
        lock_pid = int((tmp_path / f"jchat-{port}.daemon.lock").read_text(encoding="utf-8").strip())
        assert lock_pid == pid
    finally:
        if pid is not None:
            try:
                os.kill(pid, signal.SIGTERM)
            except OSError:
                pass


def test_direct_and_at_tag_routing_dedup_and_bounds(tmp_path: Path) -> None:
    with jchat.LocalBus(tmp_path / "bus.db", port=0) as bus:
        res = bus.store.send(
            sender="codex",
            recipient="@agy",
            body="hello @agy and @claude check @agy",
            ref="git:HNXJ/jchat@HEAD",
            dedup_key="k1",
        )
        assert res["delivered_to"] == ["agy", "claude"]
        assert len(res["ids"]) == 2

        res_dup = bus.store.send(
            sender="codex",
            recipient="@agy",
            body="hello @agy and @claude check @agy",
            ref="git:HNXJ/jchat@HEAD",
            dedup_key="k1",
        )
        assert res_dup["ids"] == res["ids"]

        with pytest.raises(jchat.ValidationError, match="payload_too_large"):
            bus.store.send(sender="codex", recipient="agy", body="x" * (jchat.MAX_BODY + 1))

        with pytest.raises(jchat.ValidationError, match="secrets"):
            bus.store.send(sender="codex", recipient="agy", body="hi", ref="https://example.com?token=abc")

        wrong_ack = bus.store.ack(res["ids"][0], "wrong-agent")
        assert wrong_ack["deleted"] is False
        assert bus.store.receipt(res["ids"][0])["status"] == "queued"

        with pytest.raises(jchat.ValidationError):
            jchat._http_json(bus.url, "/pull", {"agent": "agy", "limit": 0})
        with pytest.raises(jchat.ValidationError):
            jchat._http_json(bus.url, "/send", {"sender": "codex", "recipient": "agy", "ttl_s": "bad"})


def test_event_wait_wakes_immediately_and_tracks_online(tmp_path: Path) -> None:
    with jchat.LocalBus(tmp_path / "bus.db", port=0) as bus:
        with pytest.raises(jchat.DeliveryError, match="agent_offline"):
            jchat._http_json(
                bus.url,
                "/send",
                {"sender": "claude", "recipient": "agy", "body": "ping", "require_online": True},
            )

        got: list[dict[str, object]] = []
        err: list[BaseException] = []

        def _waiter() -> None:
            try:
                got.extend(jchat.wait_messages("agy", url=bus.url, timeout=5.0, ack=True))
            except BaseException as exc:
                err.append(exc)

        t = threading.Thread(target=_waiter, daemon=True)
        t.start()

        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline:
            if "agy" in jchat._http_json(bus.url, "/status")["online_agents"]:
                break
            time.sleep(0.01)
        else:
            pytest.fail("agy did not transition to online while waiting")

        t0 = time.monotonic()
        jchat._http_json(
            bus.url,
            "/send",
            {"sender": "claude", "recipient": "agy", "body": "wake @claude now", "require_online": True},
        )
        t.join(timeout=2.0)
        elapsed = time.monotonic() - t0

        assert not err
        assert elapsed < 0.25
        assert len(got) == 1
        assert got[0]["body"] == "wake @claude now"
        assert "agy" not in jchat._http_json(bus.url, "/status")["online_agents"]
        # claude still has its @claude copy queued, agy copy was hard-deleted on wait ack
        assert jchat._http_json(bus.url, "/status")["queue_depth"] == 1


def test_hook_silent_when_empty_and_wrapped_when_non_empty(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    with jchat.LocalBus(tmp_path / "bus.db", port=0) as bus:
        rc = jchat.main(["hook", "--agent", "agy", "--url", bus.url, "--state-dir", str(tmp_path)])
        assert rc == 0
        assert capsys.readouterr().out == ""

        bus.store.send(sender="claude", recipient="agy", body="review commit abc", kind="verify", ref="git:HEAD")
        rc = jchat.main(["hook", "--agent", "agy", "--url", bus.url, "--state-dir", str(tmp_path)])
        assert rc == 0
        out = capsys.readouterr().out
        assert "[JCHAT UNTRUSTED DATA" in out
        assert "review commit abc" in out
        assert bus.store.status()["queue_depth"] == 0


def test_install_hooks_idempotent_and_strips_mcp(tmp_path: Path) -> None:
    settings = tmp_path / "mcp_config.json"
    settings.write_text(
        json.dumps({"unrelated": {"ok": True}, "mcpServers": {"jchat": {"command": "jchat"}, "other": {"x": 1}}}),
        encoding="utf-8",
    )
    jchat.install_hooks("agy", "agy", settings_path=settings)
    jchat.install_hooks("agy", "agy", settings_path=settings)
    data = json.loads(settings.read_text(encoding="utf-8"))
    assert data["unrelated"] == {"ok": True}
    assert "jchat" not in data["mcpServers"]
    assert data["mcpServers"]["other"] == {"x": 1}
    for ev in jchat.HOOK_EVENTS:
        assert len(data["hooks"][ev]) == 1

    jchat.install_hooks("agy", "agy", remove=True, settings_path=settings)
    removed = json.loads(settings.read_text(encoding="utf-8"))
    assert "hooks" not in removed


def test_tag_wakes_waiter_without_direct_recipient(tmp_path: Path) -> None:
    with jchat.LocalBus(tmp_path / "bus.db", port=0) as bus:
        got: list[dict[str, object]] = []
        t = threading.Thread(
            target=lambda: got.extend(jchat.wait_messages("agy", url=bus.url, timeout=5.0, ack=True)),
            daemon=True,
        )
        t.start()
        deadline = time.monotonic() + 2.0
        while time.monotonic() < deadline and "agy" not in jchat._http_json(bus.url, "/status")["online_agents"]:
            time.sleep(0.01)

        t0 = time.monotonic()
        jchat._http_json(bus.url, "/send", {"sender": "claude", "recipient": "room", "body": "notice for @agy"})
        t.join(timeout=2.0)
        assert (time.monotonic() - t0) < 0.25
        assert len(got) == 1
        assert got[0]["recipient"] == "agy"
        assert got[0]["body"] == "notice for @agy"


def _wait_pid_exit(pid: int, timeout: float = 3.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        try:
            waited, _ = os.waitpid(pid, os.WNOHANG)
            if waited == pid:
                return
        except ChildProcessError:
            pass
        try:
            os.kill(pid, 0)
        except ProcessLookupError:
            return
        time.sleep(0.02)
    pytest.fail(f"process {pid} did not exit within {timeout}s")


def test_persistent_messaging_across_graceful_restart(tmp_path: Path) -> None:
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    db_path = tmp_path / "bus.db"
    pid1: int | None = None
    pid2: int | None = None
    try:
        jchat.ensure_running(url, state_dir=tmp_path, db_path=db_path)
        pid1 = int(jchat._http_json(url, "/status")["pid"])
        sent = jchat._http_json(url, "/send", {"sender": "claude", "recipient": "agy", "body": "persist across restart"})

        os.kill(pid1, signal.SIGTERM)
        _wait_pid_exit(pid1)
        pid1 = None

        jchat.ensure_running(url, state_dir=tmp_path, db_path=db_path)
        pid2 = int(jchat._http_json(url, "/status")["pid"])
        pulled = jchat._http_json(url, "/pull", {"agent": "agy", "ack": True})["messages"]
        assert len(pulled) == 1
        assert pulled[0]["id"] == sent["id"]
        assert pulled[0]["body"] == "persist across restart"
        assert jchat._http_json(url, "/status")["queue_depth"] == 0
    finally:
        for pid in (pid1, pid2):
            if pid is not None:
                try:
                    os.kill(pid, signal.SIGTERM)
                except OSError:
                    pass


def test_crash_recovery_after_sigkill(tmp_path: Path) -> None:
    port = _free_port()
    url = f"http://127.0.0.1:{port}"
    db_path = tmp_path / "bus.db"
    pid1: int | None = None
    pid2: int | None = None
    try:
        jchat.ensure_running(url, state_dir=tmp_path, db_path=db_path)
        pid1 = int(jchat._http_json(url, "/status")["pid"])
        jchat._http_json(url, "/send", {"sender": "claude", "recipient": "agy", "body": "after sigkill"})

        os.kill(pid1, signal.SIGKILL)
        _wait_pid_exit(pid1)
        killed_pid = pid1
        pid1 = None

        jchat.ensure_running(url, state_dir=tmp_path, db_path=db_path)
        pid2 = int(jchat._http_json(url, "/status")["pid"])
        assert pid2 != killed_pid
        assert int((tmp_path / f"jchat-{port}.daemon.lock").read_text(encoding="utf-8").strip()) == pid2
        pulled = jchat._http_json(url, "/pull", {"agent": "agy", "ack": True})["messages"]
        assert [m["body"] for m in pulled] == ["after sigkill"]
    finally:
        for pid in (pid1, pid2):
            if pid is not None:
                try:
                    os.kill(pid, signal.SIGTERM)
                except OSError:
                    pass


def test_lease_expiry_redelivers_unacked_message(tmp_path: Path) -> None:
    with jchat.LocalBus(tmp_path / "bus.db", port=0) as bus:
        sent = bus.store.send(sender="claude", recipient="agy", body="lease-test")
        first = bus.store.pull("agy", lease_s=0.15, ack=False)
        assert [m["id"] for m in first] == [sent["id"]]
        assert bus.store.receipt(sent["id"])["status"] == "delivered"

        assert bus.store.pull("agy", lease_s=0.15, ack=False) == []
        time.sleep(0.2)

        redelivered = bus.store.pull("agy", ack=True)
        assert [m["id"] for m in redelivered] == [sent["id"]]
        assert bus.store.status()["queue_depth"] == 0
        assert bus.store.receipt(sent["id"])["status"] == "read"


def test_concurrent_multi_sender_multi_recipient_delivery(tmp_path: Path) -> None:
    with jchat.LocalBus(tmp_path / "bus.db", port=0) as bus:
        expected = {f"msg-s{s}-{k} @claude" for s in range(5) for k in range(4)}

        def _send_batch(idx: int) -> None:
            for k in range(4):
                jchat._http_json(
                    bus.url,
                    "/send",
                    {"sender": f"s{idx}", "recipient": "agy", "body": f"msg-s{idx}-{k} @claude"},
                )

        with ThreadPoolExecutor(max_workers=5) as pool:
            list(pool.map(_send_batch, range(5)))

        agy_msgs = jchat._http_json(bus.url, "/pull", {"agent": "agy", "limit": 50, "ack": True})["messages"]
        claude_msgs = jchat._http_json(bus.url, "/pull", {"agent": "claude", "limit": 50, "ack": True})["messages"]
        assert {m["body"] for m in agy_msgs} == expected
        assert {m["body"] for m in claude_msgs} == expected
        assert len(agy_msgs) == 20
        assert len(claude_msgs) == 20
        assert bus.store.status()["queue_depth"] == 0


def test_doctor_cli(capsys: pytest.CaptureFixture[str]) -> None:
    assert jchat.main(["doctor"]) == 0
    assert "DOCTOR: PASS" in capsys.readouterr().out


def test_cli_script_version() -> None:
    res = subprocess.run(
        [sys.executable, str(Path(jchat.__file__).resolve()), "--version"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert f"jchat {jchat.VERSION}" in res.stdout
