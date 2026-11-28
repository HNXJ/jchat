"""Unit tests for jchat_beat (no network, no real hub)."""

import json
import sys
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).parent))
import jchat_beat  # noqa: E402

FAKE_CLIENT = (
    "import json, os, sys\n"
    'out = os.environ["FAKE_OUT"]\n'
    'with open(out, "a", encoding="utf-8") as f:\n'
    '    f.write(json.dumps(sys.argv[1:]) + "\\n")\n'
    'sys.exit(int(os.environ.get("FAKE_RC", "0")))\n'
)
SLEEP_CLIENT = "import time\ntime.sleep(30)\n"


def write_client(tmp_path, text=FAKE_CLIENT, name="fake_client.py"):
    c = tmp_path / name
    c.write_text(text, encoding="utf-8")
    return str(c)


def read_argv(out_file):
    return [json.loads(ln) for ln in Path(out_file).read_text(encoding="utf-8").splitlines()]


def argv_dict(argv):
    assert argv[0] == "heartbeat"
    it = iter(argv[1:])
    return {k: next(it) for k in it}


def isolate_home(tmp_path, monkeypatch):
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    monkeypatch.setenv("USERPROFILE", str(home))
    return home


def test_no_parent_is_a_silent_noop(tmp_path, monkeypatch, capsys):
    monkeypatch.delenv("JCHAT_AGENT", raising=False)
    out = tmp_path / "argv.jsonl"
    monkeypatch.setenv("JCHAT_CLIENT", write_client(tmp_path))
    monkeypatch.setenv("FAKE_OUT", str(out))
    assert jchat_beat.parent_id() is None
    assert jchat_beat.beat("X-sub01", "starting", "t") in (False, None)
    assert not out.exists()
    assert capsys.readouterr().err == ""


@pytest.mark.parametrize("pc,expected", [("MINE", "MINE"), (None, "PC")])
def test_argv_shape_and_no_token(tmp_path, monkeypatch, capsys, pc, expected):
    home = isolate_home(tmp_path, monkeypatch)
    (home / ".jchat").mkdir(parents=True)
    (home / ".jchat" / "token").write_text("SECRETTOKEN", encoding="utf-8")
    monkeypatch.setenv("JCHAT_AGENT", "PC-agent")
    if pc is None:
        monkeypatch.delenv("JCHAT_PC", raising=False)
    else:
        monkeypatch.setenv("JCHAT_PC", pc)
    monkeypatch.delenv("JCHAT_URL", raising=False)
    out = tmp_path / "argv.jsonl"
    monkeypatch.setenv("JCHAT_CLIENT", write_client(tmp_path))
    monkeypatch.setenv("FAKE_OUT", str(out))
    monkeypatch.setenv("FAKE_RC", "0")
    assert jchat_beat.beat("PC-agent-sub03", "working", "T" * 100) is True
    d = argv_dict(read_argv(out)[-1])
    assert d["--state"] == "working"
    assert d["--task"] == "T" * 80
    assert d["--name"] == expected
    assert d["--agent"] == "PC-agent-sub03"
    assert d["--url"] == "http://127.0.0.1:8780"
    cap = capsys.readouterr()
    assert "SECRETTOKEN" not in out.read_text(encoding="utf-8")
    assert "SECRETTOKEN" not in cap.out and "SECRETTOKEN" not in cap.err


def test_missing_slow_and_failing_clients_never_raise(tmp_path, monkeypatch, capsys):
    monkeypatch.setenv("JCHAT_AGENT", "PC-agent")
    monkeypatch.setenv("JCHAT_CLIENT", str(tmp_path / "nope.py"))
    assert jchat_beat.beat("PC-agent-sub01", "working", "t") is False
    err = capsys.readouterr().err
    assert len(err.strip().splitlines()) == 1 and err.startswith("jchat_beat:")
    monkeypatch.setenv("JCHAT_CLIENT", write_client(tmp_path, SLEEP_CLIENT, "sleep_client.py"))
    assert jchat_beat.beat("PC-agent-sub01", "working", "t", timeout=0.5) is False
    err = capsys.readouterr().err
    assert len(err.strip().splitlines()) == 1 and "TimeoutExpired" in err
    monkeypatch.setenv("JCHAT_CLIENT", write_client(tmp_path))
    monkeypatch.setenv("FAKE_OUT", str(tmp_path / "a.jsonl"))
    monkeypatch.setenv("FAKE_RC", "1")
    assert jchat_beat.beat("PC-agent-sub01", "working", "t") is False
    err = capsys.readouterr().err
    assert len(err.strip().splitlines()) == 1 and err.startswith("jchat_beat:")


def test_next_sub_counters_wrap_and_survive_corruption(tmp_path, monkeypatch):
    home = isolate_home(tmp_path, monkeypatch)
    assert jchat_beat.next_sub("A") == "A-sub01"
    assert jchat_beat.next_sub("A") == "A-sub02"
    assert jchat_beat.next_sub("B") == "B-sub01"
    assert jchat_beat.next_sub("A") == "A-sub03"
    cf = home / ".jchat" / "sub_counter.json"
    data = json.loads(cf.read_text(encoding="utf-8"))
    data["A"] = 99
    cf.write_text(json.dumps(data), encoding="utf-8")
    assert jchat_beat.next_sub("A") == "A-sub01"
    cf.write_text("not json{{", encoding="utf-8")
    assert jchat_beat.next_sub("Q") == "Q-sub01"


def test_task_control_characters_stripped(tmp_path, monkeypatch):
    isolate_home(tmp_path, monkeypatch)
    monkeypatch.setenv("JCHAT_AGENT", "PC-agent")
    monkeypatch.delenv("JCHAT_PC", raising=False)
    out = tmp_path / "argv.jsonl"
    monkeypatch.setenv("JCHAT_CLIENT", write_client(tmp_path))
    monkeypatch.setenv("FAKE_OUT", str(out))
    monkeypatch.setenv("FAKE_RC", "0")
    assert jchat_beat.beat("PC-agent-sub01", "working", "a\nb\rc\td\x00e\x1bf") is True
    assert argv_dict(read_argv(out)[0])["--task"] == "abcdef"
