"""Beat jchat's roster while a delegate worker runs.

A run shows as ``<parent>-subNN`` while it runs, then goes offline. Every failure
to reach jchat is silent here: a beat never fails or slows the run. The token is
never read or passed by this module; the client reads its own environment or token
file. Stdlib only.
"""

import json
import os
import re
import shutil
import subprocess
import sys
import tempfile
from pathlib import Path

CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
DEFAULT_URL = "http://127.0.0.1:8780"


def parent_id():
    """This run's parent agent id (env JCHAT_AGENT), else None.

    When None, every beat is a silent no-op.
    """
    return os.environ.get("JCHAT_AGENT") or None


def _counter_file():
    return Path.home() / ".jchat" / "sub_counter.json"


def next_sub(parent):
    """Next ``{parent}-subNN`` id: per-parent counter 01..99, wraps 99 to 01.

    The counter file holds ``{parent: n}`` and is written atomically (temp file
    plus replace). Any I/O error returns ``{parent}-sub01``.
    """
    path = _counter_file()
    try:
        data = json.loads(path.read_text(encoding="utf-8"))
        if not isinstance(data, dict):
            data = {}
    except Exception:
        data = {}
    try:
        n = int(data.get(parent, 0))
    except Exception:
        n = 0
    n += 1
    if n < 1 or n > 99:
        n = 1
    data[parent] = n
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name + ".", suffix=".tmp")
        try:
            with os.fdopen(fd, "w", encoding="utf-8") as f:
                f.write(json.dumps(data))
            os.replace(tmp, path)
        except Exception:
            try:
                os.unlink(tmp)
            except OSError:
                pass
            return f"{parent}-sub01"
    except Exception:
        return f"{parent}-sub01"
    return f"{parent}-sub{n:02d}"


def _clean(task):
    return CONTROL_RE.sub("", task or "")


def _client_prefix():
    client = os.environ.get("JCHAT_CLIENT")
    if client:
        return [sys.executable, client]
    exe = shutil.which("jchat")
    if exe:
        return [exe]
    return [sys.executable, "-m", "jchat"]


def beat(sub_id, state, task, *, timeout=10.0):
    """Send one heartbeat for sub_id. Returns True only on exit 0.

    Silent no-op (returns False) when JCHAT_AGENT is unset. Catches every
    exception and, on any failure, writes ONE stderr line holding only the
    exception name or the exit code (never the command line, never output).
    """
    if not os.environ.get("JCHAT_AGENT"):
        return False
    parent = sub_id.rsplit("-sub", 1)[0] if "-sub" in sub_id else sub_id
    pc = os.environ.get("JCHAT_PC") or parent.split("-")[0]
    url = os.environ.get("JCHAT_URL") or DEFAULT_URL
    cmd = [*_client_prefix(), "heartbeat", "--state", state,
           "--task", _clean(task)[:80], "--name", pc, "--agent", sub_id, "--url", url]
    home_hub = os.environ.get("JCHAT_HOME_HUB")
    if home_hub:
        cmd += ["--home-hub", home_hub]
    try:
        r = subprocess.run(cmd, stdin=subprocess.DEVNULL, capture_output=True, timeout=timeout)
    except Exception as e:
        sys.stderr.write(f"jchat_beat: {type(e).__name__}\n")
        return False
    if r.returncode != 0:
        sys.stderr.write(f"jchat_beat: exit {r.returncode}\n")
        return False
    return True


if __name__ == "__main__":
    _state = sys.argv[1] if len(sys.argv) > 1 else "working"
    _task = " ".join(sys.argv[2:])
    _parent = parent_id()
    if _parent is None:
        print("none")
    else:
        _sub = next_sub(_parent)
        beat(_sub, _state, _task)
        print(_sub)
