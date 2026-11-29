"""Compatibility beat shim using Client and JCHAT_AGENT silently.

A delegate run registers as ``<parent>-subNN`` while running. Failures to reach
the node never raise or block the run, and tokens/keys are never logged.
"""

from __future__ import annotations

import json
import os
import re
import sys
import tempfile
from pathlib import Path

from .client import Client

CONTROL_RE = re.compile(r"[\x00-\x1f\x7f]")
_UNREGISTER_STATES = frozenset({"done", "offline", "stopped", "exit"})


def parent_id() -> str | None:
    """Return this run's parent agent id from JCHAT_AGENT, or None if unset."""
    return os.environ.get("JCHAT_AGENT") or None


def _counter_file() -> Path:
    return Path.home() / ".jchat" / "sub_counter.json"


def next_sub(parent: str) -> str:
    """Return the next ``{parent}-subNN`` id (01..99, wrapping 99 -> 01)."""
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


def _clean(task: str) -> str:
    return CONTROL_RE.sub("", task or "")[:80]


def beat(sub_id: str, state: str, task: str = "", *, timeout: float = 10.0) -> bool:
    """Send one registration heartbeat for sub_id via Client.

    Silent no-op (returns False) when JCHAT_AGENT is unset. Never raises and
    never logs tokens or exception bodies (only the exception type name).
    """
    if not os.environ.get("JCHAT_AGENT"):
        return False
    clean_task = _clean(task)
    label = f"{state}: {clean_task}".strip(": ") if state else clean_task
    unregister = state in _UNREGISTER_STATES
    try:
        client = Client(url=os.environ.get("JCHAT_URL") or None, timeout=timeout)
        client.register(
            sub_id,
            pid=os.getpid(),
            task=label,
            unregister=unregister,
        )
        return True
    except Exception as exc:
        sys.stderr.write(f"jchat.beat: {type(exc).__name__}\n")
        return False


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
