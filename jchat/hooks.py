"""Hook installer and turn-boundary pull runner for claude, agy, opencode, and cursor."""

from __future__ import annotations

import json
import os
import sys
import tempfile
import time
from pathlib import Path
from typing import Any

from .client import Client
from .schema import DEFAULT_PORT, JChatError, ValidationError, validate_name, wrap_untrusted

SUPPORTED_HARNESSES = ("claude", "agy", "opencode", "cursor")
HOOK_EVENTS = ("SessionStart", "UserPromptSubmit", "PreToolUse")


def default_settings_path(harness: str) -> Path:
    """Return the default config file path for a supported agent harness."""
    h = harness.lower()
    home = Path.home()
    if h == "claude":
        return home / ".claude" / "settings.json"
    if h == "agy":
        return home / ".gemini" / "antigravity" / "mcp_config.json"
    if h == "opencode":
        return home / ".config" / "opencode" / "opencode.json"
    if h == "cursor":
        return home / ".cursor" / "mcp.json"
    raise ValidationError(f"unsupported harness {harness!r}; expected {SUPPORTED_HARNESSES}")


def _backup_file(path: Path) -> Path:
    ts = str(int(time.time()))
    candidate = path.with_name(f"{path.name}.bak-{ts}")
    idx = 1
    while candidate.exists():
        candidate = path.with_name(f"{path.name}.bak-{ts}-{idx}")
        idx += 1
    candidate.write_bytes(path.read_bytes())
    return candidate


def _is_jchat_hook_entry(entry: Any) -> bool:
    if not isinstance(entry, dict):
        return False
    cmd = entry.get("command")
    if isinstance(cmd, str) and "jchat hook" in cmd:
        return True
    inner = entry.get("hooks")
    if isinstance(inner, list):
        for h in inner:
            if isinstance(h, dict) and "jchat hook" in str(h.get("command", "")):
                return True
    return False


def _atomic_write_json(path: Path, data: dict[str, Any]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    content = json.dumps(data, indent=2) + "\n"
    fd, tmp = tempfile.mkstemp(dir=str(path.parent), prefix=path.name + ".", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            f.write(content)
        os.replace(tmp, path)
    except Exception:
        try:
            os.unlink(tmp)
        except OSError:
            pass
        raise


def install_hooks(
    harness: str,
    agent_id: str,
    url: str = f"http://127.0.0.1:{DEFAULT_PORT}",
    remove: bool = False,
    settings_path: str | Path | None = None,
) -> Path:
    """Idempotently install (or remove) jchat hook and MCP wiring for a harness."""
    h = harness.lower()
    if h not in SUPPORTED_HARNESSES:
        raise ValidationError(f"unsupported harness {harness!r}; expected {SUPPORTED_HARNESSES}")
    validate_name(agent_id, "agent_id")

    target = Path(settings_path) if settings_path is not None else default_settings_path(h)
    if remove and not target.exists():
        return target

    data: dict[str, Any] = {}
    if target.exists():
        raw = target.read_text(encoding="utf-8")
        if raw.strip():
            try:
                loaded = json.loads(raw)
            except ValueError as exc:
                raise ValidationError(f"existing config is not valid JSON ({target}): {exc}") from None
            if not isinstance(loaded, dict):
                raise ValidationError(f"existing config must be a JSON object ({target})")
            data = loaded
        _backup_file(target)

    default_url = f"http://127.0.0.1:{DEFAULT_PORT}"
    clean_url = (url or default_url).rstrip("/")
    if not clean_url.startswith(("http://", "https://")) or any(c.isspace() for c in clean_url):
        raise ValidationError(f"invalid hook url: {url!r}")
    import shlex
    q_agent = shlex.quote(agent_id)
    q_url = shlex.quote(clean_url)
    hook_cmd = (
        f"jchat hook --agent {q_agent}"
        if clean_url == default_url
        else f"jchat hook --agent {q_agent} --url {q_url}"
    )

    hooks_obj = data.get("hooks")
    if hooks_obj is None:
        hooks_obj = {}
    if not isinstance(hooks_obj, dict):
        raise ValidationError(f"'hooks' field in {target} must be a JSON object")

    for event in HOOK_EVENTS:
        existing_list = hooks_obj.get(event)
        if existing_list is None:
            filtered: list[Any] = []
        elif isinstance(existing_list, list):
            filtered = [item for item in existing_list if not _is_jchat_hook_entry(item)]
        else:
            raise ValidationError(f"'hooks.{event}' in {target} must be a JSON list")

        if not remove:
            filtered.append(
                {
                    "matcher": "",
                    "hooks": [{"type": "command", "command": hook_cmd}],
                }
            )
            hooks_obj[event] = filtered
        else:
            if filtered:
                hooks_obj[event] = filtered
            else:
                hooks_obj.pop(event, None)

    if hooks_obj:
        data["hooks"] = hooks_obj
    else:
        data.pop("hooks", None)

    if h in ("agy", "cursor"):
        servers = data.get("mcpServers")
        if servers is None:
            servers = {}
        if not isinstance(servers, dict):
            raise ValidationError(f"'mcpServers' field in {target} must be a JSON object")
        if remove:
            servers.pop("jchat", None)
            if servers:
                data["mcpServers"] = servers
            else:
                data.pop("mcpServers", None)
        else:
            servers["jchat"] = {
                "command": "jchat",
                "args": ["mcp", "--agent", agent_id, "--url", clean_url],
            }
            data["mcpServers"] = servers
    elif h == "opencode":
        mcp_obj = data.get("mcp")
        if mcp_obj is None:
            mcp_obj = {}
        if not isinstance(mcp_obj, dict):
            raise ValidationError(f"'mcp' field in {target} must be a JSON object")
        if remove:
            mcp_obj.pop("jchat", None)
            if mcp_obj:
                data["mcp"] = mcp_obj
            else:
                data.pop("mcp", None)
        else:
            mcp_obj["jchat"] = {
                "type": "local",
                "command": ["jchat", "mcp", "--agent", agent_id, "--url", clean_url],
            }
            data["mcp"] = mcp_obj

    _atomic_write_json(target, data)
    return target


def run_hook_pull(
    agent_id: str,
    url: str | None = None,
    priority: str | None = None,
    auto_ack: bool = True,
    strict: bool = False,
) -> int:
    """Pull messages for a hook invocation, print wrapped untrusted data, then ack."""
    try:
        client = Client(url=url)
        msgs = client.pull(agent_id, priority=priority)
        if not msgs:
            return 0
        output = "\n\n".join(wrap_untrusted(m) for m in msgs) + "\n"
        sys.stdout.write(output)
        sys.stdout.flush()
        if auto_ack:
            for m in msgs:
                mid = m.get("id")
                if mid:
                    client.ack_read(str(mid), agent_id)
        return 0
    except (JChatError, OSError, Exception) as exc:
        msg = str(exc).splitlines()[0] if str(exc) else ""
        detail = f"{type(exc).__name__}: {msg}" if msg else type(exc).__name__
        sys.stderr.write(f"jchat hook: {detail}\n")
        return 1 if strict else 0
