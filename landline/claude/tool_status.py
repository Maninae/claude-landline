"""Tool-status formatters for Claude's stream-json output.

Each Claude tool_use block maps to a structured ``StatusLine`` (TOOL kind)
that the StreamSender batches; each sink renders it. ``label`` is the caption
and ``code`` the monospace detail (e.g. label "Shell", code "git status");
a line with no ``code`` is shown verbatim.
"""

from pathlib import Path
from typing import Any, Dict, Optional

from landline.config import WORKSPACE
from landline.transport.base import StatusKind, StatusLine


def _extract_text_blocks(content: Any) -> str:
    """Concatenate the ``text`` blocks of an assistant message's content list."""
    if not isinstance(content, list):
        return ""
    parts = []
    for block in content:
        if isinstance(block, dict) and block.get("type") == "text":
            parts.append(block.get("text", "") or "")
    return "".join(parts)


_WORKSPACE_STR = str(WORKSPACE)
_HOME_STR = str(Path.home())
_WORKSPACE_BIN_PREFIX = str(WORKSPACE / "bin") + "/"
_MAX_CMD_LEN = 80


def _shorten_path(p: str) -> str:
    """Turn absolute paths into readable relative ones."""
    if p.startswith(_WORKSPACE_STR + "/"):
        return p[len(_WORKSPACE_STR) + 1:]
    if p.startswith(_HOME_STR + "/"):
        return "~/" + p[len(_HOME_STR) + 1:]
    return p


def _tool_line(label: str, code: Optional[str] = None) -> StatusLine:
    """A TOOL status line; ``code`` None means ``label`` is the whole line."""
    return StatusLine(StatusKind.TOOL, label=label, code=code)


def _format_tool_status(block: Dict[str, Any]) -> Optional[StatusLine]:
    """Map a tool_use content block to a status line, or None to suppress it."""
    name = block.get("name", "")
    inp = block.get("input")
    if not isinstance(inp, dict):
        inp = {}

    if name == "Bash":
        cmd = inp.get("command", "") or ""
        if not cmd:
            return None
        # Strip the workspace `bin/` prefix so the status shows just the tool
        # name + args, not the full absolute path.
        if cmd.startswith(_WORKSPACE_BIN_PREFIX):
            trimmed = cmd[len(_WORKSPACE_BIN_PREFIX):]
            display = trimmed if len(trimmed) <= _MAX_CMD_LEN else trimmed[:_MAX_CMD_LEN] + "…"
            return _tool_line("Shell", display)
        display = cmd if len(cmd) <= _MAX_CMD_LEN else cmd[:_MAX_CMD_LEN] + "…"
        return _tool_line("Shell", display)

    if name == "Read":
        fp = inp.get("file_path", "") or ""
        if not fp:
            return None
        short = _shorten_path(fp)
        if "/skills/" in fp:
            skill_name = fp.split("/skills/")[-1].split("/")[0]
            return _tool_line("📖 Skill", skill_name)
        if "/memory/" in fp:
            return _tool_line("📂 Read", short)
        if fp.endswith((".jpg", ".jpeg", ".png", ".gif", ".webp")):
            return _tool_line("🖼 Reading image")
        return None

    if name == "Agent":
        desc = inp.get("description", "") or ""
        return _tool_line("🔀 Subagent: \"%s\"" % desc if desc else "🔀 Subagent launched")

    if name == "Skill":
        skill = inp.get("skill", "") or ""
        return _tool_line("⚡ Skill", "/%s" % skill) if skill else None

    if name == "Edit":
        fp = inp.get("file_path", "") or ""
        if fp:
            return _tool_line("✏️ Edit", _shorten_path(fp))
        return None

    if name == "Write":
        fp = inp.get("file_path", "") or ""
        if fp:
            return _tool_line("📝 Write", _shorten_path(fp))
        return None

    if name == "WebSearch":
        q = inp.get("query", "") or ""
        return _tool_line("🌐 Search", q[:_MAX_CMD_LEN]) if q else None

    if name == "WebFetch":
        url = inp.get("url", "") or ""
        if url:
            try:
                domain = url.split("//", 1)[-1].split("/")[0]
            except Exception:
                domain = url[:40]
            return _tool_line("🌐 %s" % domain)
        return None

    return None

