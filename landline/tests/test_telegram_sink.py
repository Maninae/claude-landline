"""Tests for ``TelegramSink``: every status shape, notices, acks, typing, text.

The rendered strings here are the exact HTML the daemon sent before status
lines became structured, so these double as the byte-identity proof for the
tool-status → Telegram path.
"""

from unittest.mock import MagicMock, patch

import pytest

from landline import config
from landline.claude.tool_status import _format_tool_status
from landline.transport.base import AckState, NoticeLevel, StatusKind, StatusLine
from landline.transport.telegram.fmt import italic, pre
from landline.transport.telegram.sink import TelegramSink, render_status_line

REACTIONS_TARGET = "landline.transport.telegram.reactions.set_reactions_batch_async"


def _sink():
    send_response, send_html, send_typing = MagicMock(), MagicMock(), MagicMock()
    sink = TelegramSink("tok", "42", send_response, send_html, send_typing)
    return sink, send_response, send_html, send_typing


class TestIdentity:
    def test_names_and_key(self):
        sink, *_ = _sink()
        assert sink.transport_name == "telegram"
        assert sink.conversation_id == "42"
        assert sink.conversation_key == "telegram:42"

    def test_capabilities(self):
        sink, *_ = _sink()
        assert sink.capabilities.max_message_chars == 4096
        assert sink.capabilities.markup == "telegram_html"
        assert sink.capabilities.supports_ack_reactions is True
        assert sink.capabilities.can_send_media is False


class TestRenderStatusLine:
    def test_tool_with_code_is_pre_block(self):
        line = StatusLine(StatusKind.TOOL, label="Shell", code="git status")
        assert render_status_line(line) == pre("git status", "Shell")
        assert render_status_line(line) == (
            '<pre><code class="language-Shell">git status</code></pre>'
        )

    def test_tool_code_is_escaped(self):
        line = StatusLine(StatusKind.TOOL, label="Shell", code="a < b && c")
        assert render_status_line(line) == (
            '<pre><code class="language-Shell">a &lt; b &amp;&amp; c</code></pre>'
        )

    def test_tool_without_code_is_verbatim_unescaped(self):
        line = StatusLine(StatusKind.TOOL, label='🔀 Subagent: "a <b>"')
        assert render_status_line(line) == '🔀 Subagent: "a <b>"'

    def test_notice_is_italic_and_escaped(self):
        line = StatusLine(StatusKind.NOTICE, label="(Paused <now> & then)")
        assert render_status_line(line) == "<i>(Paused &lt;now&gt; &amp; then)</i>"

    def test_warning_notice_renders_like_info(self):
        line = StatusLine(StatusKind.NOTICE, label="x", level=NoticeLevel.WARNING)
        assert render_status_line(line) == "<i>x</i>"

    def test_repeat_count_suffix(self):
        tool = StatusLine(StatusKind.TOOL, label="Shell", code="ls", repeat_count=3)
        assert render_status_line(tool) == (
            '<pre><code class="language-Shell">ls</code></pre>\n<i>(3 times)</i>'
        )
        notice = StatusLine(StatusKind.NOTICE, label="(Still working...)", repeat_count=2)
        assert render_status_line(notice) == "<i>(Still working...)</i>\n<i>(2 times)</i>"

    def test_repeat_count_one_has_no_suffix(self):
        line = StatusLine(StatusKind.TOOL, label="🖼 Reading image", repeat_count=1)
        assert render_status_line(line) == "🖼 Reading image"


class TestToolStatusRendersLegacyStrings:
    """``_format_tool_status`` → ``render_status_line`` equals the old pre-built HTML."""

    @pytest.mark.parametrize("block, expected", [
        ({"name": "Bash", "input": {"command": "ls -la"}},
         pre("ls -la", "Shell")),
        ({"name": "Bash", "input": {"command": "x" * 100}},
         pre("x" * 80 + "…", "Shell")),
        ({"name": "Read", "input": {"file_path": "/a/skills/tesla/SKILL.md"}},
         pre("tesla", "📖 Skill")),
        ({"name": "Read", "input": {"file_path": "/a/b.png"}},
         "🖼 Reading image"),
        ({"name": "Agent", "input": {"description": "dig <deep>"}},
         '🔀 Subagent: "dig <deep>"'),
        ({"name": "Agent", "input": {}},
         "🔀 Subagent launched"),
        ({"name": "Skill", "input": {"skill": "commit"}},
         pre("/commit", "⚡ Skill")),
        ({"name": "Edit", "input": {"file_path": "/x/y.py"}},
         pre("/x/y.py", "✏️ Edit")),
        ({"name": "Write", "input": {"file_path": "/x/y.py"}},
         pre("/x/y.py", "📝 Write")),
        ({"name": "WebSearch", "input": {"query": "q & a"}},
         pre("q & a", "🌐 Search")),
        ({"name": "WebFetch", "input": {"url": "https://example.com/a/b"}},
         "🌐 example.com"),
    ])
    def test_render_matches(self, block, expected):
        line = _format_tool_status(block)
        assert line is not None and line.kind == StatusKind.TOOL
        assert render_status_line(line) == expected


class TestSends:
    def test_send_text_goes_to_markdown_path(self):
        sink, send_response, send_html, _ = _sink()
        sink.send_text("**hi**")
        send_response.assert_called_once_with("tok", "42", "**hi**")
        send_html.assert_not_called()

    def test_send_status_joins_lines_in_one_html_message(self):
        sink, send_response, send_html, _ = _sink()
        sink.send_status([
            StatusLine(StatusKind.TOOL, label="Shell", code="ls", repeat_count=2),
            StatusLine(StatusKind.NOTICE, label="(Paused.)"),
            StatusLine(StatusKind.TOOL, label="🌐 example.com"),
        ])
        send_html.assert_called_once_with(
            "tok", "42",
            '<pre><code class="language-Shell">ls</code></pre>\n<i>(2 times)</i>\n'
            "<i>(Paused.)</i>\n"
            "🌐 example.com",
        )
        send_response.assert_not_called()

    def test_send_notice_is_italic_html(self):
        sink, send_response, send_html, _ = _sink()
        sink.send_notice("(a < b)")
        send_html.assert_called_once_with("tok", "42", italic("(a < b)"))
        assert send_html.call_args.args[2] == "<i>(a &lt; b)</i>"
        send_response.assert_not_called()

    def test_send_typing(self):
        sink, _, _, send_typing = _sink()
        sink.send_typing()
        send_typing.assert_called_once_with("tok", "42")

    def test_send_media_unsupported(self):
        sink, *_ = _sink()
        with pytest.raises(NotImplementedError):
            sink.send_media("/x.png")

    def test_noops_send_nothing(self):
        sink, send_response, send_html, send_typing = _sink()
        sink.send_text_delta("partial", "b1")
        sink.turn_boundary("t1", True)
        sink.turn_boundary("t1", False)
        for fn in (send_response, send_html, send_typing):
            fn.assert_not_called()


class TestAck:
    @pytest.mark.parametrize("state, emoji", [
        (AckState.RECEIVED, config.REACTION_ACK_EMOJI),
        (AckState.DONE, config.REACTION_DONE_EMOJI),
        (AckState.CLEARED, None),
    ])
    def test_state_to_emoji_and_int_ids(self, state, emoji):
        sink, *_ = _sink()
        with patch(REACTIONS_TARGET) as batch:
            sink.ack(["7", "8"], state)
        batch.assert_called_once_with("tok", "42", [7, 8], emoji)

    def test_never_raises_on_reaction_failure(self):
        sink, *_ = _sink()
        with patch(REACTIONS_TARGET, side_effect=RuntimeError("boom")), \
             patch("landline.transport.telegram.sink.log") as mock_log:
            sink.ack(["7"], AckState.DONE)
        mock_log.assert_called_once()

    def test_never_raises_on_bad_ref(self):
        sink, *_ = _sink()
        with patch(REACTIONS_TARGET) as batch, \
             patch("landline.transport.telegram.sink.log"):
            sink.ack(["not-an-int"], AckState.DONE)
        batch.assert_not_called()
