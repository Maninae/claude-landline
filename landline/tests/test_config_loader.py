"""Tests for the ``landline.json`` config loader.

Two layers of testing keep the loader honest without polluting module state:

- ``TestLoadOverrides*`` calls ``landline.config._load_overrides(workspace)``
  directly as a pure function against a tmp workspace. These tests cover the
  JSON parse, allowlist, and type-validation logic — no module reload, no
  identity-check breakage for downstream modules.

- ``TestConstantsDerivedFromOverrides`` spawns a subprocess with
  ``LANDLINE_WORKSPACE=<tmp>`` and asserts on the constants ``landline.config``
  publishes at import time. Subprocesses are isolated, so cross-test module
  identity ("failure_tracker.X is config.X") is preserved for the rest of the
  suite.
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest


# ---------------------------------------------------------------------------
# Pure-function tests for _load_overrides
# ---------------------------------------------------------------------------


class TestLoadOverridesAbsentFile:
    def test_missing_landline_json_returns_empty_dict(self, tmp_path):
        """No landline.json in the workspace → loader returns ``{}``."""
        from landline.config import _load_overrides
        assert _load_overrides(tmp_path) == {}


class TestLoadOverridesApplies:
    def test_string_keys(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "keychain_account": "custom-account",
            "user_name": "Alice",
            "agent_name": "Nova",
            "launchd_label_prefix": "com.example.custom",
            "morning_brief_glob": "briefs/*.md",
            "whisper_model": "large-v3",
            "whisper_language": "fr",
            "rejection_mode": "reply",
            "claude_permission_mode": "acceptEdits",
        }))
        from landline.config import _load_overrides
        result = _load_overrides(tmp_path)
        assert result["keychain_account"] == "custom-account"
        assert result["user_name"] == "Alice"
        assert result["agent_name"] == "Nova"
        assert result["launchd_label_prefix"] == "com.example.custom"
        assert result["morning_brief_glob"] == "briefs/*.md"
        assert result["whisper_model"] == "large-v3"
        assert result["whisper_language"] == "fr"
        assert result["rejection_mode"] == "reply"
        assert result["claude_permission_mode"] == "acceptEdits"

    def test_bool_key(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "reaction_acks_enabled": False,
        }))
        from landline.config import _load_overrides
        assert _load_overrides(tmp_path)["reaction_acks_enabled"] is False

    def test_null_nullable_key(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "claude_model": None,
            "timezone": None,
            "morning_brief_glob": None,
            "doctor_script": None,
        }))
        from landline.config import _load_overrides
        result = _load_overrides(tmp_path)
        assert result["claude_model"] is None
        assert result["timezone"] is None
        assert result["morning_brief_glob"] is None
        assert result["doctor_script"] is None


class TestLoadOverridesPathExpansion:
    def test_expanduser_on_path_keys(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "claude_binary": "~/tools/claude",
            "whisper_bin": "~/tools/whisper",
            "whisper_model_dir": "~/cache/whisper",
            "doctor_script": "~/tools/doctor.sh",
        }))
        from landline.config import _load_overrides
        result = _load_overrides(tmp_path)
        home = os.path.expanduser("~")
        assert result["claude_binary"] == home + "/tools/claude"
        assert result["whisper_bin"] == home + "/tools/whisper"
        assert result["whisper_model_dir"] == home + "/cache/whisper"
        assert result["doctor_script"] == home + "/tools/doctor.sh"


class TestLoadOverridesFailFast:
    def test_unknown_key_raises_system_exit(self, tmp_path):
        """Fixed-allowlist policy — any unknown key fails fast. launchd's
        ThrottleInterval bounds the crash loop that a persistent typo
        would create."""
        (tmp_path / "landline.json").write_text(json.dumps({
            "keychain_account": "ok",
            "totally_unknown_key": "boom",
        }))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)

    def test_malformed_json_raises_system_exit(self, tmp_path):
        (tmp_path / "landline.json").write_text("{not valid json,")
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)

    def test_non_object_top_level_raises_system_exit(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps(["oops"]))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)

    def test_type_mismatch_string_key_raises_system_exit(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "user_name": 42,  # not a string
        }))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)

    def test_type_mismatch_bool_key_raises_system_exit(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "reaction_acks_enabled": "true",  # string, not bool
        }))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)

    def test_type_mismatch_nullable_key_raises_system_exit(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "claude_model": 3,
        }))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)

    def test_type_mismatch_doctor_script_raises_system_exit(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "doctor_script": ["not", "a", "path"],
        }))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)

    def test_null_whisper_model_dir_raises_system_exit(self, tmp_path):
        """``whisper_model_dir`` is a REQUIRED path (validator ``_v_path_str``,
        not ``_v_path_or_none``): a null must fail fast at startup rather
        than surface later as an opaque per-voice-note TypeError when the
        voice pipeline tries to feed the None into whisper's --model-dir."""
        (tmp_path / "landline.json").write_text(json.dumps({
            "whisper_model_dir": None,
        }))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)


class TestRejectionModeValidation:
    """``rejection_mode`` is a security-load-bearing knob (silent-by-default
    removes an enumeration oracle for unauthorized senders). The loader
    constrains its value to a fixed allowlist so a typo can't silently
    flip a silent gate into a loud one — the invalid value must fail
    LOUD at startup, not degrade to "reply" behaviour."""

    def test_silent_value_accepted(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "rejection_mode": "silent",
        }))
        from landline.config import _load_overrides
        assert _load_overrides(tmp_path)["rejection_mode"] == "silent"

    def test_reply_value_accepted(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "rejection_mode": "reply",
        }))
        from landline.config import _load_overrides
        assert _load_overrides(tmp_path)["rejection_mode"] == "reply"

    def test_typo_raises_system_exit(self, tmp_path):
        """A typo like "Silent" (wrong case) must NOT silently coerce to
        anything — including the loud "reply" path. Fail loud on invalid."""
        for typo in ("Silent", "SILENT", "quiet", "loud", "off", "none", ""):
            (tmp_path / "landline.json").write_text(json.dumps({
                "rejection_mode": typo,
            }))
            from landline.config import _load_overrides
            with pytest.raises(SystemExit):
                _load_overrides(tmp_path)

    def test_non_string_raises_system_exit(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "rejection_mode": True,
        }))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)

    def test_null_raises_system_exit(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "rejection_mode": None,
        }))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)


class TestTransportsValidation:
    """``transports`` / ``primary_transport`` pick the messaging backends; a
    name outside ``landline.transport.registry`` must fail loud at startup."""

    def _load(self, tmp_path, values):
        (tmp_path / "landline.json").write_text(json.dumps(values))
        from landline.config import _load_overrides
        return _load_overrides(tmp_path)

    def test_known_values_accepted(self, tmp_path):
        assert self._load(tmp_path, {
            "transports": ["telegram"], "primary_transport": "telegram",
        }) == {"transports": ["telegram"], "primary_transport": "telegram"}

    @pytest.mark.parametrize("values", [
        {"transports": "telegram"},
        {"transports": []},
        {"transports": [1]},
        {"transports": ["telegram", "telegram"]},
        {"primary_transport": 1},
        {"primary_transport": None},
    ])
    def test_type_mismatch_raises_system_exit(self, tmp_path, values):
        with pytest.raises(SystemExit):
            self._load(tmp_path, values)

    @pytest.mark.parametrize("values", [
        {"transports": ["telegram", "web"]},
        {"primary_transport": "Telegram"},
    ])
    def test_unknown_transport_name_raises_system_exit(self, tmp_path, values):
        with pytest.raises(SystemExit):
            self._load(tmp_path, values)

    def test_primary_must_be_in_transports(self, tmp_path):
        from unittest.mock import patch
        with patch("landline.config.KNOWN_TRANSPORT_NAMES", ("telegram", "web")):
            assert self._load(tmp_path, {"transports": ["web", "telegram"], "primary_transport": "web"})
            with pytest.raises(SystemExit):
                self._load(tmp_path, {"transports": ["web"]})

    def test_known_names_come_from_the_registry(self):
        from landline.transport.registry import KNOWN_TRANSPORT_NAMES
        assert KNOWN_TRANSPORT_NAMES == ("telegram", "webchat")

    def test_webchat_can_run_beside_telegram(self, tmp_path):
        assert self._load(tmp_path, {
            "transports": ["telegram", "webchat"], "primary_transport": "telegram",
        })["transports"] == ["telegram", "webchat"]

    def test_defaults(self):
        from landline import config
        assert config.TRANSPORTS == ["telegram"]
        assert config.PRIMARY_TRANSPORT == "telegram"


# ---------------------------------------------------------------------------
# Subprocess tests: constants derive from _cfg + overrides applied at import
# ---------------------------------------------------------------------------


def _repo_root() -> Path:
    """Path to the ``claude-landline`` repo root (landline/tests/…/tests
    → landline → repo)."""
    return Path(__file__).resolve().parent.parent.parent


def _run_config_probe(workspace: Path, probe: str) -> str:
    """Run ``probe`` in a fresh interpreter with LANDLINE_WORKSPACE set.

    The subprocess inherits PYTHONPATH so ``import landline.config`` works.
    Any SystemExit / assertion in the probe surfaces as a non-zero exit.
    """
    env = dict(os.environ)
    env["LANDLINE_WORKSPACE"] = str(workspace)
    env["PYTHONPATH"] = (
        str(_repo_root()) + os.pathsep + env.get("PYTHONPATH", "")
    )
    return subprocess.check_output(
        [sys.executable, "-c", probe],
        env=env,
        text=True,
        timeout=15,
    ).strip()


class TestConstantsDerivedFromOverrides:
    def test_absent_landline_json_yields_public_defaults(self, tmp_path):
        """The full happy path — no landline.json → every deployer-facing
        constant takes its documented default."""
        probe = (
            "from landline import config; "
            "import json, sys; "
            "sys.stdout.write(json.dumps({"
            "'ka': config.KEYCHAIN_ACCOUNT, "
            "'cl': config.CLAUDE, "
            "'cm': config.CLAUDE_MODEL, "
            "'pm': config.CLAUDE_PERMISSION_MODE, "
            "'un': config.USER_NAME, "
            "'an': config.AGENT_NAME, "
            "'lp': config.LAUNCHD_LABEL_PREFIX, "
            "'mb': config.MORNING_BRIEF_GLOB, "
            "'wb': config.WHISPER_BIN, "
            "'wm': config.WHISPER_MODEL, "
            "'wl': config.WHISPER_LANGUAGE, "
            "'re': config.REACTION_ACKS_ENABLED, "
            "'rm': config.REJECTION_MODE, "
            "'tr': config.TRANSPORTS, "
            "'pt': config.PRIMARY_TRANSPORT, "
            "}))"
        )
        out = _run_config_probe(tmp_path, probe)
        data = json.loads(out)
        assert data == {
            "ka": "landline",
            "cl": "claude",
            "cm": None,
            "pm": "bypassPermissions",
            "un": "User",
            "an": "Assistant",
            "lp": "com.landline",
            "mb": None,
            "wb": "whisper",
            "wm": "base",
            "wl": "en",
            "re": True,
            "rm": "silent",
            "tr": ["telegram"],
            "pt": "telegram",
        }

    def test_landline_json_overrides_applied(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "keychain_account": "custom-account",
            "user_name": "Alice",
            "agent_name": "Nova",
            "launchd_label_prefix": "com.example.custom",
            "morning_brief_glob": "briefs/*.md",
            "whisper_model": "large-v3",
            "reaction_acks_enabled": False,
        }))
        probe = (
            "from landline import config; "
            "import json, sys; "
            "sys.stdout.write(json.dumps({"
            "'ka': config.KEYCHAIN_ACCOUNT, "
            "'un': config.USER_NAME, "
            "'an': config.AGENT_NAME, "
            "'lp': config.LAUNCHD_LABEL_PREFIX, "
            "'mb': config.MORNING_BRIEF_GLOB, "
            "'wm': config.WHISPER_MODEL, "
            "'re': config.REACTION_ACKS_ENABLED, "
            "}))"
        )
        out = _run_config_probe(tmp_path, probe)
        assert json.loads(out) == {
            "ka": "custom-account",
            "un": "Alice",
            "an": "Nova",
            "lp": "com.example.custom",
            "mb": "briefs/*.md",
            "wm": "large-v3",
            "re": False,
        }

    def test_named_timezone_becomes_zoneinfo(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "timezone": "America/New_York",
        }))
        probe = (
            "from landline import config; "
            "import sys; "
            "sys.stdout.write(str(config.TIMEZONE))"
        )
        assert _run_config_probe(tmp_path, probe) == "America/New_York"

    def test_null_timezone_falls_back_to_system(self, tmp_path):
        """``timezone: null`` selects the system zone (or UTC fallback);
        the exact zone is host-dependent, so assert the type only."""
        (tmp_path / "landline.json").write_text(json.dumps({"timezone": None}))
        probe = (
            "from landline import config; "
            "from zoneinfo import ZoneInfo; "
            "import sys; "
            "sys.stdout.write(str(isinstance(config.TIMEZONE, ZoneInfo)))"
        )
        assert _run_config_probe(tmp_path, probe) == "True"

    def test_unknown_timezone_exits_at_import(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "timezone": "Not/A/Real_Zone_Name",
        }))
        with pytest.raises(subprocess.CalledProcessError):
            _run_config_probe(
                tmp_path,
                "from landline import config",  # importing raises SystemExit
            )


class TestArchiveExtractorGates:
    """The public daemon must NEVER accept a ``.zip`` unless the deployer
    wired ``archive_extractor``. Extension gate AND mime tuple both flip
    on ARCHIVE_EXTRACTOR so a real Telegram document envelope
    (``application/zip``) also passes the belt-and-suspenders mime check.
    """

    def test_absent_extractor_omits_zip_from_extensions(self, tmp_path):
        """No landline.json → ARCHIVE_EXTRACTOR is None → .zip is NOT in
        the allowlist. The public daemon rejects zips it can't process."""
        probe = (
            "from landline import config; "
            "import json, sys; "
            "sys.stdout.write(json.dumps({"
            "'ext': sorted(config.DOCUMENT_ALLOWED_EXTENSIONS), "
            "'mimes': list(config.DOCUMENT_ALLOWED_MIME_PREFIXES), "
            "'ax': config.ARCHIVE_EXTRACTOR, "
            "}))"
        )
        out = _run_config_probe(tmp_path, probe)
        data = json.loads(out)
        assert data["ax"] is None
        assert ".zip" not in data["ext"]
        assert "application/zip" not in data["mimes"]
        assert "application/x-zip-compressed" not in data["mimes"]

    def test_present_extractor_admits_zip(self, tmp_path):
        """Deployer wires archive_extractor → .zip AND both zip mime
        prefixes join the allowlist."""
        fake_extractor = tmp_path / "fake-safe-unzip"
        fake_extractor.write_text("#!/bin/sh\n", encoding="utf-8")
        (tmp_path / "landline.json").write_text(json.dumps({
            "archive_extractor": str(fake_extractor),
        }))
        probe = (
            "from landline import config; "
            "import json, sys; "
            "sys.stdout.write(json.dumps({"
            "'ext': sorted(config.DOCUMENT_ALLOWED_EXTENSIONS), "
            "'mimes': list(config.DOCUMENT_ALLOWED_MIME_PREFIXES), "
            "'ax': config.ARCHIVE_EXTRACTOR, "
            "}))"
        )
        out = _run_config_probe(tmp_path, probe)
        data = json.loads(out)
        assert data["ax"] == str(fake_extractor)
        assert ".zip" in data["ext"]
        assert "application/zip" in data["mimes"]
        assert "application/x-zip-compressed" in data["mimes"]

    def test_archive_extractor_expanduser(self, tmp_path):
        """``archive_extractor`` uses ``_v_path_or_none`` so ``~`` expands."""
        (tmp_path / "landline.json").write_text(json.dumps({
            "archive_extractor": "~/tools/safe-unzip",
        }))
        from landline.config import _load_overrides
        result = _load_overrides(tmp_path)
        home = os.path.expanduser("~")
        assert result["archive_extractor"] == home + "/tools/safe-unzip"

    def test_null_archive_extractor_is_valid(self, tmp_path):
        """Explicit ``null`` is the same as absent — feature off."""
        (tmp_path / "landline.json").write_text(json.dumps({
            "archive_extractor": None,
        }))
        from landline.config import _load_overrides
        assert _load_overrides(tmp_path)["archive_extractor"] is None

    def test_type_mismatch_archive_extractor_raises_system_exit(self, tmp_path):
        (tmp_path / "landline.json").write_text(json.dumps({
            "archive_extractor": ["not", "a", "path"],
        }))
        from landline.config import _load_overrides
        with pytest.raises(SystemExit):
            _load_overrides(tmp_path)

    def test_archive_cache_dir_present_in_media_cache_dirs(self, tmp_path):
        """``TELEGRAM_ARCHIVE_DIR`` is registered for the startup sweep
        regardless of whether the extractor is wired — if the operator
        later flips the extractor on, sweeps must already cover it, and
        if they flip it back off, stale archives should still get swept.
        """
        probe = (
            "from landline import config; "
            "import json, sys; "
            "sys.stdout.write(json.dumps({"
            "'archive_dir_registered': "
            "  config.TELEGRAM_ARCHIVE_DIR in config.MEDIA_CACHE_DIRS, "
            "'archive_dir_has_retention': "
            "  config.TELEGRAM_ARCHIVE_DIR in config.MEDIA_CACHE_RETENTION_HOURS, "
            "'timeout_positive': config.ARCHIVE_EXTRACT_TIMEOUT_SECONDS > 0, "
            "'archive_dir_str': str(config.TELEGRAM_ARCHIVE_DIR), "
            "'workspace_str': str(config.WORKSPACE), "
            "}))"
        )
        out = _run_config_probe(tmp_path, probe)
        data = json.loads(out)
        assert data["archive_dir_registered"] is True
        assert data["archive_dir_has_retention"] is True
        assert data["timeout_positive"] is True
        assert data["archive_dir_str"].endswith("/cache/telegram_archives")
        assert data["archive_dir_str"].startswith(data["workspace_str"])


class TestCustomCommandsValidation:
    """``custom_commands`` maps "/name" to an executable the router may spawn.
    Every malformed shape must fail loud at startup like any other bad key."""

    def _load(self, tmp_path, value):
        (tmp_path / "landline.json").write_text(json.dumps({
            "custom_commands": value,
        }))
        from landline.config import _load_overrides
        return _load_overrides(tmp_path)

    def test_good_map_accepted(self, tmp_path):
        result = self._load(tmp_path, {
            "/deploy": "/opt/tools/deploy.sh",
            "/backup_now": "/opt/tools/backup.sh",
        })
        assert result["custom_commands"] == {
            "/deploy": "/opt/tools/deploy.sh",
            "/backup_now": "/opt/tools/backup.sh",
        }

    def test_empty_map_accepted(self, tmp_path):
        assert self._load(tmp_path, {})["custom_commands"] == {}

    def test_tilde_path_expanded_to_absolute(self, tmp_path):
        result = self._load(tmp_path, {"/deploy": "~/tools/deploy.sh"})
        home = os.path.expanduser("~")
        assert result["custom_commands"]["/deploy"] == home + "/tools/deploy.sh"

    @pytest.mark.parametrize("bad_name", [
        "deploy",          # no slash
        "/Deploy",         # uppercase
        "/1deploy",        # leading digit
        "/de-ploy",        # hyphen
        "/",               # empty body
        "/deploy now",     # whitespace
        "/deploy\n",       # trailing newline
        "/" + "a" * 33,    # too long
    ])
    def test_bad_name_raises_system_exit(self, tmp_path, bad_name):
        with pytest.raises(SystemExit):
            self._load(tmp_path, {bad_name: "/opt/tools/x.sh"})

    @pytest.mark.parametrize("reserved", [
        "/new", "/status", "/context", "/doctor", "/pause", "/unlock",
    ])
    def test_shadowing_builtin_raises_system_exit(self, tmp_path, reserved):
        with pytest.raises(SystemExit):
            self._load(tmp_path, {reserved: "/opt/tools/x.sh"})

    def test_relative_path_raises_system_exit(self, tmp_path):
        with pytest.raises(SystemExit):
            self._load(tmp_path, {"/deploy": "scripts/deploy.sh"})

    def test_empty_path_raises_system_exit(self, tmp_path):
        with pytest.raises(SystemExit):
            self._load(tmp_path, {"/deploy": ""})

    @pytest.mark.parametrize("bad_value", [
        ["/deploy", "/opt/tools/x.sh"],
        "/opt/tools/x.sh",
        None,
        3,
    ])
    def test_non_object_raises_system_exit(self, tmp_path, bad_value):
        with pytest.raises(SystemExit):
            self._load(tmp_path, bad_value)

    @pytest.mark.parametrize("bad_path", [None, 3, ["/opt/x.sh"], {"p": 1}])
    def test_non_string_path_raises_system_exit(self, tmp_path, bad_path):
        with pytest.raises(SystemExit):
            self._load(tmp_path, {"/deploy": bad_path})


class TestWebchatValidation:
    """``webchat`` configures the web chat transport; every malformed shape fails loud."""

    def _load(self, tmp_path, value):
        (tmp_path / "landline.json").write_text(json.dumps({"webchat": value}))
        from landline.config import _load_overrides
        return _load_overrides(tmp_path)

    def test_good_values_accepted(self, tmp_path):
        assert self._load(tmp_path, {"state_dir": "/srv/chat", "poll_ms": 200})["webchat"] == {
            "state_dir": "/srv/chat", "poll_ms": 200,
        }

    def test_empty_object_accepted_and_tilde_expanded(self, tmp_path):
        assert self._load(tmp_path, {})["webchat"] == {}
        home = os.path.expanduser("~")
        assert self._load(tmp_path, {"state_dir": "~/chat"})["webchat"]["state_dir"] == home + "/chat"

    @pytest.mark.parametrize("value", [
        "/srv/chat",
        None,
        {"state_dir": "relative/chat"},
        {"state_dir": ""},
        {"state_dir": 3},
        {"poll_ms": "150"},
        {"poll_ms": True},
        {"poll_ms": 1.5},
        {"poll_ms": 49},
        {"poll_ms": 2001},
        {"poll": 150},
    ])
    def test_bad_values_raise_system_exit(self, tmp_path, value):
        with pytest.raises(SystemExit):
            self._load(tmp_path, value)

    def test_defaults_and_overrides_reach_constants(self, tmp_path):
        probe = (
            "from landline import config; import json, sys; "
            "sys.stdout.write(json.dumps({'dir': str(config.WEBCHAT_STATE_DIR), "
            "'poll': config.WEBCHAT_POLL_MS, 'ws': str(config.WORKSPACE)}))"
        )
        defaults = json.loads(_run_config_probe(tmp_path, probe))
        assert defaults["dir"] == defaults["ws"] + "/state/chat"
        assert defaults["poll"] == 150
        (tmp_path / "landline.json").write_text(json.dumps({
            "transports": ["telegram", "webchat"],
            "webchat": {"state_dir": "/srv/landline-chat", "poll_ms": 400},
        }))
        overridden = json.loads(_run_config_probe(tmp_path, probe))
        assert overridden["dir"] == "/srv/landline-chat"
        assert overridden["poll"] == 400

    def test_mirror_telegram_is_a_bool_defaulting_to_true(self, tmp_path):
        assert self._load(tmp_path, {"mirror_telegram": False})["webchat"] == {"mirror_telegram": False}
        assert self._load(tmp_path, {"mirror_telegram": True})["webchat"] == {"mirror_telegram": True}
        for bad in (0, 1, "true", None, [True]):
            with pytest.raises(SystemExit):
                self._load(tmp_path, {"mirror_telegram": bad})
        probe = "from landline import config; import sys; sys.stdout.write(repr(config.WEBCHAT_MIRROR_TELEGRAM))"
        (tmp_path / "landline.json").write_text("{}")
        assert _run_config_probe(tmp_path, probe) == "True"
        (tmp_path / "landline.json").write_text(json.dumps({"webchat": {"mirror_telegram": False}}))
        assert _run_config_probe(tmp_path, probe) == "False"
