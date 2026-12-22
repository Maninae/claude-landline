"""Web chat inbound spool: parsing, validation, rejection, and the private-dir rules."""

import json
import os

import pytest

from landline.tests.webchat_helpers import make_chat_dir, spool_filename, write_spool_file
from landline.transport.telegram.parse import is_pause_text as telegram_is_pause_text
from landline.transport.webchat import spool, spool_disposal

GOOD_ID = "abcDEF12_-"


@pytest.fixture
def chat_dir(tmp_path):
    return make_chat_dir(tmp_path)


def inbound(chat_dir):
    return chat_dir / spool.INBOUND_DIRNAME


class TestValidFiles:
    def test_text_file_parses(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, text="hi there",
                         payload_overrides={"user_msg_seq": 7})
        message = spool.read_spool_file(inbound(chat_dir), spool_filename(GOOD_ID))
        assert message.kind == "text"
        assert message.text == "hi there"
        assert message.client_msg_id == GOOD_ID
        assert message.user_msg_seq == 7
        assert message.stem == spool_filename(GOOD_ID)[:-5]

    def test_pause_file_has_no_text(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, kind="pause")
        message = spool.read_spool_file(inbound(chat_dir), spool_filename(GOOD_ID))
        assert message.kind == "pause" and message.text is None
        assert spool.is_pause_message(message)

    def test_listing_is_oldest_first_and_skips_dotfiles_and_dirs(self, chat_dir):
        write_spool_file(chat_dir, "second0001", epoch_ms=1797800000002)
        write_spool_file(chat_dir, "first00001", epoch_ms=1797800000001)
        (inbound(chat_dir) / ".hidden").write_text("x")
        names = spool.list_spool_names(inbound(chat_dir))
        assert names == [spool_filename("first00001", 1797800000001),
                         spool_filename("second0001", 1797800000002)]


class TestRejections:
    def assert_rejected(self, chat_dir, filename, label):
        with pytest.raises(spool.SpoolRejected) as excinfo:
            spool.read_spool_file(inbound(chat_dir), filename)
        assert excinfo.value.args[0] == label

    def test_symlink_rejected(self, chat_dir, tmp_path):
        target = tmp_path / "elsewhere.json"
        target.write_text(json.dumps({"v": 1}))
        name = spool_filename(GOOD_ID)
        os.symlink(str(target), str(inbound(chat_dir) / name))
        self.assert_rejected(chat_dir, name, "not_regular_file")
        assert name in spool.list_spool_names(inbound(chat_dir))

    def test_oversize_rejected(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, text="x" * (spool.MAX_SPOOL_FILE_BYTES + 10))
        self.assert_rejected(chat_dir, spool_filename(GOOD_ID), "oversize")

    @pytest.mark.parametrize("filename", [
        "\u0661797800000000-abcdefgh.json"[:0] + "\u0661" * 13 + "-abcdefgh.json",  # r1 n2: Arabic-Indic digits
        "123-abcdefgh.json",               # short epoch
        "1797800000000-short.json",        # id too short
        "1797800000000-bad id!!.json",     # bad characters
        "1797800000000-abcdefgh.txt",      # wrong suffix
    ])
    def test_bad_filename_rejected(self, chat_dir, filename):
        write_spool_file(chat_dir, "abcdefgh", filename=filename)
        self.assert_rejected(chat_dir, filename, "bad_filename")

    def test_bad_client_msg_id_in_body_rejected(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, payload_overrides={"client_msg_id": "x"})
        self.assert_rejected(chat_dir, spool_filename(GOOD_ID), "bad_client_msg_id")

    def test_body_id_must_match_filename(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, payload_overrides={"client_msg_id": "other1234"})
        self.assert_rejected(chat_dir, spool_filename(GOOD_ID), "id_mismatch")

    def test_bad_json_rejected(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, raw_bytes=b"{not json")
        self.assert_rejected(chat_dir, spool_filename(GOOD_ID), "bad_json")

    @pytest.mark.parametrize("version", [2, "1", True, None])
    def test_wrong_version_rejected(self, chat_dir, version):
        write_spool_file(chat_dir, GOOD_ID, payload_overrides={"v": version})
        self.assert_rejected(chat_dir, spool_filename(GOOD_ID), "bad_version")

    @pytest.mark.parametrize("overrides,label", [
        ({"kind": "photo"}, "bad_kind"),
        ({"text": 5}, "bad_text"),
        ({"received_at": "now"}, "bad_received_at"),
        ({"received_at": True}, "bad_received_at"),
        ({"user_msg_seq": "3"}, "bad_user_msg_seq"),
    ])
    def test_bad_fields_rejected(self, chat_dir, overrides, label):
        write_spool_file(chat_dir, GOOD_ID, payload_overrides=overrides)
        self.assert_rejected(chat_dir, spool_filename(GOOD_ID), label)

    def test_unlock_without_text_rejected(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, kind="unlock", text=None)
        self.assert_rejected(chat_dir, spool_filename(GOOD_ID), "bad_text")

    def test_group_readable_file_rejected(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, mode=0o644)
        self.assert_rejected(chat_dir, spool_filename(GOOD_ID), "not_private")

    def test_r1_n1_reject_deletes_and_keeps_only_reason_and_time(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, kind="unlock", text="pass words secret",
                         payload_overrides={"v": 9})
        spool_disposal.reject_spool_file(inbound(chat_dir), spool_filename(GOOD_ID), "bad_version")
        assert spool.list_spool_names(inbound(chat_dir)) == []
        (record_name,) = os.listdir(str(inbound(chat_dir) / spool.REJECTED_DIRNAME))
        assert GOOD_ID not in record_name
        record_path = inbound(chat_dir) / spool.REJECTED_DIRNAME / record_name
        record = json.loads(record_path.read_text())
        assert set(record) == {"reason", "rejected_at"} and record["reason"] == "bad_version"
        assert b"pass words" not in record_path.read_bytes()
        assert os.stat(str(record_path)).st_mode & 0o777 == 0o600

    def test_prune_keeps_newest(self, chat_dir):
        rejected_dir = inbound(chat_dir) / spool.REJECTED_DIRNAME
        for index in range(spool.MAX_REJECTED_FILES + 5):
            path = rejected_dir / ("r%03d.json" % index)
            path.write_text("x")
            os.utime(str(path), (1000 + index, 1000 + index))
        assert spool_disposal.prune_rejected_dir(inbound(chat_dir)) == 5
        kept = sorted(os.listdir(str(rejected_dir)))
        assert len(kept) == spool.MAX_REJECTED_FILES
        assert kept[0] == "r005.json"


class TestPrivateDirs:
    def test_world_readable_inbound_dir_refused(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        os.chmod(str(inbound(chat_dir)), 0o755)
        with pytest.raises(PermissionError):
            spool.ensure_spool_dirs(chat_dir)

    def test_symlinked_inbound_dir_refused(self, tmp_path):
        chat_dir = tmp_path / "chat"
        chat_dir.mkdir(mode=0o700)
        os.chmod(str(chat_dir), 0o700)
        real = tmp_path / "real-inbound"
        real.mkdir(mode=0o700)
        os.symlink(str(real), str(chat_dir / spool.INBOUND_DIRNAME))
        with pytest.raises(PermissionError):
            spool.ensure_spool_dirs(chat_dir)

    def test_created_dirs_are_private(self, tmp_path):
        chat_dir = make_chat_dir(tmp_path)
        for path in (inbound(chat_dir), inbound(chat_dir) / ".tmp", inbound(chat_dir) / "rejected"):
            assert os.stat(str(path)).st_mode & 0o777 == 0o700


class TestPauseRule:
    @pytest.mark.parametrize("text", ["/pause", "/pause now", "/pauser", "/paus", "pause", ""])
    def test_matches_telegram_rule(self, text):
        assert spool.is_pause_text(text) == telegram_is_pause_text(text)

    def test_text_pause_command_counts_as_pause(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID, text="  /PAUSE  ")
        message = spool.read_spool_file(inbound(chat_dir), spool_filename(GOOD_ID))
        assert spool.is_pause_message(message)


class TestR1B1Poison:
    """r1 B1: a file the reader cannot judge is always a SpoolRejected, never a crash."""

    def write_raw(self, chat_dir, raw):
        return write_spool_file(chat_dir, GOOD_ID, raw_bytes=raw)

    def assert_rejected(self, chat_dir):
        with pytest.raises(spool.SpoolRejected):
            spool.read_spool_file(inbound(chat_dir), spool_filename(GOOD_ID))

    def test_r1_b1_deep_nesting_rejected(self, chat_dir):
        self.write_raw(chat_dir, b"[" * 30000)
        self.assert_rejected(chat_dir)

    @pytest.mark.parametrize("received_at", ["NaN", "Infinity", "-Infinity", "1e18", "0", "-5",
                                             "1" + "0" * 400])
    def test_r1_b1_non_finite_or_implausible_received_at_rejected(self, chat_dir, received_at):
        raw = ('{"v":1,"kind":"text","client_msg_id":"%s","text":"hi","received_at":%s,'
               '"user_msg_seq":null}' % (GOOD_ID, received_at)).encode()
        self.write_raw(chat_dir, raw)
        self.assert_rejected(chat_dir)

    @pytest.mark.parametrize("kind,text", [("text", "/\\ud800"), ("unlock", "\\ud800")])
    def test_r1_b1_lone_surrogate_text_rejected(self, chat_dir, kind, text):
        raw = ('{"v":1,"kind":"%s","client_msg_id":"%s","text":"%s","received_at":1797800000.0,'
               '"user_msg_seq":null}' % (kind, GOOD_ID, text)).encode()
        self.write_raw(chat_dir, raw)
        self.assert_rejected(chat_dir)

    def test_r1_b1_unexpected_error_becomes_a_rejection(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID)
        with pytest.MonkeyPatch.context() as patcher:
            patcher.setattr(spool, "validate_payload", lambda *a: (_ for _ in ()).throw(MemoryError()))
            with pytest.raises(spool.SpoolRejected) as excinfo:
                spool.read_spool_file(inbound(chat_dir), spool_filename(GOOD_ID))
        assert excinfo.value.args[0] == "unreadable"

    def test_r1_b1_sane_recent_timestamp_still_accepted(self, chat_dir):
        write_spool_file(chat_dir, GOOD_ID)
        assert spool.read_spool_file(inbound(chat_dir), spool_filename(GOOD_ID)).text == "hello"
