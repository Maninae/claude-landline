"""Tests for landline.media.photo: album grouping, fetch, prompt, bail-outs."""

from unittest.mock import patch

from landline.config import TELEGRAM_FILE_SIZE_LIMIT, USER_NAME
from landline.media.photo import dispatch_photo_group, process_photo_batch
from landline.tests.media_items import (
    cleared_ack_refs,
    committed_ids,
    dispatched_ids,
    make_media_host,
    make_photo_item,
    sent_texts,
)
from landline.transport.base import AckState


def _fetch_to(paths):
    """side_effect: return each path in turn (None = that fetch failed)."""
    iterator = iter(paths)
    return lambda item, media, name, **kwargs: next(iterator)


class TestLockGate:
    def test_locked_standalone_clears_ack_and_never_fetches(self):
        daemon = make_media_host()
        daemon._check_lock_gate.return_value = True
        item = make_photo_item(301, message_id=6001)
        dispatch_photo_group(daemon, [item])
        daemon._check_lock_gate.assert_called_once_with([item])
        daemon._fetch_media.assert_not_called()
        daemon._inject_and_dispatch.assert_not_called()
        daemon._ack.assert_called_once_with([item], AckState.CLEARED)
        assert cleared_ack_refs(daemon) == [6001]

    def test_locked_album_clears_every_ack(self):
        daemon = make_media_host()
        daemon._check_lock_gate.return_value = True
        items = [
            make_photo_item(401, message_id=6101, file_id="a", media_group_id="album-B"),
            make_photo_item(402, message_id=6102, file_id="b", media_group_id="album-B"),
            make_photo_item(403, message_id=6103, file_id="c", media_group_id="album-B"),
        ]
        dispatch_photo_group(daemon, items)
        daemon._fetch_media.assert_not_called()
        daemon._inject_and_dispatch.assert_not_called()
        assert daemon._ack.call_count == 1
        assert sorted(cleared_ack_refs(daemon)) == [6101, 6102, 6103]

    def test_locked_batch_clears_all_standalone_acks(self):
        daemon = make_media_host()
        daemon._check_lock_gate.return_value = True
        items = [
            make_photo_item(501, message_id=6201, file_id="x"),
            make_photo_item(502, message_id=6202, file_id="y"),
        ]
        process_photo_batch(daemon, items)
        daemon._inject_and_dispatch.assert_not_called()
        assert sorted(cleared_ack_refs(daemon)) == [6201, 6202]


class TestGrouping:
    def test_album_dispatches_once_standalones_separately(self):
        daemon = make_media_host()
        daemon._fetch_media.side_effect = lambda item, media, name, **kw: "/c/%s.jpg" % media.ref
        items = [
            make_photo_item(1, message_id=11, file_id="s1"),
            make_photo_item(2, message_id=12, file_id="a1", media_group_id="g"),
            make_photo_item(3, message_id=13, file_id="a2", media_group_id="g"),
            make_photo_item(4, message_id=14, file_id="s2"),
        ]
        with patch("landline.media.photo.log_conversation"):
            process_photo_batch(daemon, items)
        calls = daemon._inject_and_dispatch.call_args_list
        assert [dispatched_ids(c) for c in calls] == [[1], [4], [2, 3]]

    def test_fetches_only_the_largest_size(self):
        daemon = make_media_host()
        daemon._fetch_media.return_value = "/c/one.jpg"
        item = make_photo_item(7, file_id="big")
        with patch("landline.media.photo.log_conversation"):
            dispatch_photo_group(daemon, [item])
        daemon._fetch_media.assert_called_once()
        args, kwargs = daemon._fetch_media.call_args
        assert args[0] is item
        assert args[1].ref == "big"
        assert args[2].endswith("_0.jpg")
        assert kwargs == {}


class TestPrompt:
    def test_single_photo_default_caption_exact(self):
        daemon = make_media_host()
        daemon._fetch_media.return_value = "/c/a.jpg"
        item = make_photo_item(8)
        with patch("landline.media.photo.log_conversation") as conv:
            dispatch_photo_group(daemon, [item])
        text, items = daemon._inject_and_dispatch.call_args.args
        assert text == "[via telegram]\n%s sent this image:\n\n[Image saved at: /c/a.jpg]" % USER_NAME
        assert items == [item]
        conv.assert_called_once_with(USER_NAME, "[photo] %s sent this image:" % USER_NAME)

    def test_album_prompt_exact_and_first_caption_wins(self):
        daemon = make_media_host()
        items = [
            make_photo_item(9, file_id="a", media_group_id="g"),
            make_photo_item(10, file_id="b", media_group_id="g", caption="first"),
            make_photo_item(11, file_id="c", media_group_id="g", caption="second"),
        ]
        daemon._fetch_media.side_effect = _fetch_to(["/c/a.jpg", "/c/b.jpg", "/c/c.jpg"])
        with patch("landline.media.photo.log_conversation"):
            dispatch_photo_group(daemon, items)
        text, dispatched = daemon._inject_and_dispatch.call_args.args
        assert text == (
            "[via telegram]\nfirst\n\n[Images saved at:\n  - /c/a.jpg\n  - /c/b.jpg\n  - /c/c.jpg]"
        )
        assert dispatched == items

    def test_multi_default_caption_counts_downloads(self):
        daemon = make_media_host()
        daemon._fetch_media.side_effect = _fetch_to(["/c/a.jpg", None, "/c/c.jpg"])
        items = [make_photo_item(20 + i, file_id=str(i), media_group_id="g") for i in range(3)]
        with patch("landline.media.photo.log_conversation"):
            dispatch_photo_group(daemon, items)
        text, _ = daemon._inject_and_dispatch.call_args.args
        assert text.startswith("[via telegram]\n%s sent 2 images:\n\n" % USER_NAME)


class TestSkipsAndFailures:
    def test_oversized_photo_skipped_without_fetch(self):
        daemon = make_media_host()
        daemon._fetch_media.return_value = "/c/ok.jpg"
        items = [
            make_photo_item(30, file_id="huge", file_size=TELEGRAM_FILE_SIZE_LIMIT + 1,
                            media_group_id="g", caption="ignored"),
            make_photo_item(31, file_id="ok", media_group_id="g"),
        ]
        with patch("landline.media.photo.log_conversation"):
            dispatch_photo_group(daemon, items)
        assert [c.args[1].ref for c in daemon._fetch_media.call_args_list] == ["ok"]
        text, _ = daemon._inject_and_dispatch.call_args.args
        # The oversized item's caption is never read (it was skipped first).
        assert text.startswith("[via telegram]\n%s sent this image:" % USER_NAME)

    def test_all_downloads_fail_clears_commits_then_notices(self):
        daemon = make_media_host()
        order = []
        daemon._ack.side_effect = lambda items, state: order.append(("ack", state))
        daemon._commit_item.side_effect = lambda item: order.append(("commit", item.item_id))
        daemon.sink.send_text.side_effect = lambda text: order.append(("send", text))
        items = [
            make_photo_item(40, message_id=401, media_group_id="g"),
            make_photo_item(41, message_id=402, media_group_id="g"),
        ]
        dispatch_photo_group(daemon, items)
        daemon._inject_and_dispatch.assert_not_called()
        assert order == [
            ("ack", AckState.CLEARED),
            ("commit", "40"),
            ("commit", "41"),
            ("send", "(Failed to download the image. Please try sending it again.)"),
        ]
        assert cleared_ack_refs(daemon) == [401, 402]
        assert committed_ids(daemon) == [40, 41]
        assert sent_texts(daemon) == [
            "(Failed to download the image. Please try sending it again.)",
        ]
