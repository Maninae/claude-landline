"""``ContiguousCursor``: the Telegram cursor never passes an unsettled update."""

from landline.transport.telegram.cursor import OUTSTANDING_MAX_AGE_SECONDS, ContiguousCursor


class FakeClock:
    def __init__(self):
        self.now = 1000.0

    def __call__(self):
        return self.now


def test_r1_ordered_cursor_waits_for_the_lowest_outstanding_update():
    cursor = ContiguousCursor(FakeClock())
    for update_id in (1, 2, 3):
        cursor.hand_out(update_id)
    assert cursor.settle(3) is None
    assert cursor.settle(2) is None
    assert cursor.settle(1) == 3


def test_r1_ordered_skips_below_the_floor_advance_at_once():
    cursor = ContiguousCursor(FakeClock())
    cursor.hand_out(5)
    assert cursor.settle(4) == 4        # a skip below every outstanding id
    assert cursor.settle(6) is None     # above outstanding 5
    assert cursor.settle(5) == 6


def test_r1_ordered_released_update_keeps_blocking_until_settled():
    cursor = ContiguousCursor(FakeClock())
    cursor.hand_out(7)
    cursor.hand_out(8)
    assert cursor.settle(8) is None
    cursor.hand_out(7)                  # redelivered after a release: still outstanding
    assert cursor.is_outstanding(7)
    assert cursor.settle(7) == 8


def test_r1_ordered_stale_outstanding_stops_blocking(tmp_path):
    clock = FakeClock()
    cursor = ContiguousCursor(clock)
    cursor.hand_out(9)
    cursor.hand_out(10)
    assert cursor.settle(10) is None
    clock.now += OUTSTANDING_MAX_AGE_SECONDS
    assert cursor.settle(11) == 11
    assert "outstanding too long" in (tmp_path / "daemon.log").read_text()
