"""
Tests of the dates chosen by the live producer and by the history.
"""

from datetime import date, datetime

import pytest

from tastehub.history import HISTORY_DAYS, generate_history
from tastehub.producer import get_last_opening
from tastehub.simulator import TIMEZONE


@pytest.mark.parametrize("now, expected", [
    # Open: the time does not change
    (datetime(2026, 3, 2, 12, 30, 15), datetime(2026, 3, 2, 12, 30, 15)),
    # After closing time
    (datetime(2026, 3, 2, 23, 10), datetime(2026, 3, 2, 20, 59)),
    # Before opening time: the evening before
    (datetime(2026, 3, 3, 4, 0), datetime(2026, 3, 2, 20, 59)),
    # Sunday, then Monday before opening time: Saturday evening
    (datetime(2026, 3, 8, 12, 0), datetime(2026, 3, 7, 20, 59)),
    (datetime(2026, 3, 9, 5, 59), datetime(2026, 3, 7, 20, 59)),
])
def test_last_opening(now, expected):
    assert get_last_opening(now.replace(tzinfo=TIMEZONE)) == expected.replace(tzinfo=TIMEZONE)


class RecordingSimulator:
    """Record the requested days instead of generating sales."""

    def __init__(self):
        self.days = []

    def generate_transactions_for_day(self, day, base_transactions_per_day):
        self.days.append(day)
        return []


def test_history_covers_the_last_days_and_ends_yesterday():
    simulator = RecordingSimulator()
    list(generate_history(simulator, today=date(2026, 3, 2)))
    assert len(simulator.days) == len(set(simulator.days)) == HISTORY_DAYS
    assert simulator.days == sorted(simulator.days)
    assert simulator.days[-1] == date(2026, 3, 1)
