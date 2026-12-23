"""
Tests of the indicators, on a few sales whose totals are computed by hand.

| Sale | Brussels time    | City     | Lines                          | Total |
|------|------------------|----------|--------------------------------|-------|
| 1    | Mon 2 Mar, 08:15 | Liège    | 2 coffees 5.00, 1 water 2.50   |  7.50 |
| 2    | Mon 2 Mar, 08:45 | Brussels | 1 espresso 2.00                |  2.00 |
| 3    | Tue 3 Mar, 00:30 | Liège    | 1 coffee 2.50, 1 espresso 2.00 |  4.50 |
| 4    | Wed 4 Mar, 23:59 | Brussels | 4 waters 10.00                 | 10.00 |

Sale 3 happens on Monday at 23:30 in UTC: it must count for Tuesday.
"""

from datetime import date, datetime, timedelta
from decimal import Decimal

import pytest

from tastehub import indicators
from tastehub.indicators import Filters, Summary
from tastehub.simulator import TIMEZONE
from tests.integration.conftest import store_hand_made_sales, store_live_totals

pytestmark = pytest.mark.integration

MONDAY, TUESDAY, WEDNESDAY = date(2026, 3, 2), date(2026, 3, 3), date(2026, 3, 4)
ALL_DAYS = Filters(MONDAY, WEDNESDAY)


@pytest.fixture
def connection(engine):
    store_hand_made_sales(engine)
    store_live_totals(engine)
    with engine.connect() as connection:
        yield connection


@pytest.mark.parametrize(("filters", "revenue", "number_of_sales", "average_basket"), [
    # A sale with two lines counts once, and its amount too
    (ALL_DAYS, "24.00", 4, "6.00"),
    # Both days of the period are included, until midnight in Brussels
    (Filters(MONDAY, MONDAY), "9.50", 2, "4.75"),
    (Filters(TUESDAY, TUESDAY), "4.50", 1, "4.50"),
    (Filters(TUESDAY, WEDNESDAY), "14.50", 2, "7.25"),
    (Filters(MONDAY, WEDNESDAY, cities=("Liège",)), "12.00", 2, "6.00"),
    (Filters(MONDAY, WEDNESDAY, cities=("Liège", "Brussels")), "24.00", 4, "6.00"),
    # Sale 1 only counts for its coffees: 5.00 + 2.00 + 4.50
    (Filters(MONDAY, WEDNESDAY, categories=("Hot Drinks",)), "11.50", 3, None),
    (Filters(MONDAY, WEDNESDAY, categories=("Cold Drinks",)), "12.50", 2, "6.25"),
    (Filters(MONDAY, WEDNESDAY, categories=("Hot Drinks", "Cold Drinks")), "24.00", 4, "6.00"),
    (Filters(MONDAY, WEDNESDAY, ("Liège",), ("Cold Drinks",)), "2.50", 1, "2.50"),
])
def test_summary(connection, filters, revenue, number_of_sales, average_basket):
    summary = indicators.get_summary(connection, filters)
    assert summary == Summary(Decimal(revenue), number_of_sales)
    if average_basket:
        assert summary.average_basket == Decimal(average_basket)


def test_summary_without_any_sale(connection):
    summary = indicators.get_summary(connection, Filters(date(2020, 1, 1), date(2020, 1, 2)))
    assert summary == Summary(Decimal(0), 0)
    assert summary.average_basket is None


def test_previous_period_keeps_the_filters():
    filters = Filters(TUESDAY, WEDNESDAY, ("Liège",), ("Snacks",))
    assert filters.get_previous_period() == Filters(
        date(2026, 3, 1), MONDAY, ("Liège",), ("Snacks",))


def test_sales_by_day_include_days_without_sales(connection):
    sunday = date(2026, 3, 1)
    assert indicators.get_sales_by_day(connection, Filters(sunday, WEDNESDAY)) == [
        (sunday, Decimal(0), 0),
        (MONDAY, Decimal("9.50"), 2),
        (TUESDAY, Decimal("4.50"), 1),
        (WEDNESDAY, Decimal("10.00"), 1),
    ]


def test_sales_by_hour_use_brussels_time(connection):
    assert indicators.get_sales_by_hour(connection, ALL_DAYS) == [
        (0, Decimal("4.50"), 1),
        (8, Decimal("9.50"), 2),
        (23, Decimal("10.00"), 1),
    ]


def test_sales_by_city(connection):
    rows = indicators.get_sales_by_city(connection, ALL_DAYS)
    # Same revenue, so by alphabetical order
    assert [(row.city, row.revenue, row.number_of_sales) for row in rows] == [
        ("Brussels", Decimal("12.00"), 2), ("Liège", Decimal("12.00"), 2)]
    assert (rows[1].latitude, rows[1].longitude) == (50.6326, 5.5797)


def test_best_products(connection):
    expected = [
        ("Mineral Water (500ml bottle)", "Cold Drinks", 5, Decimal("12.50")),
        ("Regular Coffee", "Hot Drinks", 3, Decimal("7.50")),
        ("Espresso", "Hot Drinks", 2, Decimal("4.00")),
    ]
    assert indicators.get_best_products(connection, ALL_DAYS) == expected
    assert indicators.get_best_products(connection, ALL_DAYS, limit=1) == expected[:1]
    hot_drinks = Filters(MONDAY, WEDNESDAY, categories=("Hot Drinks",))
    assert indicators.get_best_products(connection, hot_drinks) == expected[1:]


def test_period_and_filter_choices(connection):
    assert indicators.get_sales_period(connection) == (MONDAY, WEDNESDAY)
    assert len(indicators.get_cities(connection)) == 20
    assert indicators.get_categories(connection) == [
        "Candy and Chocolate", "Chips and Crisps", "Cold Drinks", "Hot Drinks", "Snacks"]


def test_live_totals_of_the_day(connection):
    """Totals of the evening before must not be mixed with those of the day."""
    noon = datetime(2026, 3, 5, 12, tzinfo=TIMEZONE)
    thursday = noon.date()
    assert indicators.get_last_live_window(connection) == noon + timedelta(minutes=20)
    assert indicators.get_live_windows(connection, thursday) == [
        (noon, Decimal("30.00"), 5),
        (noon + timedelta(minutes=10), Decimal(0), 0),
        (noon + timedelta(minutes=20), Decimal("6.00"), 1),
    ]
    assert indicators.get_live_stores(connection, thursday) == [
        ("Liège", Decimal("26.00"), 4), ("Brussels", Decimal("10.00"), 2)]
    assert indicators.get_live_products(connection, thursday) == [
        ("Regular Coffee", 12, Decimal("30.00")), ("Espresso", 3, Decimal("6.00"))]


def test_everything_works_without_sales(engine):
    with engine.connect() as connection:
        assert indicators.get_sales_period(connection) is None
        assert indicators.get_last_live_window(connection) is None
        assert indicators.get_live_windows(connection, MONDAY) == []
