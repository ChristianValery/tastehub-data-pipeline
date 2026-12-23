"""
Tests of the sales simulator.

Every simulator uses a fixed seed, so the tests always see the same sales.
"""

from collections import Counter
from datetime import date, datetime
from decimal import Decimal

import pytest

from tastehub.sales import Product, Store
from tastehub.simulator import (
    HOUR_WEIGHTS,
    TIMEZONE,
    TransactionSimulator,
    get_activity_weight,
)

PRODUCTS = [
    Product(1, "Coffee", Decimal("2.50"), "Hot Drinks"),
    Product(2, "Iced Tea", Decimal("3.25"), "Cold Drinks"),
    Product(3, "Croissant", Decimal("1.10"), "Snacks"),
    Product(4, "Wrap", Decimal("4.75"), "Snacks"),
    Product(5, "Mars Bar", Decimal("1.25"), "Candy and Chocolate"),
    Product(6, "Crisps", Decimal("1.70"), "Chips"),
]
PRICES = {product.id: product.price for product in PRODUCTS}
STORES = [Store(1, "tastehub brussels", "Brussels"), Store(2, "tastehub ghent", "Ghent")]

MONDAY = date(2026, 3, 2)
FRIDAY = date(2026, 3, 6)
SUNDAY = date(2026, 3, 8)


def make_simulator(seed=42, **options):
    """Build a simulator on the small test catalogue."""
    return TransactionSimulator(PRODUCTS, STORES, seed=seed, **options)


def count_product_sales(transactions, product_id):
    """Count the sales that contain a product."""
    return sum(
        any(item.product_id == product_id for item in transaction.items)
        for transaction in transactions)


@pytest.fixture(scope="module")
def monday_sales():
    return make_simulator().generate_transactions_for_day(MONDAY, 2_000)


# Reproducibility

def test_same_seed_gives_same_sales():
    first = make_simulator(seed=7).generate_transactions_for_day(MONDAY, 100)
    second = make_simulator(seed=7).generate_transactions_for_day(MONDAY, 100)
    assert first == second


def test_identifiers_are_unique(monday_sales):
    assert len({sale.id for sale in monday_sales}) == len(monday_sales)


def test_different_seeds_give_different_sales():
    first = make_simulator(seed=7).generate_transactions_for_day(MONDAY, 100)
    second = make_simulator(seed=8).generate_transactions_for_day(MONDAY, 100)
    assert first != second


# Amounts

def test_total_is_the_sum_of_the_items(monday_sales):
    for sale in monday_sales:
        assert sale.total_amount == sum(item.amount for item in sale.items)


def test_item_amount_is_unit_price_times_quantity(monday_sales):
    for sale in monday_sales:
        for item in sale.items:
            assert item.amount == PRICES[item.product_id] * item.quantity


@pytest.mark.parametrize("month", [1, 4, 7])
def test_season_does_not_change_prices(month):
    sales = make_simulator().generate_transactions_for_day(date(2026, month, 6), 300)
    for sale in sales:
        for item in sale.items:
            assert item.amount / item.quantity == PRICES[item.product_id]


# Content of a sale

def test_a_sale_has_distinct_products(monday_sales):
    for sale in monday_sales:
        product_ids = [item.product_id for item in sale.items]
        assert product_ids
        assert len(product_ids) == len(set(product_ids))


def test_a_sale_never_exceeds_a_small_catalogue():
    simulator = TransactionSimulator(PRODUCTS[:1], STORES, seed=42)
    sales = simulator.generate_transactions_for_day(MONDAY, 200)
    assert all(len(sale.items) == 1 for sale in sales)


def test_small_quantities_are_the_most_frequent(monday_sales):
    quantities = Counter(item.quantity for sale in monday_sales for item in sale.items)
    assert set(quantities) <= {1, 2, 3, 4, 5, 6}
    assert quantities[1] / quantities.total() == pytest.approx(0.6, abs=0.03)
    assert quantities[1] > quantities[2] > quantities[3]


def test_store_probabilities_are_respected():
    simulator = make_simulator(store_probabilities=[3, 1])
    sales = simulator.generate_transactions_for_day(MONDAY, 2_000)
    share = sum(sale.store_id == 1 for sale in sales) / len(sales)
    assert share == pytest.approx(0.75, abs=0.04)


# Opening hours and activity

@pytest.mark.parametrize("moment", [
    datetime(2026, 3, 2, 5, 59),
    datetime(2026, 3, 2, 21, 0),
    datetime(2026, 3, 8, 12, 0),
])
def test_no_sale_when_stores_are_closed(moment):
    simulator = make_simulator()
    assert get_activity_weight(moment) == 0
    assert simulator.generate_transaction(moment) is None
    assert simulator.get_seconds_until_next_transaction(moment, 1_000) is None


def test_no_sale_on_sunday():
    assert make_simulator().generate_transactions_for_day(SUNDAY, 1_000) == []


def test_daily_sales_are_chronological_and_within_opening_hours(monday_sales):
    timestamps = [sale.timestamp for sale in monday_sales]
    assert timestamps == sorted(timestamps)
    assert timestamps[0] >= datetime(2026, 3, 2, 6, tzinfo=TIMEZONE)
    assert timestamps[-1] < datetime(2026, 3, 2, 21, tzinfo=TIMEZONE)


def test_number_of_sales_follows_the_day_of_the_week(monday_sales):
    friday_sales = make_simulator().generate_transactions_for_day(FRIDAY, 2_000)
    assert len(monday_sales) == 2_000
    assert len(friday_sales) == 3_000


def test_lunch_is_busier_than_a_quiet_hour(monday_sales):
    hours = Counter(sale.timestamp.hour for sale in monday_sales)
    assert set(hours) == set(HOUR_WEIGHTS)
    assert hours[12] / hours[15] == pytest.approx(2, rel=0.3)


def test_times_are_local_in_winter_and_in_summer():
    winter = make_simulator().generate_transactions_for_day(date(2026, 1, 5), 10)
    summer = make_simulator().generate_transactions_for_day(date(2026, 7, 6), 10)
    assert winter[0].timestamp.isoformat().endswith("+01:00")
    assert summer[0].timestamp.isoformat().endswith("+02:00")


# Seasons

def test_cold_drinks_sell_more_in_summer_and_hot_drinks_in_winter():
    winter = make_simulator().generate_transactions_for_day(date(2026, 1, 5), 2_000)
    summer = make_simulator().generate_transactions_for_day(date(2026, 7, 6), 2_000)
    assert count_product_sales(summer, 2) > 1.2 * count_product_sales(winter, 2)
    assert count_product_sales(winter, 1) > 1.2 * count_product_sales(summer, 1)


# Live pace

@pytest.mark.parametrize("hour, expected_seconds", [(12, 39.42), (15, 78.84)])
def test_live_pace_follows_rush_hours(hour, expected_seconds):
    """
    On a Monday, 1,000 sales are spread over a total hour weight of 21.9.
    A quiet hour (weight 1) gets 1,000 / 21.9 sales, so one every 78.84 seconds.
    """
    simulator = make_simulator()
    moment = datetime(2026, 3, 2, hour)
    waits = [simulator.get_seconds_until_next_transaction(moment, 1_000) for _ in range(5_000)]
    assert sum(waits) / len(waits) == pytest.approx(expected_seconds, rel=0.05)


# Invalid input

@pytest.mark.parametrize("products, stores", [([], STORES), (PRODUCTS, [])])
def test_an_empty_catalogue_is_refused(products, stores):
    with pytest.raises(ValueError):
        TransactionSimulator(products, stores)
