"""
Simulation of TasteHub sales.

This module has no dependency on Kafka or PostgreSQL: it only turns a catalogue
(products and stores) and a random seed into sales. The same seed always gives
the same sales.

Three rules shape the simulated demand:

- opening hours: 06:00 to 21:00, closed on Sundays;
- activity: more sales at rush hours and towards the end of the week;
- season: cold drinks are chosen more often in summer, hot drinks in winter.
"""


from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import NamedTuple

import numpy as np

OPENING_HOUR = 6
CLOSING_HOUR = 21  # Exclusive: the last sales happen before 21:00

# Relative activity of each opening hour
HOUR_WEIGHTS: dict[int, float] = {
    **dict.fromkeys(range(OPENING_HOUR, CLOSING_HOUR), 1.0),
    **dict.fromkeys(range(6, 9), 1.5),  # Morning rush
    **dict.fromkeys(range(11, 14), 2.0),  # Lunch rush
    **dict.fromkeys(range(17, 20), 1.8),  # Evening rush
}

# Relative activity of each day, from Monday (0) to Sunday (6, closed)
DAY_WEIGHTS: dict[int, float] = {
    0: 1.0, 1: 1.2, 2: 1.2, 3: 1.3, 4: 1.5, 5: 1.0, 6: 0.0}

SUMMER_MONTHS = {6, 7, 8}
WINTER_MONTHS = {12, 1, 2}

# Quantity bought of each product: small quantities are the most frequent
QUANTITIES = [1, 2, 3, 4, 5, 6]
QUANTITY_PROBABILITIES = [0.6, 0.2, 0.1, 0.07, 0.02, 0.01]

AVERAGE_PRODUCTS_PER_TRANSACTION = 3


class Product(NamedTuple):
    """A product of the catalogue, with its unit price in euros."""
    id: int
    name: str
    price: Decimal
    category: str


class Store(NamedTuple):
    """A point of sale."""
    id: int
    name: str
    city: str


class TransactionItem(NamedTuple):
    """One line of a sale: a product, its quantity and the amount in euros."""
    product_id: int
    quantity: int
    amount: Decimal


class Transaction(NamedTuple):
    """A sale. Its total amount is the sum of the amounts of its items."""
    store_id: int
    timestamp: datetime
    total_amount: Decimal
    items: list[TransactionItem]


def get_activity_weight(timestamp: datetime) -> float:
    """
    Return the relative activity at a given time, or 0 when stores are closed.
    """
    return (DAY_WEIGHTS[timestamp.weekday()]
            * HOUR_WEIGHTS.get(timestamp.hour, 0.0))


def get_category_boosts(month: int) -> dict[str, float]:
    """
    Return the seasonal demand factor of each category that has one.
    """
    return {
        "Cold Drinks": 2.0 if month in SUMMER_MONTHS else 0.8,
        "Hot Drinks": 2.0 if month in WINTER_MONTHS else 1.0,
    }


class TransactionSimulator:
    """
    Simulate sales from a list of products and a list of stores.

    Parameters:
    -----------
    products : List[Product]
        The catalogue.
    stores : List[Store]
        The points of sale.
    store_probabilities : List[float], optional
        Share of the sales made by each store. Uniform by default.
    product_probabilities : List[float], optional
        Popularity of each product, before the seasonal effect. Uniform by default.
    seed : int, optional
        Seed of the random generator. Without it, each run gives different sales.
    """

    def __init__(self,
                 products: list[Product],
                 stores: list[Store],
                 store_probabilities: list[float] | None = None,
                 product_probabilities: list[float] | None = None,
                 seed: int | None = None):
        if not products or not stores:
            raise ValueError("At least one product and one store are required.")

        self.products = products
        self.stores = stores
        self.store_probabilities = self._normalize(
            store_probabilities or [1.0] * len(stores))
        self.product_probabilities = self._normalize(
            product_probabilities or [1.0] * len(products))
        self.rng = np.random.default_rng(seed)

    @staticmethod
    def _normalize(weights: list[float]) -> np.ndarray:
        """Scale weights so that they sum to 1."""
        weights = np.asarray(weights, dtype=float)
        return weights / weights.sum()

    def get_product_probabilities(self, month: int) -> np.ndarray:
        """
        Return the probability of choosing each product in a given month.

        The season changes what customers buy, not what they pay.
        """
        boosts = get_category_boosts(month)
        factors = [boosts.get(product.category, 1.0) for product in self.products]
        return self._normalize(self.product_probabilities * factors)

    def generate_transaction(self, timestamp: datetime) -> Transaction | None:
        """
        Generate one sale at the given time, or None when stores are closed.
        """
        if get_activity_weight(timestamp) == 0.0:
            return None

        store = self.stores[
            self.rng.choice(len(self.stores), p=self.store_probabilities)]

        # At least one product, and never more than the catalogue holds
        number_of_products = min(
            max(1, self.rng.poisson(AVERAGE_PRODUCTS_PER_TRANSACTION)),
            len(self.products))
        product_indices = self.rng.choice(
            len(self.products),
            size=number_of_products,
            replace=False,
            p=self.get_product_probabilities(timestamp.month))
        quantities = self.rng.choice(
            QUANTITIES, size=number_of_products, p=QUANTITY_PROBABILITIES)

        items = []
        for index, quantity in zip(product_indices, quantities, strict=True):
            product = self.products[index]
            # NumPy integers are converted: Decimal and JSON do not accept them
            items.append(TransactionItem(
                product.id, int(quantity), product.price * int(quantity)))

        return Transaction(
            store.id,
            timestamp,
            sum(item.amount for item in items),
            items)

    def generate_transactions_for_day(
            self,
            day: date,
            base_transactions_per_day: int) -> list[Transaction]:
        """
        Generate the sales of one day, in chronological order.

        The base number of sales is multiplied by the weight of the day, then
        spread over the opening hours according to their activity.
        """
        number_of_transactions = round(
            base_transactions_per_day * DAY_WEIGHTS[day.weekday()])
        if number_of_transactions == 0:
            return []

        hours = self.rng.choice(
            list(HOUR_WEIGHTS),
            size=number_of_transactions,
            p=self._normalize(list(HOUR_WEIGHTS.values())))
        seconds = self.rng.integers(0, 3600, size=number_of_transactions)
        midnight = datetime.combine(day, time())

        return [
            self.generate_transaction(midnight + timedelta(seconds=int(offset)))
            for offset in np.sort(hours * 3600 + seconds)
        ]

    def generate_historical_transactions(
            self,
            start_date: date,
            end_date: date,
            base_transactions_per_day: int) -> list[Transaction]:
        """
        Generate the sales of a period, both dates included, in chronological order.
        """
        number_of_days = (end_date - start_date).days + 1
        return [
            transaction
            for offset in range(number_of_days)
            for transaction in self.generate_transactions_for_day(
                start_date + timedelta(days=offset), base_transactions_per_day)
        ]

    def get_seconds_until_next_transaction(
            self,
            timestamp: datetime,
            base_transactions_per_day: int) -> float | None:
        """
        Draw the waiting time before the next live sale, or None when stores are closed.

        Waiting times follow an exponential law, the usual model for independent
        arrivals. The average rate is the one used for historical sales.
        """
        activity_weight = get_activity_weight(timestamp)
        if activity_weight == 0.0:
            return None

        transactions_per_hour = (
            base_transactions_per_day * activity_weight / sum(HOUR_WEIGHTS.values()))
        return float(self.rng.exponential(3600 / transactions_per_hour))
