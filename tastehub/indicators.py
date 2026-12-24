"""
Sales indicators shown by the dashboard.

PostgreSQL does all the computations: the dashboard only receives the results.

The indicators of the history are all computed from the lines of the sales (one
line per product), so that they follow the same filters:

- revenue: sum of the amounts of the lines;
- number of sales: number of different sales among these lines;
- average basket: revenue divided by the number of sales.

With a filter on a category, only the lines of that category count. The average
basket is then the amount spent on that category by the sales that contain it.
"""

from dataclasses import dataclass, replace
from datetime import date, datetime, time, timedelta
from decimal import Decimal
from typing import NamedTuple

from sqlalchemy import Connection, Date, Integer, Subquery, cast, func, select

from tastehub import models
from tastehub.simulator import TIMEZONE

WINDOW_DURATION = timedelta(minutes=10)


@dataclass(frozen=True)
class Filters:
    """Selected sales. Both days are included; no city or category means all of them."""
    first_day: date
    last_day: date
    cities: tuple[str, ...] = ()
    categories: tuple[str, ...] = ()

    @property
    def number_of_days(self) -> int:
        return (self.last_day - self.first_day).days + 1

    def get_previous_period(self) -> "Filters":
        """Return the same filters for the period of the same length just before."""
        duration = timedelta(days=self.number_of_days)
        return replace(
            self, first_day=self.first_day - duration, last_day=self.last_day - duration)


class Summary(NamedTuple):
    revenue: Decimal
    number_of_sales: int

    @property
    def average_basket(self) -> Decimal | None:
        return self.revenue / self.number_of_sales if self.number_of_sales else None


class DayRow(NamedTuple):
    day: date
    revenue: Decimal
    number_of_sales: int


class HourRow(NamedTuple):
    hour: int
    revenue: Decimal
    number_of_sales: int


class CityRow(NamedTuple):
    city: str
    latitude: float
    longitude: float
    revenue: Decimal
    number_of_sales: int


class ProductRow(NamedTuple):
    product: str
    category: str
    quantity: int
    revenue: Decimal


class WindowRow(NamedTuple):
    window_start: datetime
    revenue: Decimal
    number_of_sales: int


class LiveProductRow(NamedTuple):
    product: str
    quantity: int
    revenue: Decimal


class LiveStoreRow(NamedTuple):
    city: str
    revenue: Decimal
    number_of_sales: int


def get_day_bounds(first_day: date, last_day: date) -> tuple[datetime, datetime]:
    """Return the start of the first day and the end (excluded) of the last one, in Brussels."""
    return (
        datetime.combine(first_day, time.min, TIMEZONE),
        datetime.combine(last_day + timedelta(days=1), time.min, TIMEZONE),
    )


# History: computed from the individual sales


def get_sales_period(connection: Connection) -> tuple[date, date] | None:
    """Return the days of the first and last sales, or None without any sale."""
    first, last = connection.execute(
        select(func.min(models.Transaction.timestamp), func.max(models.Transaction.timestamp))
    ).one()
    if first is None:
        return None
    return first.astimezone(TIMEZONE).date(), last.astimezone(TIMEZONE).date()


def get_cities(connection: Connection) -> list[str]:
    return list(connection.scalars(select(models.Store.city).distinct().order_by("city")))


def get_categories(connection: Connection) -> list[str]:
    return list(
        connection.scalars(select(models.Product.category).distinct().order_by("category")))


def _select_lines(filters: Filters) -> Subquery:
    """Select the lines of the sales that match the filters, with their local time."""
    start, end = get_day_bounds(filters.first_day, filters.last_day)
    local_time = func.timezone(TIMEZONE.key, models.Transaction.timestamp)
    query = (
        select(
            models.Transaction.transaction_id,
            cast(local_time, Date).label("day"),
            cast(func.extract("hour", local_time), Integer).label("hour"),
            models.Store.city,
            models.Store.latitude,
            models.Store.longitude,
            models.Product.name.label("product"),
            models.Product.category,
            models.Item.quantity,
            models.Item.amount,
        )
        .join(models.Item, models.Item.transaction_id == models.Transaction.transaction_id)
        .join(models.Store, models.Store.store_id == models.Transaction.store_id)
        .join(models.Product, models.Product.product_id == models.Item.product_id)
        .where(models.Transaction.timestamp >= start, models.Transaction.timestamp < end)
    )
    if filters.cities:
        query = query.where(models.Store.city.in_(filters.cities))
    if filters.categories:
        query = query.where(models.Product.category.in_(filters.categories))
    return query.subquery("lines")


def _aggregate(lines: Subquery) -> tuple:
    """
    Return the revenue and the number of sales of a group of lines.

    A sale has several lines: its identifier must be counted once, and its total
    amount, repeated on each line, must not be summed.
    """
    return (
        func.coalesce(func.sum(lines.c.amount), 0).label("revenue"),
        func.count(lines.c.transaction_id.distinct()).label("number_of_sales"),
    )


def get_summary(connection: Connection, filters: Filters) -> Summary:
    lines = _select_lines(filters)
    return Summary(*connection.execute(select(*_aggregate(lines))).one())


def get_sales_by_day(connection: Connection, filters: Filters) -> list[DayRow]:
    """Return one row per day of the period, including the days without any sale."""
    lines = _select_lines(filters)
    rows = connection.execute(select(lines.c.day, *_aggregate(lines)).group_by(lines.c.day))
    found = {row.day: DayRow(*row) for row in rows}
    days = [filters.first_day + timedelta(days=i) for i in range(filters.number_of_days)]
    return [found.get(day, DayRow(day, Decimal(0), 0)) for day in days]


def get_sales_by_hour(connection: Connection, filters: Filters) -> list[HourRow]:
    """Return one row per hour of the day (Brussels time) that has sales."""
    lines = _select_lines(filters)
    query = select(lines.c.hour, *_aggregate(lines)).group_by(lines.c.hour).order_by(lines.c.hour)
    return [HourRow(*row) for row in connection.execute(query)]


def get_sales_by_city(connection: Connection, filters: Filters) -> list[CityRow]:
    """Return one row per city that has sales, by decreasing revenue."""
    lines = _select_lines(filters)
    city = (lines.c.city, lines.c.latitude, lines.c.longitude)
    query = (
        select(*city, *_aggregate(lines))
        .group_by(*city)
        .order_by(func.sum(lines.c.amount).desc(), lines.c.city)
    )
    return [CityRow(*row) for row in connection.execute(query)]


def get_best_products(
        connection: Connection, filters: Filters, limit: int = 10) -> list[ProductRow]:
    """Return the products with the highest revenue."""
    lines = _select_lines(filters)
    revenue = func.sum(lines.c.amount)
    query = (
        select(lines.c.product, lines.c.category, func.sum(lines.c.quantity), revenue)
        .group_by(lines.c.product, lines.c.category)
        .order_by(revenue.desc(), lines.c.product)
        .limit(limit)
    )
    return [ProductRow(*row) for row in connection.execute(query)]


# Live: read from the totals computed by Spark


def get_last_live_window(connection: Connection) -> datetime | None:
    """Return the start of the latest window with sales, in Brussels time."""
    last = connection.scalar(select(func.max(models.StoreTotal.window_start)))
    return last.astimezone(TIMEZONE) if last else None


def get_live_windows(connection: Connection, day: date) -> list[WindowRow]:
    """Return one row per window, from the first to the last with sales, without any gap."""
    start, end = get_day_bounds(day, day)
    totals = models.StoreTotal
    rows = connection.execute(
        select(totals.window_start, func.sum(totals.amount), func.sum(totals.number_of_sales))
        .where(totals.window_start >= start, totals.window_start < end)
        .group_by(totals.window_start))
    found = {row[0]: row[1:] for row in rows}
    windows = []
    if found:
        window, last = min(found), max(found)
        while window <= last:
            windows.append(
                WindowRow(window.astimezone(TIMEZONE), *found.get(window, (Decimal(0), 0))))
            window += WINDOW_DURATION
    return windows


def get_live_products(connection: Connection, day: date, limit: int = 10) -> list[LiveProductRow]:
    """Return the products with the highest revenue of the day."""
    start, end = get_day_bounds(day, day)
    totals = models.ProductTotal
    revenue = func.sum(totals.amount)
    query = (
        select(models.Product.name, func.sum(totals.quantity), revenue)
        .join(models.Product, models.Product.product_id == totals.product_id)
        .where(totals.window_start >= start, totals.window_start < end)
        .group_by(models.Product.name)
        .order_by(revenue.desc(), models.Product.name)
        .limit(limit)
    )
    return [LiveProductRow(*row) for row in connection.execute(query)]


def get_live_stores(connection: Connection, day: date, limit: int = 10) -> list[LiveStoreRow]:
    """Return the shops with the highest revenue of the day, named by their city."""
    start, end = get_day_bounds(day, day)
    totals = models.StoreTotal
    revenue = func.sum(totals.amount)
    query = (
        select(models.Store.city, revenue, func.sum(totals.number_of_sales))
        .join(models.Store, models.Store.store_id == totals.store_id)
        .where(totals.window_start >= start, totals.window_start < end)
        .group_by(models.Store.store_id, models.Store.city)
        .order_by(revenue.desc(), models.Store.city)
        .limit(limit)
    )
    return [LiveStoreRow(*row) for row in connection.execute(query)]
