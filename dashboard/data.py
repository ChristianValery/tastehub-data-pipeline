"""
Access to the indicators from the pages of the dashboard.
"""

import os
from datetime import datetime
from typing import NamedTuple

import pandas as pd
import streamlit as st
from sqlalchemy import Engine

from dashboard.sample import create_sample_engine
from tastehub import config, indicators
from tastehub.indicators import Filters, Summary
from tastehub.simulator import TIMEZONE


class Catalogue(NamedTuple):
    cities: list[str]
    categories: list[str]


class History(NamedTuple):
    summary: Summary
    previous_summary: Summary
    days: pd.DataFrame
    hours: pd.DataFrame
    cities: pd.DataFrame
    products: pd.DataFrame


class Live(NamedTuple):
    last_window: datetime
    summary: Summary
    windows: pd.DataFrame
    products: pd.DataFrame
    stores: pd.DataFrame


def is_sample() -> bool:
    """Tell whether the dashboard shows the recorded sample, for lack of a database."""
    return "DATABASE_URL" not in os.environ


def get_now() -> datetime:
    return datetime.now(TIMEZONE)


@st.cache_resource
def get_engine() -> Engine:
    return create_sample_engine() if is_sample() else config.create_database_engine()


def to_table(rows: list[NamedTuple]) -> pd.DataFrame:
    """Convert rows for the charts, which do not need exact decimals."""
    table = pd.DataFrame(rows)
    return table.astype({"revenue": float}) if rows else table


@st.cache_data(ttl="1m")
def load_sales_period():
    with get_engine().connect() as connection:
        return indicators.get_sales_period(connection)


@st.cache_data(ttl="1h")
def load_catalogue() -> Catalogue:
    with get_engine().connect() as connection:
        return Catalogue(indicators.get_cities(connection), indicators.get_categories(connection))


@st.cache_data(ttl="1m", show_spinner="Computing the indicators")
def load_history(filters: Filters) -> History:
    with get_engine().connect() as connection:
        return History(
            indicators.get_summary(connection, filters),
            indicators.get_summary(connection, filters.get_previous_period()),
            to_table(indicators.get_sales_by_day(connection, filters)),
            to_table(indicators.get_sales_by_hour(connection, filters)),
            to_table(indicators.get_sales_by_city(connection, filters)),
            to_table(indicators.get_best_products(connection, filters)),
        )


def load_live() -> Live | None:
    """Read the totals of the latest day with live sales. Not cached: they change constantly."""
    with get_engine().connect() as connection:
        last_window = indicators.get_last_live_window(connection)
        if last_window is None:
            return None
        day = last_window.date()
        windows = indicators.get_live_windows(connection, day)
        return Live(
            last_window,
            Summary(
                sum(window.revenue for window in windows),
                sum(window.number_of_sales for window in windows)),
            to_table(windows),
            to_table(indicators.get_live_products(connection, day)),
            to_table(indicators.get_live_stores(connection, day)),
        )
