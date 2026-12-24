"""
Tests of the sample of the online demo: DuckDB must give the same results as PostgreSQL.
"""

import json
from datetime import date

import pytest

from dashboard.sample import FIGURES_FILE, compute_figures, create_sample_engine, export_sample
from tastehub import indicators
from tastehub.indicators import Filters
from tests.integration.conftest import store_hand_made_sales, store_live_totals

pytestmark = pytest.mark.integration

MONDAY, WEDNESDAY, THURSDAY = date(2026, 3, 2), date(2026, 3, 4), date(2026, 3, 5)


def read_everything(engine):
    """Compute every indicator of the dashboard, with several filters."""
    with engine.connect() as connection:
        history = [
            compute(connection, filters)
            for compute in [
                indicators.get_summary, indicators.get_sales_by_day, indicators.get_sales_by_hour,
                indicators.get_sales_by_city, indicators.get_best_products]
            for filters in [
                Filters(MONDAY, WEDNESDAY),
                Filters(MONDAY, MONDAY),
                Filters(MONDAY, WEDNESDAY, ("Liège",), ("Hot Drinks",)),
                Filters(THURSDAY, THURSDAY)]
        ]
        choices = [
            compute(connection) for compute in [
                indicators.get_sales_period, indicators.get_cities, indicators.get_categories,
                indicators.get_last_live_window]
        ]
        live = [
            compute(connection, THURSDAY) for compute in [
                indicators.get_live_windows, indicators.get_live_products,
                indicators.get_live_stores]
        ]
    return history, choices, live


def test_sample_gives_the_same_results_as_postgresql(engine, tmp_path):
    store_hand_made_sales(engine)
    store_live_totals(engine)
    export_sample(engine, tmp_path)
    sample_engine = create_sample_engine(tmp_path)
    assert read_everything(sample_engine) == read_everything(engine)

    figures = json.loads((tmp_path / FIGURES_FILE).read_text(encoding="utf-8"))
    assert figures["revenue"] == "24.00" and figures["live_revenue"] == "36.00"
    with sample_engine.connect() as connection:
        assert compute_figures(connection) == figures
