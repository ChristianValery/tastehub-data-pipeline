"""
Tests of the dashboard pages: they run without a browser, on the sales described in
test_indicators.py.
"""

from datetime import date, datetime

import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from dashboard import data
from tastehub.simulator import TIMEZONE
from tests.integration.conftest import store_hand_made_sales, store_live_totals

pytestmark = pytest.mark.integration

LIVE_PAGE = "app_pages/live.py"


@pytest.fixture
def app(engine, monkeypatch):
    """Create the application on Thursday 5 March 2026, at 12:25."""
    st.cache_data.clear()
    st.cache_resource.clear()
    set_time(monkeypatch, 12, 25)
    yield AppTest.from_file("../../dashboard/streamlit_app.py", default_timeout=30)
    data.get_engine().dispose()


def set_time(monkeypatch, hour, minute):
    now = datetime(2026, 3, 5, hour, minute, tzinfo=TIMEZONE)
    monkeypatch.setattr(data, "get_now", lambda: now)


def read_metrics(app):
    assert not app.exception
    return [metric.value for metric in app.metric]


def test_pages_without_any_sale(app):
    app.run()
    assert read_metrics(app) == []
    assert "no sale yet" in app.info[0].value

    app.switch_page(LIVE_PAGE).run()
    assert read_metrics(app) == []
    assert app.warning  # Shops are open but nothing arrives


def test_history_follows_the_filters(app, engine):
    store_hand_made_sales(engine)
    app.run()
    assert read_metrics(app) == ["€24", "4", "€6.00"]
    assert len(app.echarts_chart) == 3

    app.pills(key="categories").set_value(["Cold Drinks"]).run()
    assert read_metrics(app) == ["€12", "2", "€6.25"]  # 12.50, rounded to the even number

    app.multiselect(key="cities").set_value(["Liège"]).run()
    assert read_metrics(app) == ["€2", "1", "€2.50"]
    assert list(app.dataframe[0].value["city"]) == ["Liège"]

    app.pills(key="categories").set_value(["Snacks"]).run()
    assert read_metrics(app) == ["€0", "0", "–"]
    assert "No sale matches" in app.info[0].value


def test_history_compares_with_the_previous_period(app, engine):
    store_hand_made_sales(engine)
    app.run()
    # The previous 28 days start before the first sale
    assert [metric.delta for metric in app.metric] == ["", "", ""]

    app.segmented_control(key="period").set_value("Custom").run()
    app.date_input(key="days").set_value((date(2026, 3, 3), date(2026, 3, 3))).run()
    # 4.50 against 9.50, 1 sale against 2, 4.50 against 4.75
    assert read_metrics(app) == ["€4", "1", "€4.50"]
    assert [metric.delta for metric in app.metric] == ["-52.6%", "-50.0%", "-5.3%"]


def test_live_page(app, engine, monkeypatch):
    store_live_totals(engine)
    app.run()
    app.switch_page(LIVE_PAGE).run()
    assert read_metrics(app) == ["€36", "6", "€6.00"]
    assert len(app.echarts_chart) == 3
    assert not app.info and not app.warning

    set_time(monkeypatch, 13, 0)
    app.run()
    assert app.warning and read_metrics(app)[0] == "€36"

    set_time(monkeypatch, 22, 0)
    app.run()
    assert "Thursday 05 March" in app.info[0].value
    assert not app.warning and read_metrics(app)[0] == "€36"
