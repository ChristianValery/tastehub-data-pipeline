"""
Tests of the online demo: the dashboard, without a database, on the recorded sample.
"""

import json

import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from dashboard.sample import FIGURES_FILE, SAMPLE_FOLDER, compute_figures, create_sample_engine


@pytest.fixture
def figures():
    """Return the figures computed by PostgreSQL when the sample was recorded."""
    return json.loads((SAMPLE_FOLDER / FIGURES_FILE).read_text(encoding="utf-8"))


@pytest.fixture
def app(monkeypatch):
    monkeypatch.delenv("DATABASE_URL", raising=False)
    st.cache_data.clear()
    st.cache_resource.clear()
    return AppTest.from_file("../dashboard/streamlit_app.py", default_timeout=30).run()


def test_sample_has_the_figures_of_postgresql(figures):
    with create_sample_engine().connect() as connection:
        assert compute_figures(connection) == figures


def test_every_page_works_and_announces_the_sample(app, figures):
    for page in ["app_pages/history.py", "app_pages/live.py"]:
        app.switch_page(page).run()
        assert not app.exception
        assert "simulated" in app.info[0].value
        assert len(app.info) == 1 and not app.warning
        assert len(app.metric) == 3 and len(app.echarts_chart) == 3
    # The live page shows the recorded day, at any time
    assert app.metric[1].value == f"{int(figures['live_number_of_sales']):,}"
