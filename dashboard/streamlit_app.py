"""
TasteHub dashboard. Start it from the root of the project with:
streamlit run dashboard/streamlit_app.py

It reads the database given by the DATABASE_URL variable or, without it, the recorded
sample: this is how the online demo works.
"""

import sys
from pathlib import Path

import streamlit as st

# Streamlit only finds the modules next to this file, not those of the project
sys.path.insert(0, str(Path(__file__).parents[1]))

from dashboard.data import is_sample  # noqa: E402

st.set_page_config(page_icon=":material/storefront:", layout="wide")

page = st.navigation(
    [
        st.Page(
            "app_pages/history.py", title="Sales history", icon=":material/calendar_month:",
            default=True),
        st.Page("app_pages/live.py", title="Live sales", icon=":material/bolt:"),
    ],
    position="top",
)
if is_sample():
    st.info(
        "The sales are simulated, and were recorded from the real pipeline: Kafka, Spark and "
        "PostgreSQL. This online version does not run them. "
        "[See the code and run it](https://github.com/ChristianValery/tastehub-data-pipeline)",
        title="Demo on a recorded sample", icon=":material/inventory_2:")
page.run()

st.caption("TasteHub is a fictional company: all sales are simulated. Times are Brussels times.")
