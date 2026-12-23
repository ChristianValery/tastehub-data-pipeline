"""
TasteHub dashboard. Start it with: python -m streamlit run dashboard/streamlit_app.py
"""

import streamlit as st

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
page.run()

st.caption("TasteHub is a fictional company: all sales are simulated. Times are Brussels times.")
