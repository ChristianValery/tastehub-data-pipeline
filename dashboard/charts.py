"""
Display helpers shared by the pages.
"""

import pandas as pd
import streamlit as st

from tastehub.indicators import Summary

EURO = "€%,.0f"
COUNT = "%,d"


def show_summary(summary: Summary, previous: Summary | None = None, comparison: str = "") -> None:
    """Show the three main indicators, with their change since the previous period if given."""
    def show(label, value, text, previous_value, definition):
        delta = f"{float(value / previous_value) - 1:+.1%}" if value and previous_value else None
        st.metric(
            label, text, delta, delta_description=comparison if delta else None,
            help=definition, border=True, height="stretch")

    basket = summary.average_basket
    with st.container(horizontal=True):
        show("Revenue", summary.revenue, f"€{summary.revenue:,.0f}",
             previous and previous.revenue,
             "Sum of the amounts of the selected products.")
        show("Number of sales", summary.number_of_sales, f"{summary.number_of_sales:,}",
             previous and previous.number_of_sales,
             "Sales with at least one of the selected products, each counted once.")
        show("Average basket", basket, "–" if basket is None else f"€{basket:.2f}",
             previous and previous.average_basket,
             "Revenue divided by the number of sales.")


def show_columns(table: pd.DataFrame, x: str, y: str, name: str, number_format: str, alt: str):
    """Show vertical bars, for values over time."""
    st.echarts_chart(
        {
            "tooltip": {"trigger": "axis", "valueFormatter": number_format},
            "dataset": {"source": table[[x, y]]},
            "grid": {"left": 8, "right": 24, "top": 16, "bottom": 8, "containLabel": True},
            "xAxis": {"type": "category"},
            "yAxis": {"type": "value", "axisLabel": {"formatter": number_format}},
            "series": [{"type": "bar", "name": name, "encode": {"x": x, "y": y}}],
        },
        height=300,
        alt=alt,
    )


def show_ranking(table: pd.DataFrame, label: str, alt: str) -> None:
    """Show the revenue as horizontal bars, the highest first."""
    st.echarts_chart(
        {
            "tooltip": {"valueFormatter": EURO},
            "dataset": {"source": table[[label, "revenue"]]},
            "grid": {"left": 8, "right": 24, "top": 8, "bottom": 8, "containLabel": True},
            "xAxis": {"type": "value", "axisLabel": {"formatter": EURO}, "splitNumber": 3},
            "yAxis": {"type": "category", "inverse": True},
            "series": [
                {"type": "bar", "name": "Revenue", "encode": {"x": "revenue", "y": label}}],
        },
        height=60 + 28 * len(table),
        alt=alt,
    )
