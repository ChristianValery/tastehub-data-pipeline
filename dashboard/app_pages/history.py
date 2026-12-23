"""
Sales history, computed by PostgreSQL from the individual sales.
"""

from datetime import timedelta

import pydeck as pdk
import streamlit as st

from dashboard.charts import COUNT, EURO, show_columns, show_ranking, show_summary
from dashboard.data import get_now, load_catalogue, load_history, load_sales_period
from tastehub.indicators import Filters

# Whole weeks, so that both compared periods have the same number of Sundays (closed)
PERIODS = {"Last 7 days": 7, "Last 28 days": 28}
CUSTOM = "Custom"

st.title("Sales history", anchor=False)

sales_period = load_sales_period()
if sales_period is None:
    st.info(
        "The database holds no sale yet. The `history` service creates 90 days of sales "
        "at the first start.", icon=":material/hourglass_empty:")
    st.stop()

first_sale_day, last_sale_day = sales_period
# Today is not over: the default periods stop yesterday
last_full_day = max(
    first_sale_day, min(last_sale_day, get_now().date() - timedelta(days=1)))
catalogue = load_catalogue()

with st.container(horizontal=True, vertical_alignment="bottom"):
    period = st.segmented_control(
        "Period", [*PERIODS, CUSTOM], default="Last 28 days", required=True, key="period")
    if period == CUSTOM:
        days = st.date_input(
            "Days (both included)",
            value=(max(first_sale_day, last_full_day - timedelta(days=27)), last_full_day),
            min_value=first_sale_day, max_value=last_sale_day, key="days", width=260)
    else:
        days = (last_full_day - timedelta(days=PERIODS[period] - 1), last_full_day)
    cities = st.multiselect(
        "Cities", catalogue.cities, placeholder="All cities", key="cities", width=280)
    categories = st.pills(
        "Product categories", catalogue.categories, selection_mode="multi", key="categories")

if len(days) != 2:
    st.info("Choose the last day of the period.")
    st.stop()

filters = Filters(*days, tuple(cities), tuple(categories))
history = load_history(filters)

period_text = f"{filters.first_day:%d %b %Y} to {filters.last_day:%d %b %Y}"
notes = [period_text]
is_comparable = filters.get_previous_period().first_day >= first_sale_day
if not is_comparable:
    notes.append("no comparison: the previous period starts before the first sale")
if categories:
    notes.append(
        "only the products of the selected categories count, not the rest of the basket")
st.caption(" · ".join(notes))

show_summary(
    history.summary,
    history.previous_summary if is_comparable else None,
    f"vs. previous {filters.number_of_days} days")

if history.summary.number_of_sales == 0:
    st.info("No sale matches these filters.")
    st.stop()

best_day = history.days.loc[history.days["revenue"].idxmax()]
busiest_hour = history.hours.loc[history.hours["number_of_sales"].idxmax()]
best_city = history.cities.iloc[0]
best_product = history.products.iloc[0]

with st.card("Revenue by day", caption="Shops are closed on Sundays"):
    show_columns(
        history.days.assign(day=[f"{day:%a %d %b}" for day in history.days["day"]]),
        "day", "revenue", "Revenue", EURO,
        alt=f"Revenue by day, highest on {best_day['day']:%d %B}")

left, right = st.columns(2)
with left.card("Sales by hour", caption="Number of sales over the whole period"):
    show_columns(
        history.hours.assign(hour=[f"{hour:02}:00" for hour in history.hours["hour"]]),
        "hour", "number_of_sales", "Sales", COUNT,
        alt=f"Number of sales by hour, highest at {busiest_hour['hour']:.0f}:00")
with right.card("Best products", caption="Ten highest revenues"):
    show_ranking(
        history.products, "product",
        alt=f"Products with the highest revenue, {best_product['product']} first")

left, right = st.columns(2)
with left.card("Map of the shops", caption="The area of a circle follows the revenue"):
    # The area is proportional to the revenue, so the radius to its square root
    share = history.cities["revenue"] / history.cities["revenue"].max()
    st.pydeck_chart(
        pdk.Deck(
            layers=[pdk.Layer(
                "ScatterplotLayer",
                history.cities.assign(
                    radius=share ** 0.5 * 14_000,
                    revenue_text=[f"€{value:,.0f}" for value in history.cities["revenue"]]),
                get_position=["longitude", "latitude"],
                get_radius="radius",
                get_fill_color=[37, 125, 224, 150],
                radius_min_pixels=4,
                pickable=True,
            )],
            map_style=None,  # Follows the light or dark theme of the page
            initial_view_state=pdk.ViewState(latitude=50.85, longitude=4.4, zoom=6.6),
            tooltip={"text": "{city}\n{revenue_text}\n{number_of_sales} sales"},
        ),
        height=400,
        alt=f"Map of the revenue by city, highest in {best_city['city']}")
with right.card("Sales by city", caption="All the cities with sales"):
    st.dataframe(
        history.cities[["city", "revenue", "number_of_sales"]],
        column_config={
            "city": "City",
            "revenue": st.column_config.NumberColumn("Revenue", format=EURO),
            "number_of_sales": st.column_config.NumberColumn("Sales", format=COUNT),
        },
        hide_index=True,
        height=400,
        alt=f"Revenue and number of sales by city, highest in {best_city['city']}")
