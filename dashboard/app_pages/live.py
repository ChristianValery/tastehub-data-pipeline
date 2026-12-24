"""
Live sales, read from the totals that Spark computes by 10-minute window.
"""

from datetime import timedelta

import streamlit as st

from dashboard.charts import COUNT, show_columns, show_ranking, show_summary
from dashboard.data import Live, get_now, is_sample, load_live
from tastehub.simulator import get_activity_weight

REFRESH_INTERVAL = "10s"
# Without new sales for that long during opening hours, something is wrong
MAX_SILENCE = timedelta(minutes=20)

st.title("Live sales", anchor=False)
if is_sample():
    st.caption(
        "One recorded day, computed by Spark from the Kafka stream. In the real pipeline, this "
        "page is refreshed every 10 seconds.")
else:
    st.caption("Computed by Spark from the Kafka stream, and refreshed every 10 seconds.")


def show_status(live: Live | None) -> None:
    """Tell whether shops are open, and whether sales arrive as they should."""
    now = get_now()
    is_open = get_activity_weight(now) > 0
    if not is_open:
        st.info(
            "Shops open from 06:00 to 21:00, Monday to Saturday."
            + (f" Below are the latest live sales, from {live.last_window:%A %d %B}."
               if live else ""),
            title="Shops are closed", icon=":material/bedtime:")
    elif live is None or now - live.last_window > MAX_SILENCE:
        st.warning(
            "Shops are open, but no recent total was received. Check that the `producer` and "
            "`spark` services are running.",
            title="No recent sale", icon=":material/warning:")


@st.fragment(run_every=None if is_sample() else REFRESH_INTERVAL)
def show_live_sales() -> None:
    live = load_live()
    if not is_sample():
        show_status(live)

    if live is None:
        st.write("No live sale has been processed yet.")
        return

    show_summary(live.summary)
    busiest = live.windows.loc[live.windows["number_of_sales"].idxmax()]
    with st.card(
            "Sales by 10-minute window",
            caption=f"{live.last_window:%A %d %B %Y}"
            + ("" if is_sample() else ". The last window may still be filling")):
        show_columns(
            live.windows.assign(
                window_start=[f"{start:%H:%M}" for start in live.windows["window_start"]]),
            "window_start", "number_of_sales", "Sales", COUNT,
            alt=f"Sales by 10-minute window, highest at {busiest['window_start']:%H:%M}")

    left, right = st.columns(2)
    with left.card("Best products", caption="Ten highest revenues of the day"):
        show_ranking(
            live.products, "product",
            alt=f"Products with the highest revenue, {live.products['product'][0]} first")
    with right.card("Best shops", caption="Ten highest revenues of the day"):
        show_ranking(
            live.stores, "city",
            alt=f"Shops with the highest revenue, {live.stores['city'][0]} first")


show_live_sales()
