"""Start with streamlit run sentinel/dashboard.py."""
import httpx
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Sentinel | Payment overview", layout="wide")
st.title("Payment overview")
st.caption("Committed synthetic INR payments")
st.button("Refresh")
try:
    with httpx.Client(base_url="http://127.0.0.1:8000", trust_env=False, timeout=5) as client:
        response = client.get("/analytics/overview")
        response.raise_for_status()
        rows = response.json()
except httpx.HTTPError:
    st.error("The local payment API is unavailable. Start the API and refresh.")
    st.stop()
if not rows:
    st.info("No payments have arrived. Start the simulator to populate this view.")
    st.stop()
frame = pd.DataFrame(rows).set_index("method")
frame["INR"] = frame.pop("paise") / 100
count, volume, alerts = st.columns(3)
count.metric("Payments", f"{frame.payments.sum():,}")
volume.metric("Payment volume", f"₹{frame.INR.sum():,.2f}")
alerts.metric("Rule alerts", f"{frame.alerts.sum():,}")
st.subheader("Payment volume by method")
st.bar_chart(frame["INR"])
st.dataframe(frame, use_container_width=True)
