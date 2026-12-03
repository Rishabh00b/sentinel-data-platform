"""Start with streamlit run sentinel/dashboard.py."""
import os
import json
from pathlib import Path
import httpx
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Sentinel | Payment overview", layout="wide")
page = st.sidebar.radio("View", ["Payment overview","Account activity","Investigate payment",
                                 "Business analytics","Engineering health","Historical model"])
st.title(page)
st.button("Refresh")
if page == "Historical model":
    reports = Path(__file__).resolve().parents[1] / "reports"
    report = json.loads((reports / "history.json").read_text())
    ablation = json.loads((reports / "ablation.json").read_text())
    st.caption(f"Historical holdout · {report['split_sizes'][2]:,} labeled transactions")
    st.metric("Fraud detected", f"{report['tp']:,}", help=f"{report['fn']} missed")
    st.dataframe(pd.DataFrame({"Metric":["Precision","Recall","F1","Average precision"],
        "Value":[report[k] for k in ["precision","recall","f1","average_precision"]]}))
    st.metric("Average precision without balance equality", f"{ablation['average_precision']:.4f}")
    st.stop()
route = "/analytics/overview"
params = {}
if page == "Account activity":
    account = st.text_input("Synthetic account ID", placeholder="A42")
    if not account:
        st.stop()
    route, params = "/transactions", {"account":account,"limit":100}
elif page == "Investigate payment":
    from uuid import UUID
    raw_id = st.text_input("Payment UUID")
    if not raw_id:
        st.stop()
    try:
        route = "/transactions/"+str(UUID(raw_id))
    except ValueError:
        st.error("Enter a valid payment UUID.")
        st.stop()
elif page == "Engineering health":
    route = "/health"
try:
    with httpx.Client(headers={"X-API-Key":os.getenv("SENTINEL_READ_KEY","")}, base_url="http://127.0.0.1:8000", trust_env=False, timeout=5) as client:
        response = client.get(route,params=params)
        response.raise_for_status()
        rows = response.json()
except httpx.HTTPStatusError as error:
    st.error(f"API returned HTTP {error.response.status_code}.")
    st.stop()
except httpx.HTTPError:
    st.error("The local payment API is unavailable. Start the API and refresh.")
    st.stop()
if page == "Engineering health":
    st.metric("Operational database",rows["status"])
    st.stop()
if page == "Investigate payment":
    st.metric("Rule score",rows["assessment"]["score"])
    st.json(rows)
    with httpx.Client(base_url="http://127.0.0.1:8000", trust_env=False, timeout=5,
                      headers={"X-API-Key":os.getenv("SENTINEL_READ_KEY","")}) as client:
        try:
            reviews = client.get(route+"/reviews")
            reviews.raise_for_status()
            st.subheader("Review history")
            if reviews.json():
                st.dataframe(reviews.json())
            else:
                st.caption("No reviews recorded.")
        except httpx.HTTPError:
            st.error("Review history is unavailable.")
    st.stop()
if page == "Account activity":
    if rows:
        st.dataframe(pd.json_normalize(rows))
    else:
        st.info("No payments for this account.")
    st.stop()
if not rows:
    st.info("No payments have arrived. Start the simulator to populate this view.")
    st.stop()
frame = pd.DataFrame(rows).set_index("method")
frame["INR"] = frame.pop("paise") / 100
if page == "Business analytics":
    frame["average_INR"] = frame["INR"] / frame["payments"]
    frame["alert_rate"] = frame["alerts"] / frame["payments"]
    st.dataframe(frame)
    st.bar_chart(frame["average_INR"])
    st.stop()
count, volume, alerts = st.columns(3)
count.metric("Payments", f"{frame.payments.sum():,}")
volume.metric("Payment volume", f"₹{frame.INR.sum():,.2f}")
alerts.metric("Rule alerts", f"{frame.alerts.sum():,}")
st.subheader("Payment volume by method")
st.bar_chart(frame["INR"])
st.dataframe(frame, use_container_width=True)
