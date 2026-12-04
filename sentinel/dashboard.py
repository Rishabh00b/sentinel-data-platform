"""Serve the Sentinel analyst workspace with Streamlit."""
import json
import os
from pathlib import Path
from uuid import UUID

import httpx
import pandas as pd
import streamlit as st

st.set_page_config(page_title="Sentinel | Payment intelligence", layout="wide")
st.sidebar.title("Sentinel")
st.sidebar.caption("Payment intelligence workspace")
page = st.sidebar.radio("View", ["Payment overview","Account activity","Investigate payment",
                                 "Business analytics","Engineering health","Historical model"])
refresh = st.sidebar.toggle("Auto refresh every 5 seconds", value=False)
st.title(page)

def request(route, params=None, json_response=True):
    with httpx.Client(headers={"X-API-Key":os.getenv("SENTINEL_READ_KEY","")},
                      base_url=os.getenv("SENTINEL_DASHBOARD_API","http://127.0.0.1:8000"),
                      trust_env=False,timeout=5) as client:
        response = client.get(route,params=params)
        response.raise_for_status()
        return response.json() if json_response else response.text

def model_results():
    base = Path(__file__).resolve().parents[1] / "reports"
    history = json.loads((base/"history.json").read_text())
    comparison = json.loads((base/"model_comparison.json").read_text())
    st.caption(f"Synthetic historical holdout · {history['split_sizes'][2]:,} labeled transactions")
    st.metric("Fraud detected", f"{history['tp']:,}", help=f"{history['fn']} missed in the logistic baseline")
    rows = [{"Features":label,"Model":model,"Average precision":values["average_precision"],
             "Precision":values["precision"],"Recall":values["recall"],"F1":values["f1"],
             "False positives":values["false_positives"]}
            for label,models in comparison["models"].items() for model,values in models.items()]
    table = pd.DataFrame(rows)
    st.bar_chart(table, x="Model", y="Average precision",color="Features")
    st.dataframe(table,hide_index=True,column_config={key: st.column_config.NumberColumn(format="%.4f") for key in ("Average precision","Precision","Recall","F1")})

def engineering():
    health = request("/health")
    text = request("/metrics",json_response=False)
    measurements = [line.split() for line in text.splitlines() if line.startswith("sentinel_")]
    st.metric("Operational database",health["status"])
    selected = dict(measurements)
    st.caption("Latest samples from the API and Spark. Unavailable values have yet to be reported.")
    series = {
        "sentinel_stored_payments": "Committed payments",
        "sentinel_kafka_offsets_behind_at_batch_end": "Offsets behind",
        "sentinel_spark_batch_duration_seconds": "Batch duration · s",
        "sentinel_spark_processed_observations_per_second": "Spark rows per second",
    }
    for col,(key,title) in zip(st.columns(len(series)),series.items()):
        value = selected.get(key)
        col.metric(title,f"{float(value):,.2f}" if value is not None else "Unavailable")

def overview():
    st.caption("Served payment volume and rule alerts by method.")
    rows = request("/analytics/overview")
    if not rows:
        st.info("No processed payments yet.")
        return
    selected = st.multiselect("Payment methods", [row["method"] for row in rows],
                              default=[row["method"] for row in rows])
    frame = pd.DataFrame([row for row in rows if row["method"] in selected])
    if frame.empty:
        st.info("Choose a payment method to view totals.")
        return
    frame = frame.set_index("method")
    frame["INR"] = frame.pop("paise") / 100
    count, volume, alerts = st.columns(3)
    count.metric("Payments",f"{frame.payments.sum():,}",border=True)
    volume.metric("Payment volume",f"₹{frame.INR.sum():,.2f}",border=True)
    alerts.metric("Rule alerts",f"{frame.alerts.sum():,}",border=True)
    st.subheader("Payment volume by method")
    st.bar_chart(frame["INR"],color="#50dfbf")
    st.dataframe(frame,column_config={"INR":st.column_config.NumberColumn("Value in INR",format="₹%.2f")})

def account_activity():
    st.caption("Inspect recent transactions in the operational payment ledger.")
    account = st.text_input("Synthetic account ID",placeholder="A42").strip()
    if account:
        rows = request("/transactions",{"account":account,"limit":100})
        if rows:
            frame = pd.json_normalize(rows)
            frame["transaction.occurred_at"] = pd.to_datetime(frame["transaction.occurred_at"],utc=True)
            visible = frame.rename(columns={
                "transaction.id":"Payment ID","transaction.method":"Method",
                "transaction.occurred_at":"Event time (UTC)","assessment.score":"Risk score",
                "transaction.amount_paise":"Paise"})
            st.dataframe(visible.sort_values("Event time (UTC)",ascending=False)[
                ["Payment ID","Event time (UTC)","Method","Paise","Risk score"]],hide_index=True)
        else:
            st.info("No payments for this account.")

def investigate():
    st.caption("Look up the original payment, scoring reasons and review decisions.")
    value = st.text_input("Payment UUID").strip()
    if not value:
        return
    try:
        route = "/transactions/"+str(UUID(value))
    except ValueError:
        st.error("Enter a valid payment UUID.")
        return
    rows = request(route)
    st.metric("Rule score",rows["assessment"]["score"],border=True)
    event = rows["transaction"]
    a,b = st.columns(2)
    a.metric("Amount", f"₹{event['amount_paise']/100:,.2f}", border=True)
    b.metric("Method",event["method"],border=True)
    with st.expander("Payment and scoring evidence"):
        st.json(rows)
    st.subheader("Review history")
    reviews = request(route+"/reviews")
    if reviews:
        st.dataframe(reviews,hide_index=True)
    else:
        st.caption("No reviews recorded.")

def entity_analytics():
    st.caption("Payment rankings by customer, account, merchant or device.")
    group = st.radio("Analyze",["merchant","customer","account","device"],horizontal=True,
                     format_func=str.title)
    rows = request("/analytics/entities",{"group":group,"limit":20})
    if not rows:
        st.info("No matching entity activity. Generate payments with --with-entities.")
        return
    frame = pd.DataFrame(rows).set_index("entity")
    if "paise" in frame:
        frame["INR"] = frame.pop("paise") / 100
    st.bar_chart(frame["payments"],color="#50dfbf",horizontal=True)
    st.dataframe(frame,column_config={"INR":st.column_config.NumberColumn("Value in INR",format="₹%.2f")})

@st.fragment(run_every="5s" if refresh and page != "Historical model" else None)
def render():
    pages = {"Payment overview":overview,"Account activity":account_activity,
             "Investigate payment":investigate,"Business analytics":entity_analytics,
             "Engineering health":engineering,"Historical model":model_results}
    try:
        pages[page]()
    except httpx.HTTPStatusError as error:
        st.error(f"API returned HTTP {error.response.status_code}.")
    except httpx.HTTPError:
        st.error("The payment API is unavailable. Start the API and refresh the page.")

render()
