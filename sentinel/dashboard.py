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
if "next_view" in st.session_state:
    st.session_state.view = st.session_state.pop("next_view")
page = st.sidebar.radio("View", ["Payment overview","Account activity","Investigate payment",
                                 "Business analytics","Engineering health","Historical model"], key="view")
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
    st.vega_lite_chart(table, {
        "mark": "bar",
        "encoding": {
            "x": {"field": "Model", "type": "nominal"},
            "xOffset": {"field": "Features"},
            "y": {"field": "Average precision", "type": "quantitative",
                  "stack": None, "scale": {"domain": [0, 1]}},
            "color": {"field": "Features", "type": "nominal"},
            "tooltip": [{"field": key} for key in ("Model", "Features", "Average precision")],
        },
    }, width="stretch")
    st.dataframe(table,hide_index=True,column_config={key: st.column_config.NumberColumn(format="%.4f") for key in ("Average precision","Precision","Recall","F1")})

def engineering():
    health = request("/health")
    text = request("/metrics",json_response=False)
    measurements = [line.split() for line in text.splitlines() if line.startswith("sentinel_")]
    st.metric("Operational database",health["status"])
    selected = dict(measurements)
    st.caption("Committed payments come from the operational ledger. Spark reports at the end of a batch.")
    series = {
        "sentinel_stored_payments": "Committed payments",
        "sentinel_kafka_offsets_behind_at_batch_end": "Offsets behind",
        "sentinel_spark_batch_duration_seconds": "Batch duration · s",
        "sentinel_spark_processed_observations_per_second": "Spark rows per second",
    }
    for col,(key,title) in zip(st.columns(len(series)),series.items()):
        value = selected.get(key)
        if value is None:
            col.metric(title, "No sample")
        elif key in {"sentinel_stored_payments", "sentinel_kafka_offsets_behind_at_batch_end"}:
            col.metric(title, f"{int(value):,}")
        else:
            col.metric(title, f"{float(value):,.2f}")
    if any(key not in selected for key in list(series)[1:]):
        st.info("To see Spark samples, start the streaming job and submit a synthetic payment. "
                "After a batch completes, check that the API can read the shared telemetry directory "
                "and refresh this page.")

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

def account_picker(key):
    accounts = [row["entity"] for row in request("/analytics/entities", {"group": "account", "limit": 100})]
    preferred = st.session_state.pop("open_account", None)
    if preferred and preferred not in accounts:
        accounts.insert(0, preferred)
    if preferred:
        st.session_state[key] = preferred
    return st.selectbox("Account", accounts, key=key, accept_new_options=True,
                        help="Choose one of the 100 most active accounts or enter an account ID.")


def ledger_rows(account):
    if not account:
        st.info("Generate synthetic payments to populate the account list, or enter a known account ID.")
        return []
    rows = request("/transactions", {"account": account, "limit": 100})
    if not rows:
        st.info("No ledger payments found for this account. Choose another account or check the ID.")
    return sorted(rows, key=lambda row: pd.Timestamp(row["transaction"]["occurred_at"]), reverse=True)


def navigate(view, account, payment=None):
    st.session_state.next_view = view
    st.session_state.open_account = account
    if payment:
        st.session_state.open_payment = payment
    st.rerun()


def account_activity():
    st.caption("Browse up to 100 ledger records for an account, ordered within the selection by event time.")
    account = account_picker("activity_account")
    rows = ledger_rows(account)
    if not rows:
        return
    frame = pd.DataFrame([{"Payment ID": e["id"], "Event time": e["occurred_at"],
                           "Method": e["method"], "INR": e["amount_paise"] / 100,
                           "Risk score": row["assessment"]["score"]}
                          for row in rows for e in [row["transaction"]]])
    st.dataframe(frame, hide_index=True, column_config={
        "INR": st.column_config.NumberColumn(format="₹%.2f")})
    payment = st.selectbox("Payment to investigate", frame["Payment ID"])
    if st.button("Investigate selected payment"):
        navigate("Investigate payment", account, payment)


def investigate():
    st.caption("Select a ledger payment to inspect its rule assessment and review history.")
    account = account_picker("investigation_account")
    ids = [row["transaction"]["id"] for row in ledger_rows(account)]
    preferred = st.session_state.pop("open_payment", None)
    if preferred:
        if preferred not in ids:
            ids.insert(0, preferred)
        st.session_state.investigation_id = preferred
    value = st.selectbox("Payment UUID", ids, accept_new_options=True, key="investigation_id",
                         help="Choose a payment for the selected account or paste any payment UUID.")
    if not value:
        return
    try:
        route = "/transactions/" + str(UUID(value.strip()))
    except ValueError:
        st.error("Enter a valid payment UUID.")
        return
    try:
        rows = request(route)
    except httpx.HTTPStatusError as error:
        if error.response.status_code != 404:
            raise
        st.info("No payment has this UUID. Check the ID or select a payment from the ledger.")
        return
    if st.button("View account activity"):
        navigate("Account activity", rows["transaction"]["account"])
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
