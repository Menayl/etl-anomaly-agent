"""
02_claude.py — Adds Claude API to the ETL graph.

New concept: a node that calls an LLM.
Claude receives the anomaly list as context, reasons about root cause,
and writes its analysis back into state like any other node.

Graph: ingest -> validate_schema -> detect_anomalies -> classify_severity
           -> analyze_root_cause (Claude) -> route_by_severity -> handle_[severity]
"""

import os
from typing import TypedDict, List
from dotenv import load_dotenv
from langchain_anthropic import ChatAnthropic
from langchain_core.messages import HumanMessage
from langgraph.graph import StateGraph, END
from data.mock_data import (
    DIRTY_BATCH, PIPELINE_NAME, TABLE_NAME,
    REQUIRED_FIELDS, VALID_PAY_CODES, MAX_HOURS_PER_SHIFT
)

load_dotenv()


# --- LLM setup ---
# Using Haiku for development — fast and cheap.
# Swap to "claude-sonnet-4-6" for the final portfolio demo.
llm = ChatAnthropic(model="claude-haiku-4-5-20251001")


# --- State ---
class ETLState(TypedDict):
    pipeline_name: str
    table_name: str
    records: List[dict]
    anomalies: List[dict]
    severity: str
    root_cause: str
    suggested_fix: str
    incident_report: str
    status: str


# --- Nodes (same as 01_basics.py) ---

def ingest(state: ETLState) -> dict:
    print(f"\n[ingest] Pipeline: {state['pipeline_name']} | Table: {state['table_name']}")
    print(f"[ingest] Received {len(state['records'])} records")
    return {"status": "ingested"}


def validate_schema(state: ETLState) -> dict:
    anomalies = list(state["anomalies"])
    for record in state["records"]:
        for field in REQUIRED_FIELDS:
            if record.get(field) is None:
                anomalies.append({
                    "type": "null_field",
                    "record": record,
                    "detail": f"Required field '{field}' is null"
                })
    print(f"[validate_schema] Found {len(anomalies)} null/missing field issues")
    return {"anomalies": anomalies, "status": "schema_validated"}


def detect_anomalies(state: ETLState) -> dict:
    anomalies = list(state["anomalies"])
    seen = set()

    for record in state["records"]:
        key = (record.get("employee_id"), record.get("shift_date"), record.get("pay_code"))

        if key in seen:
            anomalies.append({
                "type": "duplicate",
                "record": record,
                "detail": f"Duplicate record for employee {record.get('employee_id')} on {record.get('shift_date')}"
            })
        seen.add(key)

        hours = record.get("hours_worked", 0)
        if hours > MAX_HOURS_PER_SHIFT:
            anomalies.append({
                "type": "outlier",
                "record": record,
                "detail": f"hours_worked={hours} exceeds maximum of {MAX_HOURS_PER_SHIFT}"
            })

        pay_code = record.get("pay_code")
        if pay_code and pay_code not in VALID_PAY_CODES:
            anomalies.append({
                "type": "invalid_reference",
                "record": record,
                "detail": f"pay_code '{pay_code}' not in valid pay code list"
            })

    print(f"[detect_anomalies] Total anomalies: {len(anomalies)}")
    for a in anomalies:
        print(f"  - [{a['type']}] {a['detail']}")
    return {"anomalies": anomalies, "status": "anomalies_detected"}


def classify_severity(state: ETLState) -> dict:
    count = len(state["anomalies"])
    types = {a["type"] for a in state["anomalies"]}

    if "outlier" in types and count >= 3:
        severity = "critical"
    elif count >= 3 or "invalid_reference" in types:
        severity = "high"
    elif count >= 1:
        severity = "medium"
    else:
        severity = "low"

    print(f"[classify_severity] {count} anomalies -> severity: {severity.upper()}")
    return {"severity": severity, "status": "classified"}


# --- New node: Claude API call ---
# This is the only new thing in this file.
# Claude reads the anomalies, reasons about them, returns analysis.

def analyze_root_cause(state: ETLState) -> dict:
    anomaly_lines = "\n".join([
        f"  - [{a['type']}] {a['detail']}"
        for a in state["anomalies"]
    ])

    prompt = f"""You are a senior data engineer analyzing ETL pipeline failures in a healthcare workforce management system.

Pipeline: {state['pipeline_name']}
Table: {state['table_name']}
Severity: {state['severity'].upper()}

Anomalies detected:
{anomaly_lines}

Provide a concise analysis in exactly this format:

ROOT CAUSE:
[2-3 sentences on what most likely caused these anomalies]

SUGGESTED FIX:
[2-3 sentences on what the engineering team should do to resolve and prevent this]"""

    print("\n[analyze_root_cause] Calling Claude API...")
    response = llm.invoke([HumanMessage(content=prompt)])

    content = response.content
    print(f"\n[analyze_root_cause] Claude's analysis:\n{content}")

    # Split root cause and suggested fix from Claude's response
    root_cause = ""
    suggested_fix = ""

    if "ROOT CAUSE:" in content and "SUGGESTED FIX:" in content:
        parts = content.split("SUGGESTED FIX:")
        root_cause = parts[0].replace("ROOT CAUSE:", "").strip()
        suggested_fix = parts[1].strip()

    return {
        "root_cause": root_cause,
        "suggested_fix": suggested_fix,
        "status": "analyzed"
    }


# --- Severity handlers ---

def handle_low(state: ETLState) -> dict:
    report = f"LOW SEVERITY\nRoot cause: {state['root_cause']}\nAction: Logged to monitoring."
    print(f"\n[handle_low] {report}")
    return {"incident_report": report, "status": "complete"}


def handle_medium(state: ETLState) -> dict:
    report = f"MEDIUM SEVERITY\nRoot cause: {state['root_cause']}\nFix: {state['suggested_fix']}\nAction: Slack alert sent to #data-ops."
    print(f"\n[handle_medium] {report}")
    return {"incident_report": report, "status": "complete"}


def handle_high(state: ETLState) -> dict:
    report = f"HIGH SEVERITY\nRoot cause: {state['root_cause']}\nFix: {state['suggested_fix']}\nAction: On-call engineer paged. Pipeline paused."
    print(f"\n[handle_high] {report}")
    return {"incident_report": report, "status": "complete"}


def handle_critical(state: ETLState) -> dict:
    report = f"CRITICAL SEVERITY\nRoot cause: {state['root_cause']}\nFix: {state['suggested_fix']}\nAction: Pipeline HALTED. Incident ticket created."
    print(f"\n[handle_critical] {report}")
    return {"incident_report": report, "status": "halted"}


def route_by_severity(state: ETLState) -> str:
    return f"handle_{state['severity']}"


# --- Build the graph ---
graph = StateGraph(ETLState)

graph.add_node("ingest", ingest)
graph.add_node("validate_schema", validate_schema)
graph.add_node("detect_anomalies", detect_anomalies)
graph.add_node("classify_severity", classify_severity)
graph.add_node("analyze_root_cause", analyze_root_cause)
graph.add_node("handle_low", handle_low)
graph.add_node("handle_medium", handle_medium)
graph.add_node("handle_high", handle_high)
graph.add_node("handle_critical", handle_critical)

graph.set_entry_point("ingest")
graph.add_edge("ingest", "validate_schema")
graph.add_edge("validate_schema", "detect_anomalies")
graph.add_edge("detect_anomalies", "classify_severity")
graph.add_edge("classify_severity", "analyze_root_cause")
graph.add_conditional_edges("analyze_root_cause", route_by_severity)
graph.add_edge("handle_low", END)
graph.add_edge("handle_medium", END)
graph.add_edge("handle_high", END)
graph.add_edge("handle_critical", END)

app = graph.compile()


# --- Run it ---
print("=" * 55)
print("ETL Anomaly Detection Agent — Claude API")
print("=" * 55)

final_state = app.invoke({
    "pipeline_name": PIPELINE_NAME,
    "table_name": TABLE_NAME,
    "records": DIRTY_BATCH,
    "anomalies": [],
    "severity": "",
    "root_cause": "",
    "suggested_fix": "",
    "incident_report": "",
    "status": ""
})

print("\n" + "=" * 55)
print("FINAL INCIDENT REPORT")
print("=" * 55)
print(final_state["incident_report"])
