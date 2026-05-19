"""
01_basics.py — LangGraph skeleton for the ETL Anomaly Detection Agent.

No AI in this file. Pure graph mechanics:
  - State: the shared data object flowing through the graph
  - Nodes: functions that each do one job
  - Edges: connections between nodes
  - Conditional edge: the graph picks the next node based on state values

Run this to understand the structure before Claude enters in 02_tools.py.
"""

from typing import TypedDict, List
from langgraph.graph import StateGraph, END
from data.mock_data import DIRTY_BATCH, PIPELINE_NAME, TABLE_NAME


# --- State ---
# Everything the graph knows at any point in time.
# Nodes read from this, return only the fields they changed.
class ETLState(TypedDict):
    pipeline_name: str
    table_name: str
    records: List[dict]
    anomalies: List[dict]       # each anomaly: {type, record, detail}
    severity: str               # "low" | "medium" | "high" | "critical"
    root_cause: str
    suggested_fix: str
    incident_report: str
    status: str


# --- Nodes ---

def ingest(state: ETLState) -> dict:
    print(f"\n[ingest] Pipeline: {state['pipeline_name']} | Table: {state['table_name']}")
    print(f"[ingest] Received {len(state['records'])} records")
    return {"status": "ingested"}


def validate_schema(state: ETLState) -> dict:
    from data.mock_data import REQUIRED_FIELDS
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
    from data.mock_data import VALID_PAY_CODES, MAX_HOURS_PER_SHIFT
    anomalies = list(state["anomalies"])
    seen = set()

    for record in state["records"]:
        key = (record.get("employee_id"), record.get("shift_date"), record.get("pay_code"))

        # Duplicate detection
        if key in seen:
            anomalies.append({
                "type": "duplicate",
                "record": record,
                "detail": f"Duplicate record for employee {record.get('employee_id')} on {record.get('shift_date')}"
            })
        seen.add(key)

        # Statistical outlier
        hours = record.get("hours_worked", 0)
        if hours > MAX_HOURS_PER_SHIFT:
            anomalies.append({
                "type": "outlier",
                "record": record,
                "detail": f"hours_worked={hours} exceeds maximum of {MAX_HOURS_PER_SHIFT}"
            })

        # Referential integrity
        pay_code = record.get("pay_code")
        if pay_code and pay_code not in VALID_PAY_CODES:
            anomalies.append({
                "type": "invalid_reference",
                "record": record,
                "detail": f"pay_code '{pay_code}' not in valid pay code list"
            })

    print(f"[detect_anomalies] Total anomalies found: {len(anomalies)}")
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


# --- Severity route handlers ---
# In 04_agent.py these will trigger different alert actions.
# For now they just print what would happen.

def handle_low(state: ETLState) -> dict:
    print("[handle_low] Logging anomaly to monitoring dashboard. No alert needed.")
    return {"incident_report": "Logged to monitoring. Low severity.", "status": "complete"}


def handle_medium(state: ETLState) -> dict:
    print("[handle_medium] Would send Slack notification to data team.")
    return {"incident_report": "Slack alert sent to #data-ops.", "status": "complete"}


def handle_high(state: ETLState) -> dict:
    print("[handle_high] Would page on-call data engineer.")
    return {"incident_report": "On-call engineer paged. Pipeline paused.", "status": "complete"}


def handle_critical(state: ETLState) -> dict:
    print("[handle_critical] HALTING PIPELINE. Would trigger incident ticket.")
    return {"incident_report": "Pipeline halted. Incident ticket created.", "status": "halted"}


# --- Conditional edge ---
# After classify_severity, the graph reads state["severity"] to pick the next node.
def route_by_severity(state: ETLState) -> str:
    return f"handle_{state['severity']}"


# --- Build the graph ---
graph = StateGraph(ETLState)

graph.add_node("ingest", ingest)
graph.add_node("validate_schema", validate_schema)
graph.add_node("detect_anomalies", detect_anomalies)
graph.add_node("classify_severity", classify_severity)
graph.add_node("handle_low", handle_low)
graph.add_node("handle_medium", handle_medium)
graph.add_node("handle_high", handle_high)
graph.add_node("handle_critical", handle_critical)

graph.set_entry_point("ingest")
graph.add_edge("ingest", "validate_schema")
graph.add_edge("validate_schema", "detect_anomalies")
graph.add_edge("detect_anomalies", "classify_severity")

# Conditional edge: route_by_severity returns the name of the next node
graph.add_conditional_edges("classify_severity", route_by_severity)

graph.add_edge("handle_low", END)
graph.add_edge("handle_medium", END)
graph.add_edge("handle_high", END)
graph.add_edge("handle_critical", END)

app = graph.compile()


# --- Run it ---
print("=" * 55)
print("ETL Anomaly Detection Agent — Basics (no AI)")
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

print(f"\nFinal status : {final_state['status']}")
print(f"Severity     : {final_state['severity']}")
print(f"Anomalies    : {len(final_state['anomalies'])}")
print(f"Report       : {final_state['incident_report']}")
