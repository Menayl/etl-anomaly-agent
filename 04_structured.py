"""
04_structured.py — Adds Pydantic structured output to the ETL graph.

New concept: instead of Claude returning freeform text that we split with
string parsing, we define a Pydantic model. Claude returns a JSON object
guaranteed to match that schema. No parsing, no brittle string splitting.

structured_llm = llm.with_structured_output(IncidentReport)
report = structured_llm.invoke(prompt)
print(report.root_cause)       # direct field access — always works
print(report.prevention_steps) # a real Python list, not text

This is the production pattern. Every real LLM system that needs reliable
output uses structured output + Pydantic.
"""

import os
import sys
from typing import TypedDict, List
from dotenv import load_dotenv
from pydantic import BaseModel, Field
import chromadb
from langchain_anthropic import ChatAnthropic
from langchain_core.messages import HumanMessage
from langgraph.graph import StateGraph, END
from data.mock_data import (
    DIRTY_BATCH, PIPELINE_NAME, TABLE_NAME,
    REQUIRED_FIELDS, VALID_PAY_CODES, MAX_HOURS_PER_SHIFT
)

sys.stdout.reconfigure(encoding='utf-8')
load_dotenv()

llm = ChatAnthropic(model="claude-haiku-4-5-20251001")


# --- Pydantic model ---
# This defines the exact shape of Claude's output.
# Every field is guaranteed to exist. Types are validated automatically.
class IncidentReport(BaseModel):
    root_cause: str = Field(
        description="What caused these anomalies — 2-3 sentences, specific to this pipeline"
    )
    suggested_fix: str = Field(
        description="What the engineering team should do to resolve this immediately"
    )
    severity_justification: str = Field(
        description="Why this severity level was assigned based on the anomaly types and count"
    )
    affected_systems: List[str] = Field(
        description="List of systems affected e.g. ['Meditech', 'UKG', 'wfm_employee_shift_records']"
    )
    immediate_action: str = Field(
        description="The single most important thing to do right now — one sentence"
    )
    prevention_steps: List[str] = Field(
        description="3 to 5 concrete steps to prevent this from happening again"
    )
    estimated_impact: str = Field(
        description="Business impact if not resolved — payroll risk, compliance risk, etc."
    )


# Bind structured output to the LLM.
# Claude will now return JSON matching IncidentReport instead of freeform text.
structured_llm = llm.with_structured_output(IncidentReport)


# --- ChromaDB setup ---
chroma_client = chromadb.Client()
collection = chroma_client.get_or_create_collection(name="etl_knowledge_base")


def build_knowledge_base():
    kb_path = os.path.join(os.path.dirname(__file__), "knowledge_base", "etl_issues.txt")
    with open(kb_path, "r") as f:
        content = f.read()
    chunks = [c.strip() for c in content.split("\n\n") if c.strip()]
    collection.add(
        documents=chunks,
        ids=[f"issue_{i}" for i in range(len(chunks))]
    )
    print(f"[setup] Loaded {len(chunks)} knowledge base documents into ChromaDB")


build_knowledge_base()


# --- State ---
# incident_report is now an IncidentReport object, not a plain string
class ETLState(TypedDict):
    pipeline_name: str
    table_name: str
    records: List[dict]
    anomalies: List[dict]
    severity: str
    retrieved_context: str
    incident_report: object     # IncidentReport Pydantic object
    status: str


# --- Nodes (unchanged) ---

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


def retrieve_knowledge(state: ETLState) -> dict:
    query = " ".join([a["detail"] for a in state["anomalies"]])
    results = collection.query(query_texts=[query], n_results=3)
    retrieved_docs = results["documents"][0]
    retrieved_context = "\n\n---\n\n".join(retrieved_docs)

    print(f"\n[retrieve_knowledge] Retrieved {len(retrieved_docs)} relevant historical incidents:")
    for i, doc in enumerate(retrieved_docs):
        print(f"  {i+1}. {doc.split(chr(10))[0]}")

    return {"retrieved_context": retrieved_context, "status": "context_retrieved"}


# --- analyze_root_cause: now uses structured_llm ---
# No more string splitting. Claude returns an IncidentReport object directly.

def analyze_root_cause(state: ETLState) -> dict:
    anomaly_lines = "\n".join([
        f"  - [{a['type']}] {a['detail']}"
        for a in state["anomalies"]
    ])

    prompt = f"""You are a senior data engineer analyzing ETL pipeline failures in a healthcare workforce management system.

Pipeline: {state['pipeline_name']}
Table: {state['table_name']}
Severity: {state['severity'].upper()}
Anomaly count: {len(state['anomalies'])}

Current anomalies:
{anomaly_lines}

Relevant historical incidents:
{state['retrieved_context']}

Analyze the anomalies using the historical context. Be specific — name actual systems, tables, and pipeline stages."""

    print("\n[analyze_root_cause] Calling Claude API with structured output...")
    report: IncidentReport = structured_llm.invoke([HumanMessage(content=prompt)])

    print(f"\n[analyze_root_cause] Structured report received:")
    print(f"  Root cause     : {report.root_cause[:80]}...")
    print(f"  Immediate action: {report.immediate_action}")
    print(f"  Affected systems: {report.affected_systems}")
    print(f"  Prevention steps: {len(report.prevention_steps)} steps")

    return {"incident_report": report, "status": "analyzed"}


# --- Severity handlers: read from the Pydantic object ---

def handle_low(state: ETLState) -> dict:
    r = state["incident_report"]
    print(f"\n[handle_low] Logging to monitoring. Impact: {r.estimated_impact}")
    return {"status": "complete"}


def handle_medium(state: ETLState) -> dict:
    r = state["incident_report"]
    print(f"\n[handle_medium] Slack alert sent. Action: {r.immediate_action}")
    return {"status": "complete"}


def handle_high(state: ETLState) -> dict:
    r = state["incident_report"]
    print(f"\n[handle_high] On-call paged. Action: {r.immediate_action}")
    return {"status": "complete"}


def handle_critical(state: ETLState) -> dict:
    r = state["incident_report"]
    print(f"\n[handle_critical] PIPELINE HALTED.")
    print(f"  Immediate action : {r.immediate_action}")
    print(f"  Estimated impact : {r.estimated_impact}")
    print(f"  Affected systems : {', '.join(r.affected_systems)}")
    return {"status": "halted"}


def route_by_severity(state: ETLState) -> str:
    return f"handle_{state['severity']}"


# --- Build the graph ---
graph = StateGraph(ETLState)

graph.add_node("ingest", ingest)
graph.add_node("validate_schema", validate_schema)
graph.add_node("detect_anomalies", detect_anomalies)
graph.add_node("classify_severity", classify_severity)
graph.add_node("retrieve_knowledge", retrieve_knowledge)
graph.add_node("analyze_root_cause", analyze_root_cause)
graph.add_node("handle_low", handle_low)
graph.add_node("handle_medium", handle_medium)
graph.add_node("handle_high", handle_high)
graph.add_node("handle_critical", handle_critical)

graph.set_entry_point("ingest")
graph.add_edge("ingest", "validate_schema")
graph.add_edge("validate_schema", "detect_anomalies")
graph.add_edge("detect_anomalies", "classify_severity")
graph.add_edge("classify_severity", "retrieve_knowledge")
graph.add_edge("retrieve_knowledge", "analyze_root_cause")
graph.add_conditional_edges("analyze_root_cause", route_by_severity)
graph.add_edge("handle_low", END)
graph.add_edge("handle_medium", END)
graph.add_edge("handle_high", END)
graph.add_edge("handle_critical", END)

app = graph.compile()


# --- Run it ---
print("=" * 55)
print("ETL Anomaly Detection Agent — Pydantic Structured Output")
print("=" * 55)

final_state = app.invoke({
    "pipeline_name": PIPELINE_NAME,
    "table_name": TABLE_NAME,
    "records": DIRTY_BATCH,
    "anomalies": [],
    "severity": "",
    "retrieved_context": "",
    "incident_report": None,
    "status": ""
})

# Print the full structured report — every field is a guaranteed Python object
report: IncidentReport = final_state["incident_report"]

print("\n" + "=" * 55)
print("FINAL STRUCTURED INCIDENT REPORT")
print("=" * 55)
print(f"\nSEVERITY          : {final_state['severity'].upper()}")
print(f"\nROOT CAUSE        :\n{report.root_cause}")
print(f"\nSEVERITY WHY      :\n{report.severity_justification}")
print(f"\nIMMEDIATE ACTION  :\n{report.immediate_action}")
print(f"\nAFFECTED SYSTEMS  :\n{chr(10).join(f'  - {s}' for s in report.affected_systems)}")
print(f"\nSUGGESTED FIX     :\n{report.suggested_fix}")
print(f"\nPREVENTION STEPS  :")
for i, step in enumerate(report.prevention_steps, 1):
    print(f"  {i}. {step}")
print(f"\nESTIMATED IMPACT  :\n{report.estimated_impact}")
