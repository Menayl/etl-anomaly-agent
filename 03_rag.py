"""
03_rag.py — Adds RAG (Retrieval-Augmented Generation) to the ETL graph.

New concepts:
  - Embedding: converting text into vectors (numbers) that capture meaning
  - ChromaDB: vector database that stores those numbers and searches by similarity
  - Retrieval: given a query, find the most similar stored documents
  - Augmented prompt: Claude now sees current anomalies + retrieved historical context

New node: retrieve_knowledge
  Sits between classify_severity and analyze_root_cause.
  Queries ChromaDB with the anomaly descriptions.
  Returns the 3 most relevant historical incident records.
  Claude uses those to write a richer, more specific analysis.

Graph:
  ingest -> validate_schema -> detect_anomalies -> classify_severity
         -> retrieve_knowledge (ChromaDB) -> analyze_root_cause (Claude + context)
         -> route_by_severity -> handle_[severity]
"""

import os
import sys
from typing import TypedDict, List
from dotenv import load_dotenv

sys.stdout.reconfigure(encoding='utf-8')
import chromadb
from langchain_anthropic import ChatAnthropic
from langchain_core.messages import HumanMessage
from langgraph.graph import StateGraph, END
from data.mock_data import (
    DIRTY_BATCH, PIPELINE_NAME, TABLE_NAME,
    REQUIRED_FIELDS, VALID_PAY_CODES, MAX_HOURS_PER_SHIFT
)

load_dotenv()

llm = ChatAnthropic(model="claude-haiku-4-5-20251001")


# --- ChromaDB setup ---
# Using an in-memory client so nothing is written to disk.
# In production you would use: chromadb.PersistentClient(path="./chroma_db")
chroma_client = chromadb.Client()
collection = chroma_client.get_or_create_collection(name="etl_knowledge_base")


def build_knowledge_base():
    """
    One-time setup: read etl_issues.txt, split into individual issue blocks,
    and load them into ChromaDB. ChromaDB embeds each chunk automatically.
    """
    kb_path = os.path.join(os.path.dirname(__file__), "knowledge_base", "etl_issues.txt")
    with open(kb_path, "r") as f:
        content = f.read()

    # Each issue is separated by a blank line — split on double newline
    chunks = [c.strip() for c in content.split("\n\n") if c.strip()]

    collection.add(
        documents=chunks,
        ids=[f"issue_{i}" for i in range(len(chunks))]
    )
    print(f"[setup] Loaded {len(chunks)} knowledge base documents into ChromaDB")


# Load the knowledge base before the graph runs
build_knowledge_base()


# --- State ---
# Added: retrieved_context — the docs ChromaDB returns for this anomaly batch
class ETLState(TypedDict):
    pipeline_name: str
    table_name: str
    records: List[dict]
    anomalies: List[dict]
    severity: str
    retrieved_context: str      # NEW: historical context from ChromaDB
    root_cause: str
    suggested_fix: str
    incident_report: str
    status: str


# --- Nodes (unchanged from 02_claude.py) ---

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


# --- New node: RAG retrieval ---

def retrieve_knowledge(state: ETLState) -> dict:
    """
    Build a query from the detected anomalies, search ChromaDB,
    return the 3 most relevant historical incident records.
    ChromaDB converts the query to a vector and finds nearest neighbours.
    """
    query = " ".join([a["detail"] for a in state["anomalies"]])

    results = collection.query(
        query_texts=[query],
        n_results=3
    )

    retrieved_docs = results["documents"][0]
    retrieved_context = "\n\n---\n\n".join(retrieved_docs)

    print(f"\n[retrieve_knowledge] Retrieved {len(retrieved_docs)} relevant historical incidents:")
    for i, doc in enumerate(retrieved_docs):
        first_line = doc.split("\n")[0]
        print(f"  {i+1}. {first_line}")

    return {"retrieved_context": retrieved_context, "status": "context_retrieved"}


# --- analyze_root_cause: now uses retrieved context ---

def analyze_root_cause(state: ETLState) -> dict:
    anomaly_lines = "\n".join([
        f"  - [{a['type']}] {a['detail']}"
        for a in state["anomalies"]
    ])

    prompt = f"""You are a senior data engineer analyzing ETL pipeline failures in a healthcare workforce management system.

Pipeline: {state['pipeline_name']}
Table: {state['table_name']}
Severity: {state['severity'].upper()}

Current anomalies detected:
{anomaly_lines}

Relevant historical incidents from our knowledge base:
{state['retrieved_context']}

Using both the current anomalies and historical context above, provide:

ROOT CAUSE:
[2-3 sentences. Reference the historical incidents where relevant.]

SUGGESTED FIX:
[2-3 sentences. Be specific — name the exact checks, tables, or pipeline stages to fix.]"""

    print("\n[analyze_root_cause] Calling Claude API with RAG context...")
    response = llm.invoke([HumanMessage(content=prompt)])
    content = response.content
    print(f"\n[analyze_root_cause] Claude's analysis:\n{content}")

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
print("ETL Anomaly Detection Agent — RAG + Claude")
print("=" * 55)

final_state = app.invoke({
    "pipeline_name": PIPELINE_NAME,
    "table_name": TABLE_NAME,
    "records": DIRTY_BATCH,
    "anomalies": [],
    "severity": "",
    "retrieved_context": "",
    "root_cause": "",
    "suggested_fix": "",
    "incident_report": "",
    "status": ""
})

print("\n" + "=" * 55)
print("FINAL INCIDENT REPORT")
print("=" * 55)
print(final_state["incident_report"])
