# ETL Anomaly Detection Agent

A LangGraph agent that detects anomalies in ETL pipelines, retrieves historical context from a vector store, and generates structured incident reports.

Built from a real problem faced at Fraser Health — ETL pipelines that fail silently and produce bad data caught too late.

## What it does

1. Detects anomalies in shift and workforce data (missing records, duplicate entries, out-of-range values, timestamp gaps)
2. Retrieves similar historical incidents from a ChromaDB vector store using RAG
3. Generates a structured incident report with severity, root cause, and recommended action

## Architecture

```
detect_anomaly → retrieve_context (RAG) → generate_report
```

Built progressively across 4 scripts:

| File | What it covers |
|------|---------------|
| `01_basics.py` | Pure LangGraph: StateGraph, nodes, conditional edges — no AI |
| `02_claude.py` | Adds ChatAnthropic node, freeform text output |
| `03_rag.py` | Adds ChromaDB knowledge base + RAG retrieval |
| `04_structured.py` | Adds Pydantic structured output — production pattern |

## Stack

- **LangGraph** — agent state machine
- **LangChain** — ChatAnthropic, HumanMessage, document loaders
- **Claude API** — LLM
- **ChromaDB** — in-memory vector store for RAG
- **Pydantic** — structured incident report output
- **Python**

## Setup

```bash
pip install -r requirements.txt
cp .env.example .env
# Add your ANTHROPIC_API_KEY to .env
python 04_structured.py
```

## Key concepts demonstrated

- LangGraph `StateGraph`, `TypedDict` state, nodes, conditional edges
- RAG: chunk → embed → store → query → retrieve → inject into prompt
- `llm.with_structured_output()` — guaranteed JSON matching a Pydantic schema
- ChromaDB in-memory vector store
