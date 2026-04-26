# Azure Analytics POC — Procurement AI Chatbot

> **Ask procurement questions in plain English. Get SQL-powered answers.**

A fully working end-to-end proof of concept built on Azure that demonstrates
how to build an enterprise analytics pipeline and expose it through an
AI-powered conversational chatbot — with zero SQL knowledge required from
the end user.

---

## What it does

The user types a question like *"Which supplier had the worst on-time delivery
in March 2024?"* The chatbot:

1. Sends the question to **Anthropic Claude** which generates a precise SQL query
2. Executes the SQL against **Gold Delta tables** in **Azure Data Lake Gen2**
   using **DuckDB** — no Databricks compute required at query time
3. Sends the results back to Claude which narrates the answer in plain English
4. Displays the narrated answer in the browser in under 10 seconds

---

## Live architecture

```
Python script
  generates synthetic procurement CSVs
          │
          │  az storage blob upload-batch
          ▼
ADLS Gen2  raw/
          │
          │  Azure Databricks — Spark notebooks
          ▼
ADLS Gen2  bronze/  →  silver/  →  gold/
                (Delta Lake medallion architecture)
          │
          │  DuckDB reads Gold Delta files directly
          │  No Databricks compute at query time
          ▼
NexusQuery — Flask + Bootstrap 5 dark
          │
          │  Anthropic Claude
          │  Natural language → SQL → narration
          ▼
        Browser
```

---

## Technology stack

| Layer | Technology |
|-------|-----------|
| Seed data | Python 3.12, pandas |
| Cloud storage | Azure Data Lake Storage Gen2 |
| Data ingestion | Azure CLI |
| Data pipeline | Azure Databricks Premium, Spark 3.5, Delta Lake |
| Query engine | DuckDB (delta + azure extensions) |
| AI / LLM | Anthropic Claude (claude-sonnet-4) |
| Web framework | Python Flask 3.1, gunicorn |
| Frontend | Bootstrap 5 dark theme, Jinja2 |

---

## The six Gold KPI tables

Pre-computed by the Databricks pipeline. Queried by the chatbot via DuckDB.

| Table | KPI |
|-------|-----|
| `fact_spend_by_supplier` | Monthly spend per supplier |
| `fact_spend_by_category` | Monthly spend per category |
| `fact_otd_by_supplier` | On-time delivery % per supplier |
| `fact_invoice_match` | Invoice match rate per supplier |
| `fact_budget_variance` | Budget vs actual by plant and category |
| `fact_defect_rate` | Defect rate per supplier |

---

## Getting started

Follow the numbered guides in order. Each one picks up exactly where
the previous left off.

### Step 1 — Understand and generate the seed data

→ **[02_SEED_DATA_GENERATOR_PUBLIC.md](02_SEED_DATA_GENERATOR_PUBLIC.md)**

Explains what synthetic procurement data the Python script generates and
how to run it. Produces 6 months of realistic purchase orders, invoices,
receipts, quality events, and reference master data.

→ **[03_SEED_DATA_TECHNICAL_PUBLIC.md](03_SEED_DATA_TECHNICAL_PUBLIC.md)**

Deep technical walkthrough of how the generator works internally —
the full call chain from `main()` through every helper function.

### Step 2 — Set up Azure and upload data

→ **[04_AZURE_CLI_ADLS_SETUP_PUBLIC.md](04_AZURE_CLI_ADLS_SETUP_PUBLIC.md)**

Every Azure CLI command to go from a fresh subscription to a fully loaded
ADLS Gen2 data lake. Covers login, provider registration, storage account
creation with hierarchical namespace, container creation, and all file
uploads using `az storage blob upload-batch`.

### Step 3 — Set up Azure Databricks

→ **[05_DATABRICKS_INFRASTRUCTURE_PUBLIC.md](05_DATABRICKS_INFRASTRUCTURE_PUBLIC.md)**

Creates the Databricks Premium workspace, assigns Storage Blob Data
Contributor to the managed identity, creates the compute cluster, configures
the Serverless SQL Warehouse, generates a Personal Access Token, and fixes
the macOS SSL certificate issue.

### Step 4 — Run the Bronze / Silver / Gold pipeline

→ **[06_DATABRICKS_NOTEBOOKS_PUBLIC.md](06_DATABRICKS_NOTEBOOKS_PUBLIC.md)**

Complete verified notebook code for all three pipeline layers with zero bugs.
Includes the critical Unity Catalog rules that must be followed —
`abfss://` paths, no `input_file_name()`, ambiguous column alias patterns,
and `spark_sum` import — learned from debugging the actual pipeline.

### Step 5 — Run the chatbot

```bash
cd nexusquery
cp .env.example .env
# Edit .env — fill in your values
source .venv/bin/activate
pip install -r requirements.txt
gunicorn -c gunicorn.conf.py "main:app"
```

Open `http://localhost:8098` — landing page with architecture overview.
Open `http://localhost:8098/chatbot` — the chat interface.

### Step 6 — Manage costs and run demos

→ **[07_COST_MANAGEMENT_PUBLIC.md](07_COST_MANAGEMENT_PUBLIC.md)**

What to terminate after each session, what to keep long-term, a 10-minute
demo startup sequence, and a monthly cost forecast. The chatbot costs
approximately **$1/month** when managed correctly.

---

## Key design decisions

**DuckDB replaces Databricks at query time**
The chatbot reads Gold Delta files directly from ADLS Gen2 using DuckDB
running inside the Flask process. No Databricks cluster or SQL Warehouse
is required to serve chat queries. This eliminates cold-start latency,
connection timeouts, and per-DBU charges at demo time.

**Databricks only for the pipeline**
`poc-cluster` runs only when Bronze/Silver/Gold notebooks need to process
new data. It is terminated immediately after each run.

**`abfss://` throughout all notebooks**
Databricks Premium with Unity Catalog blocks the legacy `dbfs:/` root.
All paths use `abfss://container@account.dfs.core.windows.net`.

**Both blob and DFS endpoints in every Cell 1**
CSV reads use `wasbs://` (blob endpoint). Delta writes use `abfss://`
(DFS endpoint). Both must be configured or one silently fails.

---

## Monthly cost when managed correctly

| Scenario | Monthly cost |
|----------|-------------|
| Storage only — nothing running | ~$0.06 |
| Two demos + one pipeline refresh | ~$1.06 |
| Left running continuously | ~$220 |

---

## Repository notes

Files ending in `_PUBLIC` contain generic instructions with `<YOUR_...>`
placeholders. The corresponding private files (without `_PUBLIC`) contain
real Azure resource names and IDs and are excluded via `.gitignore`.

Never commit files containing real subscription IDs, tenant IDs, storage
keys, workspace URLs, principal IDs, or access tokens.