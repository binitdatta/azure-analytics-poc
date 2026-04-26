# Azure Analytics POC — Procurement AI Chatbot

A fully working proof of concept that demonstrates how to build an
enterprise-grade analytics pipeline on Azure and expose it through an
AI-powered conversational chatbot.

The user types a procurement question in plain English. The chatbot
translates it into SQL, executes it against pre-computed Gold Delta tables
stored in Azure Data Lake Gen2, and narrates the answer back in plain English.
No SQL knowledge required.

---

## What this POC demonstrates

- Generating realistic enterprise procurement seed data with Python
- Landing raw CSV files into Azure Data Lake Storage Gen2 using Azure CLI
- Building a Bronze / Silver / Gold medallion architecture using Azure
  Databricks and Apache Spark
- Querying Gold Delta tables using DuckDB directly from ADLS Gen2 —
  no Databricks compute required for the chatbot
- Serving natural language analytics through a Flask chatbot powered
  by Anthropic Claude

---

## Repository structure

```
azure-analytics-poc/
│
├── synthetic-procurement-data-small/     ← generated locally — not in git
│   ├── raw/procurement/
│   │   ├── invoices/
│   │   ├── po_lines/
│   │   ├── purchase_orders/
│   │   ├── quality_events/
│   │   └── receipts/
│   ├── reference/
│   └── documentation/
│
├── azure_procurement_synthetic_data_generator.py
├── main.py
├── requirements.txt
├── .env.example
├── .gitignore
│
├── 01_PROJECT_OVERVIEW_PUBLIC.md        ← this file
├── 02_SEED_DATA_GENERATOR_PUBLIC.md     ← how to generate synthetic data
├── 03_SEED_DATA_TECHNICAL_PUBLIC.md     ← internal workings of the generator
├── 04_AZURE_CLI_ADLS_SETUP_PUBLIC.md    ← Azure CLI setup and data upload
├── 05_DATABRICKS_INFRA_PUBLIC.md        ← Databricks workspace and permissions
├── 06_DATABRICKS_NOTEBOOKS_PUBLIC.md    ← Bronze / Silver / Gold notebooks
└── 07_COST_MANAGEMENT_PUBLIC.md         ← cost control and demo sustainability
```

> **Note:** Files without `_PUBLIC` suffix are gitignored. They are your
> private working copies containing real Azure resource names and IDs.
> Never commit them.

---

## End-to-end architecture

```
Python script
  generates synthetic procurement CSVs
          │
          │  az storage blob upload-batch
          ▼
ADLS Gen2  raw/
  containers: raw / bronze / silver / gold
          │
          │  Azure Databricks — poc-cluster
          │  Notebook 01_bronze_ingest
          ▼
ADLS Gen2  bronze/   (Delta tables — raw ingested, audit columns added)
          │
          │  Notebook 02_silver_clean
          ▼
ADLS Gen2  silver/   (Delta tables — cleaned, deduplicated, validated)
          │
          │  Notebook 03_gold_aggregates
          ▼
ADLS Gen2  gold/     (Delta fact tables — KPI aggregates)
          │
          │  DuckDB reads Delta files directly from ADLS Gen2
          │  No Databricks compute required at query time
          ▼
NexusQuery Flask app  (gunicorn)
          │
          │  Anthropic Claude — NL → SQL → narration
          ▼
User gets plain English answer in the browser
```

---

## The six Gold fact tables

| Table | Description |
|-------|-------------|
| `fact_spend_by_supplier` | Monthly spend per supplier with tier and region |
| `fact_spend_by_category` | Monthly spend per category with parent and spend band |
| `fact_otd_by_supplier` | On-time delivery percentage per supplier per month |
| `fact_invoice_match` | Invoice match rate and variance per supplier per month |
| `fact_budget_variance` | Budget vs actual spend by plant and category per month |
| `fact_defect_rate` | Defect rate and defect quantity per supplier per month |

Data range: January 2024 through June 2024

---

## Technology stack

| Layer | Technology |
|-------|-----------|
| Seed data generation | Python 3.12, pandas |
| Cloud storage | Azure Data Lake Storage Gen2 (ADLS Gen2) |
| Data ingestion CLI | Azure CLI 2.83.0 |
| Data pipeline | Azure Databricks Premium, Apache Spark 3.5, Delta Lake |
| Query engine (chatbot) | DuckDB with delta and azure extensions |
| AI / LLM | Anthropic Claude (claude-sonnet-4) |
| Web framework | Python Flask 3.1, gunicorn |
| Frontend | Bootstrap 5 dark theme, Jinja2 |

---

## Azure resources you will create

| Resource | Suggested name | Purpose |
|----------|---------------|---------|
| Resource group | `rg-analytics-poc` | Container for all resources |
| Storage account (ADLS Gen2) | `adlsyournamepoc` | All data storage |
| Containers | raw, bronze, silver, gold | Medallion architecture zones |
| Databricks workspace | `dbw-analytics-poc` | Pipeline notebooks |
| Databricks cluster | `poc-cluster` | Spark compute for notebooks |

---

## Prerequisites

- Azure subscription with Owner or Contributor role
- Azure CLI installed (`brew install azure-cli` on macOS)
- Python 3.12
- Anthropic API key (https://console.anthropic.com)

---

## How to use this repository

Follow the numbered `_PUBLIC` READMEs in order. Each one picks up
exactly where the previous one left off.

| Step | README | What you do |
|------|--------|------------|
| 1 | `02_SEED_DATA_GENERATOR_PUBLIC.md` | Generate synthetic procurement CSVs |
| 2 | `04_AZURE_CLI_ADLS_SETUP_PUBLIC.md` | Create Azure resources and upload data |
| 3 | `05_DATABRICKS_INFRA_PUBLIC.md` | Create Databricks workspace and cluster |
| 4 | `06_DATABRICKS_NOTEBOOKS_PUBLIC.md` | Run Bronze/Silver/Gold pipeline |
| 5 | Run chatbot (below) | Start NexusQuery Flask app |
| 6 | `07_COST_MANAGEMENT_PUBLIC.md` | Manage costs and demo lifecycle |

### Run the chatbot

```bash
cd nexusquery
cp .env.example .env
# Edit .env — fill in your values (see .env.example for all keys)
source .venv/bin/activate
pip install -r requirements.txt
gunicorn -c gunicorn.conf.py "main:app"
```

Open `http://localhost:8098` in your browser.

---

## Key design decisions

**DuckDB instead of Databricks for chatbot queries**
The chatbot reads Gold Delta tables directly from ADLS Gen2 using DuckDB
running inside the Flask process. This eliminates the Databricks compute
dependency for query serving. The chatbot costs nothing to run beyond
ADLS Gen2 storage (~$0.05/month) and Anthropic API calls.

**Databricks only for the pipeline**
The Bronze/Silver/Gold notebooks run on `poc-cluster` only when new data
needs to be processed. The cluster is terminated immediately after each
notebook run.

**`abfss://` protocol throughout all notebooks**
Azure Databricks Premium with Unity Catalog blocks the legacy `dbfs:/`
root. All notebook paths use
`abfss://container@account.dfs.core.windows.net`.

**Both blob and DFS endpoints configured in Spark**
Reading CSVs uses `wasbs://` (blob endpoint). Writing Delta uses
`abfss://` (DFS endpoint). Both must be configured in every notebook
Cell 1 or one of the two operations will fail silently.

---

## Monthly cost when managed correctly

| Scenario | Monthly cost |
|----------|-------------|
| Storage only — nothing running | ~$0.06 |
| Two demos + one pipeline refresh per month | ~$1.06 |
| Left running continuously | ~$220 |

See `07_COST_MANAGEMENT_PUBLIC.md` for the full breakdown.