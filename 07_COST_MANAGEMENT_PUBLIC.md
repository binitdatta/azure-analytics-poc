# Cost Management & Demo Sustainability Guide

---

## The cost reality

Only two things bill when idle:

| Resource | Always-on cost | Notes |
|----------|---------------|-------|
| ADLS Gen2 storage | ~$0.05/month | ~500MB of Delta files. Never delete. |
| Databricks workspace (no compute) | $0.00 | No charge when all compute stopped |

---

## Compute that bills per hour

| Resource | Rate | When needed |
|----------|------|------------|
| `poc-cluster` (Standard_DS3_v2) | ~$0.61/hour | Only for notebook runs |
| Serverless SQL Warehouse | ~$0.22/hour | Legacy — not needed for DuckDB chatbot |

The chatbot uses DuckDB to read Gold Delta files directly from ADLS Gen2.
No Databricks compute is required at query time.

---

## After every session

### Terminate poc-cluster

Databricks UI → Compute → poc-cluster → **Terminate**

Or via CLI (replace with your values):
```bash
az rest \
  --method POST \
  --url "https://${DATABRICKS_WORKSPACE_URL}/api/2.0/clusters/delete" \
  --headers "Authorization=Bearer ${DATABRICKS_ACCESS_TOKEN}" \
  --body '{"cluster_id": "<YOUR_CLUSTER_ID>"}'
```

### Stop Serverless Warehouse

Databricks UI → SQL Warehouses → Serverless Starter Warehouse → **Stop**

Or via CLI:
```bash
az rest \
  --method POST \
  --url "https://${DATABRICKS_WORKSPACE_URL}/api/2.0/sql/warehouses/<YOUR_WAREHOUSE_ID>/stop" \
  --headers "Authorization=Bearer ${DATABRICKS_ACCESS_TOKEN}"
```

### Stop Flask app

Press **Ctrl+C** in the terminal running gunicorn.

---

## What to keep — never delete

| Resource | Why |
|----------|-----|
| Resource group | Deleting it deletes everything inside |
| ADLS Gen2 storage account | All Bronze/Silver/Gold Delta tables live here. ~$0.05/month. |
| Databricks workspace | $0 when idle. Deleting it loses notebooks, configs, tokens. Recreating takes 10+ min and requires reassigning storage roles. |
| Role assignments | Permanent, no cost, no expiry |
| Personal Access Token | 90-day lifetime — renew before expiry |

---

## What to terminate between sessions

| Resource | Why | Restart time |
|----------|-----|-------------|
| `poc-cluster` | $0.61/hour | 4–5 min |
| Serverless Warehouse | $0.22/hour (auto-stops after 10 min idle) | 30 sec |
| Gunicorn Flask app | Mac resources | Instant |

---

## What to delete only when permanently done

```bash
# Delete Databricks workspace — loses all notebooks and tokens
az databricks workspace delete \
  --name <YOUR_WORKSPACE_NAME> \
  --resource-group <YOUR_RESOURCE_GROUP> \
  --yes

# Delete everything — WARNING: permanently deletes all Delta tables
az group delete \
  --name <YOUR_RESOURCE_GROUP> \
  --yes
```

---

## Before a stakeholder demo — 10-minute startup

```bash
# 1. Export variables
export RESOURCE_GROUP="<YOUR_RESOURCE_GROUP>"
export STORAGE_ACCOUNT="<YOUR_STORAGE_ACCOUNT>"
export ACCT_KEY=$(az storage account keys list \
  --account-name $STORAGE_ACCOUNT \
  --resource-group $RESOURCE_GROUP \
  --query "[0].value" --output tsv)
export DATABRICKS_WORKSPACE_URL="<YOUR_WORKSPACE_URL>"

# 2. Verify Gold tables exist
az storage blob list \
  --account-name $STORAGE_ACCOUNT \
  --account-key $ACCT_KEY \
  --container-name gold \
  --output table | head -20

# 3. Start Flask app
cd ~/Development/nexusquery
source .venv/bin/activate
gunicorn -c gunicorn.conf.py "main:app"

# 4. Verify health (new terminal tab)
curl http://localhost:8098/health/
# Expected: {"databricks": "connected", "status": "ok"}
```

Open `http://localhost:8098/chatbot` and run one warm-up query before
stakeholders arrive — first DuckDB query is slightly slower as it reads
the Delta transaction log.

---

## If Gold tables need refreshing before a demo

1. Databricks UI → Compute → poc-cluster → **Start** (~5 min)
2. Run notebooks in order: `01_bronze_ingest` → `02_silver_clean` → `03_gold_aggregates`
3. Re-run Cell 1 in each notebook to restore Spark config
4. **Terminate poc-cluster immediately after notebooks complete**

---

## PAT renewal (90-day lifetime)

Check expiry: Databricks UI → Settings → Developer → Access tokens

Renew 1 week before expiry:
1. Delete existing `nexusquery` token
2. Generate new: Comment `nexusquery`, Lifetime `90`, Scope `Other APIs`, API scope `all-apis`
3. Update `.env`: `DATABRICKS_ACCESS_TOKEN=dapi...new-token`
4. Restart gunicorn

---

## Daily cost scenarios

| Scenario | Daily cost |
|----------|-----------|
| Nothing running | ~$0.002 |
| 1-hour demo (Flask app only, no Azure compute) | ~$0.002 |
| 1-hour notebook run (poc-cluster) | ~$0.61 |
| Full day left running by accident | ~$7.52 |

---

## Monthly cost forecast

Two demos + one pipeline refresh per month:

| Item | Cost |
|------|------|
| ADLS Gen2 storage | $0.05 |
| poc-cluster (1 hr notebook run) | $0.61 |
| Anthropic API (~40 queries) | ~$0.40 |
| **Total** | **~$1.06** |

---

## Emergency — unexpected bill

```bash
# Find what is running
az resource list --resource-group <YOUR_RESOURCE_GROUP> --output table

# List running Databricks clusters
az rest \
  --method GET \
  --url "https://${DATABRICKS_WORKSPACE_URL}/api/2.0/clusters/list" \
  --headers "Authorization=Bearer ${DATABRICKS_ACCESS_TOKEN}" \
  | python3 -c "
import json, sys
data = json.load(sys.stdin)
for c in data.get('clusters', []):
    print(c['cluster_id'], c['cluster_name'], c['state'])
"
```

---

## Quick reference card

```
BEFORE DEMO (5 min):
  1. export ACCT_KEY from az storage account keys list
  2. verify gold container has files
  3. gunicorn -c gunicorn.conf.py "main:app"
  4. curl http://localhost:8098/health/ → must say "connected"
  5. open http://localhost:8098/chatbot
  6. run one test query to warm up DuckDB

AFTER DEMO:
  1. Ctrl+C to stop gunicorn
  2. No Azure resources to stop — chatbot uses no Azure compute

IF NOTEBOOKS NEEDED:
  Before: Start poc-cluster (5 min)
  After:  Terminate poc-cluster immediately

NEVER DELETE:
  - resource group
  - ADLS Gen2 storage account
  - Databricks workspace
  - Role assignments

MONTHLY COST IF MANAGED:  ~$1
MONTHLY COST IF LEFT ON:  ~$220
```