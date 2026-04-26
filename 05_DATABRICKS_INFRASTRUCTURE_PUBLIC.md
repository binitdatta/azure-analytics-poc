# Azure Databricks Infrastructure Setup Guide

> **Placeholder guide:** Replace every value shown as `<YOUR_...>` with
> your own Azure values. Never commit a file containing real workspace URLs,
> principal IDs, cluster IDs, or access tokens.

All CLI commands verified on macOS with Azure CLI 2.83.0.

---

## Prerequisites

Complete `04_AZURE_CLI_ADLS_SETUP_PUBLIC.md` first. The following must exist:

- Resource group and ADLS Gen2 storage account created
- Shell variables `SUBSCRIPTION_ID`, `RESOURCE_GROUP`, `STORAGE_ACCOUNT`,
  `ACCT_KEY` exported

Re-export if you opened a new terminal:

```bash
export SUBSCRIPTION_ID=$(az account show --query id --output tsv)
export TENANT_ID=$(az account show --query tenantId --output tsv)
export RESOURCE_GROUP="<YOUR_RESOURCE_GROUP_NAME>"
export STORAGE_ACCOUNT="<YOUR_STORAGE_ACCOUNT_NAME>"
export ACCT_KEY=$(az storage account keys list \
  --account-name $STORAGE_ACCOUNT \
  --resource-group $RESOURCE_GROUP \
  --query "[0].value" --output tsv)
```

---

## Critical warnings

**Do NOT use `--sku standard`** — deprecated, returns
`DatabricksStandardSkuNotSupported`. Only `--sku premium` works.

**Do NOT use `az databricks workspace show --query identity`** — returns
null on Premium Unity Catalog workspaces. Use `az identity list` on the
managed resource group instead.

---

## Step 1 — Verify provider registration

```bash
az provider show \
  --namespace Microsoft.Databricks \
  --query registrationState \
  --output tsv
# Expected: Registered
```

If not registered:
```bash
az provider register --namespace Microsoft.Databricks --wait
```

---

## Step 2 — Create the Databricks workspace

```bash
az databricks workspace create \
  --name <YOUR_DATABRICKS_WORKSPACE_NAME> \
  --resource-group $RESOURCE_GROUP \
  --location eastus \
  --sku premium
```

Takes 3–5 minutes. Confirm output contains:
```json
"isUcEnabled": true,
"provisioningState": "Succeeded"
```

Export workspace values:

```bash
export DATABRICKS_WORKSPACE_NAME="<YOUR_DATABRICKS_WORKSPACE_NAME>"

export DATABRICKS_WORKSPACE_URL=$(az databricks workspace show \
  --name $DATABRICKS_WORKSPACE_NAME \
  --resource-group $RESOURCE_GROUP \
  --query workspaceUrl --output tsv)

export DATABRICKS_MANAGED_RG=$(az databricks workspace show \
  --name $DATABRICKS_WORKSPACE_NAME \
  --resource-group $RESOURCE_GROUP \
  --query managedResourceGroupId --output tsv | xargs basename)

echo "Workspace URL : $DATABRICKS_WORKSPACE_URL"
echo "Managed RG    : $DATABRICKS_MANAGED_RG"
```

---

## Step 3 — Assign storage permissions

### Get managed identity Principal ID

The managed identity lives inside the auto-created managed resource group —
not your main resource group.

```bash
export DATABRICKS_PRINCIPAL_ID=$(az identity list \
  --resource-group $DATABRICKS_MANAGED_RG \
  --query "[0].principalId" --output tsv)

echo "Principal ID: $DATABRICKS_PRINCIPAL_ID"
```

Verify by running:
```bash
az identity list --resource-group $DATABRICKS_MANAGED_RG --output table
```

> **Critical:** Use `principalId`, not `clientId`. They are different GUIDs.
> Using `clientId` assigns the role to the wrong identity with no error.

### Assign Storage Blob Data Contributor to managed identity

```bash
az role assignment create \
  --assignee-object-id $DATABRICKS_PRINCIPAL_ID \
  --assignee-principal-type ServicePrincipal \
  --role "Storage Blob Data Contributor" \
  --scope "/subscriptions/$SUBSCRIPTION_ID/resourceGroups/$RESOURCE_GROUP/providers/Microsoft.Storage/storageAccounts/$STORAGE_ACCOUNT"
```

### Assign Storage Blob Data Contributor to your user

```bash
export MY_USER_ID=$(az ad signed-in-user show --query id --output tsv)

az role assignment create \
  --assignee-object-id $MY_USER_ID \
  --assignee-principal-type User \
  --role "Storage Blob Data Contributor" \
  --scope "/subscriptions/$SUBSCRIPTION_ID/resourceGroups/$RESOURCE_GROUP/providers/Microsoft.Storage/storageAccounts/$STORAGE_ACCOUNT"
```

### Verify both assignments

```bash
az role assignment list \
  --scope "/subscriptions/$SUBSCRIPTION_ID/resourceGroups/$RESOURCE_GROUP/providers/Microsoft.Storage/storageAccounts/$STORAGE_ACCOUNT" \
  --include-inherited \
  --output table
```

> **Wait 5–10 minutes** after this step before running notebooks.
> Role assignments on ADLS Gen2 with hierarchical namespace take up to
> 10 minutes to propagate fully.

---

## Step 4 — Open the workspace

```
https://<YOUR_DATABRICKS_WORKSPACE_URL>
```

Sign in with **Continue with Microsoft Entra ID**.

---

## Step 5 — Create compute cluster (portal)

1. Left sidebar → **Compute** → **Create compute**
2. Fill in:

| Field | Value |
|-------|-------|
| Compute name | `poc-cluster` |
| Policy | `Unrestricted` |
| Databricks runtime | `15.4 LTS (includes Apache Spark 3.5.0, Scala 2.12)` |
| Photon acceleration | **Unchecked** |
| Node type | `Standard_DS3_v2` (14 GB, 4 Cores) |
| Single node | **Checked** |
| Terminate after | `120` minutes |

3. Click **Create** — wait for green dot (~5 minutes)

> **Why single node?** New Azure subscriptions have a 10-core quota.
> Default multi-node config requests 36 cores and fails with a quota error.
> Single node uses 4 cores.

> **Why 120 minutes?** 30 minutes is too short for interactive notebook
> sessions — the cluster auto-terminates mid-run.

---

## Step 6 — Get the cluster HTTP Path (portal)

1. Click `poc-cluster` → scroll to **Advanced** → **JDBC/ODBC** tab
2. Copy the **HTTP Path** field

Format: `/sql/protocolv1/o/<workspaceId>/<clusterId>`

```bash
export DATABRICKS_CLUSTER_HTTP_PATH="<YOUR_CLUSTER_HTTP_PATH>"
```

---

## Step 7 — Configure Serverless SQL Warehouse (portal)

1. Left sidebar → **SQL Warehouses**
2. Click **Serverless Starter Warehouse** → **Start** if stopped
3. Click **Connection details** tab
4. Record:

| Field | Your value |
|-------|-----------|
| Server hostname | `<YOUR_WORKSPACE_URL>` |
| HTTP path | `/sql/1.0/warehouses/<YOUR_WAREHOUSE_ID>` |

```bash
export DATABRICKS_WAREHOUSE_HTTP_PATH="/sql/1.0/warehouses/<YOUR_WAREHOUSE_ID>"
```

> **Use the warehouse HTTP path in `.env`** — not the cluster path.
> The cluster path (`/sql/protocolv1/o/...`) causes connection timeouts.
> The warehouse path (`/sql/1.0/warehouses/...`) connects in under 5 seconds.

---

## Step 8 — Generate Personal Access Token (portal)

1. Profile avatar (top right) → **Settings** → **Developer**
2. Click **Manage** next to Access tokens
3. Click **Generate new token**

| Field | Value |
|-------|-------|
| Comment | `nexusquery` |
| Lifetime (days) | `90` |
| Scope | `Other APIs` |
| API scope(s) | `all-apis` |

4. Click **Generate** — copy immediately, shown only once

```bash
export DATABRICKS_ACCESS_TOKEN="<YOUR_ACCESS_TOKEN>"
```

---

## Step 9 — Fix SSL certificates on macOS

Required once per Python installation. Without this fix every Databricks
connection hangs indefinitely.

```bash
/Applications/Python\ 3.12/Install\ Certificates.command
```

Test the connection:

```bash
cd ~/Development/nexusquery
source .venv/bin/activate
python3 - << 'EOF'
import os
from dotenv import load_dotenv
load_dotenv()
from databricks import sql
conn = sql.connect(
    server_hostname=os.getenv("DATABRICKS_SERVER_HOSTNAME"),
    http_path=os.getenv("DATABRICKS_HTTP_PATH"),
    access_token=os.getenv("DATABRICKS_ACCESS_TOKEN")
)
cursor = conn.cursor()
cursor.execute("SELECT 1 AS ping")
print("SUCCESS:", cursor.fetchall())
conn.close()
EOF
```

Expected: `SUCCESS: [Row(ping=1)]`

---

## Step 10 — Fill in .env

```bash
# Flask
SECRET_KEY=<RANDOM_STRING>
FLASK_DEBUG=true

# Anthropic
ANTHROPIC_API_KEY=<YOUR_ANTHROPIC_API_KEY>
ANTHROPIC_MODEL=claude-sonnet-4-20250514

# Azure Databricks — use WAREHOUSE HTTP path, not cluster path
DATABRICKS_SERVER_HOSTNAME=<YOUR_WORKSPACE_URL>
DATABRICKS_HTTP_PATH=/sql/1.0/warehouses/<YOUR_WAREHOUSE_ID>
DATABRICKS_ACCESS_TOKEN=<YOUR_ACCESS_TOKEN>

# ADLS Gen2
ADLS_GOLD_BASE=abfss://gold@<YOUR_STORAGE_ACCOUNT>.dfs.core.windows.net

# Chat settings
MAX_HISTORY_TURNS=20
SQL_ROW_LIMIT=500
```

---

## What was excluded

| Excluded | Reason |
|----------|--------|
| `--sku standard` | Deprecated — hard error |
| `az databricks workspace show --query identity` | Returns null on Premium workspaces |
| Cluster creation via CLI | Extension commands unreliable — use portal |
| Cluster HTTP path in `.env` | Causes connection timeouts — always use warehouse path |