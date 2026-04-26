# Azure CLI Setup Guide
## From Zero to ADLS Gen2 with Procurement Data Loaded

> **Placeholder guide:** Replace every value shown as `<YOUR_...>` with
> your own Azure values. Never commit a file containing real subscription
> IDs, tenant IDs, storage keys, or resource names.

All commands verified on macOS with Azure CLI 2.83.0.

---

## Prerequisites

### Install Azure CLI

```bash
brew install azure-cli
az version
```

### Generate synthetic data first

```bash
pip install pandas

python azure_procurement_synthetic_data_generator.py \
    --output-dir ./synthetic-procurement-data-small \
    --start-date 2024-01-01 \
    --months 6 \
    --suppliers 50 \
    --plants 8 \
    --categories 12 \
    --target-pos 2000 \
    --seed 42 \
    --dirty-rate 0.10 \
    --currency-mode single \
    --profile poc
```

Verify:
```bash
ls synthetic-procurement-data-small/raw/procurement/
# invoices  po_lines  purchase_orders  quality_events  receipts

ls synthetic-procurement-data-small/reference/
# budgets.csv  categories.csv  items.csv  plants.csv
# supplier_contacts.csv  supplier_history.csv  suppliers.csv
```

**Run all upload commands from this directory.**

---

## Step 1 — Login

### Find your Tenant ID

Azure portal → Azure Active Directory → Overview → Tenant ID

```bash
az login --tenant <YOUR_TENANT_ID>
```

### Verify subscription

```bash
az account list --output table
az account set --subscription <YOUR_SUBSCRIPTION_ID>
az account show
```

---

## Step 2 — Register resource providers

```bash
az provider register --namespace Microsoft.Storage --wait
az provider show --namespace Microsoft.Storage --query registrationState --output tsv
# Expected: Registered

az provider register --namespace Microsoft.Databricks --wait
az provider show --namespace Microsoft.Databricks --query registrationState --output tsv
# Expected: Registered
```

---

## Step 3 — Install storage-preview extension

Required for the storage account creation command on new subscriptions.

```bash
az extension add --name storage-preview
```

---

## Step 4 — Export session variables

Choose your own unique storage account name — lowercase letters and numbers
only, 3–24 characters, globally unique across all Azure customers.

```bash
export SUBSCRIPTION_ID=$(az account show --query id --output tsv)
export TENANT_ID=$(az account show --query tenantId --output tsv)
export RESOURCE_GROUP="<YOUR_RESOURCE_GROUP_NAME>"
export STORAGE_ACCOUNT="<YOUR_STORAGE_ACCOUNT_NAME>"
export LOCATION="eastus"

echo "Subscription : $SUBSCRIPTION_ID"
echo "Tenant       : $TENANT_ID"
echo "Resource group: $RESOURCE_GROUP"
echo "Storage acct : $STORAGE_ACCOUNT"
```

---

## Step 5 — Create resource group

```bash
az group create \
  --name $RESOURCE_GROUP \
  --location $LOCATION
```

Expected: `"provisioningState": "Succeeded"`

---

## Step 6 — Create ADLS Gen2 storage account

```bash
az storage account create \
  --name $STORAGE_ACCOUNT \
  --resource-group $RESOURCE_GROUP \
  --location $LOCATION \
  --sku Standard_LRS \
  --kind StorageV2 \
  --enable-hierarchical-namespace true
```

Verify the response contains:
```json
"isHnsEnabled": true,
"provisioningState": "Succeeded"
```

`isHnsEnabled: true` confirms ADLS Gen2 is enabled. Without
`--enable-hierarchical-namespace true` you get regular Blob Storage.

---

## Step 7 — Store storage account key

```bash
export ACCT_KEY=$(az storage account keys list \
  --account-name $STORAGE_ACCOUNT \
  --resource-group $RESOURCE_GROUP \
  --query "[0].value" \
  --output tsv)

echo "Key loaded: ${ACCT_KEY:0:10}..."
```

> This variable only persists for the current terminal session.
> Re-run this command if you open a new terminal.

---

## Step 8 — Create the four containers

```bash
az storage container create --name raw    --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY
az storage container create --name bronze --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY
az storage container create --name silver --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY
az storage container create --name gold   --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY
```

Each returns `{"created": true}` or `{"created": false}` if already exists.
Both are fine.

---

## Step 9 — Upload transaction domains

```bash
az storage blob upload-batch \
  --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY \
  --destination "raw/procurement/invoices" \
  --source "./synthetic-procurement-data-small/raw/procurement/invoices" \
  --pattern "*.csv"

az storage blob upload-batch \
  --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY \
  --destination "raw/procurement/po_lines" \
  --source "./synthetic-procurement-data-small/raw/procurement/po_lines" \
  --pattern "*.csv"

az storage blob upload-batch \
  --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY \
  --destination "raw/procurement/purchase_orders" \
  --source "./synthetic-procurement-data-small/raw/procurement/purchase_orders" \
  --pattern "*.csv"

az storage blob upload-batch \
  --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY \
  --destination "raw/procurement/quality_events" \
  --source "./synthetic-procurement-data-small/raw/procurement/quality_events" \
  --pattern "*.csv"

az storage blob upload-batch \
  --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY \
  --destination "raw/procurement/receipts" \
  --source "./synthetic-procurement-data-small/raw/procurement/receipts" \
  --pattern "*.csv"
```

---

## Step 10 — Upload reference data

```bash
az storage blob upload-batch \
  --account-name $STORAGE_ACCOUNT --account-key $ACCT_KEY \
  --destination "raw/reference" \
  --source "./synthetic-procurement-data-small/reference" \
  --pattern "*.csv"
```

---

## Step 11 — Verify

```bash
az storage blob list \
  --account-name $STORAGE_ACCOUNT \
  --account-key $ACCT_KEY \
  --container-name raw \
  --output table
```

Expected: 37 files total (30 transaction + 7 reference).

---

## What was deliberately excluded

| Command | Reason |
|---------|--------|
| `az storage fs directory upload` | Requires AzCopy which fails to download on macOS |
| `az storage fs create` | Same AzCopy dependency issue |
| `--sku standard` on Databricks | Deprecated — always use `--sku premium` |
| `az storage account create` without storage-preview | Fails on new subscriptions |