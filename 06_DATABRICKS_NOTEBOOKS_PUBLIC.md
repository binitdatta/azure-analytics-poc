# Azure Databricks Notebooks
## Bronze → Silver → Gold Medallion Pipeline

> **Before running any notebook:** Replace `YOUR_STORAGE_ACCOUNT` and
> `YOUR_STORAGE_KEY` in every Cell 1 with your actual values.
> Never commit notebook code containing real storage keys.
> Store them in your private `06_DATABRICKS_NOTEBOOKS.md` locally.

All cells verified on Databricks Premium, Runtime 15.4 LTS,
Standard_DS3_v2 single-node cluster, Unity Catalog enabled.

---

## Critical rules

**1. Always use `abfss://` — never `dbfs:/`**
Unity Catalog on Premium workspaces blocks `dbfs:/` with:
`Public DBFS root is disabled`

**2. Set `spark.conf` for BOTH endpoints in every Cell 1**
- CSV reads use `wasbs://` → `blob.core.windows.net`
- Delta writes use `abfss://` → `dfs.core.windows.net`
Setting only one causes the other to fail.

**3. Never use `input_file_name()`**
Blocked by Unity Catalog. Use `lit(src)` instead.

**4. Alias `_month_key` before multi-table joins**
Raises `AMBIGUOUS_REFERENCE` when two joined tables both have `_month_key`.
Pattern: `col("_month_key").alias("po_month_key")` then
`.withColumnRenamed("po_month_key", "_month_key")` after the join.

**5. Import `sum` as `spark_sum`**
`from pyspark.sql.functions import sum as spark_sum`
Without this, `sum()` calls Python's builtin instead of Spark's.

**6. Always attach to `poc-cluster` — not Serverless**
Serverless blocks `spark.conf.set` for storage keys with
`CONFIG_NOT_AVAILABLE`.

---

## How to create a notebook

1. Databricks UI → Workspace → your username folder
2. Top right → Create → **Notebook**
3. Language: **Python**
4. Attach to **poc-cluster** (top right dropdown — must not say Serverless)

Run cells with **Shift+Enter**. Run strictly in order.

---

## Notebook 1 — `01_bronze_ingest`

### Cell 1 — Configuration

```python
STORAGE_ACCOUNT = "YOUR_STORAGE_ACCOUNT"
STORAGE_KEY     = "YOUR_STORAGE_KEY"

spark.conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.blob.core.windows.net",
    STORAGE_KEY
)
spark.conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    STORAGE_KEY
)

RAW_BASE    = f"wasbs://raw@{STORAGE_ACCOUNT}.blob.core.windows.net"
BRONZE_BASE = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net"

MONTHS = [
    "2024_01", "2024_02", "2024_03",
    "2024_04", "2024_05", "2024_06"
]
DOMAINS = [
    "invoices", "po_lines", "purchase_orders",
    "quality_events", "receipts"
]
REF_TABLES = [
    "suppliers", "plants", "categories", "items",
    "budgets", "supplier_contacts", "supplier_history"
]

print("CELL 1 OK")
```

### Cell 2 — Ingest function

```python
from pyspark.sql.functions import lit, current_timestamp
from datetime import datetime

def ingest_domain(domain, month):
    src = f"{RAW_BASE}/procurement/{domain}/{domain}_{month}.csv"
    out = f"{BRONZE_BASE}/{domain}"
    df = (spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(src)
            .withColumn("_source_file", lit(f"{domain}_{month}.csv"))
            .withColumn("_ingest_ts",   current_timestamp())
            .withColumn("_month_key",   lit(month))
            .withColumn("_domain",      lit(domain)))
    df.write.format("delta").mode("append").save(out)
    print(f"  OK  {domain}/{month}  rows={df.count()}")

print("CELL 2 OK")
```

### Cell 3 — Run all domains

```python
print(f"Bronze ingest started: {datetime.now()}")
for domain in DOMAINS:
    print(f"\n--- {domain} ---")
    for month in MONTHS:
        ingest_domain(domain, month)
print(f"\nBronze ingest complete: {datetime.now()}")
```

### Cell 4 — Reference tables

```python
for tbl in REF_TABLES:
    src = f"{RAW_BASE}/reference/{tbl}.csv"
    out = f"{BRONZE_BASE}/ref_{tbl}"
    df = (spark.read
            .option("header", "true")
            .option("inferSchema", "true")
            .csv(src)
            .withColumn("_ingest_ts",   current_timestamp())
            .withColumn("_source_file", lit(f"{tbl}.csv")))
    df.write.format("delta").mode("overwrite").save(out)
    print(f"  OK  ref_{tbl}  rows={df.count()}")
print("CELL 4 OK")
```

### Cell 5 — Verify

```python
df = spark.read.format("delta").load(f"{BRONZE_BASE}/invoices")
print(f"invoices rows : {df.count()}")
print(f"columns       : {df.columns}")
```

---

## Notebook 2 — `02_silver_clean`

### Cell 1 — Configuration

```python
STORAGE_ACCOUNT = "YOUR_STORAGE_ACCOUNT"
STORAGE_KEY     = "YOUR_STORAGE_KEY"

spark.conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.blob.core.windows.net",
    STORAGE_KEY
)
spark.conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    STORAGE_KEY
)

BRONZE_BASE = f"abfss://bronze@{STORAGE_ACCOUNT}.dfs.core.windows.net"
SILVER_BASE = f"abfss://silver@{STORAGE_ACCOUNT}.dfs.core.windows.net"

print("CELL 1 OK")
```

### Cell 2 — Clean purchase_orders

```python
from pyspark.sql.functions import col, current_timestamp

po = spark.read.format("delta").load(f"{BRONZE_BASE}/purchase_orders")

po_silver = (po
    .filter(col("po_number").isNotNull())
    .filter(col("supplier_id").isNotNull())
    .filter(col("total_amount") > 0)
    .filter(col("status").isin(
        "APPROVED", "CLOSED", "RECEIVED", "PARTIAL", "CANCELLED"))
    .withColumn("_silver_ts", current_timestamp()))

po_silver.write.format("delta").mode("overwrite").save(
    f"{SILVER_BASE}/purchase_orders")
print(f"purchase_orders  bronze={po.count()}  silver={po_silver.count()}")
```

### Cell 3 — Clean po_lines

```python
pol = spark.read.format("delta").load(f"{BRONZE_BASE}/po_lines")

pol_silver = (pol
    .filter(col("po_number").isNotNull())
    .filter(col("category_id").isNotNull())
    .filter(col("unit_price") > 0)
    .filter(col("line_amount") > 0)
    .withColumn("_silver_ts", current_timestamp()))

pol_silver.write.format("delta").mode("overwrite").save(
    f"{SILVER_BASE}/po_lines")
print(f"po_lines  bronze={pol.count()}  silver={pol_silver.count()}")
```

### Cell 4 — Clean invoices with deduplication

```python
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number, desc

inv = spark.read.format("delta").load(f"{BRONZE_BASE}/invoices")

valid_currencies = ["USD", "EUR", "GBP", "CAD", "MXN", "INR", "SGD", "AUD"]

inv_filtered = (inv
    .filter(col("invoice_id").isNotNull())
    .filter(col("supplier_id").isNotNull())
    .filter(col("invoice_amount") > 0)
    .filter(col("currency_code").isin(valid_currencies)))

w = Window.partitionBy("invoice_id").orderBy(desc("_ingest_ts"))

inv_silver = (inv_filtered
    .withColumn("_rn", row_number().over(w))
    .filter(col("_rn") == 1)
    .drop("_rn")
    .withColumn("_silver_ts", current_timestamp()))

inv_silver.write.format("delta").mode("overwrite").save(
    f"{SILVER_BASE}/invoices")
print(f"invoices  bronze={inv.count()}  silver={inv_silver.count()}")
```

### Cell 5 — Clean receipts

```python
rec = spark.read.format("delta").load(f"{BRONZE_BASE}/receipts")

rec_silver = (rec
    .filter(col("receipt_id").isNotNull())
    .filter(col("po_number").isNotNull())
    .filter(col("received_qty") > 0)
    .filter(col("receipt_date") >= "2024-01-01")
    .withColumn("_silver_ts", current_timestamp()))

rec_silver.write.format("delta").mode("overwrite").save(
    f"{SILVER_BASE}/receipts")
print(f"receipts  bronze={rec.count()}  silver={rec_silver.count()}")
```

### Cell 6 — Clean quality_events

```python
qe = spark.read.format("delta").load(f"{BRONZE_BASE}/quality_events")

qe_silver = (qe
    .filter(col("event_id").isNotNull())
    .filter(col("supplier_id").isNotNull())
    .filter(col("defect_qty") > 0)
    .withColumn("_silver_ts", current_timestamp()))

qe_silver.write.format("delta").mode("overwrite").save(
    f"{SILVER_BASE}/quality_events")
print(f"quality_events  bronze={qe.count()}  silver={qe_silver.count()}")
```

### Cell 7 — Reference tables passthrough

```python
REF_TABLES = [
    "suppliers", "plants", "categories", "items",
    "budgets", "supplier_contacts", "supplier_history"
]

for tbl in REF_TABLES:
    df = (spark.read.format("delta")
            .load(f"{BRONZE_BASE}/ref_{tbl}")
            .withColumn("_silver_ts", current_timestamp()))
    df.write.format("delta").mode("overwrite").save(
        f"{SILVER_BASE}/ref_{tbl}")
    print(f"  OK  ref_{tbl}  rows={df.count()}")
print("CELL 7 OK")
```

### Cell 8 — Verify Silver

```python
for domain in ["purchase_orders", "po_lines", "invoices",
               "receipts", "quality_events"]:
    df = spark.read.format("delta").load(f"{SILVER_BASE}/{domain}")
    print(f"{domain:25s}  rows={df.count()}")
print("Silver verification complete")
```

---

## Notebook 3 — `03_gold_aggregates`

### Cell 1 — Configuration

```python
STORAGE_ACCOUNT = "YOUR_STORAGE_ACCOUNT"
STORAGE_KEY     = "YOUR_STORAGE_KEY"

spark.conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.blob.core.windows.net",
    STORAGE_KEY
)
spark.conf.set(
    f"fs.azure.account.key.{STORAGE_ACCOUNT}.dfs.core.windows.net",
    STORAGE_KEY
)

SILVER_BASE = f"abfss://silver@{STORAGE_ACCOUNT}.dfs.core.windows.net"
GOLD_BASE   = f"abfss://gold@{STORAGE_ACCOUNT}.dfs.core.windows.net"

print("CELL 1 OK")
```

### Cell 2 — Load Silver tables

```python
from pyspark.sql.functions import (
    col, count, avg, when, lit,
    round, current_timestamp, substring, concat
)
from pyspark.sql.functions import sum as spark_sum

po      = spark.read.format("delta").load(f"{SILVER_BASE}/purchase_orders")
pol     = spark.read.format("delta").load(f"{SILVER_BASE}/po_lines")
inv     = spark.read.format("delta").load(f"{SILVER_BASE}/invoices")
rec     = spark.read.format("delta").load(f"{SILVER_BASE}/receipts")
qe      = spark.read.format("delta").load(f"{SILVER_BASE}/quality_events")
sup     = spark.read.format("delta").load(f"{SILVER_BASE}/ref_suppliers")
cat     = spark.read.format("delta").load(f"{SILVER_BASE}/ref_categories")
budgets = spark.read.format("delta").load(f"{SILVER_BASE}/ref_budgets")

print("CELL 2 OK")
```

### Cell 3 — fact_spend_by_supplier

```python
spend_supplier = (po
    .join(sup.select("supplier_id", "supplier_name", "tier", "region"),
        "supplier_id")
    .groupBy("supplier_id", "supplier_name", "tier", "region", "_month_key")
    .agg(
        count("po_number").alias("po_count"),
        round(spark_sum("total_amount"), 2).alias("total_spend"))
    .withColumn("_gold_ts", current_timestamp()))

spend_supplier.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE}/fact_spend_by_supplier")
print(f"fact_spend_by_supplier  rows={spend_supplier.count()}")
```

### Cell 4 — fact_spend_by_category

```python
spend_category = (pol
    .join(cat.select(
        "category_id", "category_name", "parent_category", "spend_band"),
        "category_id")
    .groupBy("category_id", "category_name",
             "parent_category", "spend_band", "_month_key")
    .agg(
        count("po_number").alias("po_count"),
        round(spark_sum("line_amount"), 2).alias("total_spend"))
    .withColumn("_gold_ts", current_timestamp()))

spend_category.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE}/fact_spend_by_category")
print(f"fact_spend_by_category  rows={spend_category.count()}")
```

### Cell 5 — fact_otd_by_supplier

```python
otd = (rec
    .join(pol.select("po_number", "po_line_number", "promised_date"),
        ["po_number", "po_line_number"])
    .join(po.select("po_number", "supplier_id",
        col("_month_key").alias("po_month_key")), "po_number")
    .join(sup.select("supplier_id", "supplier_name", "tier"), "supplier_id")
    .withColumn("is_on_time",
        when(col("receipt_date") <= col("promised_date"), 1).otherwise(0))
    .groupBy("supplier_id", "supplier_name", "tier", "po_month_key")
    .agg(
        count("receipt_id").alias("total_deliveries"),
        round(avg("is_on_time") * 100, 2).alias("otd_pct"))
    .withColumnRenamed("po_month_key", "_month_key")
    .withColumn("_gold_ts", current_timestamp()))

otd.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE}/fact_otd_by_supplier")
print(f"fact_otd_by_supplier  rows={otd.count()}")
```

### Cell 6 — fact_invoice_match

```python
inv_match = (inv
    .join(po.select("po_number", "total_amount",
        col("_month_key").alias("po_month_key")), "po_number")
    .join(sup.select("supplier_id", "supplier_name"), "supplier_id")
    .withColumn("variance_pct",
        round((col("invoice_amount") - col("total_amount"))
              / col("total_amount") * 100, 2))
    .withColumn("is_matched",
        when((col("variance_pct") >= -1) & (col("variance_pct") <= 1), 1)
        .otherwise(0))
    .groupBy("supplier_id", "supplier_name", "po_month_key")
    .agg(
        count("invoice_id").alias("invoice_count"),
        round(avg("is_matched") * 100, 2).alias("match_rate_pct"),
        round(avg("variance_pct"), 2).alias("avg_variance_pct"))
    .withColumnRenamed("po_month_key", "_month_key")
    .withColumn("_gold_ts", current_timestamp()))

inv_match.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE}/fact_invoice_match")
print(f"fact_invoice_match  rows={inv_match.count()}")
```

### Cell 7 — fact_budget_variance

```python
# budgets.fiscal_month  = "2024-01-01"
# spend_category._month_key = "2024_01"
# Normalise both to "2024-01" for joining

budgets_norm = budgets.withColumn(
    "month_join_key", substring(col("fiscal_month"), 1, 7))

spend_norm = spend_category.withColumn(
    "month_join_key",
    concat(substring(col("_month_key"), 1, 4),
           lit("-"),
           substring(col("_month_key"), 6, 2)))

bud_variance = (budgets_norm
    .join(spend_norm.select("category_id", "month_join_key", "total_spend"),
        ["category_id", "month_join_key"], "left")
    .withColumn("actual_spend",
        when(col("total_spend").isNull(), lit(0)).otherwise(col("total_spend")))
    .withColumn("variance_amt",
        round(col("actual_spend") - col("budget_amount"), 2))
    .withColumn("variance_pct",
        round((col("actual_spend") - col("budget_amount"))
              / col("budget_amount") * 100, 2))
    .withColumn("status",
        when(col("variance_pct") > 10,   "OVER")
        .when(col("variance_pct") < -10, "UNDER")
        .otherwise("ON_TRACK"))
    .withColumn("_gold_ts", current_timestamp()))

bud_variance.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE}/fact_budget_variance")
print(f"fact_budget_variance  rows={bud_variance.count()}")
```

### Cell 8 — fact_defect_rate

```python
rec_agg = (rec
    .join(po.select("po_number",
        col("supplier_id").alias("rec_supplier_id")), "po_number")
    .groupBy("rec_supplier_id")
    .agg(spark_sum("received_qty").alias("total_received_qty"))
    .withColumnRenamed("rec_supplier_id", "supplier_id"))

defect_rate = (qe
    .join(po.select("po_number",
        col("supplier_id").alias("qe_supplier_id"),
        col("_month_key").alias("po_month_key")), "po_number")
    .join(sup.select(
        col("supplier_id").alias("sup_id"), "supplier_name", "tier"),
        col("qe_supplier_id") == col("sup_id"))
    .groupBy("qe_supplier_id", "supplier_name", "tier", "po_month_key")
    .agg(
        count("event_id").alias("defect_events"),
        spark_sum("defect_qty").alias("total_defect_qty"))
    .withColumnRenamed("qe_supplier_id", "supplier_id")
    .join(rec_agg, "supplier_id", "left")
    .withColumn("defect_rate_pct",
        round(col("total_defect_qty") / col("total_received_qty") * 100, 2))
    .withColumnRenamed("po_month_key", "_month_key")
    .withColumn("_gold_ts", current_timestamp()))

defect_rate.write.format("delta").mode("overwrite").save(
    f"{GOLD_BASE}/fact_defect_rate")
print(f"fact_defect_rate  rows={defect_rate.count()}")
```

### Cell 9 — Verify Gold

```python
for tbl in [
    "fact_spend_by_supplier", "fact_spend_by_category",
    "fact_otd_by_supplier",   "fact_invoice_match",
    "fact_budget_variance",   "fact_defect_rate"
]:
    df = spark.read.format("delta").load(f"{GOLD_BASE}/{tbl}")
    print(f"{tbl:35s}  rows={df.count()}")
print("Gold layer complete")
```

---

## Execution order

```
01_bronze_ingest    Cell 1 → 2 → 3 → 4 → 5
       ↓
02_silver_clean     Cell 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8
       ↓
03_gold_aggregates  Cell 1 → 2 → 3 → 4 → 5 → 6 → 7 → 8 → 9
```

---

## Troubleshooting

| Error | Cause | Fix |
|-------|-------|-----|
| `Public DBFS root is disabled` | Using `dbfs:/` path | Change to `abfss://container@account.dfs.core.windows.net` |
| `UC_COMMAND_NOT_SUPPORTED` on `input_file_name()` | Unity Catalog blocks it | Use `lit(src)` |
| `CONFIG_NOT_AVAILABLE` | Running on Serverless warehouse | Switch notebook to `poc-cluster` |
| `AMBIGUOUS_REFERENCE` on `_month_key` | Two joined tables both have `_month_key` | Alias one with `.alias("po_month_key")` |
| `Server failed to authenticate` | Wrong storage key | Re-run Cell 1 with correct key |
| Cell hangs with no output | Cluster terminated | Compute → Start `poc-cluster` → re-run Cell 1 |