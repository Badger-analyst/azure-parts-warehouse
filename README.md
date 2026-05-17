# Toyota Parts Inventory – Medallion Architecture ETL on Databricks

## Architecture Overview

```
ADLS Gen2 (raw CSV)
        │
        ▼
┌───────────────────────────────────────────────────────────────┐
│  BRONZE  (toyota_catalog.bronze)                              │
│  • Delta table: toyota_distribution_raw                       │
│  • Append-only, schema-on-read                                │
│  • Audit cols: _ingested_at, _source_file, _env               │
│  • Quarantine table for corrupt records                       │
└───────────────────┬───────────────────────────────────────────┘
                    │ DQ rules + dedup + standardise
                    ▼
┌───────────────────────────────────────────────────────────────┐
│  SILVER  (toyota_catalog.silver)                              │
│  • Delta table: toyota_distribution_cleansed                  │
│  • MERGE upsert on Distribution_ID                            │
│  • Derived cols: Order_Value_ZAR, Stock_Status,               │
│    Lead_Time_Actual_Days, Province_Full                        │
│  • Partitioned by Province                                    │
└───────────────────┬───────────────────────────────────────────┘
                    │ Dimensional modelling + aggregations
                    ▼
┌───────────────────────────────────────────────────────────────┐
│  GOLD  (toyota_catalog.gold)                                  │
│  Dimension tables (SCD Type-1 MERGE):                         │
│    dim_part | dim_dealer | dim_warehouse | dim_date           │
│  Fact tables (MERGE on natural key):                          │
│    fact_orders | fact_inventory_stock                         │
│  Pre-aggregated data mart tables:                             │
│    agg_monthly_sales_province_category                        │
│    agg_inventory_health                                       │
│    agg_dealer_scorecard                                       │
│    agg_reorder_alerts                                         │
└───────────────────┬───────────────────────────────────────────┘
                    │
                    ▼
           Power BI / Azure Analysis Services
```

---

## File Inventory

| File | Purpose |
|------|---------|
| `01_bronze_ingest.py`      | Raw CSV → Bronze Delta (append + quarantine) |
| `02_silver_cleanse.py`     | DQ rules, dedup, transforms → Silver MERGE |
| `03_gold_dimensions.py`    | SCD-1 dim tables (Part, Dealer, Warehouse, Date) |
| `04_gold_facts.py`         | Fact_Orders + Fact_Inventory_Stock (MERGE) |
| `05_gold_aggregations.py`  | Business-ready pre-agg data mart tables |
| `06_orchestrator.py`       | Master notebook – sequential run + run log |
| `07_databricks_workflow.json` | Databricks Workflow JSON (import via UI or CLI) |

---

## Data Quality Rules (Silver Layer)

| Rule ID | Column(s) | Check |
|---------|-----------|-------|
| DQ-01 | Distribution_ID, Toyota_Part_Number, Dealer_Code, Warehouse_Location, Order_Date | Not NULL |
| DQ-02 | Unit_Price_ZAR, Order_Qty, Weight_kg | > 0 |
| DQ-02b | Current_Stock, Safety_Stock | >= 0 |
| DQ-03 | Shipment_Date vs Order_Date | Shipment >= Order |
| DQ-03b | Delivery_Date vs Shipment_Date | Delivery >= Shipment |

Failed rows are filtered out of Silver; they remain in Bronze for replay.

---

## Star Schema (mirrors your Azure SQL design)

```
               Dim_Date ◄──────────────────────────────┐
                                                       │ (3 FK: Order/Ship/Delivery)
Dim_Part ──────► Fact_Orders ◄────── Dim_Dealer        │
                       │                               │
                 Dim_Warehouse ─────────────────────────┘

Dim_Part ──────► Fact_Inventory_Stock ◄── Dim_Dealer
                       │
                 Dim_Warehouse
                 Dim_Date (SnapshotDateKey)
```

---

## Deployment Steps

### 1. Import notebooks
Upload all `.py` files to `/toyota_etl/` in your Databricks workspace.

### 2. Configure ADLS mount (or use Unity Catalog Volumes)
```python
# Option A – Service Principal mount
configs = {
    "fs.azure.account.auth.type": "OAuth",
    "fs.azure.account.oauth.provider.type":
        "org.apache.hadoop.fs.azurebfs.oauth2.ClientCredsTokenProvider",
    "fs.azure.account.oauth2.client.id":     "<app-id>",
    "fs.azure.account.oauth2.client.secret": dbutils.secrets.get("kv","sp-secret"),
    "fs.azure.account.oauth2.client.endpoint":
        "https://login.microsoftonline.com/<tenant-id>/oauth2/token",
}
dbutils.fs.mount(
    source="abfss://raw@<adls-account>.dfs.core.windows.net/",
    mount_point="/mnt/toyota-raw",
    extra_configs=configs,
)
```

### 3. Create Unity Catalog
```sql
CREATE CATALOG IF NOT EXISTS toyota_catalog;
GRANT ALL PRIVILEGES ON CATALOG toyota_catalog TO `data-engineers`;
```

### 4. Import Workflow
```bash
databricks jobs create --json @07_databricks_workflow.json
```

### 5. Run once manually, then let the 03:00 SAST schedule take over.

---

## Incremental Loading Strategy

| Layer | Strategy |
|-------|----------|
| Bronze | APPEND – every run lands new files; processed files moved to `/archive/` |
| Silver | MERGE on `Distribution_ID` – upserts only changed rows |
| Gold Dims | MERGE on natural business key (Part Number, Dealer Code, etc.) |
| Gold Facts | MERGE on `Distribution_ID` (orders) / composite snapshot key (stock) |
| Gold Aggs | `CREATE OR REPLACE TABLE` – full refresh from Gold facts |

---

## Performance Tips

- **Z-ORDER**: Silver is Z-ordered on `Toyota_Part_Number, Dealer_Code` — range scans on parts queries are fast.
- **Partitioning**: Silver partitioned by `Province`; Facts partitioned by date key.
- **Broadcast joins**: Dim tables are small (~100s of rows) and broadcast-joined to facts.
- **Auto-Optimize**: Enabled at cluster level (`delta.optimizeWrite`, `delta.autoCompact`).
- **Spot instances**: Workflow JSON uses `SPOT_WITH_FALLBACK_AZURE` to minimise compute cost.
