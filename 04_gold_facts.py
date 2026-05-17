# Databricks Notebook – 04_Gold Layer: Fact Tables
# Toyota Parts Inventory ETL | Medallion Architecture
# =============================================================
# PURPOSE : Build Fact_Orders and Fact_Inventory_Stock from
#           Silver + Gold dimensions. Implements the same logic
#           as the Azure SQL stored procedure usp_Load_Dimensions_
#           And_Facts, re-expressed as Spark/Delta MERGE.
# =============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, current_timestamp, date_format,
    to_date, round as spark_round
)
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()

# ── Widgets ───────────────────────────────────────────────────
dbutils.widgets.text("catalog", "toyota_catalog", "Unity Catalog")
dbutils.widgets.text("env",     "dev",            "Environment")

CATALOG = dbutils.widgets.get("catalog")
ENV     = dbutils.widgets.get("env")

SILVER      = f"{CATALOG}.silver.toyota_distribution_cleansed"
GOLD_DB     = f"{CATALOG}.gold"
D_PART      = f"{GOLD_DB}.dim_part"
D_DEALER    = f"{GOLD_DB}.dim_dealer"
D_WAREHOUSE = f"{GOLD_DB}.dim_warehouse"
D_DATE      = f"{GOLD_DB}.dim_date"
F_ORDERS    = f"{GOLD_DB}.fact_orders"
F_STOCK     = f"{GOLD_DB}.fact_inventory_stock"

# ── Helper: date → DateKey ────────────────────────────────────
def date_to_key(date_col):
    return date_format(date_col, "yyyyMMdd").cast("int")

# ── Load lookup tables (broadcast join – they are small) ──────
df_silver  = spark.table(SILVER)
dim_part   = spark.table(D_PART)      \
               .select("PartKey", "Toyota_Part_Number").hint("broadcast")
dim_dealer = spark.table(D_DEALER)    \
               .select("DealerKey", "Dealer_Code").hint("broadcast")
dim_wh     = spark.table(D_WAREHOUSE) \
               .select("WarehouseKey", "Warehouse_Location").hint("broadcast")

# ═══════════════════════════════════════════════════════════════
# FACT_ORDERS
# ═══════════════════════════════════════════════════════════════
print("[GOLD] Building Fact_Orders …")

fact_orders_src = (
    df_silver
    .join(dim_part,   "Toyota_Part_Number",  "inner")
    .join(dim_dealer, "Dealer_Code",          "inner")
    .join(dim_wh,     "Warehouse_Location",   "inner")
    .select(
        col("Distribution_ID")          .alias("Distribution_ID"),   # natural key for merge
        col("PartKey"),
        col("DealerKey"),
        col("WarehouseKey"),
        date_to_key(col("Order_Date"))  .alias("OrderDateKey"),
        date_to_key(col("Shipment_Date")).alias("ShipDateKey"),
        date_to_key(col("Delivery_Date")).alias("DeliveryDateKey"),
        col("Order_Qty"),
        col("Unit_Price_ZAR"),
        col("Order_Value_ZAR"),
        col("Lead_Time_Actual_Days"),
    )
    .withColumn("_gold_loaded_at", current_timestamp())
    .withColumn("_env",            lit(ENV))
)

if DeltaTable.isDeltaTable(spark, F_ORDERS.replace(f"{CATALOG}.", f"{CATALOG}/")):
    (
        DeltaTable.forName(spark, F_ORDERS).alias("tgt")
        .merge(
            fact_orders_src.alias("src"),
            "tgt.Distribution_ID = src.Distribution_ID"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    (
        fact_orders_src.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("OrderDateKey")
        .saveAsTable(F_ORDERS)
    )
print(f"[GOLD] ✅  {F_ORDERS} — {spark.table(F_ORDERS).count()} rows")

# ═══════════════════════════════════════════════════════════════
# FACT_INVENTORY_STOCK  (daily snapshot)
# ═══════════════════════════════════════════════════════════════
print("[GOLD] Building Fact_Inventory_Stock …")

from pyspark.sql.functions import current_date

snapshot_date_key = date_to_key(current_date())

fact_stock_src = (
    df_silver
    .join(dim_part,   "Toyota_Part_Number",  "inner")
    .join(dim_dealer, "Dealer_Code",          "inner")
    .join(dim_wh,     "Warehouse_Location",   "inner")
    .select(
        col("PartKey"),
        col("DealerKey"),
        col("WarehouseKey"),
        date_to_key(current_date()).alias("SnapshotDateKey"),
        col("Current_Stock"),
        col("Safety_Stock"),
        col("Stock_Status"),
        (col("Current_Stock") * col("Unit_Price_ZAR"))
            .cast("decimal(14,2)").alias("Stock_Value_ZAR"),
    )
    .withColumn("_gold_loaded_at", current_timestamp())
    .withColumn("_env",            lit(ENV))
    # Composite natural key for snapshot merge: Part + Dealer + Warehouse + Date
    .withColumn("_snapshot_key",
        col("PartKey").cast("string")
        .concat(lit("_"))
        .concat(col("DealerKey").cast("string"))
        .concat(lit("_"))
        .concat(col("WarehouseKey").cast("string"))
        .concat(lit("_"))
        .concat(col("SnapshotDateKey").cast("string"))
    )
)

if DeltaTable.isDeltaTable(spark, F_STOCK.replace(f"{CATALOG}.", f"{CATALOG}/")):
    (
        DeltaTable.forName(spark, F_STOCK).alias("tgt")
        .merge(
            fact_stock_src.alias("src"),
            "tgt._snapshot_key = src._snapshot_key"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    (
        fact_stock_src.write
        .format("delta")
        .mode("overwrite")
        .partitionBy("SnapshotDateKey")
        .saveAsTable(F_STOCK)
    )
print(f"[GOLD] ✅  {F_STOCK} — {spark.table(F_STOCK).count()} rows")

# ── Quick aggregation check ───────────────────────────────────
display(spark.sql(f"""
    SELECT
        dd.Year,
        dd.Quarter,
        SUM(fo.Order_Value_ZAR)  AS Total_Order_Value_ZAR,
        COUNT(*)                 AS Order_Count,
        AVG(fo.Lead_Time_Actual_Days) AS Avg_Lead_Days
    FROM {F_ORDERS}  fo
    JOIN {D_DATE}    dd ON fo.OrderDateKey = dd.DateKey
    GROUP BY dd.Year, dd.Quarter
    ORDER BY dd.Year, dd.Quarter
"""))
