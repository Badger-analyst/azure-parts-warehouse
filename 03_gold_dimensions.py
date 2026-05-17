# Databricks Notebook – 03_Gold Layer: Dimension Tables
# Toyota Parts Inventory ETL | Medallion Architecture
# =============================================================
# PURPOSE : Build SCD-Type-1 dimension tables from the Silver
#           cleansed table. Mirrors the Azure SQL star schema
#           (Dim_Part, Dim_Dealer, Dim_Warehouse, Dim_Date).
#           Surrogate keys are generated with monotonically_
#           increasing_id() on first load; subsequent runs use
#           MERGE for upsert.
# =============================================================

from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    col, lit, current_timestamp, to_date, date_format,
    dayofweek, month, quarter, year, monotonically_increasing_id,
    sequence, explode, expr
)
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()

# ── Widgets ───────────────────────────────────────────────────
dbutils.widgets.text("catalog", "toyota_catalog", "Unity Catalog")
dbutils.widgets.text("env",     "dev",            "Environment")

CATALOG      = dbutils.widgets.get("catalog")
ENV          = dbutils.widgets.get("env")

SILVER_TABLE  = f"{CATALOG}.silver.toyota_distribution_cleansed"
GOLD_DB       = f"{CATALOG}.gold"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD_DB}")

df_silver = spark.table(SILVER_TABLE)

# ═══════════════════════════════════════════════════════════════
# DIM_PART
# ═══════════════════════════════════════════════════════════════
print("[GOLD] Building Dim_Part …")

dim_part_src = (
    df_silver
    .select(
        col("Toyota_Part_Number"),
        col("Part_Description"),
        col("Part_Category"),
        col("Unit_Price_ZAR"),
        col("Weight_kg"),
        col("Lead_Time_Days"),
        col("Safety_Stock"),
    )
    .distinct()
)

DIM_PART_TABLE = f"{GOLD_DB}.dim_part"

if DeltaTable.isDeltaTable(spark, DIM_PART_TABLE.replace(f"{CATALOG}.", f"{CATALOG}/")):
    (
        DeltaTable.forName(spark, DIM_PART_TABLE).alias("tgt")
        .merge(dim_part_src.alias("src"),
               "tgt.Toyota_Part_Number = src.Toyota_Part_Number")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    (
        dim_part_src
        .withColumn("PartKey", monotonically_increasing_id() + 1)
        .write.format("delta").mode("overwrite")
        .saveAsTable(DIM_PART_TABLE)
    )
print(f"[GOLD] ✅  {DIM_PART_TABLE} loaded.")

# ═══════════════════════════════════════════════════════════════
# DIM_DEALER
# ═══════════════════════════════════════════════════════════════
print("[GOLD] Building Dim_Dealer …")

dim_dealer_src = (
    df_silver
    .select(
        col("Dealer_Code"),
        col("Dealer_Name"),
        col("Province"),
        col("Province_Full"),
        col("Region"),
    )
    .distinct()
)

DIM_DEALER_TABLE = f"{GOLD_DB}.dim_dealer"

if DeltaTable.isDeltaTable(spark, DIM_DEALER_TABLE.replace(f"{CATALOG}.", f"{CATALOG}/")):
    (
        DeltaTable.forName(spark, DIM_DEALER_TABLE).alias("tgt")
        .merge(dim_dealer_src.alias("src"),
               "tgt.Dealer_Code = src.Dealer_Code")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    (
        dim_dealer_src
        .withColumn("DealerKey", monotonically_increasing_id() + 1)
        .write.format("delta").mode("overwrite")
        .saveAsTable(DIM_DEALER_TABLE)
    )
print(f"[GOLD] ✅  {DIM_DEALER_TABLE} loaded.")

# ═══════════════════════════════════════════════════════════════
# DIM_WAREHOUSE
# ═══════════════════════════════════════════════════════════════
print("[GOLD] Building Dim_Warehouse …")

dim_warehouse_src = (
    df_silver
    .select(
        col("Warehouse_Location"),
        col("Province"),
        col("Province_Full"),
        col("Region"),
    )
    .distinct()
)

DIM_WAREHOUSE_TABLE = f"{GOLD_DB}.dim_warehouse"

if DeltaTable.isDeltaTable(spark, DIM_WAREHOUSE_TABLE.replace(f"{CATALOG}.", f"{CATALOG}/")):
    (
        DeltaTable.forName(spark, DIM_WAREHOUSE_TABLE).alias("tgt")
        .merge(dim_warehouse_src.alias("src"),
               "tgt.Warehouse_Location = src.Warehouse_Location")
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    (
        dim_warehouse_src
        .withColumn("WarehouseKey", monotonically_increasing_id() + 1)
        .write.format("delta").mode("overwrite")
        .saveAsTable(DIM_WAREHOUSE_TABLE)
    )
print(f"[GOLD] ✅  {DIM_WAREHOUSE_TABLE} loaded.")

# ═══════════════════════════════════════════════════════════════
# DIM_DATE  – generate full date spine from min to max date + 2 yr
# ═══════════════════════════════════════════════════════════════
print("[GOLD] Building Dim_Date …")

date_bounds = df_silver.select(
    expr("min(least(Order_Date, Shipment_Date, Delivery_Date))").alias("min_date"),
    expr("max(greatest(Order_Date, Shipment_Date, Delivery_Date))").alias("max_date"),
).collect()[0]

min_d = str(date_bounds["min_date"])
max_d = str(date_bounds["max_date"])

dim_date_df = (
    spark.sql(f"""
        SELECT
            CAST(date_format(d, 'yyyyMMdd') AS INT)     AS DateKey,
            d                                           AS FullDate,
            date_format(d, 'EEEE')                     AS DayName,
            CAST(month(d)    AS INT)                    AS Month,
            date_format(d, 'MMMM')                     AS MonthName,
            CAST(quarter(d)  AS INT)                    AS Quarter,
            CAST(year(d)     AS INT)                    AS Year,
            CASE WHEN dayofweek(d) IN (1,7)
                 THEN true ELSE false END               AS Is_Weekend
        FROM (
            SELECT explode(sequence(
                to_date('{min_d}'),
                date_add(to_date('{max_d}'), 730),   -- buffer 2 years forward
                interval 1 day
            )) AS d
        )
    """)
)

DIM_DATE_TABLE = f"{GOLD_DB}.dim_date"

if DeltaTable.isDeltaTable(spark, DIM_DATE_TABLE.replace(f"{CATALOG}.", f"{CATALOG}/")):
    (
        DeltaTable.forName(spark, DIM_DATE_TABLE).alias("tgt")
        .merge(dim_date_df.alias("src"), "tgt.DateKey = src.DateKey")
        .whenNotMatchedInsertAll()
        .execute()
    )
else:
    (
        dim_date_df.write.format("delta").mode("overwrite")
        .saveAsTable(DIM_DATE_TABLE)
    )
print(f"[GOLD] ✅  {DIM_DATE_TABLE} loaded.")

# ── Final counts ──────────────────────────────────────────────
for t in [DIM_PART_TABLE, DIM_DEALER_TABLE, DIM_WAREHOUSE_TABLE, DIM_DATE_TABLE]:
    cnt = spark.table(t).count()
    print(f"   {t}: {cnt} rows")
