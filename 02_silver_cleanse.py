# Databricks Notebook – 02_Silver Layer: Cleanse & Conform
# Toyota Parts Inventory ETL | Medallion Architecture
# =============================================================
# PURPOSE : Read from Bronze Delta, apply data-quality rules,
#           deduplicate, standardise, and write cleansed rows to
#           Silver Delta tables. Still wide / denormalised – no
#           dimensional modelling yet.
# =============================================================

# ── 0. Imports & Config ───────────────────────────────────────
from pyspark.sql import SparkSession, Window
from pyspark.sql.functions import (
    col, trim, upper, lower, when, to_date, datediff,
    current_timestamp, lit, row_number, regexp_replace,
    isnan, isnull, coalesce
)
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()

# ── Widgets ───────────────────────────────────────────────────
dbutils.widgets.text("catalog",  "toyota_catalog", "Unity Catalog")
dbutils.widgets.text("env",      "dev",            "Environment")

CATALOG      = dbutils.widgets.get("catalog")
ENV          = dbutils.widgets.get("env")

BRONZE_TABLE = f"{CATALOG}.bronze.toyota_distribution_raw"
SILVER_DB    = f"{CATALOG}.silver"
SILVER_TABLE = f"{SILVER_DB}.toyota_distribution_cleansed"

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER_DB}")

# ── 1. Read latest Bronze data ────────────────────────────────
print("[SILVER] Loading Bronze data …")
df_bronze = spark.table(BRONZE_TABLE).filter(col("_corrupt_record").isNull())

# ── 2. Data Quality Checks ────────────────────────────────────
# Rule DQ-01: Mandatory keys must not be null
mandatory_cols = ["Distribution_ID", "Toyota_Part_Number", "Dealer_Code",
                  "Warehouse_Location", "Order_Date"]

df_valid = df_bronze
for c in mandatory_cols:
    df_valid = df_valid.filter(col(c).isNotNull())

# Rule DQ-02: Numeric sanity
df_valid = (
    df_valid
    .filter(col("Unit_Price_ZAR") > 0)
    .filter(col("Order_Qty")      > 0)
    .filter(col("Current_Stock")  >= 0)
    .filter(col("Safety_Stock")   >= 0)
    .filter(col("Weight_kg")      > 0)
)

# Rule DQ-03: Shipment must be >= Order Date; Delivery >= Shipment
df_valid = (
    df_valid
    .filter(
        col("Shipment_Date").isNull() |
        (datediff(col("Shipment_Date"), col("Order_Date")) >= 0)
    )
    .filter(
        col("Delivery_Date").isNull() |
        (datediff(col("Delivery_Date"), col("Shipment_Date")) >= 0)
    )
)

# ── 3. Standardise / transform ───────────────────────────────
df_cleansed = (
    df_valid
    # Trim & normalise string fields
    .withColumn("Toyota_Part_Number",   upper(trim(col("Toyota_Part_Number"))))
    .withColumn("Part_Description",     trim(col("Part_Description")))
    .withColumn("Part_Category",        trim(col("Part_Category")))
    .withColumn("Dealer_Code",          upper(trim(col("Dealer_Code"))))
    .withColumn("Dealer_Name",          trim(col("Dealer_Name")))
    .withColumn("Province",             upper(trim(col("Province"))))
    .withColumn("Region",               trim(col("Region")))
    .withColumn("Warehouse_Location",   trim(col("Warehouse_Location")))

    # Derived fields
    .withColumn("Lead_Time_Actual_Days",
        when(
            col("Delivery_Date").isNotNull() & col("Order_Date").isNotNull(),
            datediff(col("Delivery_Date"), col("Order_Date"))
        ).otherwise(col("Lead_Time_Days"))
    )
    .withColumn("Order_Value_ZAR",
        (col("Order_Qty") * col("Unit_Price_ZAR")).cast("decimal(14,2)")
    )
    .withColumn("Stock_Status",
        when(col("Current_Stock") == 0,                         lit("OUT_OF_STOCK"))
        .when(col("Current_Stock") < col("Safety_Stock"),       lit("BELOW_SAFETY"))
        .when(col("Current_Stock") < col("Safety_Stock") * 1.2, lit("NEAR_SAFETY"))
        .otherwise(                                             lit("ADEQUATE"))
    )
    .withColumn("Province_Full",
        when(col("Province") == "GP",  lit("Gauteng"))
        .when(col("Province") == "WC",  lit("Western Cape"))
        .when(col("Province") == "KZN", lit("KwaZulu-Natal"))
        .when(col("Province") == "EC",  lit("Eastern Cape"))
        .when(col("Province") == "LP",  lit("Limpopo"))
        .when(col("Province") == "MP",  lit("Mpumalanga"))
        .when(col("Province") == "NW",  lit("North West"))
        .when(col("Province") == "FS",  lit("Free State"))
        .when(col("Province") == "NC",  lit("Northern Cape"))
        .otherwise(col("Province"))
    )

    # Silver audit columns
    .withColumn("_silver_processed_at", current_timestamp())
    .withColumn("_env",                 lit(ENV))
    .withColumn("_layer",               lit("silver"))

    # Drop Bronze internal columns
    .drop("_ingested_at", "_source_file", "_corrupt_record")
)

# ── 4. Deduplicate – keep latest per Distribution_ID ─────────
w = Window.partitionBy("Distribution_ID").orderBy(col("_silver_processed_at").desc())
df_deduped = (
    df_cleansed
    .withColumn("_rn", row_number().over(w))
    .filter(col("_rn") == 1)
    .drop("_rn")
)

row_count = df_deduped.count()
print(f"[SILVER] Rows after cleanse + dedup: {row_count}")

# ── 5. UPSERT into Silver Delta (merge on Distribution_ID) ────
if DeltaTable.isDeltaTable(spark, f"{SILVER_DB}.{SILVER_TABLE.split('.')[-1]}"):
    silver_dt = DeltaTable.forName(spark, SILVER_TABLE)
    (
        silver_dt.alias("tgt")
        .merge(
            df_deduped.alias("src"),
            "tgt.Distribution_ID = src.Distribution_ID"
        )
        .whenMatchedUpdateAll()
        .whenNotMatchedInsertAll()
        .execute()
    )
    print(f"[SILVER] ✅  Merge complete on {SILVER_TABLE}")
else:
    (
        df_deduped.write
        .format("delta")
        .mode("overwrite")
        .option("overwriteSchema", "true")
        .partitionBy("Province")
        .saveAsTable(SILVER_TABLE)
    )
    print(f"[SILVER] ✅  Initial write complete on {SILVER_TABLE}")

# ── 6. Data quality summary ───────────────────────────────────
dq_summary = spark.sql(f"""
    SELECT
        Stock_Status,
        COUNT(*)            AS record_count,
        AVG(Order_Value_ZAR) AS avg_order_value_ZAR,
        SUM(Current_Stock)  AS total_stock_units
    FROM {SILVER_TABLE}
    GROUP BY Stock_Status
    ORDER BY record_count DESC
""")
display(dq_summary)

# ── 7. Optimise & Z-Order ─────────────────────────────────────
spark.sql(f"OPTIMIZE {SILVER_TABLE} ZORDER BY (Toyota_Part_Number, Dealer_Code)")
print("[SILVER] ✅  OPTIMIZE + ZORDER done.")
