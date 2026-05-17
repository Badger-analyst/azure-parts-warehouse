# Databricks Notebook – 01_Bronze Layer: Raw Ingestion
# Toyota Parts Inventory ETL | Medallion Architecture
# =============================================================
# PURPOSE : Land raw CSV data from ADLS / DBFS as-is into the
#           Bronze Delta table. No transformations – only schema
#           enforcement and audit metadata.
# =============================================================

# ── 0. Imports & Config ───────────────────────────────────────
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    current_timestamp, input_file_name, lit, col
)
from pyspark.sql.types import (
    StructType, StructField,
    IntegerType, StringType, DecimalType, DateType
)
from delta.tables import DeltaTable

spark = SparkSession.builder.getOrCreate()

# ── Widget parameters (set at runtime or via ADF pipeline) ───
dbutils.widgets.text("source_path",
    "abfss://raw@<your-adls-account>.dfs.core.windows.net/toyota/distribution/",
    "Source ADLS Path")
dbutils.widgets.text("catalog",   "toyota_catalog",   "Unity Catalog")
dbutils.widgets.text("env",       "dev",              "Environment (dev/uat/prod)")

SOURCE_PATH   = dbutils.widgets.get("source_path")
CATALOG       = dbutils.widgets.get("catalog")
ENV           = dbutils.widgets.get("env")

BRONZE_DB     = f"{CATALOG}.bronze"
BRONZE_TABLE  = f"{BRONZE_DB}.toyota_distribution_raw"

# ── 1. Create catalog / schema if they don't exist ───────────
spark.sql(f"CREATE CATALOG IF NOT EXISTS {CATALOG}")
spark.sql(f"CREATE SCHEMA  IF NOT EXISTS {BRONZE_DB}")

# ── 2. Define the raw schema (mirrors stg_Toyota_Distribution)
RAW_SCHEMA = StructType([
    StructField("Distribution_ID",      IntegerType(),  True),
    StructField("Toyota_Part_Number",   StringType(),   True),
    StructField("Part_Description",     StringType(),   True),
    StructField("Part_Category",        StringType(),   True),
    StructField("Unit_Price_ZAR",       DecimalType(10,2), True),
    StructField("Weight_kg",            DecimalType(6,2),  True),
    StructField("Lead_Time_Days",       IntegerType(),  True),
    StructField("Safety_Stock",         IntegerType(),  True),
    StructField("Current_Stock",        IntegerType(),  True),
    StructField("Dealer_Code",          StringType(),   True),
    StructField("Dealer_Name",          StringType(),   True),
    StructField("Province",             StringType(),   True),
    StructField("Region",               StringType(),   True),
    StructField("Order_Qty",            IntegerType(),  True),
    StructField("Order_Date",           DateType(),     True),
    StructField("Shipment_Date",        DateType(),     True),
    StructField("Delivery_Date",        DateType(),     True),
    StructField("Warehouse_Location",   StringType(),   True),
])

# ── 3. Read CSV (supports both full-load and incremental drop) ─
print(f"[BRONZE] Reading from: {SOURCE_PATH}")

df_raw = (
    spark.read
    .option("header",       "true")
    .option("dateFormat",   "yyyy-MM-dd")
    .option("mode",         "PERMISSIVE")          # bad rows → _corrupt_record
    .option("columnNameOfCorruptRecord", "_corrupt_record")
    .schema(RAW_SCHEMA)
    .csv(SOURCE_PATH)
    # Audit columns – never stripped in Bronze
    .withColumn("_ingested_at",   current_timestamp())
    .withColumn("_source_file",   input_file_name())
    .withColumn("_env",           lit(ENV))
    .withColumn("_layer",         lit("bronze"))
)

print(f"[BRONZE] Rows read: {df_raw.count()}")

# ── 4. Write to Delta (append-only in Bronze) ─────────────────
(
    df_raw.write
    .format("delta")
    .mode("append")
    .option("mergeSchema", "true")        # safe schema evolution
    .saveAsTable(BRONZE_TABLE)
)

print(f"[BRONZE] ✅  Data written to {BRONZE_TABLE}")

# ── 5. Quarantine: surface corrupt records ─────────────────────
bad_rows = df_raw.filter(col("_corrupt_record").isNotNull())
bad_count = bad_rows.count()

if bad_count > 0:
    print(f"[BRONZE] ⚠️  {bad_count} corrupt rows detected – writing to quarantine")
    QUARANTINE_TABLE = f"{BRONZE_DB}.toyota_distribution_quarantine"
    (
        bad_rows.write
        .format("delta")
        .mode("append")
        .saveAsTable(QUARANTINE_TABLE)
    )
else:
    print("[BRONZE] ✅  No corrupt rows.")

# ── 6. Auto-optimise ──────────────────────────────────────────
spark.sql(f"OPTIMIZE {BRONZE_TABLE}")

# ── 7. Quick sanity check ─────────────────────────────────────
display(spark.sql(f"SELECT COUNT(*) AS total_rows FROM {BRONZE_TABLE}"))
display(spark.sql(f"SELECT * FROM {BRONZE_TABLE} LIMIT 5"))
