# Databricks Notebook – 05_Gold Layer: Business Aggregations (Data Mart)
# Toyota Parts Inventory ETL | Medallion Architecture
# =============================================================
# PURPOSE : Pre-aggregated Gold views / tables consumed by
#           Power BI / Azure Analysis Services. These replace
#           the computed columns in the Azure SQL star schema
#           with Delta-native persisted aggregations.
# =============================================================

from pyspark.sql import SparkSession

spark = SparkSession.builder.getOrCreate()

dbutils.widgets.text("catalog", "toyota_catalog", "Unity Catalog")
CATALOG = dbutils.widgets.get("catalog")

GOLD_DB     = f"{CATALOG}.gold"
D_PART      = f"{GOLD_DB}.dim_part"
D_DEALER    = f"{GOLD_DB}.dim_dealer"
D_WAREHOUSE = f"{GOLD_DB}.dim_warehouse"
D_DATE      = f"{GOLD_DB}.dim_date"
F_ORDERS    = f"{GOLD_DB}.fact_orders"
F_STOCK     = f"{GOLD_DB}.fact_inventory_stock"

# ═══════════════════════════════════════════════════════════════
# AGG 1 – Monthly Sales by Province & Category
# ═══════════════════════════════════════════════════════════════
spark.sql(f"""
    CREATE OR REPLACE TABLE {GOLD_DB}.agg_monthly_sales_province_category AS
    SELECT
        dd.Year,
        dd.Month,
        dd.MonthName,
        dl.Province_Full,
        dp.Part_Category,
        COUNT(*)                        AS Order_Count,
        SUM(fo.Order_Qty)               AS Total_Qty,
        SUM(fo.Order_Value_ZAR)         AS Total_Order_Value_ZAR,
        AVG(fo.Lead_Time_Actual_Days)   AS Avg_Lead_Days,
        MIN(fo.Lead_Time_Actual_Days)   AS Min_Lead_Days,
        MAX(fo.Lead_Time_Actual_Days)   AS Max_Lead_Days
    FROM {F_ORDERS}     fo
    JOIN {D_DATE}       dd ON fo.OrderDateKey  = dd.DateKey
    JOIN {D_PART}       dp ON fo.PartKey       = dp.PartKey
    JOIN {D_DEALER}     dl ON fo.DealerKey     = dl.DealerKey
    GROUP BY dd.Year, dd.Month, dd.MonthName, dl.Province_Full, dp.Part_Category
    ORDER BY dd.Year, dd.Month
""")
print("[GOLD] ✅  agg_monthly_sales_province_category")

# ═══════════════════════════════════════════════════════════════
# AGG 2 – Live Inventory Health by Warehouse & Category
# ═══════════════════════════════════════════════════════════════
spark.sql(f"""
    CREATE OR REPLACE TABLE {GOLD_DB}.agg_inventory_health AS
    SELECT
        dw.Warehouse_Location,
        dw.Province_Full,
        dp.Part_Category,
        fs.Stock_Status,
        COUNT(DISTINCT dp.PartKey)  AS Distinct_Parts,
        SUM(fs.Current_Stock)       AS Total_Units,
        SUM(fs.Safety_Stock)        AS Total_Safety_Stock,
        SUM(fs.Stock_Value_ZAR)     AS Total_Stock_Value_ZAR,
        MAX(dd.FullDate)            AS Snapshot_Date
    FROM {F_STOCK}      fs
    JOIN {D_PART}       dp ON fs.PartKey       = dp.PartKey
    JOIN {D_WAREHOUSE}  dw ON fs.WarehouseKey  = dw.WarehouseKey
    JOIN {D_DATE}       dd ON fs.SnapshotDateKey = dd.DateKey
    GROUP BY dw.Warehouse_Location, dw.Province_Full,
             dp.Part_Category, fs.Stock_Status
""")
print("[GOLD] ✅  agg_inventory_health")

# ═══════════════════════════════════════════════════════════════
# AGG 3 – Dealer Performance Scorecard
# ═══════════════════════════════════════════════════════════════
spark.sql(f"""
    CREATE OR REPLACE TABLE {GOLD_DB}.agg_dealer_scorecard AS
    SELECT
        dl.Dealer_Code,
        dl.Dealer_Name,
        dl.Province_Full,
        COUNT(*)                        AS Total_Orders,
        SUM(fo.Order_Value_ZAR)         AS Total_Revenue_ZAR,
        AVG(fo.Order_Value_ZAR)         AS Avg_Order_Value_ZAR,
        AVG(fo.Lead_Time_Actual_Days)   AS Avg_Delivery_Days,
        SUM(CASE WHEN fo.Lead_Time_Actual_Days > dp.Lead_Time_Days
                 THEN 1 ELSE 0 END)     AS Late_Deliveries,
        ROUND(
            100.0 * SUM(CASE WHEN fo.Lead_Time_Actual_Days <= dp.Lead_Time_Days
                             THEN 1 ELSE 0 END) / COUNT(*),
            2
        )                               AS On_Time_Delivery_Pct
    FROM {F_ORDERS}     fo
    JOIN {D_DEALER}     dl ON fo.DealerKey = dl.DealerKey
    JOIN {D_PART}       dp ON fo.PartKey   = dp.PartKey
    GROUP BY dl.Dealer_Code, dl.Dealer_Name, dl.Province_Full
    ORDER BY Total_Revenue_ZAR DESC
""")
print("[GOLD] ✅  agg_dealer_scorecard")

# ═══════════════════════════════════════════════════════════════
# AGG 4 – Parts Reorder Alerts (stock below safety level)
# ═══════════════════════════════════════════════════════════════
spark.sql(f"""
    CREATE OR REPLACE TABLE {GOLD_DB}.agg_reorder_alerts AS
    SELECT
        dp.Toyota_Part_Number,
        dp.Part_Description,
        dp.Part_Category,
        dw.Warehouse_Location,
        dw.Province_Full,
        fs.Current_Stock,
        fs.Safety_Stock,
        (fs.Safety_Stock - fs.Current_Stock)    AS Shortfall_Units,
        dp.Lead_Time_Days,
        fs.Stock_Status,
        CASE
            WHEN fs.Current_Stock = 0                   THEN 'CRITICAL'
            WHEN fs.Current_Stock < fs.Safety_Stock     THEN 'HIGH'
            ELSE 'MONITOR'
        END                                             AS Alert_Level
    FROM {F_STOCK}      fs
    JOIN {D_PART}       dp ON fs.PartKey      = dp.PartKey
    JOIN {D_WAREHOUSE}  dw ON fs.WarehouseKey = dw.WarehouseKey
    WHERE fs.Stock_Status IN ('OUT_OF_STOCK', 'BELOW_SAFETY')
    ORDER BY Alert_Level, Shortfall_Units DESC
""")
print("[GOLD] ✅  agg_reorder_alerts")

# ── Preview reorder alerts ────────────────────────────────────
display(spark.table(f"{GOLD_DB}.agg_reorder_alerts"))
