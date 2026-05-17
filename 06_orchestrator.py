# Databricks Notebook – 06_Pipeline Orchestration
# Toyota Parts Inventory ETL | Medallion Architecture
# =============================================================
# PURPOSE : Master orchestration notebook. Can be scheduled
#           via Databricks Workflows (Jobs) or triggered from
#           Azure Data Factory (ADF via Linked Service).
#           Runs Bronze → Silver → Gold in sequence with
#           error-handling and run metadata logging.
# =============================================================

import uuid, json
from datetime import datetime
from pyspark.sql import SparkSession
from pyspark.sql.functions import lit, current_timestamp

spark = SparkSession.builder.getOrCreate()

# ── Widgets ───────────────────────────────────────────────────
dbutils.widgets.text("catalog",     "toyota_catalog",  "Unity Catalog")
dbutils.widgets.text("env",         "dev",             "Environment")
dbutils.widgets.text("source_path",
    "abfss://raw@<your-adls-account>.dfs.core.windows.net/toyota/distribution/",
    "Source ADLS Path")

CATALOG     = dbutils.widgets.get("catalog")
ENV         = dbutils.widgets.get("env")
SOURCE_PATH = dbutils.widgets.get("source_path")

RUN_ID      = str(uuid.uuid4())
RUN_START   = datetime.utcnow()
LAYERS      = ["bronze", "silver", "gold_dims", "gold_facts", "gold_aggs"]

run_log = []

def run_layer(notebook_path: str, layer_name: str, extra_params: dict = {}):
    """Execute a child notebook and log the result."""
    params = {
        "catalog":     CATALOG,
        "env":         ENV,
        "source_path": SOURCE_PATH,
        **extra_params,
    }
    start = datetime.utcnow()
    try:
        result = dbutils.notebook.run(notebook_path, timeout_seconds=1800, arguments=params)
        status = "SUCCESS"
        error  = None
    except Exception as e:
        status = "FAILED"
        error  = str(e)
        raise
    finally:
        end = datetime.utcnow()
        run_log.append({
            "run_id":       RUN_ID,
            "layer":        layer_name,
            "notebook":     notebook_path,
            "status":       status,
            "error":        error,
            "duration_sec": (end - start).total_seconds(),
            "started_at":   start.isoformat(),
            "finished_at":  end.isoformat(),
        })

# ── Execute pipeline layers ───────────────────────────────────
print(f"[PIPELINE] Run ID: {RUN_ID}  |  Env: {ENV}  |  Started: {RUN_START}")

try:
    run_layer("./01_bronze_ingest",    "bronze")
    run_layer("./02_silver_cleanse",   "silver")
    run_layer("./03_gold_dimensions",  "gold_dims")
    run_layer("./04_gold_facts",       "gold_facts")
    run_layer("./05_gold_aggregations","gold_aggs")
    pipeline_status = "SUCCESS"
except Exception as e:
    pipeline_status = "FAILED"
    print(f"[PIPELINE] ❌  Pipeline failed: {e}")

# ── Persist run log to Delta ──────────────────────────────────
log_df = spark.createDataFrame(run_log)
(
    log_df.write.format("delta").mode("append")
    .saveAsTable(f"{CATALOG}.bronze.pipeline_run_log")
)

# ── Summary ───────────────────────────────────────────────────
duration = (datetime.utcnow() - RUN_START).total_seconds()
print(f"\n[PIPELINE] Status : {pipeline_status}")
print(f"[PIPELINE] Duration: {duration:.1f}s")

for entry in run_log:
    icon = "✅" if entry["status"] == "SUCCESS" else "❌"
    print(f"  {icon}  {entry['layer']:<14} {entry['duration_sec']:.1f}s")

if pipeline_status == "FAILED":
    dbutils.notebook.exit(json.dumps({"status": "FAILED", "run_id": RUN_ID}))
else:
    dbutils.notebook.exit(json.dumps({"status": "SUCCESS", "run_id": RUN_ID}))
