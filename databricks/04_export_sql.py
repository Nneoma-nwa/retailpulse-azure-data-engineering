# Databricks notebook source

from pyspark.sql import functions as F

from pyspark.sql import functions as F

# ============================================================
# 1. CONFIGURATION
# ============================================================

BASE = "abfss://retailpulse@<storage-account>.dfs.core.windows.net"

# Accept the run ID supplied by the Databricks job.
try:
    dbutils.widgets.get("run_id")
except Exception:
    dbutils.widgets.text(
        "run_id",
        "manual_test_20261120",
        "Pipeline run ID"
    )

run_id = dbutils.widgets.get("run_id").strip()

if not run_id:
    raise ValueError("run_id cannot be empty.")

GOLD_ROOT = f"{BASE}/gold_runs/{run_id}"
EXPORT_RUNS_ROOT = f"{BASE}/sql_exports"
EXPORT_ROOT = f"{EXPORT_RUNS_ROOT}/{run_id}"

print(f"Run ID: {run_id}")
print(f"Gold input: {GOLD_ROOT}")
print(f"SQL export root: {EXPORT_ROOT}")


# ============================================================
# 2. LOAD VERIFIED GOLD TABLES
# ============================================================

table_names = [
    "dim_customer",
    "dim_product",
    "dim_store",
    "fact_sales",
    "fact_inventory",
]

gold_tables = {}

for table_name in table_names:
    source_path = f"{GOLD_ROOT}/{table_name}"

    gold_tables[table_name] = (
        spark.read.format("delta").load(source_path)
    )

    print(
        f"LOADED: {table_name} "
        f"({gold_tables[table_name].count():,} rows)"
    )


# ============================================================
# 3. VALIDATE INPUTS BEFORE EXPORT
# ============================================================

def require(condition, message):
    if not condition:
        raise ValueError(f"EXPORT VALIDATION FAILED: {message}")

expected_counts = {
    table_name: df.count()
    for table_name, df in gold_tables.items()
}

for table_name, expected_count in expected_counts.items():
    require(
        "run_id" in gold_tables[table_name].columns,
        f"{table_name} is missing run_id lineage"
    )

    require(
        gold_tables[table_name]
        .filter(F.col("run_id").isNull())
        .limit(1).count() == 0,
        f"{table_name} contains null run_id values"
    )

print("ALL GOLD INPUT CHECKS PASSED")

# ============================================================
# 4. SAFE EXPORT PREFLIGHT
# Never reuse an existing export run directory.
# ============================================================

try:
    dbutils.fs.mkdirs(EXPORT_RUNS_ROOT)
    existing_export_runs = dbutils.fs.ls(EXPORT_RUNS_ROOT)
except Exception as e:
    raise RuntimeError(
        f"Cannot inspect SQL export root. No exports written. "
        f"Details: {str(e)[:400]}"
    ) from e

export_run_name = f"{run_id}/"

if any(entry.name == export_run_name for entry in existing_export_runs):
    raise ValueError(
        f"Export run already exists: {EXPORT_ROOT}. "
        "Nothing was written. Inspect existing exports or choose "
        "a new run ID."
    )

print("EXPORT PREFLIGHT PASSED")


# ============================================================
# 5. EXPORT GOLD TABLES AS PARQUET
# Each table is a directory containing Parquet part files.
# ADF Copy can use each directory as a source.
# ============================================================

for table_name, df in gold_tables.items():
    target_path = f"{EXPORT_ROOT}/{table_name}"

    (
        df.write
        .format("parquet")
        .mode("append")
        .save(target_path)
    )

    print(f"EXPORTED: {table_name}")


# ============================================================
# 6. READ-BACK VERIFICATION
# ============================================================

for table_name, expected_count in expected_counts.items():
    export_path = f"{EXPORT_ROOT}/{table_name}"

    exported_df = spark.read.format("parquet").load(export_path)
    actual_count = exported_df.count()

    require(
        actual_count == expected_count,
        f"{table_name}: export expected {expected_count} rows, "
        f"read back {actual_count}"
    )

    # Confirm exported columns match Gold columns.
    require(
        set(exported_df.columns) == set(gold_tables[table_name].columns),
        f"{table_name}: exported columns do not match Gold columns"
    )

    print(f"VERIFIED: {table_name} = {actual_count:,} rows")


# ============================================================
# 7. EXPORT SUMMARY
# ============================================================

print("\nALL SQL EXPORTS VERIFIED")
print(f"Run ID: {run_id}")
print(f"Export root: {EXPORT_ROOT}")

for table_name, expected_count in expected_counts.items():
    print(f"{table_name}: {expected_count:,} rows")


# COMMAND ----------

