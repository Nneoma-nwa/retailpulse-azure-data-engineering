# Databricks notebook source

from delta.tables import DeltaTable
from pyspark.sql import functions as F
from pyspark.sql.types import DecimalType, IntegerType, TimestampType

# ============================================================
# 1. PARAMETERS
# ============================================================
try:
    dbutils.widgets.get("run_id")
except Exception:
    dbutils.widgets.text("run_id", "", "Run ID")

try:
    dbutils.widgets.get("commit_enabled")
except Exception:
    dbutils.widgets.dropdown(
        "commit_enabled", "false", ["false", "true"], "Enable Commit"
    )

run_id = dbutils.widgets.get("run_id").strip()
commit_enabled = (
    dbutils.widgets.get("commit_enabled").strip().lower() == "true"
)

if not run_id:
    raise ValueError("run_id is required.")

# ============================================================
# 2. PATHS
# ============================================================
BASE = "abfss://retailpulse@<storage-account>.dfs.core.windows.net"

SILVER_PATH = f"{BASE}/validation_runs/{run_id}/silver/sales"
REGISTRY_PATH = f"{BASE}/processed_history/sales_transaction_registry"

print(f"Run ID: {run_id}")
print(f"Commit enabled: {commit_enabled}")
print(f"Silver path: {SILVER_PATH}")
print(f"Registry path: {REGISTRY_PATH}")

if not DeltaTable.isDeltaTable(spark, SILVER_PATH):
    raise ValueError(f"Silver Delta output not found: {SILVER_PATH}")

if not DeltaTable.isDeltaTable(spark, REGISTRY_PATH):
    raise ValueError(f"Registry Delta table not found: {REGISTRY_PATH}")

sales_df = spark.read.format("delta").load(SILVER_PATH)
registry_df = spark.read.format("delta").load(REGISTRY_PATH)

# ============================================================
# 3. VALIDATE SCHEMAS
# ============================================================
sales_required = {
    "transaction_id", "sale_timestamp", "product_id",
    "customer_id", "store_id", "quantity", "unit_price",
    "discount_amount", "payment_method"
}

registry_required = sales_required | {"payload_hash"}

missing_sales = sales_required - set(sales_df.columns)
missing_registry = registry_required - set(registry_df.columns)

if missing_sales:
    raise ValueError(f"Missing Silver columns: {sorted(missing_sales)}")

if missing_registry:
    raise ValueError(f"Missing registry columns: {sorted(missing_registry)}")

# ============================================================
# 4. BUILD CANONICAL INCOMING PAYLOAD
# ============================================================
incoming = sales_df.select(
    F.col("transaction_id").cast("string").alias("transaction_id"),
    F.col("sale_timestamp").cast(TimestampType()).alias("sale_timestamp"),
    F.col("product_id").cast("string").alias("product_id"),
    F.col("customer_id").cast("string").alias("customer_id"),
    F.col("store_id").cast("string").alias("store_id"),
    F.col("quantity").cast(IntegerType()).alias("quantity"),
    F.col("unit_price").cast(DecimalType(18, 2)).alias("unit_price"),
    F.col("discount_amount").cast(DecimalType(18, 2)).alias(
        "discount_amount"
    ),
    F.col("payment_method").cast("string").alias("payment_method"),
)

# This serialization was validated against the existing registry
# for the 49,969 baseline Silver transactions.
incoming = incoming.withColumn(
    "payload_hash",
    F.sha2(
        F.to_json(
            F.struct(
                "sale_timestamp",
                "product_id",
                "customer_id",
                "store_id",
                "quantity",
                "unit_price",
                "discount_amount",
                "payment_method",
            )
        ),
        256,
    ),
)

incoming_count = incoming.count()
distinct_ids = incoming.select("transaction_id").distinct().count()

if incoming_count == 0:
    raise ValueError("Silver sales is empty.")

if incoming_count != distinct_ids:
    raise ValueError("Duplicate transaction IDs found in Silver sales.")

invalid_rows = incoming.filter(
    F.col("transaction_id").isNull()
    | (F.trim("transaction_id") == "")
    | F.col("sale_timestamp").isNull()
    | F.col("product_id").isNull()
    | F.col("customer_id").isNull()
    | F.col("store_id").isNull()
    | F.col("quantity").isNull()
    | F.col("unit_price").isNull()
    | F.col("discount_amount").isNull()
    | F.col("payment_method").isNull()
    | F.col("payload_hash").isNull()
).count()

if invalid_rows:
    raise ValueError(f"{invalid_rows} incoming rows have invalid fields.")

# ============================================================
# 5. VALIDATE REGISTRY INTEGRITY
# ============================================================
registry_duplicate_ids = (
    registry_df.groupBy("transaction_id")
    .count()
    .filter(F.col("count") > 1)
    .count()
)

if registry_duplicate_ids:
    raise ValueError(
        f"Registry contains {registry_duplicate_ids} duplicated IDs."
    )

registry_keys = registry_df.select(
    "transaction_id", "payload_hash"
).alias("r")

incoming_keys = incoming.select(
    "transaction_id", "payload_hash"
).alias("s")

# ============================================================
# 6. REJECT CONFLICTS
# ============================================================
matched = incoming_keys.join(
    registry_keys,
    F.col("s.transaction_id") == F.col("r.transaction_id"),
    "inner",
)

conflicts = matched.filter(
    ~F.col("s.payload_hash").eqNullSafe(F.col("r.payload_hash"))
)

conflict_count = conflicts.count()

if conflict_count:
    print("Conflicting transaction sample:")
    conflicts.select(
        F.col("s.transaction_id").alias("transaction_id"),
        F.col("r.payload_hash").alias("registry_hash"),
        F.col("s.payload_hash").alias("incoming_hash"),
    ).show(20, truncate=False)

    raise ValueError(
        f"{conflict_count} existing transaction IDs have conflicting "
        "payloads. Registry commit aborted."
    )

identical_replays = matched.count()

new_transactions = incoming.join(
    registry_df.select("transaction_id"),
    on="transaction_id",
    how="left_anti",
)

new_count = new_transactions.count()

print("\nREGISTRY RECONCILIATION")
print(f"Incoming Silver rows: {incoming_count:,}")
print(f"Identical existing transactions: {identical_replays:,}")
print(f"New transactions: {new_count:,}")
print(f"Payload conflicts: {conflict_count:,}")

# ============================================================
# 7. DRY RUN OR COMMIT
# ============================================================
if not commit_enabled:
    print("\nDRY RUN ONLY — registry was not modified.")

else:
    # The ADF pipeline must invoke this activity only after
    # SP_Load_Gold succeeds.
    #
    # Insert only transaction IDs not already in the registry.
    # Existing rows are never updated.
    target = DeltaTable.forPath(spark, REGISTRY_PATH)

    (
        target.alias("t")
        .merge(
            incoming.alias("s"),
            "t.transaction_id = s.transaction_id",
        )
        .whenNotMatchedInsertAll()
        .execute()
    )

    # ========================================================
    # 8. POST-COMMIT VERIFICATION
    # ========================================================
    final_registry = spark.read.format("delta").load(REGISTRY_PATH)

    final_count = final_registry.count()
    final_distinct_count = (
        final_registry.select("transaction_id").distinct().count()
    )

    if final_count != final_distinct_count:
        raise ValueError(
            "Post-commit verification failed: duplicate registry IDs."
        )

    remaining = (
        incoming.alias("s")
        .join(
            final_registry.select(
                "transaction_id", "payload_hash"
            ).alias("t"),
            F.col("s.transaction_id") == F.col("t.transaction_id"),
            "left",
        )
        .filter(
            F.col("t.transaction_id").isNull()
            | ~F.col("s.payload_hash").eqNullSafe(F.col("t.payload_hash"))
        )
        .count()
    )

    if remaining:
        raise ValueError(
            f"Post-commit verification failed for {remaining} rows."
        )

    print("\nREGISTRY COMMIT SUCCEEDED")
    print(f"New transactions identified: {new_count:,}")
    print(f"Final registry rows: {final_count:,}")
    print(f"Final distinct transaction IDs: {final_distinct_count:,}")
    print("Incoming transaction payloads verified.")


# COMMAND ----------

