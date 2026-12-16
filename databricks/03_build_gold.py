# Databricks notebook source

from pyspark.sql import functions as F

# ============================================================
# 1. CONFIGURATION
# ============================================================

BASE = "abfss://retailpulse@<storage-account>.dfs.core.windows.net"

# Accept the run ID from the Databricks job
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

SILVER_ROOT = f"{BASE}/validation_runs/{run_id}"
GOLD_RUNS_ROOT = f"{BASE}/gold_runs"
GOLD_OUTPUT_ROOT = f"{GOLD_RUNS_ROOT}/{run_id}"

print(f"Input run: {run_id}")
print(f"Silver root: {SILVER_ROOT}")
print(f"Gold output: {GOLD_OUTPUT_ROOT}")


# ============================================================
# 2. LOAD VERIFIED SILVER DATA
# ============================================================

def read_delta(relative_path):
    path = f"{SILVER_ROOT}/{relative_path}"
    return spark.read.format("delta").load(path)

customers = read_delta("silver/customers")
products = read_delta("silver/products")
stores = read_delta("silver/stores")
sales = read_delta("silver/sales")
inventory = read_delta("silver/inventory")

print("SILVER INPUTS LOADED")
print(f"Customers: {customers.count():,}")
print(f"Products: {products.count():,}")
print(f"Stores: {stores.count():,}")
print(f"Sales: {sales.count():,}")
print(f"Inventory: {inventory.count():,}")


# ============================================================
# 3. BUILD GOLD DIMENSIONS
# Natural business keys are retained for stable joins.
# ============================================================

dim_customer = (
    customers
    .drop("run_id", "processed_at")
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

dim_product = (
    products
    .drop("run_id", "processed_at")
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

dim_store = (
    stores
    .drop("run_id", "processed_at")
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)


# ============================================================
# 4. BUILD GOLD FACT TABLES
# ============================================================

# Sales fact: one row per validated transaction.
# Gross sales = quantity * unit price.
# Net sales = gross sales - discount amount.

fact_sales = (
    sales
    .withColumn(
        "sale_date",
        F.to_date("sale_timestamp")
    )
    .withColumn(
        "sale_date_key",
        F.date_format("sale_timestamp", "yyyyMMdd").cast("int")
    )
    .withColumn(
        "gross_sales_amount",
        (
            F.col("quantity").cast("decimal(18,2)")
            * F.col("unit_price")
        ).cast("decimal(20,2)")
    )
    .withColumn(
        "net_sales_amount",
        (
            F.col("quantity").cast("decimal(18,2)")
            * F.col("unit_price")
            - F.col("discount_amount")
        ).cast("decimal(20,2)")
    )
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

# Inventory fact: one row per validated date/store/product snapshot.
fact_inventory = (
    inventory
    .withColumn(
        "snapshot_date_key",
        F.date_format("snapshot_date", "yyyyMMdd").cast("int")
    )
    .withColumn(
        "inventory_on_hand_value",
        (
            F.col("on_hand_qty").cast("decimal(18,2)")
            * F.col("unit_cost")
        ).cast("decimal(20,2)")
    )
    .withColumn(
        "inventory_on_order_value",
        (
            F.col("on_order_qty").cast("decimal(18,2)")
            * F.col("unit_cost")
        ).cast("decimal(20,2)")
    )
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)


# ============================================================
# 5. VALIDATE GOLD CANDIDATES
# ============================================================

def require(condition, message):
    if not condition:
        raise ValueError(f"GOLD VALIDATION FAILED: {message}")

def row_count(df):
    return df.count()

# Dimension keys must be unique and non-null.
for name, df, key in [
    ("dim_customer", dim_customer, "customer_id"),
    ("dim_product", dim_product, "product_id"),
    ("dim_store", dim_store, "store_id"),
]:
    require(
        df.filter(F.col(key).isNull()).limit(1).count() == 0,
        f"{name} contains null {key} values"
    )
    require(
        df.groupBy(key).count()
        .filter(F.col("count") > 1)
        .limit(1).count() == 0,
        f"{name} contains duplicate {key} values"
    )

# Fact counts must reconcile to their Silver inputs.
require(
    row_count(fact_sales) == row_count(sales),
    "Sales fact count does not match Silver sales"
)

require(
    row_count(fact_inventory) == row_count(inventory),
    "Inventory fact count does not match Silver inventory"
)

# Sales fact keys must resolve to Gold dimensions.
for key, dimension in [
    ("customer_id", dim_customer),
    ("product_id", dim_product),
    ("store_id", dim_store),
]:
    require(
        fact_sales.join(
            dimension.select(key), key, "left_anti"
        ).limit(1).count() == 0,
        f"fact_sales contains unresolved {key} values"
    )

# Inventory fact keys must resolve to Gold dimensions.
for key, dimension in [
    ("product_id", dim_product),
    ("store_id", dim_store),
]:
    require(
        fact_inventory.join(
            dimension.select(key), key, "left_anti"
        ).limit(1).count() == 0,
        f"fact_inventory contains unresolved {key} values"
    )

# Inventory snapshot grain must remain unique.
require(
    fact_inventory
    .groupBy("snapshot_date", "store_id", "product_id")
    .count()
    .filter(F.col("count") > 1)
    .limit(1).count() == 0,
    "fact_inventory contains duplicate snapshot keys"
)

# Sales amounts should not be negative or null.
require(
    fact_sales.filter(
        F.col("gross_sales_amount").isNull()
        | F.col("net_sales_amount").isNull()
        | (F.col("gross_sales_amount") < 0)
        | (F.col("net_sales_amount") < 0)
    ).limit(1).count() == 0,
    "Sales fact contains invalid gross or net sales amounts"
)

print("ALL GOLD CANDIDATE VALIDATIONS PASSED")


# ============================================================
# 6. DEFINE OUTPUTS
# ============================================================

gold_outputs = {
    "dim_customer": dim_customer,
    "dim_product": dim_product,
    "dim_store": dim_store,
    "fact_sales": fact_sales,
    "fact_inventory": fact_inventory,
}


# ============================================================
# 7. SAFE PREFLIGHT
# Never reuse an existing Gold run directory.
# ============================================================

try:
    dbutils.fs.mkdirs(GOLD_RUNS_ROOT)
    existing_runs = dbutils.fs.ls(GOLD_RUNS_ROOT)
except Exception as e:
    raise RuntimeError(
        f"Cannot inspect Gold output directory: {str(e)[:400]}"
    ) from e

gold_run_name = f"{run_id}/"

if any(entry.name == gold_run_name for entry in existing_runs):
    raise ValueError(
        f"Gold run already exists: {GOLD_OUTPUT_ROOT}. "
        "Nothing was written. Inspect the existing outputs "
        "or choose a new run ID."
    )


# ============================================================
# 8. WRITE GOLD DELTA TABLES
# Each table is written to a new run-specific path.
# ============================================================

for table_name, df in gold_outputs.items():
    target_path = f"{GOLD_OUTPUT_ROOT}/{table_name}"

    (
        df.write
        .format("delta")
        .mode("append")
        .save(target_path)
    )

    print(f"WRITTEN: {table_name}")


# ============================================================
# 9. READ-BACK VERIFICATION
# ============================================================

expected_counts = {
    "dim_customer": row_count(dim_customer),
    "dim_product": row_count(dim_product),
    "dim_store": row_count(dim_store),
    "fact_sales": row_count(fact_sales),
    "fact_inventory": row_count(fact_inventory),
}

for table_name, expected in expected_counts.items():
    actual = (
        spark.read.format("delta")
        .load(f"{GOLD_OUTPUT_ROOT}/{table_name}")
        .count()
    )

    require(
        actual == expected,
        f"{table_name}: expected {expected}, read back {actual}"
    )

    print(f"VERIFIED: {table_name} = {actual:,} rows")

print("\nGOLD LAYER BUILD AND READ-BACK VERIFICATION SUCCEEDED")
print(f"Gold output: {GOLD_OUTPUT_ROOT}")


# COMMAND ----------

