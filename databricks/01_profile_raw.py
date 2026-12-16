# Databricks notebook source

# 01_profile_raw
# RetailPulse source profiling
# Designed for Azure Data Factory orchestration

dbutils.widgets.text(
    "raw_root",
    "abfss://retailpulse@<storage-account>.dfs.core.windows.net/raw"
)

dbutils.widgets.text("batch_id", "")

raw_root = dbutils.widgets.get("raw_root").strip().rstrip("/")
batch_id = dbutils.widgets.get("batch_id").strip()

if not raw_root:
    raise ValueError("raw_root is required.")

if not batch_id:
    raise ValueError("batch_id is required for an orchestrated run.")

print(f"Storage account: retailpulse01")
print(f"Container: retailpulse")
print(f"Raw root: {raw_root}")
print(f"Batch ID: {batch_id or '(manual profiling test)'}")


# COMMAND ----------


test_path = f"{raw_root}/reference/customers.csv"

print(f"Testing access to: {test_path}")

test_df = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(test_path)
)

print("Read test succeeded.")
print(f"Columns: {test_df.columns}")
display(test_df.limit(5))


# COMMAND ----------


from pyspark.sql import functions as F

raw_files = [
    ("customers", f"{raw_root}/reference/customers.csv"),
    ("products", f"{raw_root}/reference/products.csv"),
    ("stores", f"{raw_root}/reference/stores.csv"),
    ("sales_batch_001", f"{raw_root}/sales/sales_batch_001.csv"),
    ("sales_batch_002", f"{raw_root}/sales/sales_batch_002.csv"),
    ("sales_batch_003", f"{raw_root}/sales/sales_batch_003.csv"),
    ("sales_batch_004", f"{raw_root}/sales/sales_batch_004.csv"),
    ("inventory_snapshots", f"{raw_root}/inventory/inventory_snapshots.csv"),
]

profile_results = []
profile_errors = []

for dataset_name, file_path in raw_files:
    try:
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(file_path)
        )

        row_count = df.count()
        column_count = len(df.columns)

        profile_results.append({
            "dataset": dataset_name,
            "file_path": file_path,
            "row_count": row_count,
            "column_count": column_count,
            "columns": ", ".join(df.columns),
            "status": "SUCCESS"
        })

        print(
            f"{dataset_name}: {row_count:,} rows, "
            f"{column_count} columns"
        )

    except Exception as e:
        profile_errors.append({
            "dataset": dataset_name,
            "file_path": file_path,
            "error": str(e)[:1000]
        })

        print(f"FAILED: {dataset_name} — {str(e)[:300]}")

if profile_results:
    display(spark.createDataFrame(profile_results))

if profile_errors:
    print("Files that need investigation:")
    display(spark.createDataFrame(profile_errors))


# COMMAND ----------


from pyspark.sql import functions as F
import functools

quality_results = []

for dataset_name, file_path in raw_files:
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(file_path)
    )

    row_count = df.count()

    # Count rows containing at least one null or blank field
    blank_conditions = [
        F.col(c).isNull() | (F.trim(F.col(c)) == "")
        for c in df.columns
    ]

    rows_with_missing_values = (
        df.filter(blank_conditions[0] if len(blank_conditions) == 1
                  else functools.reduce(lambda a, b: a | b, blank_conditions))
        .count()
    )

    # Count exact duplicate rows across all columns
    duplicate_rows = row_count - df.dropDuplicates().count()

    quality_results.append({
        "dataset": dataset_name,
        "row_count": row_count,
        "rows_with_missing_values": rows_with_missing_values,
        "exact_duplicate_rows": duplicate_rows,
        "columns": ", ".join(df.columns)
    })

display(spark.createDataFrame(quality_results))


# COMMAND ----------


from pyspark.sql import functions as F

for dataset_name, file_path in raw_files:
    if not (
        dataset_name.startswith("sales_batch_")
        or dataset_name == "inventory_snapshots"
    ):
        continue

    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(file_path)
    )

    missing_conditions = [
        F.col(c).isNull() | (F.trim(F.col(c)) == "")
        for c in df.columns
    ]

    any_missing = missing_conditions[0]
    for condition in missing_conditions[1:]:
        any_missing = any_missing | condition

    affected = df.filter(any_missing)

    print(f"\n{dataset_name}: affected rows")
    display(affected)

    print(f"{dataset_name}: missing values by column")
    missing_counts = [
        F.sum(
            F.when(condition, 1).otherwise(0)
        ).alias(column_name)
        for column_name, condition in zip(
            df.columns, missing_conditions
        )
    ]

    display(affected.agg(*missing_counts))



# COMMAND ----------


from functools import reduce
from pyspark.sql import functions as F

sales_frames = []

for dataset_name, file_path in raw_files:
    if dataset_name.startswith("sales_batch_"):
        df = (
            spark.read
            .option("header", True)
            .option("inferSchema", False)
            .csv(file_path)
            .withColumn("_source_file", F.lit(dataset_name))
        )
        sales_frames.append(df)

all_sales = reduce(
    lambda left, right: left.unionByName(right),
    sales_frames
)

# Find transaction IDs appearing more than once across all batches
duplicate_ids = (
    all_sales
    .filter(
        F.col("transaction_id").isNotNull()
        & (F.trim(F.col("transaction_id")) != "")
    )
    .groupBy("transaction_id")
    .agg(
        F.count("*").alias("occurrences"),
        F.collect_set("_source_file").alias("source_batches")
    )
    .filter(F.col("occurrences") > 1)
    .orderBy(F.desc("occurrences"))
)

print("Transaction IDs appearing more than once across sales batches:")
display(duplicate_ids)

print(f"Duplicate transaction IDs: {duplicate_ids.count()}")


# COMMAND ----------


duplicate_id_list = [
    "T02000010",
    "T04000010",
    "T03000010",
    "T01000003",
    "T01000011",
]

duplicate_details = (
    all_sales
    .filter(F.col("transaction_id").isin(duplicate_id_list))
    .orderBy("transaction_id", "_source_file", "source_updated_at")
)

display(duplicate_details)


# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.window import Window

# Count each transaction ID across all four sales batches.
transaction_id_counts = (
    all_sales
    .filter(
        F.col("transaction_id").isNotNull()
        & (F.trim(F.col("transaction_id")) != "")
    )
    .groupBy("transaction_id")
    .agg(F.count("*").alias("occurrences"))
)

# Return every source occurrence for duplicated transaction IDs.
global_duplicates = (
    all_sales
    .join(transaction_id_counts, on="transaction_id", how="inner")
    .filter(F.col("occurrences") > 1)
    .select(
        "transaction_id",
        "occurrences",
        "_source_file",
        "sale_timestamp",
        "product_id",
        "customer_id",
        "store_id",
        "quantity",
        "unit_price",
        "discount_amount",
        "payment_method",
        "source_updated_at"
    )
    .orderBy("transaction_id", "_source_file")
)

display(global_duplicates)

print(
    "Rows involved in global transaction-ID conflicts or repeats:",
    global_duplicates.count()
)


# COMMAND ----------

