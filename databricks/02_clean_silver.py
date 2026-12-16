# Databricks notebook source

from pyspark.sql import functions as F
from pyspark.sql import Window
from decimal import Decimal
import json

# ============================================================
# CELL 1: CONFIGURATION
# ============================================================

BASE = "abfss://retailpulse@<storage-account>.dfs.core.windows.net"
SALES_FOLDER = f"{BASE}/raw/sales"

# ------------------------------------------------------------
# NOTEBOOK PARAMETERS
# ------------------------------------------------------------

def ensure_text_widget(name, default_value, label):
    try:
        dbutils.widgets.get(name)
    except Exception:
        dbutils.widgets.text(name, default_value, label)


ensure_text_widget(
    "run_id",
    "manual_test_20261124",
    "Pipeline run ID"
)

ensure_text_widget(
    "sales_folder",
    SALES_FOLDER,
    "Sales input folder"
)

ensure_text_widget(
    "sales_files_json",
    "[]",
    "JSON array of selected sales file paths or lookup records"
)

ensure_text_widget(
    "processing_mode",
    "full",
    "Processing mode: full or incremental"
)

ensure_text_widget(
    "inventory_path",
    f"{BASE}/raw/inventory/inventory_snapshots.csv",
    "Inventory input path"
)

# ------------------------------------------------------------
# READ PARAMETERS
# ------------------------------------------------------------

run_id = dbutils.widgets.get("run_id").strip()
sales_folder = dbutils.widgets.get("sales_folder").strip().rstrip("/")
sales_files_json = dbutils.widgets.get("sales_files_json").strip()
processing_mode = dbutils.widgets.get("processing_mode").strip().lower()
inventory_path = dbutils.widgets.get("inventory_path").strip()

if not run_id:
    raise ValueError("run_id cannot be empty.")

if not sales_folder:
    raise ValueError("sales_folder cannot be empty.")

if not inventory_path:
    raise ValueError("inventory_path cannot be empty.")

if processing_mode not in ("full", "incremental"):
    raise ValueError(
        "processing_mode must be either 'full' or 'incremental'."
    )

if not sales_folder.startswith(f"{BASE}/raw/sales"):
    raise ValueError(
        f"Unexpected sales folder: {sales_folder}"
    )

# ------------------------------------------------------------
# PARSE SELECTED SALES FILES
#
# Supports:
# 1. JSON array of full ADLS paths.
# 2. JSON array of relative ledger paths.
# 3. JSON array of SQL Lookup records containing
#    source_file_path.
# ------------------------------------------------------------

try:
    parsed_sales_files = json.loads(sales_files_json)
except json.JSONDecodeError as exc:
    raise ValueError(
        "sales_files_json must contain a valid JSON array."
    ) from exc

if not isinstance(parsed_sales_files, list):
    raise ValueError(
        "sales_files_json must contain a JSON array."
    )

resolved_paths = []

for item in parsed_sales_files:

    if isinstance(item, str):
        source_path = item.strip()

    elif isinstance(item, dict):
        source_path = item.get("source_file_path", "")

        if not isinstance(source_path, str):
            raise ValueError(
                f"Invalid source_file_path in lookup record: {item!r}"
            )

        source_path = source_path.strip()

    else:
        raise ValueError(
            f"Unsupported sales-file entry: {item!r}"
        )

    if not source_path:
        raise ValueError(
            f"Sales-file entry has an empty path: {item!r}"
        )

    # Resolve relative paths from the SQL ledger to ADLS paths.
    if source_path.startswith("abfss://"):
        full_path = source_path
    else:
        relative_path = source_path.lstrip("/")

        if relative_path.startswith("raw/sales/"):
            full_path = f"{BASE}/{relative_path}"
        else:
            raise ValueError(
                "Relative sales paths must begin with "
                f"'raw/sales/': {source_path}"
            )

    # Prevent paths outside the configured sales directory.
    allowed_prefix = f"{sales_folder}/"

    if not full_path.startswith(allowed_prefix):
        raise ValueError(
            "Sales input path is outside the allowed folder: "
            f"{full_path}"
        )

    # Only accept files directly inside raw/sales.
    filename = full_path[len(allowed_prefix):]

    if (
        not filename
        or "/" in filename
        or "\\" in filename
        or not filename.lower().endswith(".csv")
    ):
        raise ValueError(
            "Expected a CSV file directly inside the sales folder: "
            f"{full_path}"
        )

    resolved_paths.append(full_path)

# Remove duplicate paths while preserving their order.
sales_input_paths = list(dict.fromkeys(resolved_paths))

# ------------------------------------------------------------
# VALIDATE PROCESSING MODE
# ------------------------------------------------------------

if processing_mode == "incremental":

    if not sales_input_paths:
        raise ValueError(
            "Incremental mode requires at least one selected sales file. "
            "Refusing to scan the entire sales folder."
        )

else:
    # Preserve the existing full-folder processing behavior.
    sales_input_paths = [sales_folder]

# ------------------------------------------------------------
# REFERENCE DATA PATHS
# ------------------------------------------------------------

customers_path = f"{BASE}/raw/reference/customers.csv"
products_path = f"{BASE}/raw/reference/products.csv"
stores_path = f"{BASE}/raw/reference/stores.csv"

# ------------------------------------------------------------
# RUN-SPECIFIC OUTPUT ROOT
# ------------------------------------------------------------

RUN_OUTPUT_ROOT = f"{BASE}/validation_runs/{run_id}"

# ------------------------------------------------------------
# CONFIGURATION SUMMARY
# ------------------------------------------------------------

print("=" * 60)
print("CONFIGURATION VALID")
print("=" * 60)

print(f"Run ID: {run_id}")
print(f"Processing mode: {processing_mode}")
print(f"Sales folder: {sales_folder}")
print(f"Selected sales files: {len(sales_input_paths)}")

for index, path in enumerate(sales_input_paths, start=1):
    print(f"  {index}. {path}")

print(f"Customers: {customers_path}")
print(f"Products: {products_path}")
print(f"Stores: {stores_path}")
print(f"Inventory: {inventory_path}")
print(f"Output root: {RUN_OUTPUT_ROOT}")

print("=" * 60)


# COMMAND ----------


# ============================================================
# CELL 2: LOAD RAW DATA
# ============================================================

def read_csv_as_strings(path):
    return (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(path)
    )


# ------------------------------------------------------------
# SALES INPUT
# ------------------------------------------------------------

if processing_mode == "incremental":
    # Process only the sales files selected by the orchestrator.
    sales_raw = read_csv_as_strings(sales_input_paths)

    print("INCREMENTAL SALES PROCESSING")
    print(f"Selected files: {len(sales_input_paths)}")

else:
    # Preserve existing full-folder behavior.
    sales_raw = read_csv_as_strings(
        f"{sales_folder}/*.csv"
    )

    print("FULL SALES PROCESSING")
    print(f"Sales folder: {sales_folder}")


# Capture the source filename for downstream audit and quarantine.
sales_raw = sales_raw.withColumn(
    "_source_file",
    F.element_at(
        F.split(F.col("_metadata.file_path"), "/"),
        -1
    )
)

if not sales_raw.take(1):
    raise ValueError(
        f"No sales records found for processing mode "
        f"'{processing_mode}'. Inputs: {sales_input_paths}"
    )


# ------------------------------------------------------------
# REFERENCE DATASETS
# ------------------------------------------------------------

customers_raw = read_csv_as_strings(customers_path)
products_raw = read_csv_as_strings(products_path)
stores_raw = read_csv_as_strings(stores_path)


# ------------------------------------------------------------
# INVENTORY
# ------------------------------------------------------------

inventory_raw = read_csv_as_strings(inventory_path).withColumn(
    "_source_file",
    F.element_at(
        F.split(F.col("_metadata.file_path"), "/"),
        -1
    )
)


# ------------------------------------------------------------
# SOURCE INVENTORY SUMMARY
# ------------------------------------------------------------

source_counts = {
    "sales": sales_raw.count(),
    "customers": customers_raw.count(),
    "products": products_raw.count(),
    "stores": stores_raw.count(),
    "inventory": inventory_raw.count()
}

print("SOURCE DATA COUNTS")
for dataset, count in source_counts.items():
    print(f"{dataset}: {count:,}")


print("\nDISCOVERED SALES FILES")
sales_raw.select("_source_file").distinct().orderBy(
    "_source_file"
).show(truncate=False)


print("\nSOURCE SCHEMAS")
for dataset, df in [
    ("sales", sales_raw),
    ("customers", customers_raw),
    ("products", products_raw),
    ("stores", stores_raw),
    ("inventory", inventory_raw)
]:
    print(f"{dataset}: {df.columns}")


# COMMAND ----------


# ============================================================
# CELL 3: REFERENCE DATA QUALITY AUDIT
# Customers, products, stores
# ============================================================

reference_configs = {
    "customers": {
        "df": customers_raw,
        "key": "customer_id",
        "required": ["customer_name", "signup_date"]
    },
    "products": {
        "df": products_raw,
        "key": "product_id",
        "required": ["product_name", "category", "unit_cost", "list_price"]
    },
    "stores": {
        "df": stores_raw,
        "key": "store_id",
        "required": ["store_name", "city", "region", "opening_date"]
    }
}

reference_audit_results = {}

for name, config in reference_configs.items():
    df = config["df"]
    key = config["key"]

    missing_columns = [
        col for col in [key] + config["required"]
        if col not in df.columns
    ]

    if missing_columns:
        raise ValueError(
            f"{name}: missing expected columns {missing_columns}"
        )

    normalized = df.withColumn(
        "_normalized_key",
        F.upper(F.trim(F.col(key)))
    )

    total_rows = df.count()

    missing_key_rows = normalized.filter(
        F.col("_normalized_key").isNull() |
        (F.col("_normalized_key") == "")
    ).count()

    duplicate_key_groups = (
        normalized
        .filter(
            F.col("_normalized_key").isNotNull() &
            (F.col("_normalized_key") != "")
        )
        .groupBy("_normalized_key")
        .count()
        .filter(F.col("count") > 1)
    )

    duplicate_key_group_count = duplicate_key_groups.count()

    duplicate_key_extra_rows = (
        duplicate_key_groups
        .agg(
            F.sum(F.col("count") - 1).alias("extra_rows")
        )
        .first()["extra_rows"] or 0
    )

    exact_duplicate_extra_rows = (
        total_rows - df.dropDuplicates().count()
    )

    missing_required_expr = None

    for col_name in config["required"]:
        condition = (
            F.col(col_name).isNull() |
            (F.trim(F.col(col_name)) == "")
        )
        missing_required_expr = (
            condition if missing_required_expr is None
            else missing_required_expr | condition
        )

    missing_required_rows = df.filter(
        missing_required_expr
    ).count()

    result = {
        "rows": total_rows,
        "missing_key_rows": missing_key_rows,
        "duplicate_key_groups": duplicate_key_group_count,
        "duplicate_key_extra_rows": duplicate_key_extra_rows,
        "exact_duplicate_extra_rows": exact_duplicate_extra_rows,
        "missing_required_rows": missing_required_rows
    }

    reference_audit_results[name] = result

    print(f"\n{'=' * 60}")
    print(f"REFERENCE DATASET: {name.upper()}")
    print(f"Total rows: {total_rows:,}")
    print(f"Missing/blank keys: {missing_key_rows}")
    print(f"Duplicate key groups: {duplicate_key_group_count}")
    print(f"Extra rows with duplicate keys: {duplicate_key_extra_rows}")
    print(f"Exact duplicate extra rows: {exact_duplicate_extra_rows}")
    print(f"Rows missing required attributes: {missing_required_rows}")

    if duplicate_key_group_count:
        print("Sample duplicate keys:")
        duplicate_key_groups.orderBy(
            F.desc("count")
        ).show(10, truncate=False)

print("\nREFERENCE AUDIT COMPLETED")


# COMMAND ----------


from pyspark.sql import functions as F

def blank_or_null(column_name):
    return (
        F.col(column_name).isNull()
        | (F.trim(F.col(column_name).cast("string")) == "")
    )

def invalid_numeric_count(df, column_name):
    value = F.trim(F.col(column_name).cast("string"))
    parsed = F.expr(
        f"try_cast(trim(`{column_name}`) AS DECIMAL(18,2))"
    )
    return df.filter(
        blank_or_null(column_name) | parsed.isNull()
    ).count()

def invalid_date_count(df, column_name):
    value = F.trim(F.col(column_name).cast("string"))
    parsed = F.expr(
        f"try_cast(trim(`{column_name}`) AS DATE)"
    )
    return df.filter(
        blank_or_null(column_name) | parsed.isNull()
    ).count()

print("=" * 60)
print("REFERENCE ATTRIBUTE AND DOMAIN AUDIT")
print("=" * 60)

# CUSTOMERS
print("\nCUSTOMERS")
for column_name in ["gender", "loyalty_tier", "home_region"]:
    print(f"\n{column_name} — distinct values and counts")
    (
        customers_raw
        .groupBy(F.upper(F.trim(F.col(column_name))).alias("value"))
        .count()
        .orderBy("value")
        .show(100, truncate=False)
    )

print(
    "Invalid signup_date rows:",
    invalid_date_count(customers_raw, "signup_date")
)

# PRODUCTS
print("\nPRODUCTS")
for column_name in ["category", "active_flag"]:
    print(f"\n{column_name} — distinct values and counts")
    (
        products_raw
        .groupBy(F.upper(F.trim(F.col(column_name))).alias("value"))
        .count()
        .orderBy("value")
        .show(100, truncate=False)
    )

for column_name in ["unit_cost", "list_price"]:
    print(
        f"Invalid {column_name} rows:",
        invalid_numeric_count(products_raw, column_name)
    )

    parsed = F.expr(
        f"try_cast(trim(`{column_name}`) AS DECIMAL(18,2))"
    )
    print(
        f"Negative {column_name} rows:",
        products_raw.filter(parsed < 0).count()
    )

print(
    "Invalid reorder_level rows:",
    products_raw.filter(
        blank_or_null("reorder_level")
        | F.expr(
            "try_cast(trim(reorder_level) AS INT) IS NULL"
        )
        | (F.expr("try_cast(trim(reorder_level) AS INT)") < 0)
    ).count()
)

# STORES
print("\nSTORES")
for column_name in ["region", "store_status"]:
    print(f"\n{column_name} — distinct values and counts")
    (
        stores_raw
        .groupBy(F.upper(F.trim(F.col(column_name))).alias("value"))
        .count()
        .orderBy("value")
        .show(100, truncate=False)
    )

print(
    "Invalid opening_date rows:",
    invalid_date_count(stores_raw, "opening_date")
)

print("\nREFERENCE ATTRIBUTE AUDIT COMPLETED")


# COMMAND ----------


from pyspark.sql import functions as F

# Normalize text without changing the original raw DataFrames.
def clean_text(df):
    for column_name, data_type in df.dtypes:
        if data_type == "string" and not column_name.startswith("_"):
            df = df.withColumn(
                column_name,
                F.when(
                    F.trim(F.col(column_name)) == "",
                    F.lit(None).cast("string")
                ).otherwise(F.trim(F.col(column_name)))
            )
    return df

# --------------------------------------------------
# 1. CUSTOMERS
# --------------------------------------------------
customers_silver = (
    clean_text(customers_raw)
    .withColumn("customer_id", F.upper(F.col("customer_id")))
    .withColumn("gender", F.upper(F.col("gender")))
    .withColumn("loyalty_tier", F.upper(F.col("loyalty_tier")))
    .withColumn("home_region", F.upper(F.col("home_region")))
    .withColumn("signup_date", F.to_date("signup_date"))
)

# --------------------------------------------------
# 2. PRODUCTS
# --------------------------------------------------
products_silver = (
    clean_text(products_raw)
    .withColumn("product_id", F.upper(F.col("product_id")))
    .withColumn("category", F.upper(F.col("category")))
    .withColumn("active_flag", F.upper(F.col("active_flag")))
    .withColumn(
        "unit_cost",
        F.expr("try_cast(unit_cost AS DECIMAL(18,2))")
    )
    .withColumn(
        "list_price",
        F.expr("try_cast(list_price AS DECIMAL(18,2))")
    )
    .withColumn(
        "reorder_level",
        F.expr("try_cast(reorder_level AS INT)")
    )
)

# --------------------------------------------------
# 3. STORES
# --------------------------------------------------
stores_silver = (
    clean_text(stores_raw)
    .withColumn("store_id", F.upper(F.col("store_id")))
    .withColumn("region", F.upper(F.col("region")))
    .withColumn("store_status", F.upper(F.col("store_status")))
    .withColumn("opening_date", F.to_date("opening_date"))
)

# --------------------------------------------------
# 4. VALIDATE CANDIDATE REFERENCE DATA
# Fail the run instead of silently dropping bad records.
# --------------------------------------------------
reference_checks = {
    "customers": (
        customers_silver,
        "customer_id",
        ["customer_name", "signup_date", "gender",
         "loyalty_tier", "home_region"],
        {
            "gender": ["FEMALE", "MALE", "PREFER NOT TO SAY"],
            "loyalty_tier": ["BRONZE", "SILVER", "GOLD", "PLATINUM"],
            "home_region": ["ABUJA", "KANO", "LAGOS", "OYO", "RIVERS"]
        }
    ),
    "products": (
        products_silver,
        "product_id",
        ["product_name", "category", "unit_cost", "list_price",
         "reorder_level", "active_flag"],
        {
            "category": [
                "BEAUTY", "ELECTRONICS", "FASHION", "GROCERY",
                "HOME & KITCHEN", "SPORTS"
            ],
            "active_flag": ["Y", "N"]
        }
    ),
    "stores": (
        stores_silver,
        "store_id",
        ["store_name", "city", "region", "opening_date",
         "store_status"],
        {
            "region": ["ABUJA", "KANO", "LAGOS", "OYO", "RIVERS"],
            "store_status": ["ACTIVE", "INACTIVE"]
        }
    )
}

reference_failures = []

for name, (df, key, required_columns, domains) in reference_checks.items():
    total = df.count()

    missing_key = df.filter(
        F.col(key).isNull() | (F.trim(F.col(key)) == "")
    ).count()

    duplicate_keys = (
        df.groupBy(key).count()
        .filter(F.col(key).isNotNull() & (F.col("count") > 1))
        .count()
    )

    missing_required = df.filter(
        F.lit(False)
        | __import__("functools").reduce(
            lambda left, right: left | right,
            [
                F.col(c).isNull()
                | (F.trim(F.col(c).cast("string")) == "")
                for c in required_columns
            ]
        )
    ).count()

    invalid_domain_counts = {}
    for column_name, allowed_values in domains.items():
        invalid_count = df.filter(
            F.col(column_name).isNull()
            | (~F.col(column_name).isin(allowed_values))
        ).count()
        if invalid_count:
            invalid_domain_counts[column_name] = invalid_count

    invalid_numeric = 0
    if name == "products":
        invalid_numeric = df.filter(
            F.col("unit_cost").isNull()
            | F.col("list_price").isNull()
            | F.col("reorder_level").isNull()
            | (F.col("unit_cost") < 0)
            | (F.col("list_price") < 0)
            | (F.col("reorder_level") < 0)
        ).count()

    issues = (
        missing_key
        + duplicate_keys
        + missing_required
        + sum(invalid_domain_counts.values())
        + invalid_numeric
    )

    print(
        f"{name.upper()}: rows={total}, "
        f"missing_keys={missing_key}, "
        f"duplicate_keys={duplicate_keys}, "
        f"missing_required={missing_required}, "
        f"invalid_domains={invalid_domain_counts}, "
        f"invalid_numeric={invalid_numeric}, "
        f"status={'PASS' if issues == 0 else 'FAIL'}"
    )

    if issues:
        reference_failures.append(name)

if reference_failures:
    raise ValueError(
        "Reference validation failed: "
        + ", ".join(reference_failures)
        + ". No reference records were silently discarded."
    )

print("\nCLEANED REFERENCE DATASETS READY")
print("Customers:", customers_silver.count())
print("Products:", products_silver.count())
print("Stores:", stores_silver.count())


# COMMAND ----------


from pyspark.sql import functions as F
from pyspark.sql.window import Window

# ==================================================
# 1. Normalize raw sales and retain source lineage
# ==================================================
sales = (
    sales_raw
    .withColumn("transaction_id", F.upper(F.trim(F.col("transaction_id"))))
    .withColumn("product_id", F.upper(F.trim(F.col("product_id"))))
    .withColumn("customer_id", F.upper(F.trim(F.col("customer_id"))))
    .withColumn("store_id", F.upper(F.trim(F.col("store_id"))))
    .withColumn("payment_method", F.upper(F.trim(F.col("payment_method"))))
    .withColumn("_sale_ts", F.expr("try_cast(sale_timestamp AS TIMESTAMP)"))
    .withColumn("_updated_ts", F.expr("try_cast(source_updated_at AS TIMESTAMP)"))
    .withColumn("_quantity", F.expr("try_cast(quantity AS INT)"))
    .withColumn("_unit_price", F.expr("try_cast(unit_price AS DECIMAL(18,2))"))
    .withColumn("_discount", F.expr("try_cast(discount_amount AS DECIMAL(18,2))"))
    .withColumn(
        "_gross_amount",
        F.col("_quantity").cast("DECIMAL(18,2)") * F.col("_unit_price")
    )
    .withColumn(
        "_source_record_id",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("_source_file"), F.lit("")),
                *[
                    F.coalesce(F.col(c).cast("string"), F.lit("<NULL>"))
                    for c in sales_raw.columns
                    if c != "_source_file"
                ]
            ),
            256
        )
    )
)

# ==================================================
# 2. Reference key sets
# ==================================================
customer_keys = customers_silver.select("customer_id").distinct()
product_keys = products_silver.select("product_id").distinct()
store_keys = stores_silver.select("store_id").distinct()

sales = (
    sales
    .join(
        customer_keys.withColumn("_customer_found", F.lit(True)),
        "customer_id", "left"
    )
    .join(
        product_keys.withColumn("_product_found", F.lit(True)),
        "product_id", "left"
    )
    .join(
        store_keys.withColumn("_store_found", F.lit(True)),
        "store_id", "left"
    )
)

# ==================================================
# 3. Assign validation reasons
# ==================================================
sales = sales.withColumn(
    "_validation_errors",
    F.filter(
        F.array(
            F.when(
                F.col("transaction_id").isNull()
                | (F.col("transaction_id") == ""),
                F.lit("MISSING_TRANSACTION_ID")
            ),
            F.when(
                F.col("_sale_ts").isNull(),
                F.lit("INVALID_SALE_TIMESTAMP")
            ),
            F.when(
                F.col("_updated_ts").isNull(),
                F.lit("INVALID_SOURCE_UPDATED_AT")
            ),
            F.when(
                F.col("_quantity").isNull() | (F.col("_quantity") <= 0),
                F.lit("INVALID_QUANTITY")
            ),
            F.when(
                F.col("_unit_price").isNull() | (F.col("_unit_price") < 0),
                F.lit("INVALID_UNIT_PRICE")
            ),
            F.when(
                F.col("_discount").isNull()
                | (F.col("_discount") < 0)
                | (F.col("_discount") > F.col("_gross_amount")),
                F.lit("INVALID_DISCOUNT")
            ),
            F.when(
                F.col("customer_id").isNull()
                | (F.col("customer_id") == ""),
                F.lit("MISSING_CUSTOMER_ID")
            ),
            F.when(
                F.col("product_id").isNull()
                | (F.col("product_id") == ""),
                F.lit("MISSING_PRODUCT_ID")
            ),
            F.when(
                F.col("store_id").isNull()
                | (F.col("store_id") == ""),
                F.lit("MISSING_STORE_ID")
            ),
            F.when(
                F.col("payment_method").isNull()
                | (~F.col("payment_method").isin(
                    "CARD", "CASH", "TRANSFER", "WALLET"
                )),
                F.lit("INVALID_PAYMENT_METHOD")
            ),
            F.when(
                F.col("_customer_found").isNull()
                & F.col("customer_id").isNotNull()
                & (F.col("customer_id") != ""),
                F.lit("CUSTOMER_NOT_FOUND")
            ),
            F.when(
                F.col("_product_found").isNull()
                & F.col("product_id").isNotNull()
                & (F.col("product_id") != ""),
                F.lit("PRODUCT_NOT_FOUND")
            ),
            F.when(
                F.col("_store_found").isNull()
                & F.col("store_id").isNotNull()
                & (F.col("store_id") != ""),
                F.lit("STORE_NOT_FOUND")
            )
        ),
        lambda x: x.isNotNull()
    )
)

# ==================================================
# 4. Detect duplicates within the incoming data
# ==================================================
business_columns = [
    "sale_timestamp",
    "product_id",
    "customer_id",
    "store_id",
    "quantity",
    "unit_price",
    "discount_amount",
    "payment_method"
]

sales_duplicate_base = sales.drop(
    *[
        c for c in [
            "_is_conflict",
            "_is_identical_duplicate",
            "_duplicate_rank",
            "_disposition"
        ]
        if c in sales.columns
    ]
)

duplicate_ids = (
    sales_duplicate_base
    .groupBy("transaction_id")
    .agg(
        F.count("*").alias("_occurrences"),
        F.countDistinct(
            F.to_json(F.struct(*[F.col(c) for c in business_columns]))
        ).alias("_payload_versions")
    )
    .filter(
        F.col("transaction_id").isNotNull()
        & (F.col("transaction_id") != "")
        & (F.col("_occurrences") > 1)
    )
)

conflicting_ids = (
    duplicate_ids
    .filter(F.col("_payload_versions") > 1)
    .select("transaction_id")
    .withColumn("_is_conflict", F.lit(True))
)

identical_duplicate_ids = (
    duplicate_ids
    .filter(F.col("_payload_versions") == 1)
    .select("transaction_id")
    .withColumn("_is_identical_duplicate", F.lit(True))
)

sales_corrected = (
    sales_duplicate_base
    .join(conflicting_ids, "transaction_id", "left")
    .join(identical_duplicate_ids, "transaction_id", "left")
)

duplicate_window = Window.partitionBy("transaction_id").orderBy(
    F.col("_updated_ts").desc_nulls_last(),
    F.col("_source_file").desc(),
    F.col("_source_record_id").desc()
)

sales_corrected = sales_corrected.withColumn(
    "_duplicate_rank",
    F.when(
        F.col("_is_identical_duplicate").isNotNull(),
        F.row_number().over(duplicate_window)
    ).otherwise(F.lit(1))
)

# ==================================================
# 5. Cross-batch comparison against persistent history
# ==================================================
# Use the same canonical payload fields and types as the registry.
# Source update timestamp and file lineage are deliberately excluded:
# they do not define the business transaction payload.

sales_corrected = sales_corrected.withColumn(
    "_incoming_payload_hash",
    F.sha2(
        F.to_json(
            F.struct(
                F.col("_sale_ts").alias("sale_timestamp"),
                F.col("product_id").alias("product_id"),
                F.col("customer_id").alias("customer_id"),
                F.col("store_id").alias("store_id"),
                F.col("_quantity").alias("quantity"),
                F.col("_unit_price").alias("unit_price"),
                F.col("_discount").alias("discount_amount"),
                F.col("payment_method").alias("payment_method")
            )
        ),
        256
    )
)

if processing_mode == "incremental":
    REGISTRY_PATH = (
        "abfss://retailpulse@<storage-account>.dfs.core.windows.net/"
        "processed_history/sales_transaction_registry"
    )

    registry_lookup = (
        spark.read.format("delta").load(REGISTRY_PATH)
        .select(
            F.upper(F.trim(F.col("transaction_id"))).alias("transaction_id"),
            F.col("payload_hash").alias("_registry_payload_hash")
        )
    )

    # Defend against accidental duplicate registry keys.
    duplicate_registry_keys = (
        registry_lookup
        .groupBy("transaction_id")
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count()
    )
    assert duplicate_registry_keys == 0, (
        "Registry contains duplicate transaction IDs; stop processing."
    )

    sales_corrected = sales_corrected.join(
        registry_lookup,
        "transaction_id",
        "left"
    )
else:
    # Full mode intentionally does not use historical registry decisions.
    sales_corrected = sales_corrected.withColumn(
        "_registry_payload_hash",
        F.lit(None).cast("string")
    )

sales_corrected = (
    sales_corrected
    .withColumn(
        "_cross_batch_conflict",
        F.when(
            F.col("_registry_payload_hash").isNotNull()
            & (
                ~F.col("_incoming_payload_hash").eqNullSafe(
                    F.col("_registry_payload_hash")
                )
            ),
            F.lit(True)
        )
    )
    .withColumn(
        "_identical_registry_replay",
        F.when(
            F.col("_registry_payload_hash").isNotNull()
            & F.col("_incoming_payload_hash").eqNullSafe(
                F.col("_registry_payload_hash")
            ),
            F.lit(True)
        )
    )
)

# ==================================================
# 6. Assign final exclusive dispositions
# ==================================================
sales_corrected = sales_corrected.withColumn(
    "_disposition",
    F.when(
        F.col("_cross_batch_conflict").isNotNull(),
        F.lit("QUARANTINE_CONFLICT")
    ).when(
        F.size("_validation_errors") > 0,
        F.lit("QUARANTINE_VALIDATION")
    ).when(
        F.col("_is_conflict").isNotNull(),
        F.lit("QUARANTINE_CONFLICT")
    ).when(
        F.col("_is_identical_duplicate").isNotNull()
        & (F.col("_duplicate_rank") > 1),
        F.lit("SUPERSEDED_DUPLICATE")
    ).when(
        F.col("_identical_registry_replay").isNotNull(),
        F.lit("SKIP_IDENTICAL_REPLAY")
    ).otherwise(F.lit("KEEP"))
)

# ==================================================
# 7. Build Silver, quarantine, and audit candidates
# ==================================================
silver_sales_candidate = (
    sales_corrected
    .filter(F.col("_disposition") == "KEEP")
    .select(
        "transaction_id",
        F.col("_sale_ts").alias("sale_timestamp"),
        "product_id",
        "customer_id",
        "store_id",
        F.col("_quantity").alias("quantity"),
        F.col("_unit_price").alias("unit_price"),
        F.col("_discount").alias("discount_amount"),
        "payment_method",
        F.col("_updated_ts").alias("source_updated_at"),
        F.col("_source_file").alias("source_file"),
        F.col("_source_record_id").alias("source_record_id")
    )
)

sales_quarantine_candidate = (
    sales_corrected
    .filter(
        F.col("_disposition").isin(
            "QUARANTINE_CONFLICT",
            "QUARANTINE_VALIDATION"
        )
    )
    .withColumn(
        "quarantine_reasons",
        F.when(
            F.col("_cross_batch_conflict").isNotNull(),
            F.array(F.lit("CROSS_BATCH_TRANSACTION_PAYLOAD_CONFLICT"))
        ).when(
            F.col("_disposition") == "QUARANTINE_CONFLICT",
            F.array(F.lit("CONFLICTING_TRANSACTION_ID"))
        ).otherwise(F.col("_validation_errors"))
    )
)

duplicate_transaction_ids = duplicate_ids.select("transaction_id")

sales_duplicate_audit_candidate = (
    sales_corrected
    .join(duplicate_transaction_ids, "transaction_id", "inner")
    .withColumn(
        "duplicate_group_type",
        F.when(
            F.col("_is_conflict").isNotNull(),
            F.lit("CONFLICTING_PAYLOAD")
        ).otherwise(F.lit("IDENTICAL_PAYLOAD"))
    )
    .withColumn(
        "audit_action",
        F.when(
            F.col("_disposition") == "KEEP",
            F.lit("RETAINED_WINNER")
        ).when(
            F.col("_disposition") == "SUPERSEDED_DUPLICATE",
            F.lit("SUPERSEDED")
        ).when(
            F.col("_disposition") == "QUARANTINE_CONFLICT",
            F.lit("QUARANTINED_CONFLICT")
        ).when(
            F.col("_disposition") == "SKIP_IDENTICAL_REPLAY",
            F.lit("SKIPPED_IDENTICAL_REPLAY")
        ).otherwise(F.lit("QUARANTINED_VALIDATION"))
    )
)

# ==================================================
# 8. Reconcile all incoming source rows
# ==================================================
print("SALES ACCOUNTING BY DISPOSITION")

sales_corrected.groupBy("_disposition").count().orderBy(
    "_disposition"
).show(truncate=False)

raw_count = sales_raw.count()
silver_count = silver_sales_candidate.count()
quarantine_count = sales_quarantine_candidate.count()

superseded_count = sales_corrected.filter(
    F.col("_disposition") == "SUPERSEDED_DUPLICATE"
).count()

replay_count = sales_corrected.filter(
    F.col("_disposition") == "SKIP_IDENTICAL_REPLAY"
).count()

audit_count = sales_duplicate_audit_candidate.count()

accounted_count = (
    silver_count
    + quarantine_count
    + superseded_count
    + replay_count
)

print(f"Processing mode: {processing_mode}")
print(f"Raw rows: {raw_count}")
print(f"Silver candidate: {silver_count}")
print(f"Quarantine candidate: {quarantine_count}")
print(f"Superseded rows: {superseded_count}")
print(f"Identical historical replays skipped: {replay_count}")
print(f"Duplicate audit rows: {audit_count}")
print(f"Total accounted rows: {accounted_count} of {raw_count}")

assert accounted_count == raw_count, (
    "Sales row accounting failed: every input row must have exactly "
    "one disposition."
)

if processing_mode == "full":
    # Protect the established full-mode baseline.
    assert raw_count == 50000, "Unexpected raw sales count"
    assert silver_count == 49969, "Unexpected Silver candidate count"
    assert quarantine_count == 30, "Unexpected quarantine candidate count"
    assert superseded_count == 1, "Unexpected superseded count"
    assert replay_count == 0, "Full mode must not skip historical replays"
    assert audit_count == 10, "Expected all 10 duplicate occurrences in audit"

# Transaction IDs in Silver must be unique.
assert (
    silver_sales_candidate
    .groupBy("transaction_id")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() == 0
), "Silver candidate contains duplicate transaction IDs"

print("T01000011 AUDIT")
(
    sales_duplicate_audit_candidate
    .filter(F.col("transaction_id") == "T01000011")
    .select(
        "transaction_id",
        "_source_file",
        "_updated_ts",
        "_disposition",
        "audit_action"
    )
    .orderBy(F.col("_updated_ts").desc())
    .show(truncate=False)
)

print("SALES CANDIDATE RECONCILIATION PASSED")


# COMMAND ----------


from pyspark.sql import functions as F

# --------------------------------------------------
# 1. Normalize inventory and retain original values
# --------------------------------------------------
inventory = (
    inventory_raw
    .withColumn(
        "_snapshot_date",
        F.expr("try_cast(snapshot_date AS DATE)")
    )
    .withColumn(
        "_store_key",
        F.upper(F.trim(F.col("store_id")))
    )
    .withColumn(
        "_product_key",
        F.upper(F.trim(F.col("product_id")))
    )
    .withColumn(
        "_on_hand_qty",
        F.expr("try_cast(on_hand_qty AS INT)")
    )
    .withColumn(
        "_on_order_qty",
        F.expr("try_cast(on_order_qty AS INT)")
    )
    .withColumn(
        "_unit_cost",
        F.expr("try_cast(unit_cost AS DECIMAL(18,2))")
    )
    .withColumn(
        "_updated_ts",
        F.expr("try_cast(source_updated_at AS TIMESTAMP)")
    )
    .withColumn(
        "_source_record_id",
        F.sha2(
            F.concat_ws(
                "||",
                F.coalesce(F.col("_source_file"), F.lit("")),
                *[
                    F.coalesce(F.col(c).cast("string"), F.lit("<NULL>"))
                    for c in inventory_raw.columns
                    if c != "_source_file"
                ]
            ),
            256
        )
    )
)

# --------------------------------------------------
# 2. Validate required fields, values and references
# --------------------------------------------------
inventory = (
    inventory
    .join(
        stores_silver.select("store_id").distinct()
        .withColumn("_store_found", F.lit(True)),
        inventory["_store_key"] == stores_silver["store_id"],
        "left"
    )
    .drop(stores_silver["store_id"])
    .join(
        products_silver.select("product_id").distinct()
        .withColumn("_product_found", F.lit(True)),
        inventory["_product_key"] == products_silver["product_id"],
        "left"
    )
    .drop(products_silver["product_id"])
)

inventory = inventory.withColumn(
    "_validation_errors",
    F.filter(
        F.array(
            F.when(
                F.col("_snapshot_date").isNull(),
                F.lit("INVALID_OR_MISSING_SNAPSHOT_DATE")
            ),
            F.when(
                F.col("_store_key").isNull() | (F.col("_store_key") == ""),
                F.lit("MISSING_STORE_ID")
            ),
            F.when(
                F.col("_product_key").isNull() | (F.col("_product_key") == ""),
                F.lit("MISSING_PRODUCT_ID")
            ),
            F.when(
                F.col("_on_hand_qty").isNull(),
                F.lit("INVALID_OR_MISSING_ON_HAND_QTY")
            ),
            F.when(
                F.col("_on_order_qty").isNull() | (F.col("_on_order_qty") < 0),
                F.lit("INVALID_OR_MISSING_ON_ORDER_QTY")
            ),
            F.when(
                F.col("_on_hand_qty") < 0,
                F.lit("NEGATIVE_ON_HAND_QTY")
            ),
            F.when(
                F.col("_unit_cost").isNull() | (F.col("_unit_cost") < 0),
                F.lit("NEGATIVE_OR_INVALID_UNIT_COST")
            ),
            F.when(
                F.col("_updated_ts").isNull(),
                F.lit("INVALID_SOURCE_UPDATED_AT")
            ),
            F.when(
                F.col("_store_found").isNull()
                & F.col("_store_key").isNotNull()
                & (F.col("_store_key") != ""),
                F.lit("STORE_NOT_FOUND")
            ),
            F.when(
                F.col("_product_found").isNull()
                & F.col("_product_key").isNotNull()
                & (F.col("_product_key") != ""),
                F.lit("PRODUCT_NOT_FOUND")
            )
        ),
        lambda x: x.isNotNull()
    )
)

# --------------------------------------------------
# 3. Identify duplicate snapshot keys among otherwise
#    valid records. Both conflicting occurrences are
#    quarantined; never select an arbitrary winner.
# --------------------------------------------------
inventory_valid = inventory.filter(
    F.size("_validation_errors") == 0
)

snapshot_key_counts = (
    inventory_valid
    .groupBy("_snapshot_date", "_store_key", "_product_key")
    .count()
    .filter(F.col("count") > 1)
)

conflicting_snapshot_keys = (
    snapshot_key_counts
    .select("_snapshot_date", "_store_key", "_product_key")
    .withColumn("_snapshot_conflict", F.lit(True))
)

inventory = inventory.join(
    conflicting_snapshot_keys,
    ["_snapshot_date", "_store_key", "_product_key"],
    "left"
)

inventory = inventory.withColumn(
    "_disposition",
    F.when(
        F.col("_snapshot_conflict").isNotNull(),
        F.lit("QUARANTINE_CONFLICT")
    ).when(
        F.size("_validation_errors") > 0,
        F.lit("QUARANTINE_VALIDATION")
    ).otherwise(F.lit("KEEP"))
)

inventory_quarantine_candidate = (
    inventory
    .filter(
        F.col("_disposition").isin(
            "QUARANTINE_CONFLICT", "QUARANTINE_VALIDATION"
        )
    )
    .withColumn(
        "quarantine_reasons",
        F.when(
            F.col("_disposition") == "QUARANTINE_CONFLICT",
            F.array(F.lit("CONFLICTING_SNAPSHOT_KEY"))
        ).otherwise(F.col("_validation_errors"))
    )
)

inventory_silver_candidate = (
    inventory
    .filter(F.col("_disposition") == "KEEP")
    .select(
        F.col("_snapshot_date").alias("snapshot_date"),
        F.col("_store_key").alias("store_id"),
        F.col("_product_key").alias("product_id"),
        F.col("_on_hand_qty").alias("on_hand_qty"),
        F.col("_on_order_qty").alias("on_order_qty"),
        F.col("_unit_cost").alias("unit_cost"),
        F.col("_updated_ts").alias("source_updated_at"),
        F.col("_source_file").alias("source_file"),
        F.col("_source_record_id").alias("source_record_id")
    )
)

# --------------------------------------------------
# 4. Reconcile the inventory source snapshot
# --------------------------------------------------
raw_inventory_count = inventory_raw.count()
inventory_silver_count = inventory_silver_candidate.count()
inventory_quarantine_count = inventory_quarantine_candidate.count()

print("INVENTORY CANDIDATE COUNTS")
print("Raw:", raw_inventory_count)
print("Silver candidate:", inventory_silver_count)
print("Quarantine candidate:", inventory_quarantine_count)

inventory_quarantine_candidate.groupBy(
    "_disposition"
).count().show(truncate=False)

assert raw_inventory_count == 9900, "Unexpected raw inventory count"
assert inventory_silver_count == 9892, "Unexpected inventory Silver count"
assert inventory_quarantine_count == 8, "Unexpected inventory quarantine count"
assert (
    inventory_silver_count + inventory_quarantine_count
    == raw_inventory_count
), "Inventory accounting failed"

assert (
    inventory_silver_candidate
    .groupBy("snapshot_date", "store_id", "product_id")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() == 0
), "Duplicate inventory snapshot keys remain in Silver"

print("INVENTORY CANDIDATE RECONCILIATION PASSED")


# COMMAND ----------


from pyspark.sql import functions as F

# ============================================================
# 1. CONFIGURATION AND SAFE PREFLIGHT
# ============================================================

if not run_id or not run_id.strip():
    raise ValueError("run_id cannot be empty.")

if not RUN_OUTPUT_ROOT or not RUN_OUTPUT_ROOT.strip():
    raise ValueError("RUN_OUTPUT_ROOT cannot be empty.")

VALIDATION_RUNS_ROOT = f"{BASE}/validation_runs"

try:
    validation_run_entries = dbutils.fs.ls(VALIDATION_RUNS_ROOT)
except Exception as e:
    raise RuntimeError(
        f"Cannot inspect validation runs directory: "
        f"{VALIDATION_RUNS_ROOT}. No outputs were written. "
        f"Original error: {str(e)[:500]}"
    ) from e

run_directory_name = RUN_OUTPUT_ROOT.rstrip("/").split("/")[-1]

existing_run = any(
    entry.name.rstrip("/") == run_directory_name
    for entry in validation_run_entries
)

if existing_run:
    raise ValueError(
        f"Run output already exists: {RUN_OUTPUT_ROOT}. "
        "Nothing was written. Choose a new run_id."
    )

print(f"PREFLIGHT PASSED: {run_id}")
print(f"Processing mode: {processing_mode}")
print("Run directory does not exist; safe to create new outputs.")


# ============================================================
# 2. BUILD OUTPUT DATAFRAMES WITH RUN METADATA
# ============================================================

customers_output = (
    customers_silver
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

products_output = (
    products_silver
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

stores_output = (
    stores_silver
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

sales_silver_output = (
    silver_sales_candidate
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

sales_quarantine_output = (
    sales_quarantine_candidate
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

sales_duplicate_audit_output = (
    sales_duplicate_audit_candidate
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

inventory_silver_output = (
    inventory_silver_candidate
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)

inventory_quarantine_output = (
    inventory_quarantine_candidate
    .withColumn("run_id", F.lit(run_id))
    .withColumn("processed_at", F.current_timestamp())
)


# ============================================================
# 3. FINAL DATA QUALITY CHECKS
# ============================================================

def require(condition, message):
    if not condition:
        raise ValueError(f"FINAL VALIDATION FAILED: {message}")


def count_rows(df):
    return df.count()


def count_nulls(df, columns):
    if not columns:
        return 0

    condition = None

    for column_name in columns:
        check = F.col(column_name).isNull()
        condition = check if condition is None else condition | check

    return df.filter(condition).count()


# ------------------------------------------------------------
# 3A. Counts
# ------------------------------------------------------------

raw_sales_count = count_rows(sales_raw)
sales_silver_count = count_rows(sales_silver_output)
sales_quarantine_count = count_rows(sales_quarantine_output)

sales_superseded_count = sales_corrected.filter(
    F.col("_disposition") == "SUPERSEDED_DUPLICATE"
).count()

sales_replay_count = sales_corrected.filter(
    F.col("_disposition") == "SKIP_IDENTICAL_REPLAY"
).count()

sales_duplicate_audit_count = count_rows(
    sales_duplicate_audit_output
)

raw_inventory_count = count_rows(inventory_raw)
inventory_silver_count = count_rows(inventory_silver_output)
inventory_quarantine_count = count_rows(inventory_quarantine_output)

customers_count = count_rows(customers_output)
products_count = count_rows(products_output)
stores_count = count_rows(stores_output)


# ------------------------------------------------------------
# 3B. Sales source-row accounting
# ------------------------------------------------------------

sales_accounted_count = (
    sales_silver_count
    + sales_quarantine_count
    + sales_superseded_count
    + sales_replay_count
)

print("\nFINAL SALES ACCOUNTING")
print(f"Raw sales: {raw_sales_count:,}")
print(f"Silver sales: {sales_silver_count:,}")
print(f"Sales quarantine: {sales_quarantine_count:,}")
print(f"Superseded sales: {sales_superseded_count:,}")
print(f"Identical historical replays skipped: {sales_replay_count:,}")
print(f"Total accounted sales rows: {sales_accounted_count:,}")

require(
    sales_accounted_count == raw_sales_count,
    "Sales accounting does not balance. Expected raw rows to equal "
    "Silver + quarantine + superseded + identical historical replays."
)


# ------------------------------------------------------------
# 3C. Preserve established full-mode baseline
# ------------------------------------------------------------

if processing_mode == "full":
    require(
        raw_sales_count == 50000,
        "Unexpected full-mode raw sales count."
    )
    require(
        sales_silver_count == 49969,
        "Unexpected full-mode Silver sales count."
    )
    require(
        sales_quarantine_count == 30,
        "Unexpected full-mode sales quarantine count."
    )
    require(
        sales_superseded_count == 1,
        "Unexpected full-mode superseded count."
    )
    require(
        sales_replay_count == 0,
        "Full mode must not skip historical replays."
    )
    require(
        sales_duplicate_audit_count == 10,
        "Expected 10 duplicate transaction occurrences in full-mode audit."
    )


# ------------------------------------------------------------
# 3D. Inventory source-row accounting
# ------------------------------------------------------------

require(
    inventory_silver_count + inventory_quarantine_count
    == raw_inventory_count,
    "Inventory source-row accounting does not balance."
)

# Inventory remains a complete snapshot in the current design.
require(
    raw_inventory_count == 9900,
    "Unexpected raw inventory count."
)
require(
    inventory_silver_count == 9892,
    "Unexpected inventory Silver count."
)
require(
    inventory_quarantine_count == 8,
    "Unexpected inventory quarantine count."
)


# ------------------------------------------------------------
# 3E. Sales transaction uniqueness
# ------------------------------------------------------------

require(
    sales_silver_output
    .groupBy("transaction_id")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() == 0,
    "Duplicate transaction IDs remain in sales Silver."
)


# ------------------------------------------------------------
# 3F. Inventory snapshot key uniqueness
# ------------------------------------------------------------

require(
    inventory_silver_output
    .groupBy("snapshot_date", "store_id", "product_id")
    .count()
    .filter(F.col("count") > 1)
    .limit(1)
    .count() == 0,
    "Duplicate inventory snapshot keys remain in inventory Silver."
)


# ------------------------------------------------------------
# 3G. Required sales fields and lineage
# ------------------------------------------------------------

require(
    count_nulls(
        sales_silver_output,
        [
            "transaction_id",
            "sale_timestamp",
            "product_id",
            "customer_id",
            "store_id",
            "quantity",
            "unit_price",
            "discount_amount",
            "source_updated_at",
            "source_file",
            "source_record_id",
            "run_id",
        ],
    ) == 0,
    "Sales Silver contains null required fields or lineage."
)


# ------------------------------------------------------------
# 3H. Required inventory fields and lineage
# ------------------------------------------------------------

require(
    count_nulls(
        inventory_silver_output,
        [
            "snapshot_date",
            "store_id",
            "product_id",
            "on_hand_qty",
            "on_order_qty",
            "unit_cost",
            "source_updated_at",
            "source_file",
            "source_record_id",
            "run_id",
        ],
    ) == 0,
    "Inventory Silver contains null required fields or lineage."
)


# ------------------------------------------------------------
# 3I. Referential integrity: sales
# ------------------------------------------------------------

require(
    sales_silver_output.join(
        customers_silver.select("customer_id").distinct(),
        "customer_id",
        "left_anti",
    ).limit(1).count() == 0,
    "Sales Silver contains unknown customers."
)

require(
    sales_silver_output.join(
        products_silver.select("product_id").distinct(),
        "product_id",
        "left_anti",
    ).limit(1).count() == 0,
    "Sales Silver contains unknown products."
)

require(
    sales_silver_output.join(
        stores_silver.select("store_id").distinct(),
        "store_id",
        "left_anti",
    ).limit(1).count() == 0,
    "Sales Silver contains unknown stores."
)


# ------------------------------------------------------------
# 3J. Referential integrity: inventory
# ------------------------------------------------------------

require(
    inventory_silver_output.join(
        products_silver.select("product_id").distinct(),
        "product_id",
        "left_anti",
    ).limit(1).count() == 0,
    "Inventory Silver contains unknown products."
)

require(
    inventory_silver_output.join(
        stores_silver.select("store_id").distinct(),
        "store_id",
        "left_anti",
    ).limit(1).count() == 0,
    "Inventory Silver contains unknown stores."
)


# ------------------------------------------------------------
# 3K. Reference dimension keys must be non-null and unique
# ------------------------------------------------------------

for dimension_name, dimension_df, key in [
    ("customers", customers_output, "customer_id"),
    ("products", products_output, "product_id"),
    ("stores", stores_output, "store_id"),
]:
    require(
        dimension_df.filter(F.col(key).isNull()).limit(1).count() == 0,
        f"{dimension_name} contains a null key."
    )

    require(
        dimension_df.groupBy(key)
        .count()
        .filter(F.col("count") > 1)
        .limit(1)
        .count() == 0,
        f"{dimension_name} contains duplicate keys."
    )


print("\nALL FINAL VALIDATION CHECKS PASSED")
print(f"Run ID: {run_id}")
print(f"Processing mode: {processing_mode}")
print(f"Sales Silver: {sales_silver_count:,}")
print(f"Sales quarantine: {sales_quarantine_count:,}")
print(f"Sales superseded: {sales_superseded_count:,}")
print(f"Identical historical replays skipped: {sales_replay_count:,}")
print(f"Sales duplicate audit: {sales_duplicate_audit_count:,}")
print(f"Inventory Silver: {inventory_silver_count:,}")
print(f"Inventory quarantine: {inventory_quarantine_count:,}")
print(f"Customers: {customers_count:,}")
print(f"Products: {products_count:,}")
print(f"Stores: {stores_count:,}")


# ============================================================
# 4. DEFINE OUTPUTS
# ============================================================

outputs = {
    "silver/customers": customers_output,
    "silver/products": products_output,
    "silver/stores": stores_output,
    "silver/sales": sales_silver_output,
    "quarantine/sales": sales_quarantine_output,
    "audit/sales_duplicates": sales_duplicate_audit_output,
    "silver/inventory": inventory_silver_output,
    "quarantine/inventory": inventory_quarantine_output,
}


# ============================================================
# 5. WRITE TO NEW RUN-SPECIFIC DELTA PATHS
# ============================================================

# A unique run directory was checked before outputs were written.
# Do not reuse a run ID or run concurrent writers against the same ID.

for relative_path, output_df in outputs.items():
    target_path = f"{RUN_OUTPUT_ROOT}/{relative_path}"

    (
        output_df.write
        .format("delta")
        .mode("append")
        .save(target_path)
    )

    print(f"WRITTEN: {relative_path}")

print("\nCANDIDATE OUTPUTS WRITTEN")


# COMMAND ----------

