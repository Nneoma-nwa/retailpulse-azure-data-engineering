# Databricks notebooks

The Python source exports are provided without notebook execution outputs:

| File | Purpose |
|---|---|
| `01_profile_raw.py` | Profiles source datasets, schemas, missing values and duplicate transaction identifiers. |
| `02_clean_silver.py` | Applies reference-data and transaction validation, standardisation, duplicate/replay handling, quarantine routing and Silver output reconciliation. |
| `03_build_gold.py` | Builds and validates `dim_customer`, `dim_product`, `dim_store`, `fact_sales` and `fact_inventory`. |
| `04_export_sql.py` | Exports verified Gold datasets as Parquet and performs read-back checks. |
| `06_commit_sales_registry.py` | Validates and commits the sales transaction registry after the warehouse load stage. |

The notebooks expect Databricks job parameters and ADLS paths to be configured for the target environment. Update storage paths and job parameters before running them.
