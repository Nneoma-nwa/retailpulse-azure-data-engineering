# Azure Data Factory assets

This folder contains the exported RetailPulse pipeline, datasets, linked-service templates and a schedule-trigger template.

- `pipeline/PL_RetailPulse_Raw_To_Silver.json` — discovers and registers files, selects pending files, triggers Databricks, copies Gold Parquet exports into Azure SQL load tables, invokes the Gold-load procedure, and updates processing status.
- `dataset/` — raw-file, raw-folder, ledger, Gold-export and SQL-load dataset definitions.
- `linkedService/` — sanitised templates for ADLS Gen2, Azure Databricks and Azure SQL Database.
- `trigger/` — schedule trigger template, exported in a stopped state.

**Before deployment:** replace placeholders, configure managed identities and permissions, supply valid Databricks job IDs, and validate all dataset paths and SQL objects. The original diagnostic export was intentionally excluded because it contained subscription and session-related identifiers.
