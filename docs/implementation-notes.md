# Implementation notes

## Orchestration

The ADF pipeline registers source-file metadata in a SQL ledger, selects pending files, starts processing, triggers the Databricks processing job, copies five Gold Parquet exports into Azure SQL load tables, invokes `load.usp_LoadGold`, then commits the sales registry and completes file processing.

## Silver controls

The supplied Silver notebook includes schema and reference-data checks, normalization, sales and inventory validation, duplicate detection, cross-batch history checks, disposition assignment, quarantine outputs, source-to-output reconciliation and final validation.

## Gold model

The supplied Gold notebook creates three dimensions (`dim_customer`, `dim_product`, `dim_store`) and two facts (`fact_sales`, `fact_inventory`). It validates dimension key uniqueness, fact counts, referential integrity and inventory grain before writing run-specific Delta outputs and reading them back for verification.

## Export and SQL loading

The export notebook writes the five Gold datasets as Parquet under a run-specific ADLS export path and verifies the exported schemas and row counts. ADF copies those exports into SQL load tables and invokes the Gold-loading stored procedure.

## Known data gap

The project documentation identifies online-versus-physical sales as a business question that cannot currently be answered because the supplied sales source data does not contain a sales-channel attribute. `payment_method` should not be treated as a substitute for sales channel.
