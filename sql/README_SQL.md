# Azure SQL Database

## Overview

Azure SQL Database serves as the relational warehouse layer in the RetailPulse architecture. It receives the Gold datasets exported from Azure Databricks and provides structured tables for downstream business intelligence reporting.

## Data Loading Workflow

1. Azure Databricks builds the Gold dimension and fact datasets.
2. The datasets are exported as Parquet files to Azure Data Lake Storage Gen2.
3. Azure Data Factory copies the exported datasets into Azure SQL load tables.
4. The Gold loading stored procedure processes the staged data into the reporting warehouse tables.
5. Power BI uses the resulting data for sales performance and inventory reporting.

## Gold Datasets

The SQL loading workflow handles five datasets:

| Dataset | Description |
|---|---|
| `dim_customer` | Customer descriptive attributes |
| `dim_product` | Product descriptive attributes |
| `dim_store` | Store descriptive attributes |
| `fact_sales` | Sales transaction measures |
| `fact_inventory` | Inventory snapshot measures |

## Stored Procedures Referenced

The exported Azure Data Factory pipeline references the following SQL procedures:

| Stored Procedure | Documented Responsibility |
|---|---|
| `dbo.usp_StartPipelineBatch` | Starts pipeline batch logging |
| `dbo.usp_RegisterSourceFile` | Registers incoming source files |
| `dbo.usp_StartSourceFileProcessing` | Starts processing for selected files |
| `load.usp_LoadGold` | Loads the Gold datasets into the warehouse |
| `dbo.usp_CompleteSourceFileProcessing` | Completes source-file processing |

These responsibilities are documented from the pipeline orchestration configuration.

## Implementation Status and Limitations

The original SQL DDL and stored-procedure source scripts are not available in this repository. The original Azure SQL environment became inaccessible after the Azure free trial expired, and the SQL scripts were not retained locally.

Consequently, this directory documents the SQL architecture and the objects referenced by Azure Data Factory. It does not contain reconstructed scripts presented as original deployed implementations.

A fresh deployment will require recreating the SQL tables, processing ledger structures and stored procedures before the complete pipeline can run.
