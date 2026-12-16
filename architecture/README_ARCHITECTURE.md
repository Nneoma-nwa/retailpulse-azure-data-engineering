# RetailPulse Architecture

## Overview

RetailPulse uses a layered data engineering architecture to move retail source data through ingestion, processing, validation, warehouse loading and business intelligence reporting.

The solution combines Azure Data Lake Storage Gen2, Azure Data Factory, Azure Databricks, Azure SQL Database and Power BI.

## Architecture Diagram

```mermaid
flowchart TD
    A["Retail Source CSV Files"] --> B["Azure Data Lake Storage Gen2"]
    B --> C["Azure Data Factory"]
    C --> D["Azure Databricks"]
    D --> E["Bronze Layer"]
    E --> F["Silver Layer"]
    F --> G["Gold Layer"]
    F --> H["Quarantine and Audit Outputs"]
    G --> I["Parquet Exports"]
    I --> J["Azure Data Factory Copy Activity"]
    J --> K["Azure SQL Database"]
    K --> L["Power BI Dashboards"]
```

## Architecture Layers and Components

| Component | Responsibility |
|---|---|
| Source files | Provide retail sales, inventory, customer, product and store data in CSV format. |
| Azure Data Lake Storage Gen2 | Stores raw source files and processed data outputs. |
| Azure Data Factory | Orchestrates file discovery, registration, Databricks processing, Gold export loading and processing completion. |
| Bronze layer | Preserves incoming source data in its raw form. |
| Silver layer | Standardises and validates records, identifies duplicates and routes rejected records to quarantine. |
| Quarantine and audit outputs | Preserve records that fail validation or conflict checks, together with processing details. |
| Gold layer | Organises validated data into three dimensions and two fact tables for reporting. |
| Parquet exports | Provide the Gold datasets in a columnar file format for transfer into Azure SQL. |
| Azure SQL Database | Receives the exported datasets and supports the warehouse loading process. |
| Power BI | Presents sales performance and inventory health reports. |

## Processing Flow

1. Retail CSV files are placed in Azure Data Lake Storage Gen2.
2. Azure Data Factory discovers files, retrieves metadata and registers files for processing.
3. ADF selects pending files and triggers the Databricks processing job.
4. Databricks processes the data through the Bronze, Silver and Gold layers.
5. Silver processing separates accepted records from records requiring quarantine.
6. The Gold datasets are exported as Parquet files.
7. ADF copies the five Gold datasets into Azure SQL load tables and invokes the Gold loading procedure.
8. After successful loading, the pipeline completes the source-file processing workflow.
9. Power BI reports on the resulting sales and inventory data.

## Gold Data Model

The implemented Gold build contains:

**Dimensions**
- `dim_customer`
- `dim_product`
- `dim_store`

**Facts**
- `fact_sales`
- `fact_inventory`

A separate date dimension is not implemented in the supplied Gold notebook.

## Implementation Notes

This document describes the implemented solution at a high level. The exported Azure Data Factory pipeline and Databricks notebooks should be treated as the detailed implementation references.

The original Azure SQL environment is no longer active, and the original SQL DDL and stored-procedure source scripts were not retained. The SQL component is therefore documented separately in `../sql/README.md`.

The architecture diagram is a documentation view of the data flow, not a deployable Azure infrastructure template.
