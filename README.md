# RetailPulse | End-to-End Azure Data Engineering & Business Intelligence

**Transforming raw retail data into reliable, analytics-ready datasets and business insights.**

RetailPulse is an end-to-end cloud data engineering project designed to process retail sales and inventory data, enforce data quality, build an analytics-ready warehouse and support business reporting through Power BI.

The solution combines Azure Data Factory, Azure Data Lake Storage Gen2, Azure Databricks, Azure SQL Database and Power BI to demonstrate how raw operational data can be transformed into structured information for business decision-making.

The source data used in this project is synthetic and intended for learning and demonstration.

---

## Table of Contents

- [Project Overview](#project-overview)
- [Business Problem](#business-problem)
- [Solution Architecture](#solution-architecture)
- [Technology Stack](#technology-stack)
- [Data Engineering Workflow](#data-engineering-workflow)
- [Data Quality and Reliability](#data-quality-and-reliability)
- [Gold Data Model](#gold-data-model)
- [Power BI Dashboards](#power-bi-dashboards)
- [Repository Structure](#repository-structure)
- [Implementation Details](#implementation-details)
- [Reproducing the Project](#reproducing-the-project)
- [Project Limitations](#project-limitations)

---

## Project Overview

RetailPulse implements a layered data processing architecture that moves retail data from its raw state into structured datasets suitable for analytical reporting.

The pipeline processes sales, inventory, customer, product and store information through three logical data layers:

- **Bronze:** Preserves incoming source data.
- **Silver:** Applies standardisation, validation, duplicate detection and quarantine handling.
- **Gold:** Produces business-oriented dimension and fact tables for reporting.

The resulting Gold datasets are exported as Parquet files, loaded into Azure SQL Database and used by Power BI to support sales performance and inventory health analysis.

## Business Problem

Retail businesses generate large volumes of sales and inventory records across different business entities.

However, raw data may contain:

- Missing or invalid values.
- Duplicate transactions.
- Inconsistent reference data.
- Conflicting records across batches.
- Inventory records that do not satisfy expected business rules.

Without appropriate data processing, these issues can affect reporting accuracy and business decisions.

RetailPulse addresses this challenge by implementing a structured data pipeline that validates incoming records, separates problematic data, creates consistent analytical datasets and makes the results available for reporting.

## Solution Architecture

The solution uses Azure services to orchestrate, process, store and consume retail data.

```mermaid
flowchart TD
    A["Retail Source CSV Files"] --> B["Azure Data Lake Storage Gen2"]
    B --> C["Azure Data Factory"]
    C --> D["Azure Databricks"]
    D --> E["Bronze Layer"]
    E --> F["Silver Layer"]
    F --> G["Gold Layer"]
    G --> H["Parquet Exports"]
    H --> I["Azure Data Factory Copy Activity"]
    I --> J["Azure SQL Database"]
    J --> K["Power BI Dashboards"]
    F --> L["Quarantine and Audit Outputs"]
```

### Architecture Components

| Component | Responsibility |
| --- | --- |
| Azure Data Lake Storage Gen2 | Stores raw files and processed datasets. |
| Azure Data Factory | Coordinates file registration, processing and data movement. |
| Azure Databricks | Performs profiling, validation, transformation and data modelling. |
| Delta Lake | Stores processed datasets in Delta format. |
| Azure SQL Database | Receives Gold datasets and supports warehouse loading. |
| Power BI | Provides interactive sales and inventory reporting. |

## Technology Stack

- **Cloud Platform:** Microsoft Azure
- **Orchestration:** Azure Data Factory
- **Storage:** Azure Data Lake Storage Gen2
- **Processing:** Azure Databricks, Python, PySpark
- **Lakehouse Storage:** Delta Lake
- **Data Warehouse:** Azure SQL Database
- **Data Export:** Apache Parquet
- **Business Intelligence:** Microsoft Power BI
- **Version Control:** Git and GitHub

## Data Engineering Workflow

### 1. Data Ingestion and File Registration

Raw retail source files are stored in Azure Data Lake Storage Gen2.

Azure Data Factory:

- Discovers incoming files.
- Retrieves file metadata.
- Registers files in a SQL processing ledger.
- Identifies files awaiting processing.
- Triggers the Databricks processing job.

### 2. Data Profiling and Validation

The profiling notebook examines source datasets to understand their structure and quality.

Checks include:

- Row and column counts.
- Schema and data accessibility.
- Missing values.
- Exact duplicate records.
- Duplicate transaction identifiers.

The profiling implementation is available in:

`databricks/01_profile_raw.py`

### 3. Silver Layer Transformation

The Silver notebook standardises and validates sales and inventory records.

Key operations include:

- Data type standardisation.
- Reference data validation.
- Missing-value and business-rule checks.
- Duplicate detection within incoming batches.
- Cross-batch transaction comparison.
- Validation reason assignment.
- Separation of accepted and rejected records.
- Source-to-output reconciliation.

Records that fail validation or conflict with existing transaction history are preserved in quarantine with disposition information.

Implementation:

`databricks/02_clean_silver.py`

### 4. Gold Layer Modelling

Validated Silver datasets are transformed into a reporting-oriented data model.

The Gold layer contains:

**Dimension tables**

- `dim_customer`
- `dim_product`
- `dim_store`

**Fact tables**

- `fact_sales`
- `fact_inventory`

The Gold notebook also performs checks for dimension key uniqueness, referential integrity, fact reconciliation and inventory grain.

Implementation:

`databricks/03_build_gold.py`

### 5. Export and SQL Warehouse Loading

The Gold datasets are exported from Databricks as Parquet files into run-specific storage locations.

Azure Data Factory then:

1. Retrieves the exported datasets.
2. Copies them into Azure SQL load tables.
3. Executes the Gold warehouse loading procedure.
4. Continues the source-file processing completion workflow after successful loading.

Implementation:

- `databricks/04_export_sql.py`
- `azure-data-factory/pipeline/PL_RetailPulse_Raw_To_Silver.json`

### 6. Transaction Registry Processing

A separate notebook supports transaction registry management, including payload hashing, replay detection and conflict handling.

Implementation:

`databricks/06_commit_sales_registry.py`

---

## Data Quality and Reliability

Data quality is an important part of RetailPulse.

Rather than simply removing problematic records, the solution assigns dispositions and preserves records requiring further investigation.

### Documented Sales Processing Results

The following results were obtained from a documented processing run:

| Record disposition | Records |
| --- | ---: |
| Retained in Silver | 49,969 |
| Quarantined — conflicts | 8 |
| Quarantined — validation failures | 22 |
| Superseded duplicates | 1 |
| **Total records accounted for** | **50,000** |

### Documented Inventory Processing Results

| Record disposition | Records |
| --- | ---: |
| Retained in Silver | 9,892 |
| Quarantined | 8 |
| **Total records accounted for** | **9,900** |

### Additional Data Quality Controls

- Duplicate transaction detection.
- Cross-batch transaction history checks.
- Inventory snapshot key validation.
- Referential integrity checks.
- Dimension key uniqueness checks.
- Source-to-output reconciliation.
- Processing audit and failure logging.

These figures represent outputs from the documented run, not guaranteed results for every future dataset.

---

## Gold Data Model

The Gold layer uses a dimensional modelling approach to organise retail data for analytical queries.

| Table | Model type | Documented row count |
| --- | --- | ---: |
| `dim_customer` | Dimension | 5,000 |
| `dim_product` | Dimension | 500 |
| `dim_store` | Dimension | 15 |
| `fact_sales` | Fact | 49,969 |
| `fact_inventory` | Fact | 9,892 |

The dimension tables provide descriptive business context, while the fact tables contain measurable sales and inventory records.

The implemented Gold build contains three dimensions and two fact tables. A separate date dimension is not currently implemented in the supplied Gold notebook.

---

## Power BI Dashboards

The Gold reporting data supports two business intelligence dashboards.

### 1. Sales Performance Dashboard

The dashboard provides visibility into:

- Total revenue.
- Units sold.
- Gross revenue.
- Discounts.
- Monthly revenue trends.
- Revenue by category.
- Top-performing products.
- Store-level performance.

### 2. Inventory Health Dashboard

The dashboard provides visibility into:

- Stockout rate.
- Stockout observations.
- Low-stock indicators.
- Inventory availability.
- Stockout patterns by product.
- Stockout patterns by store.
- Sales versus inventory.

Together, the dashboards demonstrate how processed retail data can support operational monitoring and business analysis.

---

## Repository Structure

```text
retailpulse-azure-data-engineering/
│
├── README.md
│
├── architecture/
│   └── README.md
│
├── azure-data-factory/
│   ├── pipeline/
│   ├── dataset/
│   ├── linkedService/
│   └── trigger/
│
├── databricks/
│   ├── 01_profile_raw.py
│   ├── 02_clean_silver.py
│   ├── 03_build_gold.py
│   ├── 04_export_sql.py
│   └── 06_commit_sales_registry.py
│
├── sql/
│   └── README.md
│
├── power-bi/
│   ├── RetailPulse_Dashboard.pbix
│   ├── screenshots/
│   │   ├── sales-performance.png
│   │   └── inventory-health.png
│   └── README.md
│
└── docs/
    ├── implementation-notes.md
    └── data-quality-summary.md
```

*The Power BI project file should be added to the `power-bi/` directory when published. The SQL directory currently contains documentation rather than the original SQL source scripts.*

---

## Implementation Details

The repository contains exported Azure Data Factory resource definitions and the Databricks notebooks used in the project.

The notebooks are provided as Python source files for easier inspection and version control.

The Azure Data Factory JSON files are sanitised configuration templates. They document the pipeline structure but require environment-specific configuration before deployment.

The architecture reference diagram is included as a design aid. Where a design element differs from the implemented notebooks, the implemented code should be treated as the source of truth.

## Reproducing the Project

Reproducing the complete solution requires an Azure environment with appropriately configured services and permissions.

At a high level, the following are required:

1. Provision Azure Data Lake Storage Gen2.
2. Provision Azure Data Factory.
3. Provision Azure Databricks and configure the required jobs.
4. Provision Azure SQL Database.
5. Configure service authentication, access permissions and linked services.
6. Create the required SQL tables, ledger structures and stored procedures.
7. Configure notebook parameters, storage paths and processing jobs.
8. Deploy and test the Data Factory pipeline.
9. Connect Power BI to the SQL reporting tables.

The repository is an implementation reference and documentation package, not a one-click deployment solution.

## Project Limitations and Reproduction Notes

The following limitations should be considered when reviewing or reproducing the project:

**1. SQL source definitions**

The original Azure SQL DDL and stored-procedure scripts are not included. The Azure SQL environment became inaccessible after the Azure free trial expired, and the original scripts were not retained locally.

The repository documents the SQL objects referenced by the exported pipeline but does not claim to contain their original definitions. These objects must be recreated before a fresh end-to-end deployment.

**2. Azure environment**

The original Azure environment is no longer active. The exported pipeline configuration is provided for technical inspection and adaptation, not as a currently running cloud service.


**3. Environment-specific configuration**

Linked services, credentials, storage paths, job references and permissions must be configured for the target Azure environment.

---

## Project Focus

RetailPulse demonstrates practical experience with:

- Cloud data pipeline orchestration.
- Data lake organisation.
- PySpark data transformation.
- Data quality engineering.
- Duplicate and transaction conflict handling.
- Medallion architecture.
- Dimensional data modelling.
- Parquet-based data exchange.
- Azure SQL warehouse loading.
- Power BI reporting.

**The central objective of RetailPulse is to demonstrate how raw retail data can be transformed into reliable, structured and business-ready information through an integrated cloud data engineering workflow.**

---

