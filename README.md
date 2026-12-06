# Microsoft Fabric Commerce Analytics — Enterprise Direct Lake Solution

[![CI - Unit Tests](https://github.com/kamilsoszka/06_fabric-commerce-project/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/06_fabric-commerce-project/actions/workflows/ci.yml)

[![Microsoft Fabric](https://img.shields.io/badge/Microsoft_Fabric-Direct_Lake-0078D4?logo=microsoftazure&logoColor=white)](https://fabric.microsoft.com/)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-PySpark_Delta-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Power BI](https://img.shields.io/badge/Power_BI-PBIR_&_TMDL-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-ACID_&_Time_Travel-003366?logo=delta)](https://delta.io/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end, enterprise-grade commerce analytics platform engineered on **Microsoft Fabric**. The solution ingests operational transactional data from an Azure SQL / Fabric SQL database, orchestrates an idempotent Medallion Architecture with automated data quality gates and **SCD Type 2** tracking, exposes pure **Direct Lake** semantic modeling over OneLake Delta Parquet, and automates modern **PBIR (Power BI Enhanced Report Format)** reporting through Fabric REST APIs.

![Commerce Sales Analytics report](docs/images/01-power-bi-report-key-insights.png)

---

## Architecture Overview

```mermaid
flowchart TD
    subgraph Ingestion["1. Ingestion Layer"]
        SQL[("Fabric SQL Database<br/>AdventureWorksLT")]
        CJ["Copy Job<br/>ModifiedDate Watermark"]
        SQL -->|"Append / Delta"| CJ
    end

    subgraph Medallion["2. Medallion Storage (OneLake Lakehouse)"]
        CJ -->|"Raw Tables"| Bronze[("Bronze Layer<br/>Raw Delta Tables")]
        Bronze --> NB["TransformAdventureWorks<br/>PySpark Engine"]
        
        subgraph Quality["Quality & Governance"]
            NB -->|"Validation Rules"| DQ[("meta.dq_results")]
            NB -->|"Failed Records"| QRN[("silver.sales_quarantine")]
        end

        NB -->|"Cleansed & Conformed"| Silver[("Silver Layer<br/>sales, customer, product")]
        Silver -->|"Idempotent MERGE & SCD2"| Gold[("Gold Star Schema<br/>dim_customer, dim_product SCD2<br/>dim_date, fact_sales")]
    end

    subgraph Semantic["3. Analytical Engine (Direct Lake)"]
        Gold -->|"Direct Lake on OneLake"| SM["CommerceSemanticModel<br/>TMDL Definition"]
        SM --- CG["Time Intelligence<br/>Calculation Group"]
        SM --- RLS["Row-Level Security<br/>Accessories / Components"]
        SM --- Meas["Dedicated _Measures Table<br/>18 explicit DAX measures"]
    end

    subgraph Consumption["4. Presentation & BI"]
        SM --> Rep["CommerceSalesReport<br/>PBIR Format"]
        Rep --> App["Commerce Analytics App<br/>Published Organizational App"]
    end

    subgraph Orchestration["5. Orchestration & Governance"]
        Pipe["RunCommerceELT Data Pipeline<br/>Daily Scheduled Trigger"]
        Pipe -.-> CJ
        Pipe -.-> NB
        Pipe -.-> SM
        Git["Git Integration<br/>Workspace to GitHub Sync"]
    end

    classDef storage fill:#0b2545,stroke:#134074,stroke-width:2px,color:#eef4f8;
    classDef compute fill:#134074,stroke:#8da9c4,stroke-width:2px,color:#ffffff;
    classDef bi fill:#003554,stroke:#0582ca,stroke-width:2px,color:#ffffff;
    classDef governance fill:#2d3142,stroke:#ef8354,stroke-width:2px,color:#ffffff;

    class SQL,Bronze,Silver,Gold,DQ,QRN storage;
    class CJ,NB,Pipe compute;
    class SM,CG,RLS,Meas,Rep,App bi;
    class Git governance;
```

---

## Executive Summary & Business Insights

The analytical model processes historical commercial activity across the AdventureWorks retail ecosystem:

* **Gross Revenue:** **$708,690.07** across **32 unique orders** and **2,087 units sold**.
* **Product Catalog:** **295 total products** cataloged across **37 distinct categories** (**142 active products sold**).
* **Pareto Distribution:** Demonstrates classic 80/20 concentration — top 3 categories (*Touring Bikes*, *Road Bikes*, and *Mountain Bikes*) account for over **81.1% of total revenue ($574,611.56)**.
* **Customer Retention:** B2B commercial distribution dominated by 32 major accounts, with top 3 corporate clients generating over 28% of overall gross volume.

---

## Key Engineering Highlights

### 1. Robust Incremental Ingestion (`LoadAdventureWorks.CopyJob`)
* **Watermark Engine:** Incremental loads driven by `ModifiedDate` tracking from operational SQL tables into Lakehouse Bronze delta files.
* **Fault Isolation:** Decoupled copy execution from transformation runtimes, minimizing transaction lock time on source OLTP tables.

### 2. Medallion Architecture & PySpark Pipeline (`TransformAdventureWorks.Notebook`)
* **Idempotent Merge Execution:** All dimension and fact loads use Delta Lake `MERGE` patterns with surrogate keys (`_sk`), guaranteeing idempotent re-execution without duplicate key generation.
* **Slowly Changing Dimensions (SCD Type 2):** Implemented in `gold.dim_product` to track price and cost adjustments over time:
  * Attributes: `product_sk`, `standard_cost`, `list_price`, `effective_from`, `effective_to`, `is_current`.
  * Fact table (`fact_sales`) dynamically joins against valid temporal surrogate keys for point-in-time revenue margin fidelity.
* **Automated Data Quality & Quarantine:**
  * Strict validation gates: non-null customer keys, valid unit prices ($> 0$), and positive quantity checks.
  * Violations automatically diverted into `silver.sales_quarantine` with error metadata, preventing pipeline failure while alerting governance teams via `meta.dq_results`.
* **Delta Optimization:** Native **V-Order** write sorting combined with automated `OPTIMIZE ... ZORDER BY` on high-cardinality join keys (`order_date_key`, `customer_id`) and automated `VACUUM` retention.

### 3. Pure Direct Lake Semantic Model (`CommerceSemanticModel`)
* **Strict Direct Lake Mode:** Configured with `directLakeBehavior: directLakeOnly` in TMDL, guaranteeing queries read directly from OneLake Delta Parquet files without silently falling back to DirectQuery or memory-hungry Import caching.
* **Enterprise Measure Governance:** Centralized `_Measures` table housing 18 explicit DAX measures with explicit `formatString`, `displayFolder`, and doc comments (`///`). Zero implicit measures (`discourageImplicitMeasures`).
* **Calculation Groups (`Time Intelligence`):** Built-in matrix transformation dynamically applying `Current`, `YTD`, `PY`, `YoY`, and `YoY %` to any metric with dynamic string formatting.
* **Row-Level Security (RLS):** Model-level security enforced via TMDL roles:
  * `Category - Accessories`: Visibility restricted to bike accessories (`Bike Racks`, `Cleaners`, etc.).
  * `Category - Components`: Visibility restricted to drivetrain and frame components (`Bottom Brackets`, `Brakes`, etc.).

### 4. PBIR Report Automation (`CommerceSalesReport` & Designer)
* **Power BI Enhanced Report Format (PBIR):** Git-friendly JSON structure enabling programmatic manipulation of visuals, layout containers, and bindings.
* **REST API Designer Notebook:** Fully scripted updates using Fabric REST API (`getDefinition` / `updateDefinition` LRO workflows) to maintain visual standards, eliminate orphaned schema references, and bind card visuals directly to explicit model measures.

### 5. Orchestration & Monitoring (`RunCommerceELT`)
* **Orchestration Flow:** Native Data Pipeline sequencing:
  1. `LoadAdventureWorks` (Copy Job)
  2. `TransformAdventureWorks` (PySpark Notebook)
  3. `Refresh_SemanticModel` (Direct Lake Semantic Model Refresh)
* **Schedule:** Automated daily execution scheduled at **06:00 CET**. End-to-end operational execution duration: **~6 minutes**.

---

## Architectural Decision Records (ADR)

| Decision | Alternative Considered | Rationale |
|---|---|---|
| **Direct Lake Semantic Modeling** | Import Mode / DirectQuery | Delivers sub-second Power BI report rendering directly over OneLake Delta storage without duplication or memory refresh limits. |
| **SCD Type 2 for `dim_product`** | SCD Type 1 (Overwrite) | Preserves historical price and margin accuracy for retrospective sales analysis when list prices change. |
| **PBIR (Enhanced Report Format)** | Monolithic PBIX | Enables true line-by-line Git diffing, multi-developer collaboration, and automated REST API payload injection. |
| **Dedicated `_Measures` Table** | Distributing measures across facts | Decouples business logic from physical tables and adheres to Microsoft BI Best Practice Analyzer (BPA) standards. |
| **Automated Quarantine Table** | Hard pipeline failure (`raise Exception`) | Guarantees pipeline continuity for clean data while segregating anomalous records for asynchronous remediation. |

---

## Repository Structure

```text
├── .platform
├── AdventureWorksSource.SQLDatabase/       # Operational source database schema
├── Commerce Analytics App.OrgApp/         # Packaged organizational Fabric app configuration
├── CommerceLakehouse.Lakehouse/            # Lakehouse metadata & schema references
├── CommerceSalesReport.Report/             # PBIR report definition (visuals, pages, format)
├── CommerceSalesReport_Designer.Notebook/  # Python script automating PBIR layout via Fabric REST API
├── CommerceSemanticModel.SemanticModel/    # Direct Lake model (TMDL format)
│   ├── definition/
│   │   ├── model.tmdl                      # Model configuration & Direct Lake constraints
│   │   ├── relationships.tmdl              # Star schema relationship topology
│   │   ├── roles/                          # RLS security roles (Accessories, Components)
│   │   └── tables/                         # TMDL table, measure, and calculation group definitions
├── LoadAdventureWorks.CopyJob/             # Ingestion copy job definition
├── RunCommerceELT.DataPipeline/            # Master E2E pipeline orchestration & schedule
├── TransformAdventureWorks.Notebook/       # Production PySpark ETL/ELT pipeline (Medallion + SCD2)
├── docs/                                   # Architectural artifacts and screenshots
├── LICENSE                                 # MIT License
└── README.md                               # Project documentation
```

---

## How to Reproduce & Deploy

### Prerequisites
* A Microsoft Fabric-enabled workspace (Fabric Capacity or Trial).
* Workspace Git Integration connected to your GitHub repository.
* Sample `AdventureWorksLT` tables populated in a Fabric SQL Database or Azure SQL.

### Step-by-Step Deployment
1. **Connect Repository:**
   * Link your Fabric Workspace to this repository branch (`main`) under **Workspace Settings > Git Integration**.
   * Pull all artifacts into the workspace.
2. **Execute Ingestion & Transformation:**
   * Open `RunCommerceELT` Data Pipeline and select **Run**.
   * The pipeline triggers the incremental Copy Job, executes PySpark Medallion transformations (creating Delta tables in `CommerceLakehouse`), and refreshes `CommerceSemanticModel`.
3. **Verify Semantic Model & Report:**
   * Confirm that `CommerceSemanticModel` is operating in **Direct Lake** mode without errors.
   * Open `CommerceSalesReport` to view key metrics, Pareto charts, and rankings.
4. **Publish Organizational App:**
   * Navigate to `Commerce Analytics App` and publish updates to grant consumer access across your organization.

---

## Data Source & Attribution
This project uses data structures and schemas from the canonical **Microsoft AdventureWorksLT** sample database, engineered and transformed specifically for modern lakehouse analytics on Microsoft Fabric.

## License
This project is open-source and distributed under the [MIT License](LICENSE).
