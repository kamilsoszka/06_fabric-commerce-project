# Microsoft Fabric Commerce Analytics - Enterprise Direct Lake Solution

[![CI - Tests & Lint](https://github.com/kamilsoszka/06_fabric-commerce-project/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/06_fabric-commerce-project/actions/workflows/ci.yml)
[![Microsoft Fabric](https://img.shields.io/badge/Microsoft_Fabric-Direct_Lake-0078D4?logo=microsoftazure&logoColor=white)](https://fabric.microsoft.com/)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-PySpark_Delta-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Power BI](https://img.shields.io/badge/Power_BI-PBIR_&_TMDL-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-ACID_&_Time_Travel-003366?logo=delta)](https://delta.io/)
[![Tests](https://img.shields.io/badge/Tests-Pytest_%26_Chispa-0A9EDC?logo=pytest&logoColor=white)](tests/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end, enterprise-grade commerce analytics platform engineered on Microsoft Fabric. The solution ingests operational transactional data from a Fabric SQL Database, orchestrates an idempotent Medallion Lakehouse Architecture with watermark tracking, automated data quality gates, conditional quarantine, and SCD Type 2 history, exposes a pure Direct Lake semantic model (`directLakeOnly`) over OneLake Delta tables, automates modern PBIR (Power BI Enhanced Report Format) layouts via Fabric REST APIs, and enforces transformation correctness with automated PySpark unit tests in GitHub Actions CI.

## TL;DR

- **Problem:** operational commerce data (AdventureWorksLT) needs an idempotent, watermark-driven pipeline into a lakehouse that exposes a governed semantic model for BI - without silent DirectQuery fallback and without untested transformations reaching production.
- **Solution:** Fabric SQL Database source -> Copy Job -> schema-enabled Lakehouse (`bronze` / `silver` / `gold` / `meta`) -> PySpark notebook with watermarks, DQ gates, 5% quarantine circuit breaker, and SCD Type 2 on `dim_product` -> TMDL semantic model pinned to `directLakeOnly` -> PBIR report -> GitHub Actions CI (`pytest` + `chispa` + `ruff`), with branch protection on `main` requiring green CI before merge.
- **Result:** 542 order lines / 32 orders / $708,690.07 gross revenue modeled end-to-end; 18 explicit DAX measures; 2 RLS roles; 5 foreign-key integrity checks per run; silver-to-gold reconciliation enforced by value (count, quantity, sales).
- **What is unique:** DQ outcomes persisted per run in `meta.dq_results`; quarantine has a configurable 5% circuit breaker; SCD Type 2 with deterministic `attribute_hash` and temporal SK lookup; strict `directLakeOnly` with no fallback; CI gates run before merge.

![Commerce Sales Analytics report](docs/images/01-power-bi-report-key-insights.png)

---

## Architecture Overview

```mermaid
flowchart TD
    subgraph Ingestion["1. Ingestion Layer"]
        SQL[("Fabric SQL Database<br/>AdventureWorksSource")]
        CJ["LoadAdventureWorks<br/>Copy Job"]
        SQL -->|"Operational Tables"| CJ
    end

    subgraph Medallion["2. Medallion Storage (CommerceLakehouse - OneLake)"]
        CJ -->|"5 Raw Delta Tables"| Bronze[("Bronze Layer<br/>customer, product, product_category,<br/>sales_order_header, sales_order_detail")]
        Bronze --> NB["TransformAdventureWorks<br/>PySpark Engine"]

        subgraph Governance["Quality, Watermarks & Quarantine"]
            NB -->|"Audit Logs"| DQ[("meta.dq_results")]
            NB -->|"Incremental Checkpoints"| WM[("meta.watermarks")]
            NB -->|"Failed Rows (Conditional <= 5%)"| QRN[("silver.sales_quarantine")]
        end

        NB -->|"Cleansed & Enriched"| Silver[("Silver Layer<br/>silver.sales (row_hash)")]
        Silver -->|"Idempotent MERGE"| GoldFact[("Gold Fact & Dims<br/>fact_sales, dim_customer, dim_date")]
        Bronze -->|"SCD Type 2 & MERGE"| GoldSCD[("Gold SCD2 Dimension<br/>dim_product (product_sk)")]
        GoldSCD -.->|"Temporal SK Lookup"| GoldFact
    end

    subgraph Semantic["3. Analytical Engine (Direct Lake)"]
        GoldFact -->|"Direct Lake on OneLake"| SM["CommerceSemanticModel<br/>TMDL (directLakeOnly)"]
        GoldSCD -->|"Direct Lake on OneLake"| SM
        SM --- CG["Time Intelligence<br/>Calculation Group"]
        SM --- RLS["Row-Level Security<br/>Accessories / Components"]
        SM --- Meas["Dedicated _Measures Table<br/>18 explicit DAX measures"]
    end

    subgraph Consumption["4. Presentation & BI"]
        SM --> Rep["CommerceSalesReport<br/>PBIR Format"]
        Des["CommerceSalesReport_Designer<br/>REST API Automation"] -.->|"updateDefinition"| Rep
        Rep --> App["Commerce Analytics App<br/>OrgApp & Audience"]
    end

    subgraph Orchestration["5. Orchestration, CI & Git Sync"]
        Pipe["RunCommerceELT Data Pipeline<br/>Daily 06:00 CET"]
        Pipe -.->|"1. Ingest_AdventureWorks"| CJ
        Pipe -.->|"2. Transform_Lakehouse"| NB
        Pipe -.->|"3. Refresh_SemanticModel"| SM
        Pipe -.->|"4. Handle_Pipeline_Failure"| Fail["Fail Activity"]
        Git["Fabric Git Integration<br/>Workspace <-> GitHub main"]
        CI["GitHub Actions CI<br/>pytest + chispa + ruff (src/ & tests/)"] -.-> Git
    end

    classDef storage fill:#0b2545,stroke:#134074,stroke-width:2px,color:#eef4f8;
    classDef compute fill:#134074,stroke:#8da9c4,stroke-width:2px,color:#ffffff;
    classDef bi fill:#003554,stroke:#0582ca,stroke-width:2px,color:#ffffff;
    classDef governance fill:#2d3142,stroke:#ef8354,stroke-width:2px,color:#ffffff;

    class SQL,Bronze,Silver,GoldFact,GoldSCD,DQ,WM,QRN storage;
    class CJ,NB,Des,Pipe,Fail compute;
    class SM,CG,RLS,Meas,Rep,App bi;
    class Git,CI governance;
```

![Microsoft Fabric Workspace Overview](docs/images/03-fabric-workspace-overview.png)

---

## Executive Summary & Business Insights

The analytical model processes commercial activity across the AdventureWorksLT retail ecosystem (`gold.fact_sales` & `gold.dim_product`):

* **Gross Revenue:** **$708,690.07** across **32 unique orders** (**542 order lines**) and **2,087 units sold**.
* **Product Catalog:** **295 cataloged products** across **37 distinct categories** (**142 active products sold**).
* **Customer Footprint:** **847 cataloged customers** in `gold.dim_customer`, with **32 active ordering B2B accounts**.
* **Pareto Distribution:** Classic 80/20 concentration - top 3 categories (*Touring Bikes*, *Road Bikes*, and *Mountain Bikes*) account for over **81.1% of total revenue ($574,611.56)**.
* **Customer Concentration:** B2B commercial volume is driven by 32 ordering accounts, with the top 3 corporate clients generating over 28% of overall gross volume.

---

## Key Engineering Highlights

### 1. Operational Source & Ingestion (`AdventureWorksSource` -> `LoadAdventureWorks.CopyJob`)
* **Fabric SQL Database Source:** Schema-managed operational database (`SalesLT.*` tables, views, sequences, and `dbo` logging utilities) synced directly via Git integration.
* **Decoupled Copy Job:** `LoadAdventureWorks.CopyJob` isolates source extraction from PySpark transformations and lands raw data into 5 Bronze Delta tables (`bronze.customer`, `bronze.product`, `bronze.product_category`, `bronze.sales_order_header`, `bronze.sales_order_detail`). The Copy Job performs a full load of the five source tables on each scheduled run; incremental processing is handled at the transform stage by `meta.watermarks`.

### 2. Schema-Enabled Medallion Lakehouse & PySpark Pipeline (`TransformAdventureWorks.Notebook`)
`CommerceLakehouse` uses **Lakehouse Schemas** (`bronze`, `silver`, `gold`, `meta`) to enforce strict separation across pipeline stages:

* **Watermark-Driven Incremental Processing (`meta.watermarks`):**
  * Tracks per-table `watermark_ts`, `updated_at`, and `run_id` across all 5 Bronze sources (`bronze.customer`, `bronze.product`, `bronze.product_category`, `bronze.sales_order_header`, `bronze.sales_order_detail`).
  * Supports both incremental and `full` run modes with source primary-key deduplication.
* **Silver Conformed Stream (`silver.sales`):**
  * Joins and enriches order headers, order details, customers, products, and categories into a conformed transactional layer (542 rows) stamped with `source_modified_at` and deterministic `row_hash` for idempotent change detection.
* **Automated Data Quality & Conditional Quarantine (`meta.dq_results` & `silver.sales_quarantine`):**
  * Executes schema, primary key, non-null, positive unit price, and positive quantity checks, persisting every run outcome into `meta.dq_results` (with `run_id`, `severity`, `total_rows`, `failed_rows`, and `status`).
  * Invalid sales rows are diverted to `silver.sales_quarantine` (materialized conditionally whenever `quarantined_count > 0`) with a circuit-breaker threshold (`max_quarantine_pct = 5.0%`) that halts the pipeline on systemic upstream corruption.
* **Gold Star Schema & SCD Type 2 (`gold.dim_product`, `gold.dim_customer`, `gold.dim_date`, `gold.fact_sales`):**
  * `gold.dim_product` implements **SCD Type 2** using `attribute_hash`, surrogate keys (`product_sk`), `effective_from`, `effective_to`, and `is_current` to track price and cost changes over time, followed by post-write invariant checks (`scd2_single_active_row` and `unique_surrogate_key`).
  * `gold.fact_sales` resolves temporal surrogate keys (`product_sk`) and links to `gold.dim_date` across three date roles (`order_date_key`, `due_date_key`, `ship_date_key`).

### 3. Pure Direct Lake Semantic Model (`CommerceSemanticModel`)
![Direct Lake Semantic Model](docs/images/02-direct-lake-semantic-model.png)

* **Strict Direct Lake Mode:** Configured with `directLakeBehavior: directLakeOnly` and `discourageImplicitMeasures` in TMDL (`definition/model.tmdl`), ensuring queries read directly from OneLake Delta Parquet files.
* **Star Schema Topology:** 5 many-to-one (`m:1`) relationships connecting `fact_sales` to `dim_customer`, `dim_product` (via `product_sk`), and `dim_date` (active on `order_date_key`; inactive on `due_date_key` and `ship_date_key`, activated via `USERELATIONSHIP`).
* **Enterprise Measure Governance (`_Measures`):** Dedicated measure table housing **18 explicit DAX measures** (revenue, quantity, order counts, AOV, discounts, due/ship date metrics).
* **Calculation Groups (`Time Intelligence`):** Built-in calculation group dynamically applying time intelligence transformations across model metrics.
* **Row-Level Security (RLS):** Enforced via TMDL roles:
  * `Category - Accessories`: Restricts visibility to bike accessories.
  * `Category - Components`: Restricts visibility to bike components.

### 4. PBIR Report Automation & Organizational App (`CommerceSalesReport`, `Commerce Analytics App`)
* **Power BI Enhanced Report Format (PBIR):** Git-friendly JSON structure (`definition/pages/`, `visual.json`, `mobile.json`, custom themes) enabling line-by-line version control. PBIR has been generally available since January 2026 and is the default report format in Power BI.
* **Programmatic Designer (`CommerceSalesReport_Designer.Notebook`):** Automates PBIR visual updates and bindings via Fabric REST APIs.
* **Organizational App (`Commerce Analytics App.OrgApp`):** Packaged Fabric OrgApp with dedicated audience configuration (`Commerce Analytics App.OrgAppAudience`).

### 5. E2E Orchestration & Monitoring (`RunCommerceELT.DataPipeline`)
* **Pipeline DAG (`pipeline-content.json`):**
  1. `Ingest_AdventureWorks` (`InvokeCopyJob` -> `LoadAdventureWorks`)
  2. `Transform_Lakehouse` (`TridentNotebook` -> `TransformAdventureWorks`)
  3. `Refresh_SemanticModel` (`PBISemanticModelRefresh` -> `CommerceSemanticModel`)
  4. `Handle_Pipeline_Failure` (`Fail` activity for explicit error propagation)
* **Automated Schedule (`.schedules`):** Enabled daily execution at **06:00 CET (`Central European Standard Time`)**.

---

## CI/CD

### GitHub Actions (`.github/workflows/ci.yml`)

* **Triggers:** every push to `main` and every pull request targeting `main`.
* **Runtime:** `ubuntu-latest`, Python **3.10**, Eclipse Temurin Java **17**.
* **Dependency installation:** `pip install -r requirements.txt` (all packages pinned to exact versions; `ruff` is declared in `requirements.txt` and is not installed separately in the workflow).
* **Steps:**
  1. `pytest tests/ -v` - PySpark + Delta Lake unit tests via `chispa`.
  2. `ruff check src/ tests/` - Python linting.
  3. `ruff format --check src/ tests/` - formatting compliance.
* **Gates:** branch protection on `main` is enabled; merges require all CI steps to pass.

### Test coverage (honest scope)

| Test file | What it exercises | What it does NOT cover |
|---|---|---|
| `tests/test_dq.py` | DQ filtering logic and quarantine routing of invalid rows | The notebook's inline DQ rules (the test exercises a standalone implementation, not the production notebook code path) |
| `tests/test_merge.py` | Idempotency of Delta `MERGE` upserts across repeated runs | The notebook's inline MERGE blocks for `silver.sales`, `gold.fact_sales`, `gold.dim_customer`, `gold.dim_date` |
| `tests/test_scd2.py` | SCD Type 2 initialization, attribute change detection, closing old versions, surrogate key generation (`BIGINT` / `Decimal`) | The notebook's inline SCD2 block for `gold.dim_product` - the production logic has not yet been refactored to call `src.transformations.upsert_scd2_dim_product` |

**Current state:** only the SCD2 function is extracted into `src/transformations.py` and exercised by unit tests. The DQ and MERGE tests exercise standalone implementations. Refactoring the notebook to import and call the tested functions is tracked as the next engineering priority and is listed in Known Limitations.

### Local reproduction

```bash
pip install -r requirements.txt
pytest tests/ -v
ruff check src/ tests/
ruff format --check src/ tests/
```

---

## Architectural Decision Records (ADR)

| Decision | Alternative Considered | Rationale |
|---|---|---|
| **Direct Lake (`directLakeOnly`)** | Import Mode / DirectQuery | Interactive Power BI performance expected directly over OneLake Delta files, without Import Mode refresh windows. Direct Lake on OneLake has no silent DirectQuery fallback - guardrail violations fail at query time. Performance is not load-tested at scale; see Known Limitations. |
| **SCD Type 2 for `dim_product`** | SCD Type 1 (Overwrite) | Preserves historical cost/price accuracy (`product_sk`) for point-in-time margin and sales reporting. |
| **SCD Type 1 for `dim_customer`** | SCD Type 2 (history) | Customer name/company history is not required analytically; current-state MERGE is sufficient and cheaper. Scope decision, not a technical constraint. |
| **PBIR (Enhanced Report Format)** | Monolithic PBIX | Enables Git diffing, modular page/visual JSON files, and REST API automation via `CommerceSalesReport_Designer`. PBIR is GA and the default report format as of January 2026. |
| **Dedicated `_Measures` Table** | Measures spread across fact tables | Centralizes business logic and adheres to semantic modeling best practices. |
| **Conditional Quarantine + 5% Threshold** | Hard fail on first bad row | Isolates individual anomalies into `silver.sales_quarantine` while halting execution if failure rate exceeds `max_quarantine_pct` (5%). |
| **Extracted `src/` + `pytest` CI** | Manual notebook testing only | Verifies SCD2, MERGE, and DQ rules in GitHub Actions before code hits `main`. Current honest scope: SCD2 is extracted and tested; DQ and MERGE tests exercise standalone implementations while the notebook still contains inline logic. Refactoring the notebook to consume the tested functions is the next priority. |

---

## Repository Structure

```text
06_fabric-commerce-project/
|-- .github/
|   +-- workflows/
|       +-- ci.yml                          # GitHub Actions CI (Python 3.10, Java 17, pytest, ruff)
|-- AdventureWorksSource.SQLDatabase/       # Fabric SQL Database schema (SalesLT & dbo objects)
|-- Commerce Analytics App.OrgApp/          # Packaged Organizational App & Audience definitions
|-- CommerceLakehouse.Lakehouse/            # Lakehouse metadata, ALM settings & shortcuts
|-- CommerceSalesReport.Report/             # PBIR report definition (pages, visuals, themes)
|-- CommerceSalesReport_Designer.Notebook/  # Python notebook automating PBIR via Fabric REST API
|-- CommerceSemanticModel.SemanticModel/    # Direct Lake model (TMDL format)
|   +-- definition/
|       |-- model.tmdl                      # Model config (directLakeOnly, discourageImplicitMeasures)
|       |-- relationships.tmdl              # 5 star-schema relationships (incl. role-playing dates)
|       |-- roles/                          # RLS roles (Accessories, Components)
|       +-- tables/                         # dim_customer, dim_date, dim_product, fact_sales, _Measures, Time Intelligence
|-- LoadAdventureWorks.CopyJob/             # Ingestion Copy Job definition (full load of 5 source tables)
|-- RunCommerceELT.DataPipeline/            # Master E2E orchestration DAG & daily 06:00 CET schedule
|-- TransformAdventureWorks.Notebook/       # Production PySpark ELT notebook (Medallion, DQ, SCD2)
|-- docs/
|   +-- images/                             # Architecture, Semantic Model & Report screenshots
|-- src/
|   |-- __init__.py
|   +-- transformations.py                  # Modular PySpark SCD2 logic tested in CI
|-- tests/
|   |-- __init__.py
|   |-- conftest.py                         # Spark + Delta Lake test fixtures
|   |-- test_dq.py                          # Data quality & quarantine unit tests
|   |-- test_merge.py                       # Idempotent Delta MERGE unit tests
|   +-- test_scd2.py                        # SCD Type 2 unit tests
|-- CONTRIBUTING.md                         # Contribution guidelines
|-- LICENSE                                 # MIT License
|-- README.md                               # Project documentation
|-- requirements.txt                        # Python, PySpark, Delta, Pytest, Chispa & Ruff dependencies (pinned)
|-- ruff.toml                               # Ruff lint/format configuration
+-- SECURITY.md                             # Security policy
```

---

## How to Reproduce, Test & Deploy

### Prerequisites
* A Microsoft Fabric-enabled workspace (Fabric Capacity or Trial).
* Workspace Git Integration connected to your GitHub repository.
* Sample `AdventureWorksLT` data loaded in `AdventureWorksSource` SQL Database.
* *(Optional for local testing)* Python 3.10+ and Java 17 (Temurin/OpenJDK) for PySpark unit tests.

### 1. Run Unit Tests Locally
```bash
git clone https://github.com/kamilsoszka/06_fabric-commerce-project.git
cd 06_fabric-commerce-project
pip install -r requirements.txt
pytest tests/ -v
ruff check src/ tests/
ruff format --check src/ tests/
```

### 2. Deploy & Run in Microsoft Fabric
1. **Connect Repository:**
   * Link your Fabric Workspace to this repository (`main` branch, root `/`) under **Workspace Settings > Git integration**.
   * Pull all artifacts into the workspace.
2. **Execute E2E Pipeline:**
   * Open `RunCommerceELT` Data Pipeline and click **Run** (or rely on the daily `06:00 CET` schedule).
   * The pipeline executes `Ingest_AdventureWorks` -> `Transform_Lakehouse` -> `Refresh_SemanticModel`.
3. **Verify Lakehouse & Semantic Model:**
   * Inspect `CommerceLakehouse` tables across `bronze`, `silver`, `gold`, and `meta` (`dq_results`, `watermarks`).
   * Confirm `CommerceSemanticModel` operates in **Direct Lake** mode and open `CommerceSalesReport`.
4. **Publish Organizational App:**
   * Open `Commerce Analytics App` and publish updates for end-user consumption.

---

## Validation Results

### Development
Validated functional behavior on the AdventureWorksLT sample scale (542 order lines / 32 orders):

* **Ingestion:** 5 Bronze Delta tables loaded from `AdventureWorksSource`.
* **Silver:** 542 conformed sales rows with `row_hash` change detection.
* **Gold:** 32 orders, 542 order lines, 2,087 units, **$708,690.07** gross revenue.
* **SCD2:** `gold.dim_product` implements `attribute_hash`, `product_sk`, `effective_from`, `effective_to`, and `is_current`; post-write invariants (`scd2_single_active_row`, `unique_surrogate_key`) are enforced.
* **DQ:** every run writes outcomes to `meta.dq_results`; invalid rows are diverted to `silver.sales_quarantine`; `max_quarantine_pct = 5.0%` acts as a circuit breaker.
* **Referential integrity:** `fk_customer`, `fk_product_sk`, `fk_order_date`, `fk_due_date`, `fk_ship_date` are checked with `left_anti`; silver-to-gold reconciliation checks row count, quantity sum, and sales sum.
* **CI:** `pytest` + `chispa` unit tests and `ruff` lint/format checks run on every push and pull request to `main`; branch protection requires green CI before merge.

### Test environment
No separate Fabric Test workspace or Deployment Pipeline is currently configured. This is documented in **Known Limitations** and is the largest remaining ALM gap.

---

## Known Limitations

Ordered by operational weight (highest impact first).

- **No Deployment Pipeline (Dev -> Test):** the repository uses Git integration only. There is no Fabric Deployment Pipeline promoting definitions from Development to a Test workspace, and therefore no verified environment isolation (data, permissions, capacity) between Development and Test. This is the largest ALM gap relative to enterprise-grade expectations.
- **Delete propagation not implemented:** `silver.sales` and `gold.fact_sales` use Delta `MERGE` with `whenMatchedUpdate` + `whenNotMatchedInsertAll` only - there is no `whenNotMatchedBySourceDelete`. If a source row is physically deleted in `AdventureWorksSource`, the corresponding silver and gold rows remain indefinitely. The current pipeline handles inserts and updates only.
- **Quarantine append is not idempotent:** `silver.sales_quarantine` is written in `append` mode. Retrying a failed run with the same `run_id`, or reprocessing the same bad rows, appends duplicates. Quarantine must be deduplicated by `(sales_order_detail_id, run_id)` at read time or converted to `MERGE`.
- **`gold.dim_date` rebuilt with `overwrite` on every run:** if the silver sales date range ever shrinks (retention, deletes), historical dates are removed from `gold.dim_date` and foreign keys (`fk_order_date`, `fk_due_date`, `fk_ship_date`) will fail for orphaned fact rows. A `MERGE` on `date_key` would be safer.
- **`OPTIMIZE` + `VACUUM` run unconditionally:** the maintenance block executes 5x `OPTIMIZE ... ZORDER BY` and 5x `VACUUM` on every pipeline run, including no-op incremental runs (`candidate_count == 0`). This rewrites layout unnecessarily and should be gated on `merged_silver_count > 0 or scd2_changes > 0`, or moved to a separate nightly maintenance notebook.
- **Direct Lake guardrails not monitored:** `gold.fact_sales` is partitioned by `order_year_month`, so Parquet file count grows with partition count. Direct Lake on OneLake fails at query time if guardrails are exceeded (row groups per table, files per table, row group size) - there is no silent fallback to DirectQuery. Guardrail headroom is not monitored or alerted.
- **SCD2 production logic is not yet covered by unit tests:** `tests/test_scd2.py` exercises `src.transformations.upsert_scd2_dim_product`, but `TransformAdventureWorks.Notebook` still contains an inline SCD2 implementation for `gold.dim_product` that does not call that function. Until the notebook is refactored, the green CI badge does not prove the production SCD2 path. The same caveat applies to DQ and MERGE test coverage.
- **No load testing:** DQ thresholds (`max_quarantine_pct = 5.0`), SCD2 edge cases (late-arriving data, null `ModifiedDate`, source deletes), and incremental watermark behavior have been validated on the AdventureWorksLT sample scale (542 order lines) only. Behavior at production scale is unverified.

---

## Restore Considerations

Git restores supported database, Lakehouse, notebook, pipeline, semantic-model, report, and app definitions, but does not restore or recreate all environment state.

Not restored by Git alone:

- Lakehouse table data (Bronze, Silver, Gold, `meta`) and Delta transaction history
- Copy Job run history and pipeline run history
- Microsoft Entra identities, service principals, and managed identities
- workspace roles and item permissions
- secrets, credentials, and connection strings
- Fabric capacity assignment and regional configuration
- environment-specific API access assignments
- semantic model refresh history and Direct Lake cache state
- Organizational App audience assignments

---

## Operational Guidance

- Run `RunCommerceELT` daily or on demand; the schedule is `06:00 CET`.
- Inspect `meta.dq_results` after every run; treat `status = FAILED` or `quarantined_rows > 0` as an operational signal.
- Do not grant direct write access to Lakehouse tables outside the pipeline identity.
- Refresh semantic-model metadata after supported schema changes.
- Monitor Direct Lake guardrail headroom before validating analytical freshness.
- Validate identities, permissions, and environment-specific configuration after deployment or restore.
- Use `run_mode = "full"` only for controlled rebuilds; incremental mode relies on `meta.watermarks`.
- Do not run `VACUUM` manually without confirming retention requirements.

---

## Data Source & Attribution

This project uses data structures and schemas from the canonical **Microsoft AdventureWorksLT** sample database, engineered for modern lakehouse analytics on Microsoft Fabric.

## AI-Assisted Development Disclosure

Developed with AI assistance (Microsoft Copilot); architecture decisions, testing, and final acceptance by the author.

## License

This project is open-source and distributed under the [MIT License](LICENSE).
