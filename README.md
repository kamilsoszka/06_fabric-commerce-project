# Microsoft Fabric Commerce Analytics - Enterprise Direct Lake Solution

[![CI - Tests & Lint](https://github.com/kamilsoszka/06_fabric-commerce-project/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/06_fabric-commerce-project/actions/workflows/ci.yml)
[![Microsoft Fabric](https://img.shields.io/badge/Microsoft_Fabric-Direct_Lake-0078D4?logo=microsoftazure&logoColor=white)](https://fabric.microsoft.com/)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-PySpark_Delta-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Power BI](https://img.shields.io/badge/Power_BI-PBIR_&_TMDL-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![Delta Lake](https://img.shields.io/badge/Delta_Lake-ACID_&_Time_Travel-003366?logo=delta)](https://delta.io/)
[![Tests](https://img.shields.io/badge/Tests-Pytest_%26_Chispa-0A9EDC?logo=pytest&logoColor=white)](tests/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

An end-to-end, enterprise-grade commerce analytics platform engineered on Microsoft Fabric. The solution ingests operational transactional data from a Fabric SQL Database, orchestrates an idempotent Medallion Lakehouse Architecture with watermark tracking, automated data quality gates, conditional quarantine, and SCD Type 2 history, exposes a pure Direct Lake semantic model (`directLakeOnly`) over OneLake Delta tables, automates a 5-page dark-themed PBIR (Power BI Enhanced Report Format) application via Fabric REST APIs, and enforces transformation correctness with automated PySpark unit tests in GitHub Actions CI.

## TL;DR

- **Problem:** operational commerce data (`AdventureWorksLT`) needs an idempotent, watermark-driven pipeline into a lakehouse that exposes a governed semantic model and executive BI layer - without silent DirectQuery fallback and without untested transformations reaching production.
- **Solution:** Fabric SQL Database source -> Copy Job -> schema-enabled Lakehouse (`bronze` / `silver` / `gold` / `meta`) -> PySpark notebook with watermarks, DQ gates, 5% quarantine circuit breaker, and SCD Type 2 on `dim_product` -> TMDL semantic model pinned to `directLakeOnly` -> programmatic 5-page PBIR report (`nb_deploy_commerce_sales_report`) -> GitHub Actions CI (`pytest` + `chispa` + `ruff`), with branch protection on `main` requiring green CI before merge.
- **Result:** 542 order lines / 32 orders / $708,690.07 net revenue (-$13,455.62 / -1.90% gross margin, 100.00% on-time delivery) modeled end-to-end; **35 explicit DAX measures** across 6 display folders; 5 foreign-key integrity checks per run; silver-to-gold reconciliation enforced by value (count, quantity, sales).
- **What is unique:** DQ outcomes persisted per run in `meta.dq_results`; quarantine has a configurable 5% circuit breaker; SCD Type 2 with deterministic `attribute_hash` and temporal SK lookup; strict `directLakeOnly` with no fallback; programmatic PBIR + custom theme (`CommerceExecutiveDark_v1.json`) deployed via Fabric REST API; CI gates run before merge.

![Commerce Executive Analytics — 01 Overview](docs/images/report-01-overview.png)
*`CommerceSalesReport` (`01 | Overview`) — 5-page PBIR application deployed via Fabric REST API over the pure Direct Lake model. Pages `02`–`05` are showcased under **Key Engineering Highlights -> 4. Programmatic 5-Page PBIR Report** below.*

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
        SM --- Meas["Dedicated _Measures Table<br/>35 explicit DAX measures (6 folders)"]
        SM --- Roles["Role-Playing Dates & Governance<br/>Order / Due / Ship + RLS / Calc Group"]
    end

    subgraph Consumption["4. Presentation & BI (PBIR)"]
        SM --> Rep["CommerceSalesReport<br/>5-Page PBIR + Dark Theme"]
        Des["nb_deploy_commerce_sales_report<br/>Fabric REST API Automation"] -.->|"create / updateDefinition"| Rep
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
    class SM,Meas,Roles,Rep,App bi;
    class Git,CI governance;
```

![Microsoft Fabric Workspace Overview](docs/images/03-fabric-workspace-overview.png)

---

## Executive Summary & Business Insights

The analytical model evaluates commercial, margin, discount, and fulfillment performance across the AdventureWorksLT retail ecosystem (`gold.fact_sales` & `gold.dim_product`, current order window `2025-06-01`, shipped `2025-06-08/09`, due `2025-06-13`):

* **Net Revenue & Discounts:** **$708,690.07** net sales revenue across **32 unique orders** (**542 order lines**, **2,087 units sold**, **$22.15K AOV**), after **$5.31K** in line discounts (**0.74% effective discount rate** on ~$714.00K gross sales before discount).
* **Profitability & Cost Pressure:** Standard product cost totals **$722,145.69**, resulting in an aggregate **Gross Margin of -$13,455.62 (-1.90%)**. High-volume bike categories (*Touring Bikes*, *Road Bikes*) drive net revenue yet operate at negative standard-cost margins, partially offset by profitable lines such as *Mountain Frames* (+$5K), *Mountain Bikes* (+$3K), and high-margin accessories (*Gloves*, *Hydration Packs*, *Bike Racks* at **35.7%–37.7% GM%**).
* **Fulfillment & SLA:** **100.00% On-Time Delivery** across all 32 shipped orders (**0 late shipments**; 0 unshipped lines).
* **Product & Customer Concentration:** **295 cataloged products** across **37 categories** (**142 active products sold**) and **847 cataloged customers** (**32 active B2B ordering accounts**). Top 3 categories (*Touring Bikes*, *Road Bikes*, *Mountain Bikes*) generate **81.1% of net revenue ($574,611.56)**.

---

## Key Engineering Highlights

### 1. Operational Source & Ingestion (`AdventureWorksSource` -> `LoadAdventureWorks.CopyJob`)
* **Fabric SQL Database Source:** Schema-managed operational database (`SalesLT.*` tables, views, sequences, and `dbo` logging utilities) synced directly via Git integration.
* **Decoupled Copy Job:** `LoadAdventureWorks.CopyJob` isolates source extraction from PySpark transformations and lands raw data into 5 Bronze Delta tables (`bronze.customer`, `bronze.product`, `bronze.product_category`, `bronze.sales_order_header`, `bronze.sales_order_detail`). The Copy Job performs a full load of the five source tables on each scheduled run; incremental processing is handled at the transform stage by `meta.watermarks`.

### 2. Schema-Enabled Medallion Lakehouse & PySpark Pipeline (`TransformAdventureWorks.Notebook`)
`CommerceLakehouse` uses **Lakehouse Schemas** (`bronze`, `silver`, `gold`, `meta`) to enforce strict separation across pipeline stages:

* **Watermark-Driven Incremental Processing (`meta.watermarks`):**
  * Tracks per-table `watermark_ts`, `updated_at`, and `run_id` across all 5 Bronze sources.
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

* **Strict Direct Lake Mode:** Configured with `directLakeBehavior: directLakeOnly` and `discourageImplicitMeasures` in TMDL (`definition/model.tmdl`), ensuring queries read directly from OneLake Delta Parquet files with no silent DirectQuery fallback.
* **Star Schema Topology:** 5 many-to-one (`m:1`) relationships connecting `fact_sales` to `dim_customer`, `dim_product` (via `product_sk`), and `dim_date` (active `OrderDate_Sales` on `order_date_key`; inactive `DueDate_Sales` and `ShipDate_Sales` activated via `USERELATIONSHIP`). `dim_date` is marked as a Date Table (`dataCategory: Time`, `isKey` on `full_date`, with `sortByColumn` on `quarter_name`, `month_name`, and `day_of_week_name`).
* **Enterprise Measure Governance (`_Measures` — 35 Explicit DAX Measures across 6 Folders):**
  * `Revenue` (6): `Total Revenue`, `Revenue YTD`, `Revenue PY`, `Revenue YoY`, `Revenue YoY %`, `Revenue Running Total`.
  * `Orders_and_Volume` (7): `Total Quantity`, `Total Orders`, `Total Order Lines`, `Average Order Value`, `Orders PY`, `Orders YoY %`, `Avg Lines per Order`.
  * `Pricing_and_Discounts` (5): `Gross Sales Before Discount`, `Average Discount %`, `Average Unit Price`, `Total Discount Amount`, `Discount Rate %`.
  * `Cost_and_Margin` (4): `Total Cost`, `Gross Margin`, `Gross Margin %`, plus `Margin Color` (conditional hex driver `#34D399` / `#FB7185` aligned with the report theme).
  * `Date_Intelligence` (8): `Due Date Revenue`, `Shipped Date Revenue`, `Shipped Orders`, `On-Time Shipments`, `Late Shipments`, `On-Time Delivery %`, `Late Shipment Rate %`, `Unshipped Lines` (`Late Shipments` and `Unshipped Lines` distinguish true `0` from `BLANK()` when shipments/lines exist in filter scope).
  * `Customers_and_Products` (5): `Active Customers`, `Active Products`, `Revenue per Customer`, `Product Rank`, `Customer Rank` (guarded with `ISINSCOPE` so table total rows suppress spurious `1` ranks).
* **Calculation Groups & Row-Level Security (RLS):** `Time Intelligence` calculation group and TMDL RLS roles (`Category - Accessories`, `Category - Components`).

### 4. Programmatic 5-Page PBIR Report & Organizational App (`nb_deploy_commerce_sales_report` -> `CommerceSalesReport`)
* **100% Code-Driven PBIR Deployment:** `nb_deploy_commerce_sales_report.Notebook` constructs the full PBIR structure (`definition.pbir`, `report.json`, `pages.json`, `page.json`, `visual.json`) and deploys/updates `CommerceSalesReport` idempotently via `FabricRestClient` (`POST /reports` / `updateDefinition`) using deterministic SHA-1 visual IDs.
* **Custom Executive Dark Theme (`CommerceExecutiveDark_v1.json`):** Layered over base theme `CY25SU12` with `#0B1120` canvas, `#131C31` containers, `#38BDF8` accent, stateful `pageNavigator` styling (`$id` selectors for `default`, `hover`, `pressed`, `selected`), and `dataViewWildcard` (`matchingOption: 1`) dynamic bar coloring driven by `_Measures[Margin Color]`.
* **5 Analytical Pages (1280x720 Grid, Synced Dropdown Slicers):**
  1. `01 | Overview` — Executive KPIs (`Total Revenue`, `Gross Margin`, `Gross Margin %`, `Total Orders`, `AOV`), Daily Revenue vs Running Total, Revenue by Category, Top Companies, Product Color mix.
  2. `02 | Time & Trends` — `Revenue YTD`, volume KPIs, Cumulative Revenue area chart, Weekday cadence, expandable Monthly & Daily Performance Matrix, Weekday vs Weekend split.
  3. `03 | Products & Margin` — Profitability KPIs, Category Gross Margin ($) & (%) with Emerald/Rose conditional coloring (`#34D399` / `#FB7185`), full SCD2 Product Ranking table.
  4. `04 | Customers & Discounts` — Customer & Discount KPIs, Gross Sales vs Net Revenue, Discount leakage by Company, Customer Value & Profitability table.
  5. `05 | Delivery & Logistics` — `Shipped Date Revenue`, `Due Date Revenue`, `On-Time Delivery %`, `Late Shipments`, role-playing Order/Due/Ship date comparison, Shipped Orders & OTD% breakdowns, Fulfillment SLA table.
* **Organizational App (`Commerce Analytics App.OrgApp`):** Packaged Fabric OrgApp with dedicated audience configuration (`Commerce Analytics App.OrgAppAudience`).

#### Report Gallery

*(Page `01 | Overview` is previewed under [TL;DR](#tldr).)*

**`02 | Time & Trends`** — `Revenue YTD` (`$708.69K`), `Revenue Running Total`, weekday demand cadence, expandable `Monthly & Daily Performance Matrix`, and weekend revenue split.

![Report page 02 — Time and Order Cadence Analytics](docs/images/report-02-time-yoy.png)

**`03 | Products & Margin`** — Category `Gross Margin ($)` and `Gross Margin %` driven by `_Measures[Margin Color]` (`#34D399` / `#FB7185`), plus SCD Type 2 `Product Rank` table with `ISINSCOPE` total-row suppression.

![Report page 03 — Product Portfolio and Profitability](docs/images/report-03-products-margin.png)

**`04 | Customers & Discounts`** — B2B account value (`Active Customers`, `Revenue per Customer`), gross-to-net discount leakage (`$5.31K` / `0.74%`), and `Customer Rank` profitability table.

![Report page 04 — Customers and Discount Governance](docs/images/report-04-customers-stores.png)

**`05 | Delivery & Logistics`** — Role-playing `OrderDate` vs `DueDate` vs `ShipDate` revenue (`USERELATIONSHIP`), `100.00%` On-Time Delivery SLA, and explicit `0` `Late Shipments` hygiene.

![Report page 05 — Delivery and Fulfillment SLA](docs/images/report-05-delivery-logistics.png)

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

**Current state:** only the SCD2 function is extracted into `src/transformations.py` and exercised by unit tests. The DQ and MERGE tests exercise standalone implementations, and `nb_deploy_commerce_sales_report.Notebook` (PBIR REST generator) is validated against the live Fabric REST API rather than `pytest`. Refactoring the transformation notebook to import and call the tested functions is tracked as the next engineering priority and is listed in Known Limitations.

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
| **Programmatic PBIR + Custom Theme JSON** | Monolithic PBIX / Manual Desktop edits | Enables Git diffing, modular page/visual JSON files, deterministic visual IDs, and repeatable REST API deployment via `nb_deploy_commerce_sales_report`. PBIR is GA and the default report format as of January 2026. |
| **Dedicated `_Measures` Table (35 Measures)** | Measures spread across fact tables | Centralizes business logic across 6 folders, isolates theme-coupling (`Margin Color`), and enforces `ISINSCOPE`/`COALESCE` display hygiene in one governed layer. |
| **Conditional Quarantine + 5% Threshold** | Hard fail on first bad row | Isolates individual anomalies into `silver.sales_quarantine` while halting execution if failure rate exceeds `max_quarantine_pct` (5%). |
| **Extracted `src/` + `pytest` CI** | Manual notebook testing only | Verifies SCD2, MERGE, and DQ rules in GitHub Actions before code hits `main`. Current honest scope: SCD2 is extracted and tested; DQ and MERGE tests exercise standalone implementations while the notebook still contains inline logic. |

---

## Repository Structure

```text
06_fabric-commerce-project/
|-- .github/
|   +-- workflows/
|       +-- ci.yml                                       # GitHub Actions CI (Python 3.10, Java 17, pytest, ruff)
|-- AdventureWorksSource.SQLDatabase/                    # Fabric SQL Database schema (SalesLT & dbo objects)
|-- Commerce Analytics App.OrgApp/                       # Packaged Organizational App & Audience definitions
|-- CommerceLakehouse.Lakehouse/                         # Lakehouse metadata, ALM settings & shortcuts
|-- CommerceSalesReport_Designer.Notebook/               # Earlier PBIR designer notebook (superseded by nb_deploy_commerce_sales_report)
|-- LoadAdventureWorks.CopyJob/                          # Ingestion Copy Job definition (full load of 5 source tables)
|-- RunCommerceELT.DataPipeline/                         # Master E2E orchestration DAG & daily 06:00 CET schedule
|-- TransformAdventureWorks.Notebook/                    # Production PySpark ELT notebook (Medallion, DQ, SCD2)
|-- b47d3a11-f453-bf49-4b1a-c70c99e21737.SemanticModel/  # Direct Lake CommerceSemanticModel (TMDL, 35 measures, RLS, Calc Group)
|-- cc469926-b57e-b14e-4767-3409dac2b0e8.Report/         # PBIR CommerceSalesReport (5 pages, CommerceExecutiveDark_v1 theme)
|-- docs/
|   +-- images/                                          # Workspace, Semantic Model & PBIR Report screenshots
|-- nb_deploy_commerce_sales_report.Notebook/            # Production Python notebook deploying 5-page PBIR via Fabric REST API
|-- src/
|   |-- __init__.py
|   +-- transformations.py                               # Modular PySpark SCD2 logic tested in CI
|-- tests/
|   |-- __init__.py
|   |-- conftest.py                                      # Spark + Delta Lake test fixtures
|   |-- test_dq.py                                       # Data quality & quarantine unit tests
|   |-- test_merge.py                                    # Idempotent Delta MERGE unit tests
|   +-- test_scd2.py                                     # SCD Type 2 unit tests
|-- CONTRIBUTING.md                                      # Contribution guidelines
|-- LICENSE                                              # MIT License
|-- README.md                                            # Project documentation
|-- requirements.txt                                     # Python, PySpark, Delta, Pytest, Chispa & Ruff dependencies (pinned)
|-- ruff.toml                                            # Ruff lint/format configuration
+-- SECURITY.md                                          # Security policy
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
3. **Deploy / Refresh PBIR Report (if regenerating layout/theme):**
   * Run `nb_deploy_commerce_sales_report.Notebook` in Fabric to apply `CommerceExecutiveDark_v1.json` and the 5-page PBIR definition to `CommerceSalesReport`.
4. **Verify Lakehouse & Semantic Model:**
   * Inspect `CommerceLakehouse` tables across `bronze`, `silver`, `gold`, and `meta` (`dq_results`, `watermarks`).
   * Confirm `CommerceSemanticModel` operates in **Direct Lake** mode and open `CommerceSalesReport`.
5. **Publish Organizational App:**
   * Open `Commerce Analytics App` and publish updates for end-user consumption.

---

## Validation Results

### Development
Validated functional behavior on the AdventureWorksLT sample scale (542 order lines / 32 orders):

* **Ingestion:** 5 Bronze Delta tables loaded from `AdventureWorksSource`.
* **Silver:** 542 conformed sales rows with `row_hash` change detection.
* **Gold:** 32 orders, 542 order lines, 2,087 units, **$708,690.07** net revenue, **$722,145.69** standard cost, **-$13,455.62 (-1.90%)** gross margin, **100.00%** on-time delivery (**0** late shipments).
* **SCD2:** `gold.dim_product` implements `attribute_hash`, `product_sk`, `effective_from`, `effective_to`, and `is_current`; post-write invariants (`scd2_single_active_row`, `unique_surrogate_key`) are enforced.
* **DQ:** every run writes outcomes to `meta.dq_results`; invalid rows are diverted to `silver.sales_quarantine`; `max_quarantine_pct = 5.0%` acts as a circuit breaker.
* **Referential integrity:** `fk_customer`, `fk_product_sk`, `fk_order_date`, `fk_due_date`, `fk_ship_date` are checked with `left_anti`; silver-to-gold reconciliation checks row count, quantity sum, and sales sum.
* **PBIR Report:** All 5 pages verified visually in Fabric (`pageNavigator` dark theme states, `Late Shipments = 0`, `ISINSCOPE` rank suppression in totals, `Margin Color` per-category Emerald/Rose conditional bars).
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
- **PBIR deployment & legacy item hygiene:** `nb_deploy_commerce_sales_report.Notebook` is run interactively rather than wired into `RunCommerceELT` or an automated CD workflow; `CommerceSalesReport_Designer.Notebook` remains in the repository as an earlier iteration awaiting cleanup; and the semantic model/report synced to Git under GUID folder names (`b47d3a11-...SemanticModel`, `cc469926-...Report`) following REST-based ownership/provisioning.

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
- Re-run `nb_deploy_commerce_sales_report.Notebook` only when updating report layout, bindings, or `CommerceExecutiveDark_v1.json`.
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
