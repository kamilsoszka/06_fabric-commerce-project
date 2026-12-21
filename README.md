# Microsoft Fabric Contoso Sales Analytics

[![CI - Build](https://github.com/kamilsoszka/07_Contoso-Clean-Analytics/actions/workflows/ci.yml/badge.svg)](https://github.com/kamilsoszka/07_Contoso-Clean-Analytics/actions/workflows/ci.yml)
[![Microsoft Fabric](https://img.shields.io/badge/Microsoft_Fabric-Direct_Lake-0078D4?logo=microsoftazure&logoColor=white)](https://fabric.microsoft.com/)
[![Apache Spark](https://img.shields.io/badge/Apache_Spark-PySpark_Delta-E25A1C?logo=apachespark&logoColor=white)](https://spark.apache.org/)
[![Power BI](https://img.shields.io/badge/Power_BI-PBIR_&_TMDL-F2C811?logo=powerbi&logoColor=black)](https://powerbi.microsoft.com/)
[![Tests](https://img.shields.io/badge/Tests-Pytest_%26_Chispa-0A9EDC?logo=pytest&logoColor=white)](tests/)
[![Code Style: Ruff](https://img.shields.io/badge/Lint-Ruff-D7FF64?logo=ruff&logoColor=black)](https://docs.astral.sh/ruff/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)

---

## TL;DR

An end-to-end, production-style sales analytics and data-quality solution on **Microsoft Fabric**: Colab-based source profiling, governed OneDrive ingestion (Dataflow Gen2 + Data Pipeline), a Delta **Lakehouse**, a pure **Direct Lake** semantic model defined in **TMDL**, 20 governed **DAX** measures, a 5-page **PBIR** Power BI report (`Contoso Executive Analytics`) generated programmatically as code via the **Fabric REST API**, and Excel PivotTables reusing the same semantic model.

All 6 curated tables (**2,561,140 rows**) are reconciled across **four independent engines**: Colab, SQL, DAX and PySpark.

**Engineering governance:** `main` is protected by GitHub branch rules requiring Pull Requests and a passing `build` check (Ruff lint + format check, PySpark unit tests), with pinned dependencies for deterministic CI runs.

![Contoso Executive Analytics — 01 Overview](docs/images/report-01-overview.png)
*`Contoso Executive Analytics` (`01 | Overview`, 2025 default filter scope) — PBIR report generated via the Fabric REST API over the Direct Lake model. Pages `02`–`05` are shown in [Power BI Reporting](#power-bi-reporting-contoso-executive-analytics).*

---

## Project Overview

Source CSV files are profiled and geographically cleansed in Google Colab, governed in OneDrive, ingested and orchestrated into a Fabric Lakehouse, validated across four analytical engines, modeled as a Direct Lake star schema in TMDL, and consumed simultaneously by Power BI (PBIR) and Excel.

Core engineering focus areas:

* Reproducible source profiling and geographic coordinate correction in Python/pandas.
* Governed OneDrive-to-Fabric ingestion via Dataflow Gen2 and Data Pipeline orchestration.
* Delta storage in `ContosoCleanLakehouse` (`dbo.*` schema) with SQL analytics endpoint and PySpark verification.
* Pure Direct Lake semantic modeling (TMDL) with centralized `_Measures` governance and role-playing date relationships (`OrderDate` vs `DeliveryDate`).
* **Report-as-Code (PBIR):** programmatic generation and idempotent deployment of a 5-page Power BI report and custom dark theme via the Fabric REST API (`Contoso_Report_Generator`).
* Cross-engine data-quality reconciliation (Colab, SQL, DAX, PySpark).
* Automated PySpark unit testing (`pytest` + `chispa`) gated by GitHub Actions CI.
* Full Fabric workspace version control via Git integration.

---

## Key Engineering Decisions

### Why Direct Lake

* **One copy of the data.** The semantic model reads Delta tables in OneLake directly. There is no second, imported copy to drift out of sync with the Lakehouse.
* **Refresh is a metadata operation.** The pipeline's `PBISemanticModelRefresh` step re-frames the model over the latest Delta version instead of re-importing millions of rows.
* **Import-class query performance without the import tax.** The 2.3M-row `sales` fact table is served from the VertiPaq engine without a scheduled full reload.
* **One governed model, many consumers.** Power BI and Excel PivotTables query the same `_Measures` layer, so KPI definitions live in exactly one place.
* **Trade-off accepted:** the model depends on well-formed Delta tables in the Lakehouse. That is why data quality is enforced upstream (Colab profiling) and verified downstream (cross-engine validation) rather than patched in DAX.

### Why Report-as-Code (PBIR + Fabric REST API)

* **Modular, diffable Git artifacts.** Storing the report in **PBIR** decomposes pages, visuals, slicers, filters and the custom theme into readable JSON files instead of an opaque binary `.pbix`.
* **Deterministic, idempotent updates.** `Contoso_Report_Generator` hashes page and visual keys into deterministic 20-character SHA-1 identifiers and publishes via `POST /v1/workspaces/{ws_id}/reports` or `updateDefinition`, keeping Git diffs clean across re-runs.
* **Enforced visual consistency.** Canvas grid (`1280x720`), synchronized slicers, typography, and the custom `ContosoExecutiveDark_v5.json` theme are defined once in Python rather than adjusted manually per visual.

### Why Dependencies Are Pinned

* **Reproducibility.** Local development and CI resolve the same versions (for example PySpark `3.5.1` and Delta-Spark `3.2.0`), so a green build means the same thing everywhere.
* **PySpark and Delta-Spark are tightly coupled.** An unpinned minor bump can break Delta compatibility with no change in this repository. Pinning turns a surprise failure into a deliberate, reviewable upgrade PR.
* **Failures are attributable.** If CI goes red, the cause is a change in the diff, not upstream drift.

### Why Branch Protection Is Enforced

* **`main` is the source of truth** for the Fabric workspace Git integration. An unreviewed or failing commit there risks breaking the synced workspace.
* **A PR plus a passing `build` check is required to merge.** Tests and linting act as a real quality gate rather than an optional signal.
* **Operational discipline:** changes authored in the Fabric workspace should be committed to a feature branch and merged via PR once `build` passes (direct pushes to `main` are blocked whenever branch protection is active).

---

## CI/CD Pipeline

Workflow: `.github/workflows/ci.yml`, single job named `build`.

### Triggers and Concurrency

* Runs on **`push`** and **`pull_request`** targeting `main`.
* **Concurrency control** cancels in-progress runs for the same ref when a newer commit arrives, so no compute is wasted on superseded commits and the latest result is always the one that counts.

### Environment

* `ubuntu-latest`, Python **3.10**, Eclipse Temurin Java **17**.
* Dependencies installed from the pinned `requirements.txt`.

### Quality Gates (all must pass)

1. **Ruff lint:** enforces code-quality rules and PEP 8 conventions on `src/` and `tests/`.
2. **Ruff format check:** formatting is verified, not auto-fixed in CI.
3. **Pytest unit tests:** PySpark tests using a shared local `SparkSession` fixture and `chispa` for DataFrame assertions.

Fabric notebook artifacts (`Contoso_Cross_Engine_Validation.Notebook/`, `Contoso_Report_Generator.Notebook/`) reside outside `src/` and `tests/` as Fabric-managed items and are not linted or tested as Python packages.

### PR Gates

| Rule | Setting |
|---|---|
| Direct pushes to `main` | Blocked (Pull Request required) |
| Required status check | `build` must pass |
| Status check scope | Ruff lint + format check + `pytest` on `src/` and `tests/` |

### Test Suite

| File | Purpose |
|---|---|
| `tests/conftest.py` | Shared local `SparkSession` fixture |
| `tests/test_validations.py` | `test_validate_table_success`, `test_validate_table_duplicates`: row-count, null-key and duplicate primary-key detection for `validate_table` in `src/validations.py` |

### Run the Same Checks Locally

```bash
git clone https://github.com/kamilsoszka/07_Contoso-Clean-Analytics.git
cd 07_Contoso-Clean-Analytics
pip install -r requirements.txt
ruff check src tests
ruff format --check src tests
pytest tests/ -v
```

---

## Architecture

```mermaid
flowchart TD
    subgraph SourcePrep["1. Source Profiling & Data Quality"]
        CSV[("8 Contoso CSV Files<br/>5,890,897 rows")]
        Colab["Google Colab (Python / pandas)<br/>Schema, nulls, duplicates,<br/>geographic coordinate fixes"]
        OD["OneDrive<br/>Governed Curated CSVs"]
        CSV --> Colab --> OD
    end

    subgraph FabricIngest["2. Orchestration & Ingestion (Microsoft Fabric)"]
        Pipe["Refresh_Contoso_From_OneDrive<br/>Data Pipeline"]
        DF["Load_Contoso_From_OneDrive<br/>Dataflow Gen2"]
        Pipe -->|"1. RefreshDataflow"| DF
        OD --> DF
    end

    subgraph StorageValidation["3. Storage & Cross-Engine Validation"]
        LH[("ContosoCleanLakehouse<br/>6 Delta Tables (dbo.*)<br/>2,561,140 rows")]
        SQL["SQL Analytics Endpoint<br/>Relational Key & Row Audit"]
        NB["Contoso_Cross_Engine_Validation<br/>PySpark Notebook"]
        DF --> LH
        LH --> SQL
        LH --> NB
    end

    subgraph SemanticConsumption["4. Direct Lake Model, Report-as-Code & BI"]
        SM["Contoso Clean Sales Model<br/>Direct Lake (TMDL)<br/>20 Analytical DAX Measures"]
        RGEN["Contoso_Report_Generator<br/>Python + Fabric REST API"]
        PBI["Contoso Executive Analytics<br/>5-Page Power BI Report (PBIR)"]
        XLS["Excel PivotTables<br/>Governed Measure Reuse"]
        Pipe -->|"2. PBISemanticModelRefresh"| SM
        LH -->|"DirectLake on OneLake"| SM
        RGEN -->|"POST /reports & updateDefinition"| PBI
        SM --> PBI
        SM --> XLS
    end

    subgraph CICD["5. Source Control & CI/CD"]
        PR["Pull Request -> main<br/>(branch protection)"]
        CI["GitHub Actions: build<br/>Ruff + pytest/chispa"]
        Git["Fabric Git Integration<br/>Workspace <-> GitHub main"]
        PR --> CI -->|"required check passes"| Git
    end

    classDef storage fill:#0b2545,stroke:#134074,stroke-width:2px,color:#eef4f8;
    classDef compute fill:#134074,stroke:#8da9c4,stroke-width:2px,color:#ffffff;
    classDef bi fill:#003554,stroke:#0582ca,stroke-width:2px,color:#ffffff;
    classDef governance fill:#2d3142,stroke:#ef8354,stroke-width:2px,color:#ffffff;

    class CSV,OD,LH storage;
    class Colab,Pipe,DF,SQL,NB,RGEN compute;
    class SM,PBI,XLS bi;
    class PR,Git,CI governance;
```

---

## Microsoft Fabric Workspace Artifacts

The workspace (`07_Contoso-Clean-Analytics`) contains the following Git-tracked artifacts:

| Artifact | Type | Purpose |
|---|---|---|
| `Refresh_Contoso_From_OneDrive` | Data Pipeline | Orchestrates end-to-end refresh: Dataflow ingestion followed by Semantic Model refresh |
| `Load_Contoso_From_OneDrive` | Dataflow Gen2 | Ingests curated CSV files from OneDrive into Lakehouse Delta tables |
| `ContosoCleanLakehouse` | Lakehouse | Stores the 6 curated Delta tables under `dbo.*` |
| `ContosoCleanLakehouse` (SQL Endpoint) | SQL Analytics Endpoint | Relational SQL verification and exploration |
| `Contoso_Cross_Engine_Validation` | Notebook (PySpark) | Independent Spark-based table, row-count, null and key-uniqueness audit |
| `Contoso_Report_Generator` | Notebook (Python / REST API) | Programmatically generates and updates the 5-page PBIR report and custom dark theme |
| `Contoso Clean Sales Model` | Semantic Model (TMDL) | Direct Lake star schema with `_Measures` and role-playing date relationships |
| `Contoso Executive Analytics` | Power BI Report (PBIR) | 5-page executive analytics report built over governed model measures |

*(Fabric automatically manages internal `StagingLakehouseForDataflows_*` and `StagingWarehouseForDataflows_*` artifacts for Dataflow Gen2 execution; these are excluded from Git version control.)*

---

## Source Data & Data Preparation (Google Colab)

The source layer contains **8 CSV files** totaling **5,890,897 rows**: `currencyexchange.csv`, `customer.csv`, `date.csv`, `orderrows.csv`, `orders.csv`, `product.csv`, `sales.csv`, `store.csv`.

Six curated analytical tables are loaded into Fabric: `currencyexchange`, `customer`, `date`, `product`, `sales`, `store`.

Before ingestion into OneDrive and Fabric, Google Colab executed reproducible profiling and remediation:

* Validated file availability, row/column counts, empty rows/columns, duplicate business keys, null keys and infinite numerical values.
* Validated latitude/longitude boundaries and separated legitimate French overseas territories (**Guadeloupe**, **Martinique**, **Mayotte**, **La Réunion**) from actual geographic errors.
* Corrected **12 confirmed customer-coordinate mismatches**.
* Corrected **6 records** in `Saint-Pierre` and `Le Tampon` misclassified as `StateFull = Guyane` to `StateFull` = La Réunion, preserving `CountryFull = France`, city names and coordinates.
* Preserved all **104,990** `customer.csv` rows in place, with no redundant production copies.

---

## Lakehouse & Cross-Engine Data Quality Validation

| Table (`ContosoCleanLakehouse`) | Columns | Verified Rows | Duplicate Keys | Null Keys | Status |
|---|---:|---:|---:|---:|---|
| `dbo.currencyexchange` | 4 | 100,450 | 0 | 0 | PASS |
| `dbo.customer` | 24 | 104,990 | 0 | 0 | PASS |
| `dbo.date` | 17 | 4,018 | 0 | 0 | PASS |
| `dbo.product` | 14 | 2,517 | 0 | 0 | PASS |
| `dbo.sales` | 13 | 2,349,091 | 0 | 0 | PASS |
| `dbo.store` | 11 | 74 | 0 | 0 | PASS |

* **SQL Analytics Endpoint:** confirmed expected row counts, primary/composite key uniqueness and zero null keys across all 6 tables.
* **DAX Query View:** verified model-level row counts and key integrity across all 6 tables (`PASS`).
* **PySpark (`Contoso_Cross_Engine_Validation`):** independently validated all 6 tables totaling **2,561,140 rows** (0 tables requiring review, final status `PASS`).

The same table-validation logic is modularized in `src/validations.py` (`validate_table`) and unit-tested in CI.

---

## Direct Lake Semantic Model (`Contoso Clean Sales Model`)

Configured in **Direct Lake** mode over `ContosoCleanLakehouse` and defined in **TMDL**. Star schema centered on `sales`:

### Relationships

* **Active (`m:1`):**
  * `sales[CustomerKey]` -> `customer[CustomerKey]`
  * `sales[ProductKey]` -> `product[ProductKey]`
  * `sales[StoreKey]` -> `store[StoreKey]`
  * `sales[OrderDate]` -> `date[Date]`
* **Inactive (`m:1`):**
  * `sales[DeliveryDate]` -> `date[Date]` (activated via `USERELATIONSHIP` for delivery-date metrics)

All relationships use single-direction filtering from dimension to fact. The `currencyexchange` table is present in the model and reserved for future multi-currency conversion logic.

![Semantic model star schema](docs/images/semantic-model-star-schema.png)

---

## Governed DAX Measures (`_Measures`)

All KPIs live in a dedicated `_Measures` table (`definition/tables/_Measures.tmdl`), exposing **20 measures** in display folders:

* **Base Measures:** `Sales Amount`, `Total Cost`, `Gross Margin`, `Gross Margin %`, `Total Quantity`, `Orders`, `Customers`, `Average Order Value`
* **Time Intelligence:** `Sales Amount MTD`, `Sales Amount QTD`, `Sales Amount YTD`, `Sales Amount PY`, `Sales YoY Change`, `Sales YoY %`
* **Cumulative & Ranking:** `Sales Running Total`, `Product Rank`, `Customer Rank`, `Store Rank`
* **Delivery-Date Analysis:** `Delivered Sales Amount`, `Delivered Orders`

YoY calculations explicitly guard against periods with no current sales, so future calendar dates return `BLANK()` instead of a misleading `-100%`.

![TMDL measures definition](docs/images/tmdl-measures-definition.png)

---

## DAX Query Validation & Excel Reuse

### DAX Query View Results

| Metric | Validated Result |
|---|---:|
| Sales Amount | 2,298,959,215.01 |
| Total Cost | 1,013,993,459.63 |
| Gross Margin | 1,284,965,755.38 |
| Gross Margin % | 55.89% |
| Total Quantity | 7,384,887 |
| Orders | 980,666 |
| Customers | 86,908 |
| Average Order Value | 2,344.28 |

Time-intelligence validation covered **2016-2026**, reconciling cumulative running totals to total `Sales Amount`.

![DAX query measures validation](docs/images/dax-query-measures-validation.png)

### Excel PivotTable Consumption

The model connects directly to Excel PivotTables, confirming measure reuse outside Power BI. For **2025**:

* **Sales Amount:** `299,946,187.10`
* **Sales Amount PY:** `325,037,485.20`
* **Sales YoY Change:** `-25,091,298.10`
* **Sales YoY %:** `-7.72%`

![Excel sales analysis for 2025](docs/images/excel-sales-analysis-2025.png)

---

## Power BI Reporting (`Contoso Executive Analytics`)

Stored in **PBIR** (`definition.pbir`, modular `pages/` and `visual.json` definitions, custom `ContosoExecutiveDark_v5.json` registered theme layered over `Fluent2-CY26SU11`), bound to `Contoso Clean Sales Model` and built as code via `Contoso_Report_Generator`.

### Navigation, Filtering & Theme

* **Canvas & Navigation:** `1280x720` (`FitToPage`) layout with a top `pageNavigator` bar across all 5 pages.
* **Synchronized Slicers:** `date[Year]` (defaulted to `2025` via PBIR filter AST), `customer[Continent]`, `product[CategoryName]`, and `store[Status]` synchronized across pages via `syncGroup`.
* **Custom Theme (`ContosoExecutiveDark_v5.json`):** dark slate surface palette (`#0B1120` canvas, `#131C31` cards, `#38BDF8` / `#818CF8` / `#34D399` data colors) with high-contrast structural element overrides for dropdowns, tables, and matrices.

### Report Pages (2025 Default Scope)

| Page | Key KPIs (2025) | Analytical Visuals |
|---|---|---|
| `01 \| Overview` | `Sales Amount` (`299.95M`), `Gross Margin` (`168.08M`), `Gross Margin %` (`56.04%`), `Sales YoY %` (`-7.72%`), `Orders` (`162K`) | Monthly Revenue vs Prior Year combo chart (`Y` / `Y2`), Revenue by Product Category, Revenue by Customer Country, Revenue Share by Continent (`pieChart`) |
| `02 \| Time & YoY` | `Sales Amount YTD` (`299.95M`), `Sales Amount QTD` (`84.73M`), `Sales YoY Change` (`-25.09M`), `Sales YoY %` (`-7.72%`) | Monthly YoY Growth %, Cumulative Revenue (`Sales Running Total`), expandable `YearQuarter` -> `YearMonth` performance matrix, Quarterly Revenue vs Prior Year |
| `03 \| Products & Margin` | `Gross Margin` (`168.08M`), `Gross Margin %` (`56.04%`), `Total Cost` (`131.86M`), `Total Quantity` (`1M`) | Revenue by Brand, Gross Margin % by Subcategory, Product Profitability & `Product Rank` table |
| `04 \| Customers & Stores` | `Customers` (`60K`), `Orders` (`162K`), `Average Order Value` (`1.85K`), `Sales Amount` (`299.95M`) | Revenue by Gender (`pieChart`), Revenue by Occupation, Store Revenue by Country, Store Network Performance table |
| `05 \| Delivery & Logistics` | `Delivered Sales Amount` (`299.77M`), `Delivered Orders` (`162K`), `Sales Amount` (`299.95M`), `Orders` (`162K`) | Delivered vs Ordered Monthly Revenue combo chart (`USERELATIONSHIP` on `DeliveryDate`), Delivered Orders by Country, Delivered Revenue by Category, Delivery Performance by Store Country |

### Report Gallery

*(Page `01 | Overview` is previewed under [TL;DR](#tldr).)*

**`02 | Time & YoY`** — `Sales Amount YTD`/`QTD`, YoY variance tracking, `Sales Running Total`, and an expandable `YearQuarter` -> `YearMonth` matrix.

![Report page 02 — Time Intelligence and YoY Momentum](docs/images/report-02-time-yoy.png)

**`03 | Products & Margin`** — Brand revenue contribution, subcategory margin efficiency, and dynamic `Product Rank` profitability table.

![Report page 03 — Product Portfolio and Profitability](docs/images/report-03-products-margin.png)

**`04 | Customers & Stores`** — Customer demographics (`Gender`, `Occupation`), `Average Order Value`, and multi-country `Store Network Performance`.

![Report page 04 — Customers and Store Network](docs/images/report-04-customers-stores.png)

**`05 | Delivery & Logistics`** — Role-playing `DeliveryDate` metrics (`USERELATIONSHIP`) contrasting ordered vs. delivered monthly revenue and regional fulfillment.

![Report page 05 — Delivery and Fulfillment Performance](docs/images/report-05-delivery-logistics.png)

### Regenerating or Updating the Report

Open `Contoso_Report_Generator` inside the Fabric workspace (where `sempy.fabric.FabricRestClient` authenticates using the workspace session) and run the single Python cell. It reads the PBIR schemas and semantic model connection, builds the full JSON payload in memory, and calls `updateDefinition` (or `POST /reports` if missing) idempotently.

---

## Known Limitations

* **No automated multi-environment deployment.** While the PBIR report is deployed programmatically to the workspace via the Fabric REST API (`Contoso_Report_Generator`), there is no GitHub Actions-driven deployment (Service Principal, deployment pipelines) or promotion across dev/test/prod environments.
* **Single environment.** One workspace, one Lakehouse. No environment-specific parameterization or automated rollback beyond Git history.
* **Notebook code is not tested or linted in CI.** `Contoso_Cross_Engine_Validation` and `Contoso_Report_Generator` reside outside `src/` and `tests/` and are excluded from Ruff and `pytest`; only the validation logic extracted into `src/validations.py` is unit-tested.
* **Narrow automated test coverage.** The CI suite covers `validate_table` (row count, null keys, duplicate keys) against a local `SparkSession`. There are no automated tests for DAX measures, TMDL definitions, PBIR JSON schemas, Dataflow Gen2 transformations, or the Colab remediation logic.
* **CI does not touch Fabric.** Tests run on a local Spark/Delta runtime (Python 3.10, Java 17), not the Fabric Spark runtime, so Fabric-specific runtime behavior is verified manually.
* **Source preparation is manual.** Colab profiling and coordinate fixes are reproducible but run outside the pipeline and are not scheduled.
* **No blocking data-quality gate in the pipeline.** Cross-engine validation runs on demand and is not a gating step inside `Refresh_Contoso_From_OneDrive`.
* **Workspace Git sync vs. branch protection.** When branch protection on `main` is active, direct workspace commits to `main` are rejected by design; changes authored inside Fabric must be committed to a feature branch and merged via PR (or pushed during an intentional maintenance window).
* **Model nuances left for future iterations.** `currencyexchange` is loaded and validated but no multi-currency measures exist yet. Additionally, `Store Rank` (`RANKX(ALLSELECTED('store'[StoreKey]), ...)`) is omitted from the multi-attribute store performance table because row-level filters on `Description`, `CountryName`, and `Status` constrain its rank scope unless widened to `ALLSELECTED('store')` in TMDL.

---

## Repository Structure

```text
07_Contoso-Clean-Analytics/
|-- .github/
|   `-- workflows/
|       `-- ci.yml                              # GitHub Actions: Ruff + pytest (build)
|-- Contoso Clean Sales Model.SemanticModel/    # Direct Lake semantic model (TMDL)
|   `-- definition/
|       |-- model.tmdl                          # Model settings & DirectLake reference
|       |-- relationships.tmdl                  # Star schema active/inactive relationships
|       `-- tables/                             # 6 data tables + _Measures.tmdl
|-- Contoso Executive Analytics.Report/         # 5-page Power BI report in PBIR format
|-- Contoso_Cross_Engine_Validation.Notebook/   # PySpark Lakehouse validation notebook
|-- Contoso_Report_Generator.Notebook/          # Python PBIR report generator (Fabric REST API)
|-- ContosoCleanLakehouse.Lakehouse/            # Lakehouse metadata & ALM settings
|-- Load_Contoso_From_OneDrive.Dataflow/        # Dataflow Gen2 Power Query (mashup.pq)
|-- Refresh_Contoso_From_OneDrive.DataPipeline/ # E2E Dataflow + Semantic Model orchestration
|-- docs/
|   `-- images/                                 # Report (PBIR), TMDL, DAX & Excel screenshots
|-- src/
|   |-- __init__.py
|   `-- validations.py                          # Modular PySpark table validation logic
|-- tests/
|   |-- __init__.py
|   |-- conftest.py                             # Local SparkSession fixture
|   `-- test_validations.py                     # Pytest unit tests for validate_table
|-- CONTRIBUTING.md                             # Contribution and PR workflow guidelines
|-- LICENSE                                     # MIT License
|-- README.md
|-- requirements.txt                            # Pinned Python, PySpark, Delta & test dependencies
`-- SECURITY.md                                 # Security disclosure policy
```

---

## Technologies

* **Data Engineering & Storage:** Microsoft Fabric Lakehouse (Delta Lake), Dataflow Gen2, Data Pipeline, SQL Analytics Endpoint, PySpark, OneDrive, Google Colab (Python / pandas)
* **Modeling, BI & Automation:** Direct Lake Semantic Model, TMDL, DAX, Power BI (PBIR), Fabric REST API (`sempy.fabric`), Excel PivotTables
* **Testing & DevOps:** GitHub Actions, GitHub branch protection, `ruff`, `pytest`, `chispa`, Fabric Git Integration

---

## Governance & Contributing

* **Contributing:** See [CONTRIBUTING.md](CONTRIBUTING.md) for local setup, linting, and Pull Request requirements.
* **Security:** See [SECURITY.md](SECURITY.md) for security reporting guidelines.

---

## License

This project is licensed under the [MIT License](LICENSE).
