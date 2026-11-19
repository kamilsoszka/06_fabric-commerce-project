# Microsoft Fabric Commerce Analytics

An end-to-end commerce analytics solution built with Microsoft Fabric, featuring a Fabric SQL Database, Copy Job ingestion, a Bronze-Silver-Gold Lakehouse architecture, validated PySpark transformations, a Direct Lake semantic model, Power BI reporting, PBIR report automation through the Fabric REST API, a Fabric organizational app, and GitHub source control.

![Commerce Sales Analytics report](docs/images/01-power-bi-report-key-insights.png)

## Solution overview

The solution ingests AdventureWorks commerce data from a Microsoft Fabric SQL Database, loads source tables into the Bronze layer, transforms and validates the data in PySpark, creates a dimensional Gold model, and exposes the analytical model through Direct Lake for Power BI reporting.

The implementation demonstrates a complete analytics lifecycle:

1. source-data management
2. data ingestion
3. medallion-layer transformations
4. automated data-quality validation
5. dimensional modeling
6. semantic modeling
7. business reporting
8. PBIR report automation
9. Pareto analysis with Power BI Visual Calculations
10. organizational application publishing
11. Git-based version control

## Key report improvements

The final `CommerceSalesReport` was redesigned through a Microsoft Fabric notebook using the Fabric REST API and PBIR report definitions.

The implementation includes:

- two grouped KPI sections: **Sales Performance** and **Business Coverage**
- renamed KPI labels aligned with business terminology
- two Pareto visuals with cumulative revenue percentages
- three Top 3 revenue rankings using horizontal bar charts
- exact visual alignment on a common report grid
- validation of visual IDs, types, filters, fields, and positions before deployment
- controlled report-definition updates with an in-memory rollback payload
- no changes to the semantic model during report redesign

### Sales Performance

| KPI | Validated value |
|---|---:|
| Revenue | $708,690.07 |
| Units Sold | 2,087 |
| Orders | 32 |

### Business Coverage

| KPI | Validated value |
|---|---:|
| Customers | 32 |
| Products | 142 |
| Categories | 26 |

### Analytical visuals

- **Revenue Pareto by Product Category**
- **Revenue Pareto by Product Color**
- **Top 3 Customers by Revenue**
- **Top 3 Products by Revenue**
- **Top 3 Colors by Revenue**

## Components

| Component | Fabric item | Purpose |
|---|---|---|
| Source database | `AdventureWorksSource` | Stores the AdventureWorks source tables |
| Ingestion job | `LoadAdventureWorks` | Copies source data into the Bronze layer |
| Lakehouse | `CommerceLakehouse` | Stores Bronze, Silver, and Gold Delta tables |
| Transformation notebook | `TransformAdventureWorks` | Transforms, validates, and persists analytical data |
| Semantic model | `CommerceSemanticModel` | Exposes the Gold star schema through Direct Lake |
| Power BI report | `CommerceSalesReport` | Presents grouped KPIs, Pareto analysis, and revenue rankings |
| Report automation notebook | `CommerceSalesReport_Designer` | Retrieves, validates, modifies, and deploys PBIR report definitions |
| Organizational app | `Commerce Analytics App` | Publishes the report through a Fabric Org App |
| Source control | GitHub integration | Versions supported Microsoft Fabric artifacts |

## Microsoft Fabric workspace

The Microsoft Fabric workspace contains the complete analytics solution, including the source SQL database, Copy Job, Lakehouse, transformation notebook, Direct Lake semantic model, Power BI report, report automation notebook, and organizational app.

![Microsoft Fabric workspace overview](docs/images/03-fabric-workspace-overview.png)

## Architecture

The project implements a medallion architecture with three logical data layers.

### Bronze layer

The Bronze layer stores source-aligned AdventureWorks tables loaded by `LoadAdventureWorks`:

- customers
- products
- product categories
- sales-order headers
- sales-order details

Bronze tables preserve the source structure and provide the input for PySpark transformations.

### Silver layer

The Silver layer contains the validated `silver.sales` table.

> One row represents one sales-order detail line.

The business key is:

```text
sales_order_detail_id
```

The Silver transformation:

- joins sales-order details with order headers
- adds customer, product, and category attributes
- standardizes names and data types
- calculates sales-line totals
- validates required values
- rejects duplicate sales-line identifiers
- applies business-rule checks
- reconciles source and target row counts

### Gold layer

The Gold layer contains the dimensional model used by the Direct Lake semantic model:

- `gold.dim_customer`
- `gold.dim_product`
- `gold.dim_date`
- `gold.fact_sales`
- `gold.DAX`

The fact-table grain is:

> One row represents one sales-order detail line.

The principal relationships are:

- `gold.dim_customer[customer_id]` to `gold.fact_sales[customer_id]`
- `gold.dim_product[product_id]` to `gold.fact_sales[product_id]`
- `gold.dim_date[date_key]` to the order, due, and ship date keys in `gold.fact_sales`

### Data flow

```text
AdventureWorksSource
        |
        v
LoadAdventureWorks
        |
        v
Bronze source-aligned tables
        |
        v
TransformAdventureWorks
        |
        v
silver.sales
        |
        v
Gold dimensional star schema
        |
        v
CommerceSemanticModel
        |
        v
CommerceSalesReport
        |
        +-----------------------------+
        |                             |
        v                             v
CommerceSalesReport_Designer    Commerce Analytics App
Fabric REST API + PBIR          Published audience experience
```

## Analytical model

The analytical model follows a star-schema design.

### Customer dimension

`gold.dim_customer` contains one row per customer and includes:

- customer identifier
- customer name
- company name

### Product dimension

`gold.dim_product` contains one row per product and includes:

- product identifier
- product name
- product number
- product color
- product-category identifier
- product-category name

### Date dimension

`gold.dim_date` contains a continuous date range covering order, due, and ship dates. It includes:

- integer date key in `YYYYMMDD` format
- full date
- year
- quarter
- month
- year-month
- week number
- day number
- weekday
- weekend indicator

### Sales fact table

`gold.fact_sales` contains:

- sales-order detail identifier
- sales-order identifier
- order date key
- due date key
- ship date key
- customer identifier
- product identifier
- order status
- order quantity
- unit price
- unit-price discount
- sales-line total

### Semantic-model relationships

The Direct Lake semantic model includes:

- an active customer relationship
- an active product relationship
- an active order-date relationship
- inactive due-date and ship-date relationships

Filtering flows from dimensions to the fact table.

![Direct Lake semantic model](docs/images/02-direct-lake-semantic-model.png)

## Data-quality validation

The `TransformAdventureWorks` notebook performs fail-fast validation before and after writing the Silver and Gold tables.

Implemented checks include:

- required source-table and source-column validation
- source business-key validation
- source-to-Silver row-count reconciliation
- sales-line grain and duplicate-key validation
- required-value, quantity, price, discount, and total checks
- order, due, and ship date validation
- independent recalculation of sales-line totals
- persisted Silver row-count and schema validation
- dimension-key uniqueness validation
- conflicting dimension-attribute detection
- fact-table grain validation
- customer, product, and date relationship validation
- persisted Gold table validation
- Silver-to-Gold quantity and sales reconciliation

Target Delta tables are overwritten during sequential executions, preventing duplicate records when the notebook is rerun with the same source data.

## Validated execution results

| Metric | Result |
|---|---:|
| Bronze sales-detail rows | 542 |
| Silver sales rows | 542 |
| Gold fact rows | 542 |
| Unique sales-line identifiers | 542 |
| Duplicate sales-line identifiers | 0 |
| Orders | 32 |
| Customers | 32 |
| Products represented in sales | 142 |
| Product categories represented in sales | 26 |
| Total quantity | 2,087 |
| Total sales | $708,690.07 |
| Silver-to-Gold reconciliation | Passed |

The validated sales data covers order activity dated `2025-06-01`. The date dimension extends through `2025-06-13` because it also covers due and ship dates.

## Pareto analysis

The report contains two Pareto visuals:

- `Revenue Pareto by Product Category`
- `Revenue Pareto by Product Color`

Each Pareto chart combines descending revenue columns with a cumulative-percentage line on a secondary axis.

The Visual Calculation follows this pattern:

```DAX
Pareto % =
DIVIDE(
    RUNNINGSUM(
        [Total Sales],
        ROWS,
        ORDERBY([Total Sales], DESC)
    ),
    COLLAPSEALL(
        [Total Sales],
        ROWS
    )
)
```

The explicit descending order ensures that the cumulative line begins with the highest-revenue category and increases toward 100%.

## PBIR report automation

A dedicated Fabric notebook retrieves and modifies the report definition through the Microsoft Fabric REST API.

```text
CommerceSalesReport
        |
        v
Get Report Definition
        |
        v
Decode InlineBase64 PBIR parts
        |
        v
Inspect visual.json definitions
        |
        v
Validate visual IDs, fields, filters, and positions
        |
        v
Create modified in-memory definition
        |
        v
Validate expected file changes
        |
        v
Update Report Definition
        |
        v
Poll the Fabric long-running operation
        |
        v
Verify the saved report definition
```

### REST API operations

```text
POST /v1/workspaces/{workspaceId}/reports/{reportId}/getDefinition
POST /v1/workspaces/{workspaceId}/reports/{reportId}/updateDefinition
GET  /v1/operations/{operationId}
GET  /v1/operations/{operationId}/result
```

Authentication is obtained without hardcoded secrets:

```python
notebookutils.credentials.getToken("pbi")
```

### Automated report changes

The notebook automated the following improvements:

- converted three donut charts into horizontal clustered bar charts
- preserved all three visual-level Top N filters
- aligned all report visuals to a common grid
- standardized widths, heights, gaps, and external edges
- cloned a validated Pareto visual structure
- replaced the category field while preserving the cumulative calculation
- grouped the KPI cards into two logical sections
- renamed KPI labels and analytical visuals
- preserved the semantic model, measures, and validated values

### Deployment safeguards

Before each update, the notebook:

- confirms expected report-definition parts and visual IDs
- verifies visual types and preserved Top N filters
- compares original and modified definition paths
- ensures only expected `visual.json` files changed
- preserves positions when cloning visuals
- checks for stale source-field references
- verifies the `Pareto %` visual calculation
- prepares an in-memory rollback request body
- polls the Fabric operation until completion

Example validation output:

```text
PARETO CLONE VALIDATION PASSED
Changed visual definitions: 1
Target: Sales by Product Color
Position preserved: Yes
Other visuals changed: No
Rollback stored: rollback_request_body
```

## Why the automation matters

Power BI reports are often maintained as manual presentation artifacts. This project demonstrates that a report can also be engineered as a structured, testable, and deployable asset:

- PBIR JSON can be inspected programmatically
- repetitive design changes can be automated
- exact visual coordinates can be controlled
- filters and calculation logic can be preserved
- deployment can be blocked when unexpected files change
- working visuals can be reused as validated templates
- rollback payloads can be prepared before an update

## Fabric organizational app

The report is published through `Commerce Analytics App`.

The application exposes the current report version with:

- validated KPI values
- grouped KPI sections
- Pareto analysis
- Top 3 revenue rankings
- the aligned final layout

Access is intentionally restricted for this portfolio implementation.

## Repository structure

```text
.
├── AdventureWorksSource.SQLDatabase/
├── Commerce Analytics App.OrgApp/
├── CommerceLakehouse.Lakehouse/
├── CommerceSalesReport.Report/
├── CommerceSalesReport_Designer.Notebook/
├── CommerceSemanticModel.SemanticModel/
├── LoadAdventureWorks.CopyJob/
├── TransformAdventureWorks.Notebook/
├── docs/
│   └── images/
│       ├── 01-power-bi-report-key-insights.png
│       ├── 02-direct-lake-semantic-model.png
│       └── 03-fabric-workspace-overview.png
├── LICENSE
└── README.md
```

> If `CommerceSalesReport_Designer.Notebook/` is not synchronized to the repository, remove that line from the structure until the notebook is committed.

## Prerequisites

- Microsoft Fabric tenant
- active Fabric capacity or eligible Fabric trial capacity
- permission to create a Fabric workspace and Fabric SQL Database
- permission to create and execute Copy Jobs and notebooks
- read and write permission for the Power BI report
- GitHub repository available for Fabric Git integration
- compatible AdventureWorks source data

The SQL source data is not reconstructed solely by synchronizing the repository. The source database must exist or be restored separately.

## Reproduce the project

### 1. Create the workspace

Create a Microsoft Fabric workspace assigned to an active Fabric capacity.

### 2. Connect source control

Connect the workspace to the repository and the `main` branch through Microsoft Fabric Git integration. Synchronize supported Fabric items.

### 3. Prepare the source database

Create or restore `AdventureWorksSource`. Confirm that the required source tables contain the columns expected by `TransformAdventureWorks`.

### 4. Configure and run ingestion

Open `LoadAdventureWorks` and verify the source connection, destination Lakehouse, Bronze target schema, table mappings, and authentication. Run the Copy Job and reconcile read and written row counts.

### 5. Run transformations

Attach `CommerceLakehouse` as the default Lakehouse for `TransformAdventureWorks`, then run the notebook.

Required targets:

```text
silver.sales
gold.dim_customer
gold.dim_product
gold.dim_date
gold.fact_sales
gold.DAX
```

### 6. Verify the semantic model

Verify the product attributes, one-to-many cardinality, dimension-to-fact filter direction, active order-date relationship, and inactive due-date and ship-date relationships.

### 7. Verify report values

Expected values:

```text
Revenue: $708,690.07
Units Sold: 2,087
Orders: 32
Customers: 32
Products: 142
Categories: 26
```

### 8. Run report-definition automation

Open `CommerceSalesReport_Designer` and verify that the notebook:

1. retrieves the report definition
2. decodes PBIR parts
3. identifies intended visuals
4. creates an in-memory modified definition
5. validates changed paths and visual properties
6. prepares a rollback request body
7. uploads the complete definition
8. polls the Fabric operation until success

The REST API notebook does not require a default Lakehouse because it operates on the report definition rather than Lakehouse data.

### 9. Verify the final report

Confirm the presence of:

- `Sales Performance`
- `Business Coverage`
- `Revenue Pareto by Product Category`
- `Revenue Pareto by Product Color`
- `Top 3 Customers by Revenue`
- `Top 3 Products by Revenue`
- `Top 3 Colors by Revenue`

Both Pareto lines must increase toward 100%.

### 10. Publish and verify the app

Publish or update `Commerce Analytics App`, open the audience view, and confirm the current report layout and KPI values.

### 11. Verify Git synchronization

Confirm:

- no pending workspace changes
- supported artifacts show `Synced`
- the workspace is connected to the expected branch
- the updated report image exists in `docs/images`
- `README.md` describes the current report version

## Known limitations

- The documented source dataset contains order activity for one order date: `2025-06-01`.
- The dataset supports pipeline, modeling, validation, report-engineering, and automation demonstrations, but not meaningful long-term trend analysis.
- Pareto visuals may require compact labels because of the number of categories.
- Pareto calculations are stored inside individual visuals rather than as reusable semantic-model measures.
- PBIR visual properties can change between Power BI schema versions.
- Scripts must validate visual IDs and schema structures before being reused with another report.
- Copy Job credentials and environment-specific connection settings are not stored in Git.
- Fabric Git synchronization does not independently restore source data or credentials.
- Concurrent transformation-notebook executions are not explicitly controlled and should be avoided.
- Gold dimensions represent current-state attributes and do not implement slowly changing dimension history.
- Deployment pipelines and automated CI/CD validation remain outside the current scope.
- The in-memory rollback payload remains available only during the active notebook session unless explicitly persisted.

## Skills demonstrated

- Microsoft Fabric
- Fabric SQL Database
- Copy Job ingestion
- Lakehouse architecture
- Bronze-Silver-Gold medallion design
- PySpark
- Delta tables
- schema and data-quality validation
- dimensional modeling
- star-schema design
- Direct Lake
- DAX
- Power BI
- Power BI Visual Calculations
- Pareto analysis
- Power BI Project format
- PBIR JSON
- Microsoft Fabric REST API
- Python REST API automation
- long-running operation polling
- report-definition inspection
- programmatic visual modification
- report-layout automation
- validation-driven deployment
- rollback preparation
- Fabric organizational apps
- Git integration
- GitHub source control
- analytical reconciliation
- technical documentation

## License

This project is licensed under the terms specified in the [LICENSE](LICENSE) file.
