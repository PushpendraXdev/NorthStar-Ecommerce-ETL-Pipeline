# NorthStar Commerce – PySpark ETL Pipeline

An end-to-end data engineering project built using **Python and PySpark** to ingest, validate, clean, transform, and analyze e-commerce data.

The pipeline processes six datasets and generates structured, analytics-ready outputs in Parquet format.

## Project Overview

NorthStar Commerce simulates a real-world e-commerce data processing workflow. It handles data quality issues, validates relationships between datasets, applies business transformations, and prepares outputs for reporting and analytics.

### Datasets

The pipeline processes six CSV datasets:

- Customers
- Orders
- Order Items
- Payments
- Products
- Returns

**Total input records:** 20,180

## ETL Workflow

1. **Ingestion** – Reads the six raw CSV datasets using PySpark.
2. **Validation** – Identifies duplicate records, invalid values, missing fields, and foreign-key violations.
3. **Cleaning** – Standardizes strings, parses dates, and converts columns into appropriate data types.
4. **Transformation** – Applies business logic and creates analytical datasets.
5. **Output Generation** – Saves validated, cleaned, and transformed datasets in Parquet format.

## Data Quality Results

| Dataset | Valid Records | Invalid Records |
|---|---:|---:|
| Customers | 637 | 21 |
| Orders | 4,150 | 70 |
| Order Items | 10,314 | 172 |
| Payments | 4,262 | 45 |
| Products | 88 | 11 |
| Returns | 396 | 14 |
| **Total** | **19,847** | **333** |

Invalid records are separated from valid records, with reasons recorded for data-quality analysis.

## Analytical Transformations

The pipeline generates seven analytical datasets:

| Dataset | Description |
|---|---|
| `sales_analysis` | Sales analysis by date, channel, and order status |
| `customer_analysis` | Customer orders, spending, and purchase behavior |
| `product_performance` | Product revenue, cost, and gross profit |
| `unmatched_product_analysis` | Delivered order items linked to products missing from the validated product master |
| `payment_analysis` | Payment method and payment status analysis |
| `returns_analysis` | Returns and refund analysis |
| `delivery_analysis` | Delivery performance and SLA classification |

### Business Logic

- Calculates gross sales, discounts, and net sales at line-item level.
- Separates delivered, pending, cancelled, and returned orders.
- Calculates product cost of goods sold (COGS) and gross profit.
- Identifies unmatched product records instead of silently excluding them.
- Classifies deliveries as on-time, delayed, or other operational statuses.
- Prevents duplicate order-level financial calculations caused by joining order items directly to orders.

## Sales Reconciliation

The delivered sales figures reconcile across the sales and product analyses:

| Metric | Amount |
|---|---:|
| Delivered Net Sales | 103,244,371.58 |
| Matched Product Net Revenue | 95,060,021.87 |
| Unmatched Product Net Revenue | 8,184,349.71 |

Matched and unmatched product revenue together reconcile to delivered net sales.

## Output Structure

The pipeline generates 25 Parquet files:

```text
output/
├── validated/
│   ├── valid/
│   │   └── [6 dataset folders]
│   └── invalid/
│       └── [6 dataset folders]
├── cleaned/
│   └── [6 dataset folders]
└── transformed/
    └── [7 analytical dataset folders]
```

Each dataset is saved as `data.parquet`.

## AWS S3, Glue Data Catalog & Athena Workflow

The seven transformed Parquet analytical outputs are published to **Amazon S3**, registered in the **AWS Glue Data Catalog** (`AwsDataCatalog`), and queried via **Amazon Athena**:

```text
PySpark Transformed Parquet Outputs (output/transformed/)
       │
       ▼
Amazon S3 (Curated Analytical Datasets)
       │
       ▼
AWS Glue & Glue Data Catalog
  └─ Catalog: AwsDataCatalog
  └─ Database / Schema: northstar_ecommerce (ap-south-1)
       │
       ▼
Amazon Athena (SQL Query Engine)
  └─ Query Results S3 Location:
     s3://northstar-ecommerce-etl-pipeline/athena-results/
       │
       ▼ (Amazon Athena ODBC DSN)
Power BI Semantic Model & Report (powerbi/)
```

### Modeled Athena Tables (`northstar_ecommerce`)

All seven analytical datasets produced by the ETL pipeline are exposed in `AwsDataCatalog.northstar_ecommerce`: `sales_analysis`, `customer_analysis`, `product_performance`, `unmatched_product_analysis`, `payment_analysis`, `returns_analysis`, and `delivery_analysis`.

## Power BI Report & Athena ODBC Connection

The Power BI deliverables are stored in **Power BI Project (PBIP)** format under `powerbi/` so report definitions, semantic model schemas, and Power Query sources stay version-controlled without committing cached data (`.pbi/cache.abf`) or local user bindings (`.pbi/localSettings.json`).

### Deliverables Included

- **`powerbi/level11.pbip`** – Power BI Project entry point referencing `level11.Report`.
- **`powerbi/level11.Report/`** – PBIR report definition (`definition/report.json`, `Fluent2-CY26SU11` base theme) referencing `../level11.SemanticModel`. The current report (`Page 1`) contains **one KPI visual: Total Net Sales** (`Sum(sales_analysis.net_sales)`).
- **`powerbi/level11.SemanticModel/`** – TMDL semantic model (`compatibilityLevel: 1606`, `en-US` culture) importing all seven Athena analytical tables, Power BI auto date hierarchy tables, and the `returns_analysis.product_id` → `product_performance.product_id` relationship.

### Athena ODBC Connection

Each table partition in `powerbi/level11.SemanticModel/definition/tables/*.tmdl` connects in **Import** mode through `Odbc.DataSource` using the local **Amazon Athena** ODBC DSN:

```powerquery
Source = Odbc.DataSource(
    "awsregion=ap-south-1;s3outputlocation=s3://northstar-ecommerce-etl-pipeline/athena-results/;dsn=Amazon Athena",
    [HierarchicalNavigation = true]
)
```

- **ODBC DSN:** `Amazon Athena`
- **AWS Region:** `ap-south-1`
- **S3 Output Location:** `s3://northstar-ecommerce-etl-pipeline/athena-results/`
- **Catalog / Schema:** `AwsDataCatalog` / `northstar_ecommerce`
- **Credentials:** Resolved locally through the configured ODBC DSN and AWS IAM credentials (no credentials or secrets are stored in the repository).

## Technology Stack

- **Language:** Python
- **Data Processing:** PySpark
- **Data Storage Format:** Apache Parquet
- **Local Parquet Writer:** Pandas and PyArrow
- **Cloud Data & Query Layer:** Amazon S3, AWS Glue, AWS Glue Data Catalog, Amazon Athena
- **BI & Semantic Modeling:** Power BI Desktop (PBIP / PBIR / TMDL)
- **Connectivity:** Amazon Athena ODBC Driver
- **Development Environment:** Visual Studio Code

## Project Structure

```text
NorthStar-Commerce-ETL-Pipeline/
├── data/
│   ├── raw/
│   │   ├── customers.csv
│   │   ├── orders.csv
│   │   ├── order_items.csv
│   │   ├── payments.csv
│   │   ├── products.csv
│   │   └── returns.csv
│   └── src/
│       ├── ingestion.py
│       ├── validations.py
│       ├── cleaning.py
│       ├── transformations.py
│       └── main.py
├── powerbi/
│   ├── level11.pbip                  # Power BI Project entry point
│   ├── level11.Report/               # PBIR report definition (1 KPI visual: Total Net Sales)
│   └── level11.SemanticModel/        # TMDL semantic model & Athena ODBC queries
├── output/                 # Generated locally; excluded from Git
├── .gitignore
├── requirements.txt
├── CHALLENGE_BRIEF.md
├── DATASET_INVENTORY.md
├── DATA_DICTIONARY.md
├── SUBMISSION_CHECKLIST.md
└── README.md
```

## Setup and Execution

### 1. Clone the repository

```bash
git clone https://github.com/PushpendraXdev/NorthStar-Commerce-ETL-Pipeline.git
cd NorthStar-Commerce-ETL-Pipeline
```

### 2. Install dependencies

```bash
pip install -r requirements.txt
```

Java 17 is required for the configured PySpark environment.

### 3. Run the ETL pipeline

```bash
python data/src/main.py
```

Generated Parquet outputs will be saved in the `output/` directory.

### 4. Open and refresh the Power BI project

**Prerequisites:**
- **Power BI Desktop** (with PBIP / TMDL / PBIR project support)
- **Amazon Athena ODBC Driver** installed and configured with a DSN named `Amazon Athena`
- **AWS IAM permissions** to query `AwsDataCatalog.northstar_ecommerce` in `ap-south-1` and read/write Athena query results in `s3://northstar-ecommerce-etl-pipeline/athena-results/`

1. Open `powerbi/level11.pbip` in Power BI Desktop.
2. Select **Refresh** to load the seven modeled tables from Amazon Athena via the `Amazon Athena` ODBC DSN.

## Future Improvements

- Expand the Power BI report with additional visuals and pages across the seven modeled Athena tables.
- Automate the ETL workflow in the cloud.

---

**Project:** NorthStar Commerce ETL Pipeline  
**Focus:** Data Engineering | PySpark | ETL | Data Quality | Analytics