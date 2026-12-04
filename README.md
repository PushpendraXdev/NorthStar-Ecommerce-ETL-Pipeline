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

## Technology Stack

- **Language:** Python
- **Data Processing:** PySpark
- **Data Storage Format:** Apache Parquet
- **Local Parquet Writer:** Pandas and PyArrow
- **Development Environment:** Visual Studio Code

## Project Structure

```text
NorthStar_Commerce_Hackathon/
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
git clone <repository-url>
cd NorthStar_Commerce_Hackathon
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

## Future Improvements

- Store processed Parquet datasets in Amazon S3.
- Integrate AWS Glue Data Catalog.
- Query processed datasets using Amazon Athena.
- Build an interactive Power BI dashboard.
- Automate the ETL workflow in the cloud.

---

**Project:** NorthStar Commerce ETL Pipeline  
**Focus:** Data Engineering | PySpark | ETL | Data Quality | Analytics