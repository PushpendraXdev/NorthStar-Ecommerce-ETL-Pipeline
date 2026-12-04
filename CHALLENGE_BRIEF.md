# NorthStar Commerce — Cloud Data Engineer Hackathon

## Case study
NorthStar Commerce is a fictional multi-channel retailer operating across India. The business has order, customer, product, payment and return data arriving as CSV extracts. Leadership cannot reliably answer questions about net sales, payment collection, delivery performance, returns, customer value and product profitability because the source files contain quality issues and the data is spread across multiple systems.

Your task is to design and implement a reliable end-to-end data pipeline and analytics solution.

## Dataset
Six CSV source files are provided in `data/raw/`:
- `customers.csv`
- `products.csv`
- `orders.csv`
- `order_items.csv`
- `payments.csv`
- `returns.csv`

The dataset is deliberately moderate in size (thousands of orders, not millions) but includes realistic data-engineering challenges. Do not assume every row is valid or every key is unique.

## Business objectives
Build a trusted analytical dataset that allows the business to:
1. Measure gross sales, discounts and net sales.
2. Reconcile order values against successful payments and identify under/over-payment or missing payment cases.
3. Understand delivery performance, including on-time vs late deliveries.
4. Analyse return rate, refund amount and return reasons.
5. Compare revenue and profitability by product category, channel, city/state and month.
6. Identify high-value customers and repeat-purchase behaviour.

## Required engineering work
### A. Data understanding and quality
- Profile all six datasets (row counts, schema, nulls, duplicates, invalid values, key integrity).
- Define business rules before cleaning.
- Handle duplicate records, missing values, invalid quantities/prices/discounts, unknown keys, invalid statuses and inconsistent date formats.
- Keep rejected/quarantined records with a rejection reason. Do not silently discard bad records.
- Preserve raw source files unchanged.

### B. Data modelling and transformations
- Design a sensible analytical model (fact and dimension tables or another justified model).
- Join the datasets using appropriate keys and avoid double-counting caused by one-to-many joins.
- Derive measures such as gross amount, discount amount, net sales, successful payment amount, refund amount, delivery delay and return metrics.
- Explain the grain of every output table.

### C. Cloud pipeline
Use AWS services studied in preparation:
- S3 for raw, processed, rejected and query-output storage.
- AWS Glue Data Catalog / Crawler for metadata.
- AWS Glue with PySpark for ETL.
- Athena for SQL analysis.
- CloudWatch for logs and troubleshooting.

You may develop and validate transformations locally first, then deploy the working pipeline to AWS. Be cost-conscious: do not run expensive jobs repeatedly. Never enable public access for the bucket.

### D. Business analytics
Create Athena queries/views or equivalent outputs for the business objectives. The outputs must be suitable for Power BI consumption.

### E. Power BI
Build an executive dashboard with at least:
- KPI cards: Net Sales, Successful Payments, Refunds, Return Rate, On-time Delivery %.
- Monthly sales trend.
- Sales and profit by category.
- Sales by channel and geography.
- Payment reconciliation status.
- Return reasons / return trend.
- Top customers or products.

Document metric definitions so totals are not misleading.

## Required deliverables
1. Source code (Python/PySpark and SQL) with clear folder structure.
2. Data quality and reconciliation report.
3. S3 data lake layout and Glue/Athena setup notes (screenshots optional; never include credentials).
4. Data model / pipeline architecture diagram.
5. Power BI `.pbix` file and dashboard screenshots.
6. GitHub README with setup, architecture, data dictionary, assumptions, limitations and sample outputs.
7. Final project summary: business problem, approach, key insights, trade-offs and what you would improve.

## Suggested repository structure
```text
northstar-commerce-data-platform/
├── data/
│   ├── raw/                 # supplied source files; preserve unchanged
│   └── sample/              # optional small samples only
├── src/
│   ├── profiling/
│   ├── validation/
│   ├── transformations/
│   └── reports/
├── sql/
├── docs/
│   ├── architecture/
│   ├── data_dictionary.md
│   └── decisions.md
├── powerbi/
├── tests/
├── README.md
└── requirements.txt
```

## Constraints
- Dataset is synthetic and contains no personal data.
- Keep the raw data immutable.
- Do not hardcode expected row counts or totals into the pipeline.
- Do not claim a metric is correct without defining its grain and business rule.
- Do not upload AWS credentials, access keys, account secrets, or private data to GitHub.
- Prefer reproducible code and parameterised paths.
- Keep AWS usage minimal and explain any billable execution before running it.

## Evaluation rubric (100 points)
| Area | Points |
|---|---:|
| Data profiling and quality rules | 15 |
| Python/PySpark transformations and joins | 20 |
| Data modelling and correctness (grain, no double counting) | 15 |
| AWS S3 / Glue / Catalog pipeline | 15 |
| Athena SQL and query efficiency | 10 |
| Power BI dashboard and metric clarity | 10 |
| Testing, debugging, rejected-data handling | 5 |
| GitHub documentation and reproducibility | 10 |

## Hackathon rules
- Work independently. Ask for hints only when you want them.
- Submit one task/phase at a time for review.
- I will act as evaluator: check correctness, challenge assumptions and ask short counter-questions.
- No solution code will be given before you attempt the task.
