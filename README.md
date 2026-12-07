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
├── dashboard_north.png
├── requirements.txt
├── CHALLENGE_BRIEF.md
├── DATASET_INVENTORY.md
├── DATA_DICTIONARY.md
├── SUBMISSION_CHECKLIST.md
└── README.md
