
from pathlib import Path

from ingestion import ingest_data
from validations import validate_all
from cleaning import clean_all
from transformations import transform_all
from pyspark.sql import functions as F


# Project root: NorthStar_Commerce_Hackathon/
PROJECT_ROOT = Path(__file__).resolve().parents[2]
OUTPUT_DIR = PROJECT_ROOT / "output"


def save_as_parquet(df, output_path):
    """Save a Spark DataFrame as a single Parquet file using PyArrow."""

    pandas_df = df.toPandas()

    output_path.mkdir(parents=True, exist_ok=True)

    file_path = output_path / "data.parquet"

    pandas_df.to_parquet(
        file_path,
        engine="pyarrow",
        index=False
    )

    print(f"Saved: {file_path}")


def save_all_outputs(valid, invalid, cleaned_data, transformed_data):
    """Save all ETL datasets as Parquet."""

    print("\n" + "=" * 65)
    print("SAVING ETL OUTPUTS AS PARQUET")
    print("=" * 65)

    # 1. Validated datasets
    for name, df in valid.items():
        path = OUTPUT_DIR / "validated" / "valid" / name
        save_as_parquet(df, path)

    # 2. Invalid datasets
    for name, df in invalid.items():
        path = OUTPUT_DIR / "validated" / "invalid" / name
        save_as_parquet(df, path)

    # 3. Cleaned datasets
    for name, df in cleaned_data.items():
        path = OUTPUT_DIR / "cleaned" / name
        save_as_parquet(df, path)

    # 4. Transformed datasets
    for name, df in transformed_data.items():
        path = OUTPUT_DIR / "transformed" / name
        save_as_parquet(df, path)

    print("\n" + "=" * 65)
    print("ALL PARQUET DATASETS SAVED SUCCESSFULLY")
    print(f"Output Directory: {OUTPUT_DIR}")
    print("=" * 65)


def main():

    # 1. Ingestion
    datasets = ingest_data()

    # 2. Validation
    valid, invalid = validate_all(
        datasets["customers"],
        datasets["orders"],
        datasets["order_items"],
        datasets["payments"],
        datasets["products"],
        datasets["returns"]
    )

    # 3. Cleaning
    cleaned_data = clean_all(valid)

    # 4. ETL Summary
    print("\n" + "=" * 65)
    print("NORTHSTAR COMMERCE - ETL SUMMARY")
    print("=" * 65)

    for name in valid:
        print(f"\n{name.upper()}")
        print("Validated Records :", valid[name].count())
        print("Invalid Records    :", invalid[name].count())
        print("Cleaned Records    :", cleaned_data[name].count())

    print("\n" + "=" * 65)
    print("INGESTION, VALIDATION AND CLEANING COMPLETED")
    print("=" * 65)

    # 5. Transformations
    transformed_data = transform_all(cleaned_data)

    # 6. Financial Validation
    sales = transformed_data["sales_analysis"]
    products = transformed_data["product_performance"]

    print("\n" + "=" * 65)
    print("DELIVERED SALES SUMMARY")
    print("=" * 65)

    sales.filter(
        F.col("order_status") == "Delivered"
    ).agg(
        F.sum("delivered_orders").alias("delivered_orders"),
        F.sum("units_sold").alias("units_sold"),
        F.sum("gross_sales").alias("gross_sales"),
        F.sum("total_discounts").alias("discounts"),
        F.sum("net_sales").alias("net_sales")
    ).show(truncate=False)

    print("\n" + "=" * 65)
    print("PRODUCT PROFIT SUMMARY")
    print("=" * 65)

    products.agg(
        F.sum("total_quantity_sold").alias("units_sold"),
        F.sum("net_revenue").alias("product_net_revenue"),
        F.sum("total_cogs").alias("total_cogs"),
        F.sum("gross_profit").alias("gross_profit"),
        F.sum("missing_cost_lines").alias("missing_cost_lines")
    ).show(truncate=False)

    print("\n" + "=" * 65)
    print("UNMATCHED PRODUCT SUMMARY")
    print("=" * 65)

    transformed_data["unmatched_product_analysis"].agg(
        F.sum("unmatched_lines").alias("unmatched_lines"),
        F.sum("affected_orders").alias("affected_orders"),
        F.sum("unmatched_units").alias("unmatched_units"),
        F.sum("unmatched_gross_amount").alias("gross_amount"),
        F.sum("unmatched_discount").alias("discount"),
        F.sum("unmatched_net_revenue").alias("net_revenue")
    ).show(truncate=False)

    # 7. Save all ETL outputs as Parquet
    save_all_outputs(
        valid,
        invalid,
        cleaned_data,
        transformed_data
    )

    # 8. Final Status
    print("\n" + "=" * 65)
    print("NORTHSTAR COMMERCE - COMPLETE ETL PIPELINE FINISHED")
    print("=" * 65)

    return valid, invalid, cleaned_data, transformed_data


if __name__ == "__main__":
    main()
