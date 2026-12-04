from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.types import StringType, DateType


# ---------------------------------------------------------------------------
# Reusable Cleaning Helpers
# ---------------------------------------------------------------------------

def trim_string_columns(
    df: DataFrame,
    exclude_cols: list[str] | None = None
) -> DataFrame:
    """Trim text columns while preserving excluded columns."""
    exclude = set(exclude_cols or [])

    for field in df.schema.fields:
        if isinstance(field.dataType, StringType) and field.name not in exclude:
            col_name = field.name
            trimmed = F.trim(F.col(col_name))

            df = df.withColumn(
                col_name,
                F.when(trimmed == "", F.lit(None).cast("string"))
                 .otherwise(trimmed)
            )

    return df


def parse_standard_date(
    df: DataFrame,
    date_cols: list[str]
) -> DataFrame:
    """Convert supported string dates into Spark DateType."""
    for col_name in date_cols:
        if col_name not in df.columns:
            continue

        if isinstance(df.schema[col_name].dataType, DateType):
            continue

        df = df.withColumn(
            col_name,
            F.coalesce(
                F.try_to_date(F.col(col_name), "yyyy-MM-dd"),
                F.try_to_date(F.col(col_name), "dd/MM/yyyy")
            )
        )

    return df


def cast_numeric_columns(
    df: DataFrame,
    int_cols: list[str] | None = None,
    double_cols: list[str] | None = None
) -> DataFrame:
    """Safely cast numeric columns without changing their precision."""

    for col_name in (int_cols or []):
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.expr(
                    f"try_cast(trim(cast(`{col_name}` as string)) AS INT)"
                )
            )

    for col_name in (double_cols or []):
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.expr(
                    f"try_cast(trim(cast(`{col_name}` as string)) AS DOUBLE)"
                )
            )

    return df


def standardize_upper_case(
    df: DataFrame,
    cols: list[str]
) -> DataFrame:
    """Standardize selected categorical/code columns to uppercase."""
    for col_name in cols:
        if col_name in df.columns:
            df = df.withColumn(
                col_name,
                F.upper(F.col(col_name))
            )

    return df


# ---------------------------------------------------------------------------
# Table-Level Cleaning Functions
# ---------------------------------------------------------------------------

def clean_customers(df: DataFrame) -> DataFrame:
    df = trim_string_columns(
        df,
        exclude_cols=["customer_id", "quality_issues"]
    )

    df = parse_standard_date(df, ["signup_date"])

    if "email" in df.columns:
        df = df.withColumn("email", F.lower(F.col("email")))

    return df


def clean_orders(df: DataFrame) -> DataFrame:
    df = trim_string_columns(
        df,
        exclude_cols=["order_id", "customer_id", "quality_issues"]
    )

    df = parse_standard_date(
        df,
        [
            "order_date",
            "promised_delivery_date",
            "actual_delivery_date"
        ]
    )

    df = cast_numeric_columns(
        df,
        double_cols=["total_amount"]
    )

    return df


def clean_order_items(df: DataFrame) -> DataFrame:
    df = trim_string_columns(
        df,
        exclude_cols=[
            "line_item_id",
            "order_id",
            "product_id",
            "quality_issues"
        ]
    )

    df = cast_numeric_columns(
        df,
        int_cols=["quantity"],
        double_cols=["unit_price", "discount_pct"]
    )

    return df


def clean_payments(df: DataFrame) -> DataFrame:
    df = trim_string_columns(
        df,
        exclude_cols=["payment_id", "order_id", "quality_issues"]
    )

    df = parse_standard_date(df, ["payment_date"])

    df = cast_numeric_columns(
        df,
        double_cols=["payment_amount"]
    )

    df = standardize_upper_case(
        df,
        ["payment_status"]
    )

    return df


def clean_products(df: DataFrame) -> DataFrame:
    df = trim_string_columns(
        df,
        exclude_cols=["product_id", "quality_issues"]
    )

    df = cast_numeric_columns(
        df,
        double_cols=["unit_cost", "list_price"]
    )

    df = standardize_upper_case(
        df,
        ["active_flag"]
    )

    return df


def clean_returns(df: DataFrame) -> DataFrame:
    df = trim_string_columns(
        df,
        exclude_cols=[
            "return_id",
            "order_id",
            "product_id",
            "quality_issues"
        ]
    )

    df = parse_standard_date(df, ["return_date"])

    df = cast_numeric_columns(
        df,
        int_cols=["return_quantity"],
        double_cols=["refund_amount"]
    )

    df = standardize_upper_case(
        df,
        ["return_status"]
    )

    return df


# ---------------------------------------------------------------------------
# Master Cleaning Orchestrator
# ---------------------------------------------------------------------------

def clean_all(
    valid_data: dict[str, DataFrame]
) -> dict[str, DataFrame]:

    pipeline = [
        ("customers", clean_customers),
        ("orders", clean_orders),
        ("order_items", clean_order_items),
        ("payments", clean_payments),
        ("products", clean_products),
        ("returns", clean_returns)
    ]

    cleaned_data = {}

    print("\n" + "=" * 65)
    print(
        f"{'DATASET':<16} | "
        f"{'INPUT ROWS':<12} | "
        f"{'OUTPUT ROWS':<12}"
    )
    print("=" * 65)

    for name, clean_fn in pipeline:

        if name not in valid_data:
            continue

        input_df = valid_data[name]
        input_count = input_df.count()

        cleaned_df = clean_fn(input_df)
        output_count = cleaned_df.count()

        cleaned_data[name] = cleaned_df

        print(
            f"{name:<16} | "
            f"{input_count:<12} | "
            f"{output_count:<12}"
        )

    print("=" * 65 + "\n")

    return cleaned_data
