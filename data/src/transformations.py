
from pyspark.sql import DataFrame
from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# Reusable Transformation Helpers
# ---------------------------------------------------------------------------

def _enrich_order_items(order_items: DataFrame) -> DataFrame:
    """Calculate gross amount, discount amount, and net amount per line item."""
    return (
        order_items
        .withColumn(
            "gross_amount",
            F.round(F.col("quantity") * F.col("unit_price"), 2)
        )
        .withColumn(
            "discount_amount",
            F.round(F.col("gross_amount") * F.col("discount_pct"), 2)
        )
        .withColumn(
            "net_amount",
            F.round(F.col("gross_amount") - F.col("discount_amount"), 2)
        )
    )


def _get_order_level_financials(
    orders: DataFrame,
    order_items: DataFrame
) -> DataFrame:
    """
    Aggregate order items before joining with orders.
    This prevents one-to-many join row multiplication.
    """
    enriched_items = _enrich_order_items(order_items)

    order_totals = (
        enriched_items
        .groupBy("order_id")
        .agg(
            F.count("line_item_id").alias("line_item_count"),
            F.sum("quantity").alias("total_units"),
            F.round(F.sum("gross_amount"), 2).alias("order_gross_amount"),
            F.round(F.sum("discount_amount"), 2).alias("order_discount_amount"),
            F.round(F.sum("net_amount"), 2).alias("order_net_amount"),
        )
    )

    return (
        orders
        .join(order_totals, on="order_id", how="left")
        .fillna({
            "line_item_count": 0,
            "total_units": 0,
            "order_gross_amount": 0.0,
            "order_discount_amount": 0.0,
            "order_net_amount": 0.0,
        })
    )


# ---------------------------------------------------------------------------
# 1. Sales Analysis
# ---------------------------------------------------------------------------

def transform_sales(data: dict[str, DataFrame]) -> DataFrame:
    """
    Daily sales analysis by date, channel, and order status.

    Delivered = recognized sales
    Processing / Shipped = pending order value
    Cancelled = cancelled order value
    Returned = returned order value
    """
    order_df = _get_order_level_financials(
        data["orders"],
        data["order_items"]
    )

    status = F.col("order_status")

    is_delivered = status == "Delivered"
    is_pending = status.isin("Processing", "Shipped")
    is_cancelled = status == "Cancelled"
    is_returned = status == "Returned"

    return (
        order_df
        .withColumn(
            "order_year_month",
            F.date_format("order_date", "yyyy-MM")
        )
        .groupBy(
            "order_date",
            "order_year_month",
            "sales_channel",
            "order_status"
        )
        .agg(
            F.count("order_id").alias("total_orders"),

            F.sum(
                F.when(is_delivered, 1).otherwise(0)
            ).alias("delivered_orders"),

            F.sum(
                F.when(is_pending, 1).otherwise(0)
            ).alias("pending_orders"),

            F.sum(
                F.when(is_cancelled, 1).otherwise(0)
            ).alias("cancelled_orders"),

            F.sum(
                F.when(is_returned, 1).otherwise(0)
            ).alias("returned_orders"),

            F.sum(
                F.when(is_delivered, F.col("total_units")).otherwise(0)
            ).alias("units_sold"),

            F.round(
                F.sum(
                    F.when(
                        is_delivered,
                        F.col("order_gross_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("gross_sales"),

            F.round(
                F.sum(
                    F.when(
                        is_delivered,
                        F.col("order_discount_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("total_discounts"),

            F.round(
                F.sum(
                    F.when(
                        is_delivered,
                        F.col("order_net_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("net_sales"),

            F.round(
                F.sum(
                    F.when(
                        is_pending,
                        F.col("order_net_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("pending_order_value"),

            F.round(
                F.sum(
                    F.when(
                        is_cancelled,
                        F.col("order_net_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("cancelled_order_value"),

            F.round(
                F.sum(
                    F.when(
                        is_returned,
                        F.col("order_net_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("returned_order_value"),
        )
        .orderBy("order_date", "sales_channel", "order_status")
    )


# ---------------------------------------------------------------------------
# 2. Customer Analysis
# ---------------------------------------------------------------------------

def transform_customers(data: dict[str, DataFrame]) -> DataFrame:
    """
    Customer-level metrics.

    Customer spending, AOV, and repeat-customer flag
    are calculated using Delivered orders only.
    """
    customers = data["customers"].drop("quality_issues")

    order_df = _get_order_level_financials(
        data["orders"],
        data["order_items"]
    )

    status = F.col("order_status")

    is_delivered = status == "Delivered"
    is_pending = status.isin("Processing", "Shipped")
    is_cancelled = status == "Cancelled"
    is_returned = status == "Returned"

    customer_orders = (
        order_df
        .groupBy("customer_id")
        .agg(
            F.count("order_id").alias("total_orders_placed"),

            F.sum(
                F.when(is_delivered, 1).otherwise(0)
            ).alias("completed_orders"),

            F.sum(
                F.when(is_pending, 1).otherwise(0)
            ).alias("pending_orders"),

            F.sum(
                F.when(is_cancelled, 1).otherwise(0)
            ).alias("cancelled_orders"),

            F.sum(
                F.when(is_returned, 1).otherwise(0)
            ).alias("returned_orders"),

            F.round(
                F.sum(
                    F.when(
                        is_delivered,
                        F.col("order_gross_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("total_gross_spend"),

            F.round(
                F.sum(
                    F.when(
                        is_delivered,
                        F.col("order_net_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("total_net_spend"),

            F.round(
                F.sum(
                    F.when(
                        is_pending,
                        F.col("order_net_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("pending_order_value"),

            F.min(
                F.when(is_delivered, F.col("order_date"))
            ).alias("first_order_date"),

            F.max(
                F.when(is_delivered, F.col("order_date"))
            ).alias("last_order_date"),
        )
    )

    return (
        customers
        .join(customer_orders, on="customer_id", how="left")
        .fillna({
            "total_orders_placed": 0,
            "completed_orders": 0,
            "pending_orders": 0,
            "cancelled_orders": 0,
            "returned_orders": 0,
            "total_gross_spend": 0.0,
            "total_net_spend": 0.0,
            "pending_order_value": 0.0,
        })
        .withColumn(
            "avg_order_value",
            F.when(
                F.col("completed_orders") > 0,
                F.round(
                    F.col("total_net_spend") /
                    F.col("completed_orders"), 2
                )
            ).otherwise(0.0)
        )
        .withColumn(
            "is_repeat_customer",
            F.col("completed_orders") > 1
        )
    )


# ---------------------------------------------------------------------------
# 3. Product Performance
# ---------------------------------------------------------------------------

def transform_products(data: dict[str, DataFrame]) -> DataFrame:
    """
    Product-level revenue and profit analysis.

    Only Delivered orders are counted as sales.
    Missing unit_cost is not treated as zero.
    """
    products = data["products"].drop("quality_issues")

    enriched_items = _enrich_order_items(data["order_items"])

    delivered_orders = (
        data["orders"]
        .filter(F.col("order_status") == "Delivered")
        .select("order_id")
        .distinct()
    )

    valid_sales_items = (
        enriched_items
        .join(delivered_orders, on="order_id", how="inner")
        .join(
            products.select("product_id", "unit_cost"),
            on="product_id",
            how="left"
        )
        .withColumn(
            "item_cogs",
            F.when(
                F.col("unit_cost").isNotNull(),
                F.round(
                    F.col("quantity") * F.col("unit_cost"), 2
                )
            )
        )
        .withColumn(
            "item_profit",
            F.when(
                F.col("unit_cost").isNotNull(),
                F.round(
                    F.col("net_amount") - F.col("item_cogs"), 2
                )
            )
        )
    )

    product_metrics = (
        valid_sales_items
        .groupBy("product_id")
        .agg(
            F.countDistinct("order_id").alias("distinct_orders"),

            F.sum("quantity").alias("total_quantity_sold"),

            F.round(
                F.sum("gross_amount"), 2
            ).alias("gross_revenue"),

            F.round(
                F.sum("discount_amount"), 2
            ).alias("total_discount_given"),

            F.round(
                F.sum("net_amount"), 2
            ).alias("net_revenue"),

            F.sum(
                F.when(
                    F.col("unit_cost").isNull(), 1
                ).otherwise(0)
            ).alias("missing_cost_lines"),

            F.round(
                F.sum("item_cogs"), 2
            ).alias("calculated_cogs"),

            F.round(
                F.sum("item_profit"), 2
            ).alias("calculated_profit"),
        )
        .withColumn(
            "total_cogs",
            F.when(
                F.col("missing_cost_lines") == 0,
                F.col("calculated_cogs")
            )
        )
        .withColumn(
            "gross_profit",
            F.when(
                F.col("missing_cost_lines") == 0,
                F.col("calculated_profit")
            )
        )
        .drop("calculated_cogs", "calculated_profit")
    )

    return (
        products
        .join(product_metrics, on="product_id", how="left")
        .fillna({
            "distinct_orders": 0,
            "total_quantity_sold": 0,
            "gross_revenue": 0.0,
            "total_discount_given": 0.0,
            "net_revenue": 0.0,
            "missing_cost_lines": 0,
        })
        .withColumn(
            "profit_margin_pct",
            F.when(
                (F.col("net_revenue") > 0) &
                (F.col("missing_cost_lines") == 0),
                F.round(
                    (F.col("gross_profit") /
                     F.col("net_revenue")) * 100, 2
                )
            )
        )
        .withColumn(
            "cost_data_complete",
            F.col("missing_cost_lines") == 0
        )
    )


# ---------------------------------------------------------------------------
# 4. Unmatched Product Analysis
# ---------------------------------------------------------------------------

def transform_unmatched_products(
    data: dict[str, DataFrame]
) -> DataFrame:
    """
    Identifies delivered order items whose product_id
    does not exist in the validated and cleaned product master.

    These records are reported separately and are not discarded
    or incorrectly assigned to valid products.
    """
    enriched_items = _enrich_order_items(data["order_items"])

    delivered_orders = (
        data["orders"]
        .filter(F.col("order_status") == "Delivered")
        .select("order_id")
        .distinct()
    )

    delivered_items = (
        enriched_items
        .join(delivered_orders, on="order_id", how="inner")
    )

    valid_product_ids = (
        data["products"]
        .select("product_id")
        .distinct()
    )

    unmatched_items = delivered_items.join(
        valid_product_ids,
        on="product_id",
        how="left_anti"
    )

    return (
        unmatched_items
        .groupBy("product_id")
        .agg(
            F.count("line_item_id").alias("unmatched_lines"),

            F.countDistinct("order_id").alias("affected_orders"),

            F.sum("quantity").alias("unmatched_units"),

            F.round(
                F.sum("gross_amount"), 2
            ).alias("unmatched_gross_amount"),

            F.round(
                F.sum("discount_amount"), 2
            ).alias("unmatched_discount"),

            F.round(
                F.sum("net_amount"), 2
            ).alias("unmatched_net_revenue"),
        )
        .withColumn(
            "mapping_status",
            F.lit("UNMATCHED / REJECTED PRODUCT")
        )
        .orderBy(F.desc("unmatched_net_revenue"))
    )


# ---------------------------------------------------------------------------
# 5. Payment Analysis
# ---------------------------------------------------------------------------

def transform_payments(data: dict[str, DataFrame]) -> DataFrame:
    """
    Payment analysis by payment method and payment status.
    """
    payments = data["payments"]

    return (
        payments
        .groupBy("payment_method", "payment_status")
        .agg(
            F.count("payment_id").alias("transaction_count"),

            F.countDistinct("order_id").alias("distinct_orders"),

            F.round(
                F.sum("payment_amount"), 2
            ).alias("total_amount"),

            F.round(
                F.sum(
                    F.when(
                        F.col("payment_status") == "SUCCESS",
                        F.col("payment_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("successful_collected_amount"),

            F.round(
                F.sum(
                    F.when(
                        F.col("payment_status") == "FAILED",
                        F.col("payment_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("failed_amount"),

            F.round(
                F.sum(
                    F.when(
                        F.col("payment_status") == "PENDING",
                        F.col("payment_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("pending_amount"),

            F.round(
                F.sum(
                    F.when(
                        F.col("payment_status") == "REFUNDED",
                        F.col("payment_amount")
                    ).otherwise(0.0)
                ), 2
            ).alias("refunded_payment_amount"),

            F.round(
                F.avg("payment_amount"), 2
            ).alias("avg_transaction_amount"),
        )
        .orderBy("payment_method", "payment_status")
    )


# ---------------------------------------------------------------------------
# 6. Returns Analysis
# ---------------------------------------------------------------------------

def transform_returns(data: dict[str, DataFrame]) -> DataFrame:
    """
    Return analysis by product, reason, and return status.
    Separates confirmed refunds from total recorded refund amounts.
    """
    returns = data["returns"]

    products = data["products"].select(
        "product_id",
        "product_name",
        "category"
    )

    return (
        returns
        .join(products, on="product_id", how="left")
        .groupBy(
            "product_id",
            "product_name",
            "category",
            "return_reason",
            "return_status"
        )
        .agg(
            F.count("return_id").alias("return_count"),

            F.countDistinct("order_id").alias("affected_orders"),

            F.sum("return_quantity").alias("total_returned_units"),

            F.round(
                F.sum(
                    F.when(
                        F.col("return_status") == "REFUNDED",
                        F.coalesce(
                            F.col("refund_amount"),
                            F.lit(0.0)
                        )
                    ).otherwise(0.0)
                ), 2
            ).alias("confirmed_refund_amount"),

            F.round(
                F.sum(
                    F.coalesce(
                        F.col("refund_amount"),
                        F.lit(0.0)
                    )
                ), 2
            ).alias("total_recorded_refund_amount"),
        )
        .orderBy(F.desc("return_count"), "product_id")
    )


# ---------------------------------------------------------------------------
# 7. Delivery Analysis
# ---------------------------------------------------------------------------

def transform_delivery(data: dict[str, DataFrame]) -> DataFrame:
    """
    Delivery SLA analysis by shipping state and order status.

    Separates cancelled, returned, processing, in-transit,
    on-time, delayed, and missing delivery information.
    """
    orders = data["orders"]

    has_delivery_dates = (
        F.col("order_date").isNotNull() &
        F.col("actual_delivery_date").isNotNull()
    )

    has_sla_dates = (
        F.col("promised_delivery_date").isNotNull() &
        F.col("actual_delivery_date").isNotNull()
    )

    status = F.col("order_status")

    orders_with_sla = (
        orders
        .withColumn(
            "delivery_days",
            F.when(
                has_delivery_dates,
                F.datediff(
                    "actual_delivery_date",
                    "order_date"
                )
            )
        )
        .withColumn(
            "delay_days",
            F.when(
                has_sla_dates,
                F.datediff(
                    "actual_delivery_date",
                    "promised_delivery_date"
                )
            )
        )
        .withColumn(
            "sla_status",
            F.when(
                status == "Cancelled",
                F.lit("Cancelled")
            )
            .when(
                status == "Returned",
                F.lit("Returned")
            )
            .when(
                status == "Processing",
                F.lit("Processing")
            )
            .when(
                status == "Shipped",
                F.lit("In Transit")
            )
            .when(
                (status == "Delivered") & (~has_sla_dates),
                F.lit("Missing Delivery Information")
            )
            .when(
                (status == "Delivered") &
                (F.col("actual_delivery_date") <=
                 F.col("promised_delivery_date")),
                F.lit("On-Time")
            )
            .when(
                status == "Delivered",
                F.lit("Delayed")
            )
            .otherwise(F.lit("Unknown Status"))
        )
    )

    return (
        orders_with_sla
        .groupBy(
            "shipping_state",
            "order_status",
            "sla_status"
        )
        .agg(
            F.count("order_id").alias("order_count"),

            F.round(
                F.avg("delivery_days"), 2
            ).alias("avg_delivery_days"),

            F.round(
                F.avg("delay_days"), 2
            ).alias("avg_delay_days"),

            F.sum(
                F.when(
                    F.col("sla_status") == "On-Time", 1
                ).otherwise(0)
            ).alias("on_time_orders"),

            F.sum(
                F.when(
                    F.col("sla_status") == "Delayed", 1
                ).otherwise(0)
            ).alias("delayed_orders"),
        )
        .orderBy(
            "shipping_state",
            "order_status",
            "sla_status"
        )
    )


# ---------------------------------------------------------------------------
# Master Transformation Orchestrator
# ---------------------------------------------------------------------------

def transform_all(
    cleaned_data: dict[str, DataFrame]
) -> dict[str, DataFrame]:
    """
    Generates seven Power BI-ready analytical DataFrames.
    Prints record counts and schemas.
    """
    transformed_data = {
        "sales_analysis": transform_sales(cleaned_data),
        "customer_analysis": transform_customers(cleaned_data),
        "product_performance": transform_products(cleaned_data),
        "unmatched_product_analysis": transform_unmatched_products(cleaned_data),
        "payment_analysis": transform_payments(cleaned_data),
        "returns_analysis": transform_returns(cleaned_data),
        "delivery_analysis": transform_delivery(cleaned_data),
    }

    print("\n" + "=" * 75)
    print("TRANSFORMATION SUMMARY (POWER BI ANALYTICAL TABLES)")
    print("=" * 75)

    for table_name, df in transformed_data.items():
        row_count = df.count()

        print(
            f"\n>>> {table_name.upper()} | "
            f"Record Count: {row_count}"
        )

        df.printSchema()

    print("=" * 75 + "\n")

    return transformed_data
