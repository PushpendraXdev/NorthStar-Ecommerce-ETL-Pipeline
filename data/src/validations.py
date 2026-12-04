from pyspark.sql import DataFrame, Window
from pyspark.sql import functions as F


# ---------------------------------------------------------------------------
# Common validation helpers
# ------------------------------------A---------------------------------------

def _is_blank(col_name: str):
    return F.col(col_name).isNull() | (
        F.trim(F.col(col_name).cast("string")) == ""
    )


def _is_valid_date(col_name: str):
    """
    Accepts either yyyy-MM-dd or dd/MM/yyyy.
    try_to_date returns NULL for malformed values instead of raising an error.
    """
    return F.coalesce(
        F.try_to_date(F.col(col_name), "yyyy-MM-dd"),
        F.try_to_date(F.col(col_name), "dd/MM/yyyy")
    ).isNotNull()


def _is_invalid_number(
    col_name: str,
    data_type: str,
    min_value=None,
    max_value=None,
    allow_null: bool = False
):
    """Safely casts a value and checks whether it is within the given bounds."""
    raw_blank = _is_blank(col_name)
    value = F.expr(
        f"try_cast(trim(cast(`{col_name}` as string)) AS {data_type})"
    )

    invalid = F.lit(False) if allow_null else raw_blank
    invalid = invalid | ((~raw_blank) & value.isNull())

    if min_value is not None:
        invalid = invalid | (value.isNotNull() & (value < min_value))

    if max_value is not None:
        invalid = invalid | (value.isNotNull() & (value > max_value))

    return invalid


def _split_valid_invalid(
    df: DataFrame,
    pk_col: str,
    hard_rules: list,
    soft_rules: list | None = None
) -> tuple[DataFrame, DataFrame]:
    """
    - Rejects NULL/blank primary keys and every row in a duplicate-PK group.
    - Hard rule failures go to invalid_df with a 'reason' column.
    - Soft rule warnings remain in valid_df in 'quality_issues'.
    - Original data values are not modified.
    """
    is_null_pk = _is_blank(pk_col)
    pk_window = Window.partitionBy(pk_col)

    df_pk = df.withColumn(
        "_pk_count",
        F.when(
            ~is_null_pk,
            F.count(pk_col).over(pk_window)
        ).otherwise(F.lit(0))
    )

    all_hard_rules = [
        F.when(is_null_pk, F.lit(f"Missing {pk_col}")),
        F.when(
            F.col("_pk_count") > 1,
            F.lit(f"Duplicate {pk_col}")
        ),
        *hard_rules
    ]

    df_checked = (
        df_pk
        .withColumn(
            "_hard_reasons",
            F.array_compact(F.array(*all_hard_rules))
        )
        .withColumn(
            "_soft_warnings",
            F.array_compact(F.array(*(soft_rules or [])))
        )
    )

    valid_df = (
        df_checked
        .filter(F.size("_hard_reasons") == 0)
        .withColumn(
            "quality_issues",
            F.when(
                F.size("_soft_warnings") > 0,
                F.concat_ws(", ", F.col("_soft_warnings"))
            ).otherwise(F.lit(None).cast("string"))
        )
        .drop("_pk_count", "_hard_reasons", "_soft_warnings")
    )

    invalid_df = (
        df_checked
        .filter(F.size("_hard_reasons") > 0)
        .withColumn(
            "reason",
            F.concat_ws(", ", F.col("_hard_reasons"))
        )
        .drop("_pk_count", "_hard_reasons", "_soft_warnings")
    )

    return valid_df, invalid_df


def _apply_foreign_key_checks(
    child_df: DataFrame,
    fk_checks: list[tuple[str, DataFrame, str, str]]
) -> tuple[DataFrame, DataFrame]:
    """
    Checks all foreign keys for one child table independently.

    fk_checks format:
        (child_fk_column, original_parent_df, parent_key_column, reason)

    IMPORTANT:
    - Parent keys come from the ORIGINAL parent DataFrame, not its valid subset.
    - This checks whether the referenced ID exists, independently of other
      quality problems in the parent row.
    - All FK checks run against the same child_df, so one failed FK does not
      prevent the other FK checks from running.
    - Multiple FK failures on one row are combined into one 'reason'.
    """
    checked = child_df
    fk_reason_expressions = []
    helper_columns = []

    for index, (fk_col, parent_df, parent_key, reason) in enumerate(fk_checks):
        parent_key_alias = f"_fk_parent_key_{index}"
        parent_found_alias = f"_fk_parent_found_{index}"

        parent_keys = (
            parent_df
            .select(F.col(parent_key).alias(parent_key_alias))
            .filter(
                F.col(parent_key_alias).isNotNull()
                & (
                    F.trim(F.col(parent_key_alias).cast("string")) != ""
                )
            )
            .distinct()
            .withColumn(parent_found_alias, F.lit(True))
        )

        checked = checked.join(
            parent_keys,
            checked[fk_col] == parent_keys[parent_key_alias],
            "left"
        )

        fk_reason_expressions.append(
            F.when(
                F.col(parent_found_alias).isNull(),
                F.lit(reason)
            )
        )

        helper_columns.extend([parent_key_alias, parent_found_alias])

    checked = checked.withColumn(
        "_fk_reasons",
        F.array_compact(F.array(*fk_reason_expressions))
    )

    valid_fk = (
        checked
        .filter(F.size("_fk_reasons") == 0)
        .drop("_fk_reasons", *helper_columns)
    )

    invalid_fk = (
        checked
        .filter(F.size("_fk_reasons") > 0)
        .withColumn(
            "reason",
            F.concat_ws(", ", F.col("_fk_reasons"))
        )
        .drop("_fk_reasons", "quality_issues", *helper_columns)
    )

    return valid_fk, invalid_fk


# ---------------------------------------------------------------------------
# Table-level validation functions
# ---------------------------------------------------------------------------

def customer_validation(
    customers: DataFrame
) -> tuple[DataFrame, DataFrame]:

    valid_segments = ["Regular", "Premium", "New", "Business"]

    hard_rules = [
        F.when(
            ~_is_valid_date("signup_date"),
            F.lit("Invalid signup_date")
        ),
        F.when(
            F.col("customer_segment").isNull()
            | (~F.trim(F.col("customer_segment")).isin(valid_segments)),
            F.lit("Invalid or Unknown customer_segment")
        )
    ]

    soft_rules = [
        F.when(_is_blank("email"), F.lit("Missing email")),
        F.when(_is_blank("city"), F.lit("Missing city"))
    ]

    return _split_valid_invalid(
        customers,
        "customer_id",
        hard_rules,
        soft_rules
    )


def orders_validation(
    orders: DataFrame
) -> tuple[DataFrame, DataFrame]:

    # These values were checked against the actual dataset's distinct values.
    valid_statuses = [
        "Processing",
        "Shipped",
        "Delivered",
        "Cancelled",
        "Returned"
    ]

    hard_rules = [
        F.when(
            _is_blank("customer_id"),
            F.lit("Missing customer_id")
        ),
        F.when(
            ~_is_valid_date("order_date"),
            F.lit("Invalid order_date")
        ),
        F.when(
            ~_is_valid_date("promised_delivery_date"),
            F.lit("Invalid promised_delivery_date")
        ),
        F.when(
            F.col("order_status").isNull()
            | (~F.trim(F.col("order_status")).isin(valid_statuses)),
            F.lit("Invalid order_status")
        ),
        F.when(
            (F.trim(F.col("order_status")) == "Delivered")
            & (~_is_valid_date("actual_delivery_date")),
            F.lit("Missing or invalid actual_delivery_date for Delivered order")
        )
    ]

    if "total_amount" in orders.columns:
        hard_rules.append(
            F.when(
                _is_invalid_number(
                    "total_amount",
                    "DOUBLE",
                    min_value=0
                ),
                F.lit("Invalid total_amount")
            )
        )

    soft_rules = [
        F.when(_is_blank("sales_channel"), F.lit("Missing sales_channel")),
        F.when(_is_blank("shipping_city"), F.lit("Missing shipping_city")),
        F.when(_is_blank("shipping_state"), F.lit("Missing shipping_state"))
    ]

    return _split_valid_invalid(
        orders,
        "order_id",
        hard_rules,
        soft_rules
    )


def order_items_validation(
    order_items: DataFrame
) -> tuple[DataFrame, DataFrame]:

    hard_rules = [
        F.when(
            _is_blank("order_id"),
            F.lit("Missing order_id")
        ),
        F.when(
            _is_blank("product_id"),
            F.lit("Missing product_id")
        ),
        F.when(
            _is_invalid_number("quantity", "INT", min_value=1),
            F.lit("Invalid quantity (must be integer >= 1)")
        ),
        F.when(
            _is_invalid_number("unit_price", "DOUBLE", min_value=0),
            F.lit("Invalid unit_price (must be >= 0)")
        ),
        F.when(
            _is_invalid_number(
                "discount_pct",
                "DOUBLE",
                min_value=0,
                max_value=1
            ),
            F.lit("Invalid discount_pct (must be between 0 and 1)")
        )
    ]

    return _split_valid_invalid(
        order_items,
        "line_item_id",
        hard_rules
    )


def products_validation(
    products: DataFrame
) -> tuple[DataFrame, DataFrame]:

    unit_cost_num = F.expr(
        "try_cast(trim(cast(`unit_cost` as string)) AS DOUBLE)"
    )
    list_price_num = F.expr(
        "try_cast(trim(cast(`list_price` as string)) AS DOUBLE)"
    )

    hard_rules = [
        F.when(
            _is_blank("product_name"),
            F.lit("Missing product_name")
        ),
        F.when(
            _is_invalid_number("unit_cost", "DOUBLE", min_value=0),
            F.lit("Invalid unit_cost (must be >= 0)")
        ),
        F.when(
            _is_invalid_number("list_price", "DOUBLE", min_value=0.01),
            F.lit("Invalid list_price (must be > 0)")
        ),
        F.when(
            F.col("active_flag").isNull()
            | (~F.upper(F.trim(F.col("active_flag"))).isin(["Y", "N"])),
            F.lit("Invalid active_flag (must be Y or N)")
        )
    ]

    soft_rules = [
        F.when(_is_blank("category"), F.lit("Missing category")),
        F.when(
            unit_cost_num.isNotNull()
            & list_price_num.isNotNull()
            & (list_price_num < unit_cost_num),
            F.lit("list_price is less than unit_cost")
        )
    ]

    return _split_valid_invalid(
        products,
        "product_id",
        hard_rules,
        soft_rules
    )


def payments_validation(
    payments: DataFrame
) -> tuple[DataFrame, DataFrame]:

    valid_statuses = ["SUCCESS", "PENDING", "FAILED", "REFUNDED"]

    hard_rules = [
        F.when(
            _is_blank("order_id"),
            F.lit("Missing order_id")
        ),
        F.when(
            ~_is_valid_date("payment_date"),
            F.lit("Invalid payment_date")
        ),
        F.when(
            _is_invalid_number(
                "payment_amount",
                "DOUBLE",
                min_value=0.01
            ),
            F.lit("Invalid payment_amount (must be > 0)")
        ),
        F.when(
            F.col("payment_status").isNull()
            | (
                ~F.upper(F.trim(F.col("payment_status"))).isin(valid_statuses)
            ),
            F.lit("Invalid payment_status")
        )
    ]

    soft_rules = [
        F.when(_is_blank("payment_method"), F.lit("Missing payment_method")),
        F.when(_is_blank("transaction_ref"), F.lit("Missing transaction_ref"))
    ]

    return _split_valid_invalid(
        payments,
        "payment_id",
        hard_rules,
        soft_rules
    )


def returns_validation(
    returns: DataFrame
) -> tuple[DataFrame, DataFrame]:

    valid_statuses = [
        "PENDING",
        "APPROVED",
        "PICKED UP",
        "REFUNDED",
        "REJECTED"
    ]
    norm_status = F.upper(F.trim(F.col("return_status")))

    hard_rules = [
        F.when(
            _is_blank("order_id"),
            F.lit("Missing order_id")
        ),
        F.when(
            _is_blank("product_id"),
            F.lit("Missing product_id")
        ),
        F.when(
            ~_is_valid_date("return_date"),
            F.lit("Invalid return_date")
        ),
        F.when(
            _is_invalid_number("return_quantity", "INT", min_value=1),
            F.lit("Invalid return_quantity (must be integer >= 1)")
        ),
        F.when(
            F.col("return_status").isNull()
            | (~norm_status.isin(valid_statuses)),
            F.lit("Invalid return_status")
        ),
        # Non-refunded returns may have NULL refund_amount, but not malformed
        # or negative values.
        F.when(
            _is_invalid_number(
                "refund_amount",
                "DOUBLE",
                min_value=0,
                allow_null=True
            ),
            F.lit("Invalid or negative refund_amount")
        ),
        # A refunded return must have a refund amount.
        F.when(
            (norm_status == "REFUNDED") & _is_blank("refund_amount"),
            F.lit("Missing refund_amount for Refunded return")
        )
    ]

    soft_rules = [
        F.when(_is_blank("return_reason"), F.lit("Missing return_reason"))
    ]

    return _split_valid_invalid(
        returns,
        "return_id",
        hard_rules,
        soft_rules
    )


# ---------------------------------------------------------------------------
# Run all validations
# ---------------------------------------------------------------------------

def validate_all(
    customers: DataFrame,
    orders: DataFrame,
    order_items: DataFrame,
    payments: DataFrame,
    products: DataFrame,
    returns: DataFrame
) -> tuple[dict, dict]:

    # First perform each table's own primary-key and column-level checks.
    cust_valid, cust_invalid = customer_validation(customers)
    ord_valid, ord_invalid = orders_validation(orders)
    orit_valid, orit_invalid = order_items_validation(order_items)
    pay_valid, pay_invalid = payments_validation(payments)
    pro_valid, pro_invalid = products_validation(products)
    ret_valid, ret_invalid = returns_validation(returns)

    valid = {
        "customers": cust_valid,
        "orders": ord_valid,
        "order_items": orit_valid,
        "payments": pay_valid,
        "products": pro_valid,
        "returns": ret_valid
    }

    invalid = {
        "customers": cust_invalid,
        "orders": ord_invalid,
        "order_items": orit_invalid,
        "payments": pay_invalid,
        "products": pro_invalid,
        "returns": ret_invalid
    }

    # Foreign-key existence checks.
    # Use ORIGINAL parent DataFrames so that a separate quality issue in a
    # parent row does not automatically cascade and reject its child records.
    #
    # Each child table's FK checks are evaluated together. If one row violates
    # multiple FKs, all corresponding reasons are combined into one reason.

    # ORDERS -> CUSTOMERS
    valid["orders"], fk_invalid = _apply_foreign_key_checks(
        valid["orders"],
        [
            (
                "customer_id",
                customers,
                "customer_id",
                "Invalid customer_id: customer does not exist"
            )
        ]
    )
    invalid["orders"] = invalid["orders"].unionByName(fk_invalid)

    # ORDER_ITEMS -> ORDERS and PRODUCTS
    valid["order_items"], fk_invalid = _apply_foreign_key_checks(
        valid["order_items"],
        [
            (
                "order_id",
                orders,
                "order_id",
                "Invalid order_id: order does not exist"
            ),
            (
                "product_id",
                products,
                "product_id",
                "Invalid product_id: product does not exist"
            )
        ]
    )
    invalid["order_items"] = invalid["order_items"].unionByName(fk_invalid)

    # PAYMENTS -> ORDERS
    valid["payments"], fk_invalid = _apply_foreign_key_checks(
        valid["payments"],
        [
            (
                "order_id",
                orders,
                "order_id",
                "Invalid order_id: order does not exist"
            )
        ]
    )
    invalid["payments"] = invalid["payments"].unionByName(fk_invalid)

    # RETURNS -> ORDERS and PRODUCTS
    valid["returns"], fk_invalid = _apply_foreign_key_checks(
        valid["returns"],
        [
            (
                "order_id",
                orders,
                "order_id",
                "Invalid order_id: order does not exist"
            ),
            (
                "product_id",
                products,
                "product_id",
                "Invalid product_id: product does not exist"
            )
        ]
    )
    invalid["returns"] = invalid["returns"].unionByName(fk_invalid)

    return valid, invalid
