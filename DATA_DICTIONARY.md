# Data Dictionary — NorthStar Commerce

All files are synthetic CSV extracts. Dates intentionally contain mixed formats in a small subset. Source files may contain duplicate keys, nulls, invalid values and orphan foreign keys.

| File | Grain (intended) | Key columns | Important fields |
|---|---|---|---|
| customers.csv | One customer record | customer_id | signup_date, city, state, customer_segment |
| products.csv | One product record | product_id | category, unit_cost, list_price, active_flag |
| orders.csv | One order header | order_id | customer_id, order_date, order_status, sales_channel, promised_delivery_date, actual_delivery_date |
| order_items.csv | One order line | line_item_id | order_id, product_id, quantity, unit_price, discount_pct |
| payments.csv | One payment attempt/transaction | payment_id | order_id, payment_date, payment_method, payment_status, payment_amount, transaction_ref |
| returns.csv | One return line/request | return_id | order_id, product_id, return_date, return_quantity, return_reason, refund_amount, return_status |

## Important modelling notes
- `orders` to `order_items` is one-to-many.
- `orders` to `payments` can be one-to-many because retries/split attempts exist.
- `orders` to `returns` can be one-to-many.
- Customer and product source files contain duplicate keys; define a survivorship rule.
- Do not join all raw tables together and then sum measures without controlling row multiplication.
- Define how cancelled orders, failed/pending payments, rejected/pending returns and invalid records affect each KPI.
- `discount_pct` is intended to be a fraction (e.g. 0.10 means 10%); values outside [0,1] are invalid.
- `actual_delivery_date` may be null for orders not yet delivered.
