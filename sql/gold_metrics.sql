-- Databricks SQL examples for the isolated starter tables.

-- Daily sales by transaction date and currency.
SELECT
    sales_date,
    currency,
    order_count,
    gross_sales,
    average_order_value,
    completed_order_count,
    cancelled_order_count
FROM workspace.retail_lakehouse.agg_daily_sales_starter
ORDER BY sales_date, currency;

-- Qualifying lifetime customer metrics.
SELECT
    customer_id,
    first_order_date,
    last_order_date,
    total_orders,
    lifetime_sales,
    is_repeat_customer
FROM workspace.retail_lakehouse.agg_customer_metrics_starter
ORDER BY lifetime_sales DESC, customer_id;

-- Product performance is separated by currency.
SELECT
    product_id,
    product_name,
    currency,
    units_sold,
    gross_revenue,
    distinct_orders
FROM workspace.retail_lakehouse.agg_product_performance_starter
ORDER BY gross_revenue DESC, product_id, currency;

-- Status distribution from validated order headers.
SELECT
    order_status,
    currency,
    COUNT(*) AS order_count,
    SUM(order_total) AS order_value
FROM workspace.retail_lakehouse.silver_orders_starter
GROUP BY order_status, currency
ORDER BY order_count DESC, order_status, currency;
