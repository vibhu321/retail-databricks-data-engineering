-- Adjust catalog and schema names for your workspace.

-- Daily sales
SELECT
    TO_DATE(order_timestamp) AS sales_date,
    currency,
    COUNT(DISTINCT order_id) AS order_count,
    SUM(order_total) AS gross_sales,
    SUM(order_total) / COUNT(DISTINCT order_id) AS average_order_value
FROM <catalog>.<schema>.silver_orders
WHERE order_status IN ('PAID', 'SHIPPED', 'COMPLETED')
GROUP BY TO_DATE(order_timestamp), currency
ORDER BY sales_date;

-- Customer purchase metrics
SELECT
    customer_id,
    COUNT(DISTINCT order_id) AS total_orders,
    SUM(order_total) AS lifetime_sales,
    MIN(TO_DATE(order_timestamp)) AS first_order_date,
    MAX(TO_DATE(order_timestamp)) AS last_order_date
FROM <catalog>.<schema>.silver_orders
WHERE order_status IN ('PAID', 'SHIPPED', 'COMPLETED')
GROUP BY customer_id;

-- Order status distribution
SELECT order_status, COUNT(*) AS order_count, SUM(order_total) AS order_value
FROM <catalog>.<schema>.silver_orders
GROUP BY order_status
ORDER BY order_count DESC;
