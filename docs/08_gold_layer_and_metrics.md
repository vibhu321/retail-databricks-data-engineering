# 8. Gold Layer and Metrics

## Suggested tables
### `agg_daily_sales`
`sales_date`, `currency`, `order_count`, `gross_sales`, `average_order_value`, `completed_order_count`, `cancelled_order_count`.

### `agg_customer_metrics`
`customer_id`, `first_order_date`, `last_order_date`, `total_orders`, `lifetime_sales`, `is_repeat_customer`.

### `agg_product_performance`
Requires order-item detail: `product_id`, `product_name`, `units_sold`, `gross_revenue`, `distinct_orders`.

## Metric definitions
- Gross sales: sum of qualifying order totals; explicitly define included statuses.
- Order count: distinct order IDs.
- Average order value: gross sales / qualifying distinct orders.
- Repeat customer: at least two qualifying orders.
- Product revenue: quantity × unit price from order items.

For every Gold metric, document its definition, calculate it independently from Silver, compare results and explain intentional filters.
