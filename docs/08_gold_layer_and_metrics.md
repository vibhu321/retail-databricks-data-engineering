# 8. Gold Layer and Metrics

## Suggested tables
### `agg_daily_sales_starter`
`sales_date`, `currency`, `order_count`, `gross_sales`, `average_order_value`, `completed_order_count`, `cancelled_order_count`.

### `agg_customer_metrics_starter`
`customer_id`, `first_order_date`, `last_order_date`, `total_orders`, `lifetime_sales`, `is_repeat_customer`.

### `agg_product_performance_starter`
Requires order-item detail: `product_id`, `product_name`, `currency`, `units_sold`, `gross_revenue`, `distinct_orders`.

## Metric definitions
- Gross sales: sum of qualifying order totals; explicitly define included statuses.
- Order count: distinct order IDs.
- Average order value: gross sales / qualifying distinct orders.
- Qualifying statuses: `PAID`, `SHIPPED`, and `COMPLETED`; cancelled orders contribute only to the cancellation count.
- Repeat customer: at least two qualifying orders.
- Product revenue: quantity × unit price from order items.

Product performance is grouped by currency to avoid summing unlike currencies. Product revenue uses
order-line prices and qualifying order statuses; it may differ from order-header totals when discounts
or taxes are not represented in order items. `notebooks/04_gold_analytics.py` rebuilds all three
aggregate tables from Silver.

For every Gold metric, document its definition, calculate it independently from Silver, compare
results and explain intentional filters.
