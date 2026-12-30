# 4. Data Dictionary and Source Contracts

Use synthetic data. These columns define version 1.

## order_items.csv
| Column | Type | Required | Description |
|---|---|---:|---|
| order_item_id | string | Yes | Stable order-line key |
| order_id | string | Yes | Parent order key |
| product_id | string | Yes | Referenced product key |
| quantity | integer | Yes | Ordered quantity |
| unit_price | decimal(12,2) | Yes | Unit price at order time |
| updated_at | timestamp | Yes | Source update timestamp |

## customers.csv
| Column | Type | Required | Description |
|---|---|---:|---|
| customer_id | string | Yes | Stable customer key |
| first_name | string | No | First name |
| last_name | string | No | Last name |
| email | string | No | Synthetic email |
| city | string | No | City |
| country | string | No | Country |
| updated_at | timestamp | Yes | Source update timestamp |

## products.csv
| Column | Type | Required | Description |
|---|---|---:|---|
| product_id | string | Yes | Stable product key |
| product_name | string | Yes | Product name |
| category | string | No | Category |
| unit_price | decimal(12,2) | Yes | Current unit price |
| is_active | boolean | Yes | Active flag |
| updated_at | timestamp | Yes | Source update timestamp |

## orders.csv
| Column | Type | Required | Description |
|---|---|---:|---|
| order_id | string | Yes | Stable order key |
| customer_id | string | Yes | Customer key |
| order_timestamp | timestamp | Yes | Order event time |
| order_status | string | Yes | CREATED, PAID, SHIPPED, COMPLETED, CANCELLED |
| currency | string | Yes | Currency code |
| order_total | decimal(12,2) | Yes | Order amount |
| updated_at | timestamp | Yes | Source update timestamp |

## payments.csv
| Column | Type | Required | Description |
|---|---|---:|---|
| payment_id | string | Yes | Payment event key |
| order_id | string | Yes | Related order key |
| payment_timestamp | timestamp | Yes | Payment event time |
| payment_method | string | No | Synthetic method |
| payment_status | string | Yes | AUTHORIZED, CAPTURED, FAILED, REFUNDED |
| payment_amount | decimal(12,2) | Yes | Payment amount |
| updated_at | timestamp | Yes | Source update timestamp |

## Rules
Business keys cannot be null/blank. Amounts cannot be negative unless a refund convention is explicitly defined. Timestamps must parse. Status values must belong to documented domains. Payments must reference orders and orders must reference customers.

## Product revenue caveat
Order headers do not provide product-level revenue. Add `order_items.csv` with `order_item_id`, `order_id`, `product_id`, `quantity`, `unit_price`, `updated_at` before building reliable product performance metrics.
