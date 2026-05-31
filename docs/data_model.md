# Data Model

## Source Tables

### customers

One row per customer.

Columns:

- `customer_id`
- `customer_name`
- `email`
- `state`
- `created_at`

### products

One row per product.

Columns:

- `product_id`
- `product_name`
- `category`
- `unit_price`

### orders

One row per order.

Columns:

- `order_id`
- `customer_id`
- `order_date`
- `order_status`

### order_items

One row per product line item on an order.

Columns:

- `order_item_id`
- `order_id`
- `product_id`
- `quantity`
- `unit_price`

## Lakehouse Layers

### Bronze

Bronze stores the source CSV data as Parquet with ingestion metadata. This layer is closest to the raw input and is useful for replaying transformations.

Bronze datasets:

- `bronze/customers`
- `bronze/products`
- `bronze/orders`
- `bronze/order_items`

### Silver

Silver stores cleaned and standardized records. The starter transformations cast types, trim text fields, normalize selected values, remove duplicates, and filter invalid records.

Silver datasets:

- `silver/customers`
- `silver/products`
- `silver/orders`
- `silver/order_items`

### Gold

Gold stores analytics-ready aggregates for reporting and portfolio demonstrations.

#### gold_daily_sales

Grain: one row per `order_date`.

Example metrics:

- `total_revenue`
- `order_count`
- `total_items_sold`
- `average_order_value`

Validated row count: 9 rows from the generated demo dataset.

#### gold_product_revenue

Grain: one row per product.

Example metrics:

- `total_revenue`
- `total_quantity_sold`
- `order_count`

Validated row count: 6 rows from the generated demo dataset.

#### gold_customer_orders

Grain: one row per customer.

Example metrics:

- `order_count`
- `total_spend`
- `first_order_date`
- `last_order_date`

Validated row count: 8 rows from the generated demo dataset.
