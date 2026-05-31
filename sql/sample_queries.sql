-- Sample analytical questions for the Gold layer.
-- These examples use Spark SQL-style table names. If you read Parquet files
-- directly, register each Gold dataset as a temp view first.

-- 1. Daily revenue trend
SELECT
  order_date,
  total_revenue,
  order_count,
  total_items_sold,
  average_order_value
FROM gold_daily_sales
ORDER BY order_date;

-- 2. Top products by revenue
SELECT
  product_id,
  product_name,
  category,
  total_revenue,
  total_quantity_sold,
  order_count
FROM gold_product_revenue
ORDER BY total_revenue DESC
LIMIT 10;

-- 3. Revenue by category
SELECT
  category,
  ROUND(SUM(total_revenue), 2) AS category_revenue,
  SUM(total_quantity_sold) AS total_quantity_sold
FROM gold_product_revenue
GROUP BY category
ORDER BY category_revenue DESC;

-- 4. Customer lifetime spend
SELECT
  customer_id,
  customer_name,
  state,
  order_count,
  total_spend,
  first_order_date,
  last_order_date
FROM gold_customer_orders
ORDER BY total_spend DESC;

-- 5. Revenue by state
SELECT
  state,
  ROUND(SUM(total_spend), 2) AS revenue,
  SUM(order_count) AS order_count
FROM gold_customer_orders
GROUP BY state
ORDER BY revenue DESC;

-- 6. Average order value across the reporting period
SELECT
  ROUND(SUM(total_revenue) / SUM(order_count), 2) AS average_order_value
FROM gold_daily_sales;

-- 7. Order status breakdown from the Silver orders table
SELECT
  order_status,
  COUNT(*) AS order_count
FROM silver_orders
GROUP BY order_status
ORDER BY order_count DESC;
