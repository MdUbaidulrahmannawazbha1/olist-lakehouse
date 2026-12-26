# Databricks notebook source
# MAGIC %md
# MAGIC # 05 - Gold
# MAGIC Builds a star schema from silver, plus three small tables for the dashboard.
# MAGIC
# MAGIC | Table | One row per |
# MAGIC |---|---|
# MAGIC | `dim_date` | day |
# MAGIC | `dim_customer` | customer **address version** (SCD Type 2) |
# MAGIC | `dim_product`, `dim_seller` | product, seller |
# MAGIC | `fact_order_items` | item in an order |
# MAGIC | `fact_orders` | order |
# MAGIC
# MAGIC Every table is rebuilt from silver on each run, so the result depends only on silver.
# MAGIC Key `-1` means "unknown": the fact row is kept even when its product or seller is missing.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------


def build(table, query):
    spark.sql(query).write.format("delta").mode("overwrite") \
        .option("overwriteSchema", True).saveAsTable(f"{GOLD}.{table}")
    print(f"{table:<24}{spark.table(f'{GOLD}.{table}').count():>10,} rows")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Customer history (SCD Type 2)
# MAGIC Olist gives a customer a new `customer_id` for every order, with the address used that time.
# MAGIC `customer_unique_id` identifies the person. Putting a person's orders in time order shows
# MAGIC when their address changed, so the history here is real, not simulated.

# COMMAND ----------

build("dim_customer", f"""
WITH addresses AS (
    -- Two orders in the same second: min() always keeps the same address.
    SELECT c.customer_unique_id, o.order_purchase_timestamp AS seen_at,
           min(struct(c.customer_zip_code_prefix AS zip_code_prefix,
                      c.customer_city AS city, c.customer_state AS state)) AS address
    FROM {SILVER}.orders o
    JOIN {SILVER}.customers c ON c.customer_id = o.customer_id
    WHERE c.customer_unique_id IS NOT NULL
    GROUP BY c.customer_unique_id, o.order_purchase_timestamp
),
changes AS (
    SELECT *, lag(address) OVER w AS previous_address,
           row_number() OVER w AS n
    FROM addresses
    WINDOW w AS (PARTITION BY customer_unique_id ORDER BY seen_at)
),
versions AS (
    SELECT customer_unique_id, address.*,
           -- The first version starts early, so that it covers every earlier date.
           CASE WHEN n = 1 THEN TIMESTAMP '1900-01-01' ELSE seen_at END AS valid_from
    FROM changes
    WHERE n = 1 OR NOT (address <=> previous_address)
)
SELECT xxhash64(customer_unique_id, valid_from) AS customer_key,
       customer_unique_id, zip_code_prefix, city, state, valid_from,
       coalesce(lead(valid_from) OVER w, TIMESTAMP '9999-12-31') AS valid_to,
       lead(valid_from) OVER w IS NULL AS is_current,
       row_number() OVER w AS version
FROM versions
WINDOW w AS (PARTITION BY customer_unique_id ORDER BY valid_from)
""")

# COMMAND ----------

build("dim_product", f"""
SELECT xxhash64(product_id) AS product_key, product_id,
       product_category_name_english AS category,
       product_weight_g AS weight_g,
       product_length_cm * product_height_cm * product_width_cm AS volume_cm3,
       product_photos_qty AS photos
FROM {SILVER}.products
UNION ALL
SELECT -1, 'unknown', 'unknown', NULL, NULL, NULL
""")

build("dim_seller", f"""
SELECT xxhash64(seller_id) AS seller_key, seller_id,
       seller_zip_code_prefix AS zip_code_prefix,
       seller_city AS city, seller_state AS state
FROM {SILVER}.sellers
UNION ALL
SELECT -1, 'unknown', NULL, NULL, NULL
""")

build("dim_date", f"""
WITH days AS (
    SELECT explode(sequence(
        make_date(year(min(order_purchase_timestamp)), 1, 1),
        make_date(year(max(order_purchase_timestamp)), 12, 31))) AS date
    FROM {SILVER}.orders
)
SELECT cast(date_format(date, 'yyyyMMdd') AS int) AS date_key, date,
       year(date) AS year, quarter(date) AS quarter, month(date) AS month,
       date_format(date, 'MMM') AS month_name,
       date_format(date, 'yyyy-MM') AS year_month,
       date_format(date, 'EEE') AS day_name,
       dayofweek(date) IN (1, 7) AS is_weekend
FROM days
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Facts
# MAGIC Each order joins to the customer version that was valid **when the order was placed**.
# MAGIC `is_sale` is false for cancelled and unavailable orders, so revenue uses one definition.

# COMMAND ----------

build("fact_orders", f"""
WITH items AS (
    SELECT order_id, count(*) AS item_count, sum(price) AS items_value,
           sum(coalesce(freight_value, 0)) AS freight_value
    FROM {SILVER}.order_items GROUP BY order_id
),
payments AS (
    SELECT order_id, sum(payment_value) AS payment_value,
           max(payment_installments) AS max_installments
    FROM {SILVER}.order_payments GROUP BY order_id
),
reviews AS (
    SELECT order_id, avg(review_score) AS review_score
    FROM {SILVER}.order_reviews GROUP BY order_id
)
SELECT o.order_id,
       cast(date_format(o.order_purchase_timestamp, 'yyyyMMdd') AS int) AS date_key,
       coalesce(d.customer_key, -1) AS customer_key,
       o.order_status,
       o.order_status NOT IN ('canceled', 'unavailable') AS is_sale,
       o.order_purchase_timestamp,
       coalesce(i.item_count, 0) AS item_count,
       coalesce(i.items_value, 0) AS items_value,
       coalesce(i.freight_value, 0) AS freight_value,
       p.payment_value, p.max_installments, r.review_score,
       datediff(o.order_delivered_customer_date, o.order_purchase_timestamp)
           AS delivery_days,
       cast(o.order_delivered_customer_date AS date)
           > cast(o.order_estimated_delivery_date AS date) AS is_late
FROM {SILVER}.orders o
LEFT JOIN {SILVER}.customers c ON c.customer_id = o.customer_id
LEFT JOIN {GOLD}.dim_customer d
       ON d.customer_unique_id = c.customer_unique_id
      AND o.order_purchase_timestamp >= d.valid_from
      AND o.order_purchase_timestamp < d.valid_to
LEFT JOIN items i ON i.order_id = o.order_id
LEFT JOIN payments p ON p.order_id = o.order_id
LEFT JOIN reviews r ON r.order_id = o.order_id
""")

# Items whose order was quarantined have no date or customer, so they are left out.
# 06_gold_checks reports how many.
build("fact_order_items", f"""
SELECT i.order_id, i.order_item_id, o.date_key, o.customer_key,
       coalesce(p.product_key, -1) AS product_key,
       coalesce(s.seller_key, -1) AS seller_key,
       o.is_sale, i.price, coalesce(i.freight_value, 0) AS freight_value
FROM {SILVER}.order_items i
JOIN {GOLD}.fact_orders o ON o.order_id = i.order_id
LEFT JOIN {GOLD}.dim_product p ON p.product_id = i.product_id
LEFT JOIN {GOLD}.dim_seller s ON s.seller_id = i.seller_id
""")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Dashboard tables
# MAGIC Revenue is the item price, without freight, for orders where `is_sale` is true.

# COMMAND ----------

build("mart_monthly_sales", f"""
SELECT d.year_month, count(*) AS orders, sum(f.items_value) AS revenue,
       round(sum(f.items_value) / count(*), 2) AS average_order_value,
       round(avg(f.review_score), 2) AS average_review
FROM {GOLD}.fact_orders f JOIN {GOLD}.dim_date d ON d.date_key = f.date_key
WHERE f.is_sale
GROUP BY d.year_month
""")

build("mart_category_sales", f"""
SELECT p.category, count(*) AS items_sold, sum(f.price) AS revenue,
       round(100 * sum(f.price) / sum(sum(f.price)) OVER (), 2) AS revenue_percent,
       rank() OVER (ORDER BY sum(f.price) DESC) AS revenue_rank
FROM {GOLD}.fact_order_items f
JOIN {GOLD}.dim_product p ON p.product_key = f.product_key
WHERE f.is_sale
GROUP BY p.category
""")

build("mart_state_delivery", f"""
SELECT c.state, count(*) AS delivered_orders,
       round(avg(f.delivery_days), 1) AS average_delivery_days,
       round(100 * avg(cast(f.is_late AS int)), 1) AS late_percent,
       round(avg(f.review_score), 2) AS average_review
FROM {GOLD}.fact_orders f
JOIN {GOLD}.dim_customer c ON c.customer_key = f.customer_key
WHERE f.order_status = 'delivered' AND f.delivery_days IS NOT NULL
GROUP BY c.state
""")
