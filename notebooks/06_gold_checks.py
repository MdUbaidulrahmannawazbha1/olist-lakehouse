# Databricks notebook source
# MAGIC %md
# MAGIC # 06 - Gold checks
# MAGIC Proves that the star schema agrees with silver. FAIL stops the job. WARN is reported only.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F

# name -> (severity, query that returns one number; 0 means the check passed)
CHECKS = {
    "fact_orders: row count differs from silver": ("FAIL", f"""
        SELECT abs((SELECT count(*) FROM {GOLD}.fact_orders)
                 - (SELECT count(*) FROM {SILVER}.orders))"""),
    "fact_orders: duplicate orders": ("FAIL", f"""
        SELECT count(*) - count(DISTINCT order_id) FROM {GOLD}.fact_orders"""),
    "fact_order_items: duplicate items": ("FAIL", f"""
        SELECT count(*) - count(DISTINCT order_id, order_item_id)
        FROM {GOLD}.fact_order_items"""),
    "facts: item revenue differs from order revenue": ("FAIL", f"""
        SELECT abs((SELECT coalesce(sum(price), 0) FROM {GOLD}.fact_order_items)
                 - (SELECT coalesce(sum(items_value), 0) FROM {GOLD}.fact_orders)) * 100"""),
    "fact_orders: date not in dim_date": ("FAIL", f"""
        SELECT count(*) FROM {GOLD}.fact_orders f
        LEFT ANTI JOIN {GOLD}.dim_date d ON d.date_key = f.date_key"""),
    "dim_customer: duplicate keys": ("FAIL", f"""
        SELECT count(*) - count(DISTINCT customer_key) FROM {GOLD}.dim_customer"""),
    "dim_product: duplicate keys": ("FAIL", f"""
        SELECT count(*) - count(DISTINCT product_key) FROM {GOLD}.dim_product"""),
    "dim_seller: duplicate keys": ("FAIL", f"""
        SELECT count(*) - count(DISTINCT seller_key) FROM {GOLD}.dim_seller"""),
    "dim_customer: not exactly one current version": ("FAIL", f"""
        SELECT count(*) FROM (
            SELECT customer_unique_id FROM {GOLD}.dim_customer
            GROUP BY customer_unique_id
            HAVING count_if(is_current) <> 1)"""),
    "dim_customer: gap or overlap between versions": ("FAIL", f"""
        SELECT count(*) FROM (
            SELECT valid_to, lead(valid_from) OVER (
                PARTITION BY customer_unique_id ORDER BY valid_from) AS next_from
            FROM {GOLD}.dim_customer)
        WHERE next_from IS NOT NULL AND next_from <> valid_to"""),
    "fact_orders: customer unknown": ("WARN", f"""
        SELECT count(*) FROM {GOLD}.fact_orders WHERE customer_key = -1"""),
    "fact_order_items: product or seller unknown": ("WARN", f"""
        SELECT count(*) FROM {GOLD}.fact_order_items
        WHERE product_key = -1 OR seller_key = -1"""),
    "fact_order_items: silver items left out (order missing)": ("WARN", f"""
        SELECT (SELECT count(*) FROM {SILVER}.order_items)
             - (SELECT count(*) FROM {GOLD}.fact_order_items)"""),
    "fact_orders: sales with no items": ("WARN", f"""
        SELECT count(*) FROM {GOLD}.fact_orders WHERE is_sale AND item_count = 0"""),
}

results = []
for name, (severity, query) in CHECKS.items():
    bad = int(spark.sql(query).first()[0])
    results.append((name, bad, "PASS" if bad == 0 else severity))

# COMMAND ----------

report = (spark.createDataFrame(results, "check_name string, bad_rows long, status string")
          .withColumn("checked_at", F.current_timestamp()))
report.write.format("delta").mode("append").saveAsTable(f"{GOLD}.quality_results")
display(report.orderBy("status", "check_name"))

failed = [r for r in results if r[2] == "FAIL"]
if failed:
    raise RuntimeError(f"Gold checks failed: {failed}")
print("No FAIL results. Review any WARN rows above.")
