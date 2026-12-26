# Databricks notebook source
# MAGIC %md
# MAGIC # 04 - Quality checks
# MAGIC - **FAIL** stops the job: the pipeline itself is wrong.
# MAGIC - **WARN** is reported only: the source data has gaps worth knowing about.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F

KEYS = {
    "customers": ["customer_id"],
    "sellers": ["seller_id"],
    "products": ["product_id"],
    "orders": ["order_id"],
    "order_items": ["order_id", "order_item_id"],
    "order_payments": ["order_id", "payment_sequential"],
    "order_reviews": ["review_id", "order_id"],
}
# child table, column, parent table
RELATIONSHIPS = [
    ("orders", "customer_id", "customers"),
    ("order_items", "order_id", "orders"),
    ("order_items", "product_id", "products"),
    ("order_items", "seller_id", "sellers"),
    ("order_payments", "order_id", "orders"),
    ("order_reviews", "order_id", "orders"),
]
results = []


def record(check, bad_rows, severity):
    status = "PASS" if bad_rows == 0 else severity
    results.append((check, int(bad_rows), status))


for table, keys in KEYS.items():
    silver = spark.table(f"{SILVER}.{table}")
    record(f"{table}: table is empty", 0 if silver.count() else 1, "FAIL")
    record(f"{table}: duplicate keys",
           silver.groupBy(*keys).count().filter("count > 1").count(), "FAIL")
    record(f"{table}: rows in quarantine",
           spark.table(f"{SILVER}.{table}_quarantine").count(), "WARN")

    # Every bronze key must be in silver or in quarantine. None may disappear.
    # Keys are compared as clean text. Integer keys are normalised first.
    def key_set(df):
        cols = []
        for k in keys:
            c = F.trim(F.col(k).cast("string"))
            if k in ("order_item_id", "payment_sequential"):
                c = F.coalesce(F.expr(
                    f"cast(try_cast(try_cast({k} AS decimal(20,4)) AS int) AS string)"), c)
            cols.append(c.alias(k))
        return df.select(*cols).dropna().distinct()

    bronze_keys = key_set(spark.table(f"{BRONZE}.{table}")
                          .filter(" AND ".join(f"trim({k}) <> ''" for k in keys)))
    known = key_set(silver).unionByName(
        key_set(spark.table(f"{SILVER}.{table}_quarantine")))
    lost = bronze_keys.join(known, keys, "left_anti")
    # Keys that failed conversion are null in quarantine, so leave them out.
    for k in keys:
        if k in ("order_item_id", "payment_sequential"):
            lost = lost.filter(F.expr(f"try_cast({k} AS int) IS NOT NULL"))
    record(f"{table}: bronze keys lost", lost.count(), "FAIL")

for child, col, parent in RELATIONSHIPS:
    orphans = (spark.table(f"{SILVER}.{child}").filter(F.col(col).isNotNull())
               .join(spark.table(f"{SILVER}.{parent}").select(col), col, "left_anti"))
    record(f"{child}.{col}: not found in {parent}", orphans.count(), "WARN")

# Do the payments for an order match its items plus freight?
items = (spark.table(f"{SILVER}.order_items").groupBy("order_id")
         .agg(F.sum(F.col("price") + F.coalesce("freight_value", F.lit(0))).alias("items")))
paid = (spark.table(f"{SILVER}.order_payments").groupBy("order_id")
        .agg(F.sum("payment_value").alias("paid")))
record("orders: payments differ from items + freight by over 1.00",
       items.join(paid, "order_id").filter("abs(items - paid) > 1").count(), "WARN")

# COMMAND ----------

report = (spark.createDataFrame(results, "check_name string, bad_rows long, status string")
          .withColumn("checked_at", F.current_timestamp()))
report.write.format("delta").mode("append").saveAsTable(f"{SILVER}.quality_results")
display(report.orderBy("status", "check_name"))

failed = [r for r in results if r[2] == "FAIL"]
if failed:
    raise RuntimeError(f"Quality checks failed: {failed}")
print("No FAIL results. Review any WARN rows above.")
