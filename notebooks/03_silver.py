# Databricks notebook source
# MAGIC %md
# MAGIC # 03 - Silver
# MAGIC For each table:
# MAGIC 1. Trim text and convert columns to the right types.
# MAGIC 2. Send rows that break a rule to `<table>_quarantine`, with the reasons.
# MAGIC 3. Remove duplicate keys.
# MAGIC 4. `MERGE` into the silver table, so running it again never creates duplicates.
# MAGIC
# MAGIC `MERGE` adds and updates rows. It doesn't delete rows that vanish from the source.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from functools import reduce

from pyspark.sql import Window
from pyspark.sql import functions as F

ORDER_STATUSES = ("'created','approved','invoiced','processing','shipped',"
                  "'delivered','unavailable','canceled'")

# keys:  columns that identify one row
# types: columns that are not plain text
# rules: name -> SQL condition. A row fails only when the condition is false;
#        a missing value passes, because missing keys are checked separately.
TABLES = {
    "customers": {
        "keys": ["customer_id"],
        "types": {},
        "rules": {},
    },
    "sellers": {
        "keys": ["seller_id"],
        "types": {},
        "rules": {},
    },
    "products": {
        "keys": ["product_id"],
        "types": {
            "product_name_length": "int", "product_description_length": "int",
            "product_photos_qty": "int", "product_weight_g": "int",
            "product_length_cm": "int", "product_height_cm": "int",
            "product_width_cm": "int"},
        "rules": {},
    },
    "orders": {
        "keys": ["order_id"],
        "types": {
            "order_purchase_timestamp": "timestamp",
            "order_approved_at": "timestamp",
            "order_delivered_carrier_date": "timestamp",
            "order_delivered_customer_date": "timestamp",
            "order_estimated_delivery_date": "timestamp"},
        "rules": {
            "missing_customer": "customer_id IS NOT NULL",
            "missing_purchase_time": "order_purchase_timestamp IS NOT NULL",
            "unknown_status": f"order_status IN ({ORDER_STATUSES})",
            "delivered_before_purchase":
                "order_delivered_customer_date >= order_purchase_timestamp"},
    },
    "order_items": {
        "keys": ["order_id", "order_item_id"],
        "types": {
            "order_item_id": "int", "shipping_limit_date": "timestamp",
            "price": "decimal(12,2)", "freight_value": "decimal(12,2)"},
        "rules": {
            "missing_price": "price IS NOT NULL",
            "negative_amount": "price >= 0 AND freight_value >= 0"},
    },
    "order_payments": {
        "keys": ["order_id", "payment_sequential"],
        "types": {
            "payment_sequential": "int", "payment_installments": "int",
            "payment_value": "decimal(12,2)"},
        "rules": {
            "missing_value": "payment_value IS NOT NULL",
            "negative_value": "payment_value >= 0"},
    },
    "order_reviews": {
        # One review can cover several orders, so review_id is not enough.
        "keys": ["review_id", "order_id"],
        "types": {
            "review_score": "int", "review_creation_date": "timestamp",
            "review_answer_timestamp": "timestamp"},
        "rules": {"score_out_of_range": "review_score BETWEEN 1 AND 5"},
    },
}

# COMMAND ----------


def clean_text(df):
    """Trim text and turn empty strings into nulls. Skips the _ columns."""
    for c in [c for c in df.columns if not c.startswith("_")]:
        df = df.withColumn(c, F.nullif(F.trim(F.col(c)), F.lit("")))
    return df


def standardise(table, df):
    """Fixes that apply to one table only."""
    if table in ("customers", "sellers"):
        p = table[:-1]
        return (
            df.withColumn(f"{p}_zip_code_prefix",
                          F.lpad(f"{p}_zip_code_prefix", 5, "0"))
            .withColumn(f"{p}_city", F.lower(f"{p}_city"))
            .withColumn(f"{p}_state", F.upper(f"{p}_state"))
        )
    if table == "products":
        translation = clean_text(
            spark.table(f"{BRONZE}.category_translation")
            .select("product_category_name", "product_category_name_english")
        ).dropDuplicates(["product_category_name"])
        return (
            df.withColumnRenamed("product_name_lenght", "product_name_length")
            .withColumnRenamed("product_description_lenght",
                               "product_description_length")
            .join(F.broadcast(translation), "product_category_name", "left")
            # Fall back to the Portuguese name, then to "unknown".
            .withColumn("product_category_name_english", F.coalesce(
                "product_category_name_english", "product_category_name",
                F.lit("unknown")))
        )
    if table == "orders":
        return df.withColumn("order_status", F.lower("order_status"))
    if table == "order_payments":
        return df.withColumn("payment_type", F.lower("payment_type"))
    return df


def apply_types_and_rules(df, cfg):
    """Convert types and add _errors, the list of problems in each row."""
    checks = []
    typed = df
    for c, t in cfg["types"].items():
        # try_cast gives null instead of stopping the job on a bad value.
        # Whole numbers pass through decimal because "3.0" won't cast to int.
        expr = (f"try_cast(try_cast({c} AS decimal(20,4)) AS int)" if t == "int"
                else f"try_cast({c} AS {t})")
        typed = typed.withColumn(f"__{c}", F.expr(expr))
        checks.append(F.when(F.col(c).isNotNull() & F.col(f"__{c}").isNull(),
                             F.lit(f"bad_{t.split('(')[0]}:{c}")))
    # Errors about types need the original text, so record them before replacing it.
    typed = typed.withColumn("_type_errors", F.array_compact(F.array(*checks))
                             if checks else F.array().cast("array<string>"))
    for c in cfg["types"]:
        typed = typed.withColumn(c, F.col(f"__{c}")).drop(f"__{c}")

    rule_checks = [F.when(F.col(k).isNull(), F.lit(f"missing_key:{k}"))
                   for k in cfg["keys"]]
    rule_checks += [F.when(~F.expr(f"coalesce(({cond}), true)"), F.lit(name))
                    for name, cond in cfg["rules"].items()]
    return typed.withColumn("_errors", F.concat(
        "_type_errors", F.array_compact(F.array(*rule_checks)))
    ).drop("_type_errors")


def deduplicate(df, keys):
    """Keep one row per key. Ties are settled by content, so reruns agree."""
    payload = [F.col(c).cast("string") for c in sorted(df.columns)
               if not c.startswith("_")]
    order = [F.col("_ingested_at").desc(), F.xxhash64(*payload)]
    if "review_answer_timestamp" in df.columns:
        order.insert(0, F.col("review_answer_timestamp").desc_nulls_last())
    w = Window.partitionBy(*keys).orderBy(*order)
    return (df.withColumn("_rn", F.row_number().over(w))
            .filter("_rn = 1").drop("_rn"))


def merge_into(df, target, keys):
    """Insert new rows and update only those whose content has changed."""
    data_cols = [c for c in df.columns if not c.startswith("_")]
    # Nulls become a marker, so that a value moving between columns still counts.
    parts = [F.coalesce(F.col(c).cast("string"), F.lit("\u0000"))
             for c in data_cols]
    df = (df.withColumn("_row_hash", F.sha2(F.concat_ws("\u0001", *parts), 256))
          .withColumn("_updated_at", F.current_timestamp()))
    if not spark.catalog.tableExists(target):
        df.write.format("delta").saveAsTable(target)
        return
    df.createOrReplaceTempView("silver_updates")
    on = " AND ".join(f"t.{k} = s.{k}" for k in keys)
    spark.sql(f"""
        MERGE INTO {target} t
        USING silver_updates s
        ON {on}
        WHEN MATCHED AND t._row_hash <> s._row_hash THEN UPDATE SET *
        WHEN NOT MATCHED THEN INSERT *
    """)

# COMMAND ----------

for table, cfg in TABLES.items():
    bronze = clean_text(spark.table(f"{BRONZE}.{table}"))
    checked = apply_types_and_rules(standardise(table, bronze), cfg)

    (checked.filter(F.size("_errors") > 0)
     .withColumn("_quarantined_at", F.current_timestamp())
     .write.format("delta").mode("overwrite")
     .option("overwriteSchema", True)
     .saveAsTable(f"{SILVER}.{table}_quarantine"))

    good = checked.filter(F.size("_errors") == 0).drop("_errors")
    merge_into(deduplicate(good, cfg["keys"]), f"{SILVER}.{table}", cfg["keys"])

    n_good = spark.table(f"{SILVER}.{table}").count()
    n_bad = spark.table(f"{SILVER}.{table}_quarantine").count()
    print(f"{table:<16}{n_good:>10,} silver{n_bad:>8,} quarantined")

# COMMAND ----------

# MAGIC %md
# MAGIC ### Geolocation
# MAGIC The raw file has many points for each zip prefix. Silver keeps one average point per
# MAGIC prefix, ignoring coordinates outside Brazil. This table is rebuilt on every run.

# COMMAND ----------

geo = (
    clean_text(spark.table(f"{BRONZE}.geolocation"))
    .select(
        F.lpad("geolocation_zip_code_prefix", 5, "0").alias("zip_code_prefix"),
        F.expr("try_cast(geolocation_lat AS double)").alias("lat"),
        F.expr("try_cast(geolocation_lng AS double)").alias("lng"),
        F.lower("geolocation_city").alias("city"),
        F.upper("geolocation_state").alias("state"),
    )
    .filter("zip_code_prefix IS NOT NULL")
    .filter("lat BETWEEN -34 AND 6 AND lng BETWEEN -74 AND -34")
    .groupBy("zip_code_prefix")
    .agg(F.avg("lat").alias("lat"), F.avg("lng").alias("lng"),
         F.min("city").alias("city"), F.min("state").alias("state"),
         F.count("*").alias("source_points"))
)
geo.write.format("delta").mode("overwrite").saveAsTable(f"{SILVER}.geolocation")
print(f"geolocation     {spark.table(f'{SILVER}.geolocation').count():>10,} zip prefixes")
