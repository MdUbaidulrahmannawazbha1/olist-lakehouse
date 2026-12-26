# Databricks notebook source
# MAGIC %md
# MAGIC # 02 - Bronze
# MAGIC Loads each CSV into a Delta table without changing the data.
# MAGIC - Every column stays a string, so a bad value can't be lost here.
# MAGIC - Each row records its source file and load time.
# MAGIC - Each run replaces the table with the current file. Delta history keeps earlier versions.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

from pyspark.sql import functions as F


def read_csv(file_name, expected_columns):
    df = (
        spark.read
        .option("header", True)
        .option("inferSchema", False)
        .option("multiLine", True)  # review comments contain line breaks
        .option("quote", '"')
        .option("escape", '"')      # quotes inside text are written as ""
        .option("encoding", "UTF-8")
        .csv(f"{LANDING_PATH}/{file_name}")
    )
    # Some files start with an invisible byte-order mark. Remove it.
    df = df.toDF(*[c.replace("\ufeff", "").strip() for c in df.columns])
    if set(df.columns) != set(expected_columns):
        raise ValueError(
            f"{file_name}: columns differ from what was expected. "
            f"Missing: {sorted(set(expected_columns) - set(df.columns))}. "
            f"New: {sorted(set(df.columns) - set(expected_columns))}."
        )
    return df

# COMMAND ----------

for table, (file_name, columns) in SOURCES.items():
    df = (
        read_csv(file_name, columns)
        .withColumn("_source_file", F.lit(file_name))
        .withColumn("_ingested_at", F.current_timestamp())
    )
    df.write.format("delta").mode("overwrite").saveAsTable(f"{BRONZE}.{table}")
    print(f"{table:<22}{spark.table(f'{BRONZE}.{table}').count():>10,} rows")
