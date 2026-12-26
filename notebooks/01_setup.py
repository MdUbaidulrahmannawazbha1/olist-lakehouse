# Databricks notebook source
# MAGIC %md
# MAGIC # 01 - Setup (run once)
# MAGIC Creates the schemas and the `landing` volume. Afterwards, upload the 9 CSV files to the volume.

# COMMAND ----------

# MAGIC %run ./00_config

# COMMAND ----------

spark.sql(f"CREATE SCHEMA IF NOT EXISTS {BRONZE}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {SILVER}")
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {GOLD}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {BRONZE}.landing")
print("Upload the 9 CSV files to:", LANDING_PATH)
