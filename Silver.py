# Databricks notebook source
silver_df = spark.table(
    "workspace.raw.silver_bronze_supply_chain"
)

silver_df.printSchema()

from pyspark.sql.functions import col

silver_df.filter(
    col("order_id").isNull()
).count()

for c in silver_df.columns:
    if silver_df.select(c).distinct().count() < silver_df.count():
        print(c)

from pyspark.sql.functions import split, to_date

silver_df = silver_df.withColumn(
    "order_date_dateorders",
    to_date(
        split("order_date_dateorders", " ")[0],
        "M/d/yyyy"
    )
)

from pyspark.sql.functions import year

silver_df = silver_df.withColumn(
    "order_year",
    year(col("order_date_dateorders"))
)

from pyspark.sql.functions import month

silver_df = silver_df.withColumn(
    "order_month",
    month(col("order_date_dateorders"))
)

from pyspark.sql.functions import quarter

silver_df = silver_df.withColumn(
    "order_quarter",
    quarter(col("order_date_dateorders"))
)

silver_df.select(
    "order_date_dateorders",
    "order_year",
    "order_month",
    "order_quarter"
).show(10)

silver_df.show(5)

silver_df = silver_df.dropna(
    subset=["order_id"]
)

silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.raw.silver_supply_chain")