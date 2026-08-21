# Databricks notebook source
gold_df = spark.table(
    "workspace.raw.silver_supply_chain"
)

gold_df.show(5)

from pyspark.sql.functions import col

gold_df = gold_df.withColumn(
    "total_sales",
    col("order_item_quantity") *
    col("order_item_product_price")
)

gold_df = gold_df.withColumn(
    "discount_amount",
    col("total_sales") *
    col("order_item_discount")
)

gold_df = gold_df.withColumn(
    "net_sales",
    col("total_sales") -
    col("discount_amount")
)

gold_df = gold_df.withColumn(
    "profit_amount",
    col("net_sales") *
    col("order_item_profit_ratio")
)

from pyspark.sql.functions import when

gold_df = gold_df.withColumn(
    "order_value_category",
    when(col("net_sales") < 100, "Low")
    .when(col("net_sales") < 500, "Medium")
    .otherwise("High")
)

gold_df = gold_df.withColumn(
    "profit_category",
    when(col("profit_amount") < 0, "Loss")
    .when(col("profit_amount") < 100, "Low Profit")
    .otherwise("High Profit")
)

gold_df.select(
    "order_id",
    "total_sales",
    "discount_amount",
    "net_sales",
    "profit_amount",
    "order_value_category",
    "profit_category"
).show(10)

gold_df.filter(
    col("order_id").isNull()
).count()

gold_df.show(10)

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.raw.gold_supply_chain")

# COMMAND ----------

from pyspark.sql.functions import lit

gold_df = spark.table(
    "workspace.raw.gold_supply_chain"
)

gold_df = gold_df.withColumn(
    "data_source",
    lit("supply_chain")
)

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable("workspace.raw.gold_supply_chain")

gold_df = spark.table(
    "workspace.raw.gold_supply_chain"
)

gold_df.printSchema()