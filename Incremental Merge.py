# Databricks notebook source
gold_df = spark.table(
    "workspace.raw.gold_supply_chain"
)

new_orders = gold_df.limit(2)

from pyspark.sql.functions import col, lit, max

max_id = gold_df.select(
    max("order_id")
).collect()[0][0]

new_orders = new_orders.withColumn(
    "order_id",
    col("order_id") + max_id + 1
)

new_orders = new_orders.withColumn(
    "delivery_status",
    lit("Shipping on time")
)

new_orders.show(2)

new_orders.createOrReplaceTempView("new_orders")

# COMMAND ----------

# MAGIC %sql
# MAGIC
# MAGIC MERGE INTO workspace.raw.gold_supply_chain s
# MAGIC USING new_orders u
# MAGIC ON s.order_id = u.order_id
# MAGIC
# MAGIC WHEN MATCHED THEN
# MAGIC UPDATE SET
# MAGIC     s.delivery_status = u.delivery_status
# MAGIC
# MAGIC WHEN NOT MATCHED THEN
# MAGIC INSERT *;

# COMMAND ----------

gold_df = spark.table(
    "workspace.raw.gold_supply_chain"
)