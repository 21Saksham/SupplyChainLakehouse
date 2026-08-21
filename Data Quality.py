# Databricks notebook source
from pyspark.sql.functions import col

gold_df = spark.table(
    "workspace.raw.gold_supply_chain"
)

null_orders = gold_df.filter(
    col("order_id").isNull()
).count()

negative_quantity = gold_df.filter(
    col("order_item_quantity") < 0
).count()

if (
    null_orders == 0
    and negative_quantity == 0
):
    print("Data Quality: PASS")
else:
    print("Data Quality: FAIL")