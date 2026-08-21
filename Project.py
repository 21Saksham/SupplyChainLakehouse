# Databricks notebook source
df = spark.read.csv(
    "/Volumes/workspace/default/supply_chain",
    header=True,
    inferSchema=True
)
df.show()

# COMMAND ----------

df.printSchema()

# COMMAND ----------

print("Rows:", df.count())
print("Columns:", len(df.columns))

# COMMAND ----------

df.write \
    .format("delta") \
    .option("delta.columnMapping.mode", "name") \
    .option("delta.minReaderVersion", "2") \
    .option("delta.minWriterVersion", "5") \
    .mode("overwrite") \
    .saveAsTable("workspace.raw.bronze_supply_chain")

# COMMAND ----------

bronze_df = spark.table("workspace.raw.bronze_supply_chain")

display(bronze_df.limit(10))

# COMMAND ----------

print("Total rows:", bronze_df.count())
print("After removing duplicates:", bronze_df.dropDuplicates().count())

# COMMAND ----------

bronze_df = bronze_df.drop(
    "Customer Fname",
    "Customer Lname",
    "Customer Email",
    "Customer Password",
    "Customer Street"
)

# COMMAND ----------

print(len(bronze_df.columns))

# COMMAND ----------

bronze_df.printSchema()

# COMMAND ----------

from pyspark.sql.functions import col

bronze_df = bronze_df.withColumn(
    "shipping_delay_days",
    col("Days for shipping (real)") - col("Days for shipment (scheduled)")
)


# COMMAND ----------

bronze_df.select("shipping_delay_days").show()

# COMMAND ----------

bronze_df.filter(col("shipping_delay_days") < 0).count()

# COMMAND ----------

from pyspark.sql.functions import when

bronze_df = bronze_df.withColumn(
    "delivery_info",
    when(col("shipping_delay_days") < 0, "Early")
    .when(col("shipping_delay_days") == 0, "On Time")
    .otherwise("Delayed")
)

# COMMAND ----------

bronze_df.printSchema()

# COMMAND ----------

bronze_df.show(5)

# COMMAND ----------

for c in bronze_df.columns:
    new_name = c.lower().replace(" ", "_").replace("(", "").replace(")", "")
    bronze_df = bronze_df.withColumnRenamed(c, new_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS workspace.raw.bronze_supply_chain;

# COMMAND ----------

bronze_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.raw.silver_bronze_supply_chain")

# COMMAND ----------

silver_df = spark.table("workspace.raw.silver_bronze_supply_chain")

# COMMAND ----------

silver_df.printSchema()

# COMMAND ----------

print("Total rows:", silver_df.count())

# COMMAND ----------

from pyspark.sql.functions import col

silver_df.filter(
    col("order_id").isNull()
).count()

# COMMAND ----------

for c in silver_df.columns:
    if silver_df.select(c).distinct().count() < silver_df.count():
        print(c)

# COMMAND ----------

from pyspark.sql.functions import split, to_date

silver_df = silver_df.withColumn(
    "order_date_dateorders",
    to_date(split("order_date_dateorders", " ")[0], "M/d/yyyy")
)

# COMMAND ----------

from pyspark.sql.functions import year

silver_df = silver_df.withColumn(
    "order_year",
    year(col("order_date_dateorders"))
)

# COMMAND ----------

from pyspark.sql.functions import month

silver_df = silver_df.withColumn(
    "order_month",
    month(col("order_date_dateorders"))
)

# COMMAND ----------

from pyspark.sql.functions import quarter

silver_df = silver_df.withColumn(
    "order_quarter",
    quarter(col("order_date_dateorders"))
)

# COMMAND ----------

silver_df.select(
    "order_date_dateorders",
    "order_year",
    "order_month",
    "order_quarter"
).show(10)

# COMMAND ----------

silver_df.show(5)

# COMMAND ----------

silver_df = silver_df.dropna(
    subset=["order_id"]
)

# COMMAND ----------

silver_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.raw.silver_supply_chain")

# COMMAND ----------

gold_df = spark.table(
    "workspace.raw.silver_supply_chain"
)

# COMMAND ----------

gold_df.show(5)

# COMMAND ----------

from pyspark.sql.functions import col

gold_df = gold_df.withColumn(
    "total_sales",
    col("order_item_quantity") * col("order_item_product_price")
)

# COMMAND ----------

gold_df = gold_df.withColumn(
    "discount_amount",
    col("total_sales") * col("order_item_discount")
)

# COMMAND ----------

gold_df = gold_df.withColumn(
    "net_sales",
    col("total_sales") - col("discount_amount")
)

# COMMAND ----------

gold_df = gold_df.withColumn(
    "profit_amount",
    col("net_sales") * col("order_item_profit_ratio")
)

# COMMAND ----------

from pyspark.sql.functions import when

gold_df = gold_df.withColumn(
    "order_value_category",
    when(col("net_sales") < 100, "Low")
    .when(col("net_sales") < 500, "Medium")
    .otherwise("High")
)

# COMMAND ----------

gold_df = gold_df.withColumn(
    "profit_category",
    when(col("profit_amount") < 0, "Loss")
    .when(col("profit_amount") < 100, "Low Profit")
    .otherwise("High Profit")
)

# COMMAND ----------

gold_df.select(
    "order_id",
    "total_sales",
    "discount_amount",
    "net_sales",
    "profit_amount",
    "order_value_category",
    "profit_category"
).show(10)

# COMMAND ----------

gold_df.filter(
    col("order_id").isNull()
).count()

# COMMAND ----------

gold_df.show(10)

# COMMAND ----------

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.raw.gold_supply_chain")

# COMMAND ----------

gold_df = spark.table("workspace.raw.gold_supply_chain")

# COMMAND ----------

new_orders = gold_df.limit(2)

# COMMAND ----------

from pyspark.sql.functions import col, lit, max

max_id = gold_df.select(max("order_id")).collect()[0][0]

new_orders = new_orders.withColumn(
    "order_id",
    col("order_id") + max_id + 1
)

# COMMAND ----------

new_orders = new_orders.withColumn(
    "delivery_status",
    lit("Shipping on time")
)

# COMMAND ----------

new_orders.show(2)

# COMMAND ----------

new_orders.createOrReplaceTempView("new_orders")

# COMMAND ----------

# MAGIC %sql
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

gold_df = spark.table("workspace.raw.gold_supply_chain")

# COMMAND ----------

null_orders = gold_df.filter(
    col("order_id").isNull()
).count()

negative_quantity = gold_df.filter(
    col("order_item_quantity") < 0
).count()

if null_orders == 0 and negative_quantity == 0:
    print("Data Quality: PASS")
else:
    print("Data Quality: FAIL")

# COMMAND ----------

# MAGIC %sql
# MAGIC DESCRIBE HISTORY workspace.raw.gold_supply_chain;

# COMMAND ----------

old_gold = spark.read \
    .format("delta") \
    .option("versionAsOf", 0) \
    .table("workspace.raw.gold_supply_chain")

print("Version 0 rows:", old_gold.count())

# COMMAND ----------

current_gold = spark.table(
    "workspace.raw.gold_supply_chain"
)

print("Current rows:", current_gold.count())

# COMMAND ----------

gold_df = gold_df.withColumn(
    "data_source",
    lit("supply_chain")
)

# COMMAND ----------

gold_df.write \
    .format("delta") \
    .mode("overwrite") \
    .option("mergeSchema", "true") \
    .saveAsTable("workspace.raw.gold_supply_chain")

# COMMAND ----------

gold_df = spark.table("workspace.raw.gold_supply_chain")

gold_df.printSchema()

# COMMAND ----------

# MAGIC %sql
# MAGIC OPTIMIZE workspace.raw.gold_supply_chain
# MAGIC ZORDER BY (order_id);

# COMMAND ----------

gold_df = spark.table("workspace.raw.gold_supply_chain")

display(gold_df)

# COMMAND ----------

gold_df = gold_df.drop(
    "Product Zipcode",
    "Product Description"
)

# COMMAND ----------

gold_df.show()