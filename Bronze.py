# Databricks notebook source

df = spark.read.csv(
    "/Volumes/workspace/default/supply_chain",
    header=True,
    inferSchema=True
)

df.show()
df.printSchema()

print("Rows:", df.count())
print("Columns:", len(df.columns))

df.write \
    .format("delta") \
    .option("delta.columnMapping.mode", "name") \
    .option("delta.minReaderVersion", "2") \
    .option("delta.minWriterVersion", "5") \
    .mode("overwrite") \
    .saveAsTable("workspace.raw.bronze_supply_chain")

bronze_df = spark.table("workspace.raw.bronze_supply_chain")

display(bronze_df.limit(10))

print("Total rows:", bronze_df.count())
print("After removing duplicates:", bronze_df.dropDuplicates().count())

bronze_df = bronze_df.drop(
    "Customer Fname",
    "Customer Lname",
    "Customer Email",
    "Customer Password",
    "Customer Street"
)

print(len(bronze_df.columns))
bronze_df.printSchema()

from pyspark.sql.functions import col

bronze_df = bronze_df.withColumn(
    "shipping_delay_days",
    col("Days for shipping (real)") -
    col("Days for shipment (scheduled)")
)

bronze_df.select("shipping_delay_days").show()

bronze_df.filter(
    col("shipping_delay_days") < 0
).count()

from pyspark.sql.functions import when

bronze_df = bronze_df.withColumn(
    "delivery_info",
    when(col("shipping_delay_days") < 0, "Early")
    .when(col("shipping_delay_days") == 0, "On Time")
    .otherwise("Delayed")
)

bronze_df.printSchema()
bronze_df.show(5)

for c in bronze_df.columns:
    new_name = c.lower().replace(" ", "_").replace("(", "").replace(")", "")
    bronze_df = bronze_df.withColumnRenamed(c, new_name)

# COMMAND ----------

# MAGIC %sql
# MAGIC DROP TABLE IF EXISTS workspace.raw.bronze_supply_chain;
# MAGIC

# COMMAND ----------

bronze_df.write \
    .format("delta") \
    .mode("overwrite") \
    .saveAsTable("workspace.raw.silver_bronze_supply_chain")