# Databricks notebook source
catalog = "ecommerce_lab_sahil"

bronze = f"{catalog}.pyspark_bronze"
silver = f"{catalog}.pyspark_silver"
gold = f"{catalog}.pyspark_gold"

volume = f"/Volumes/{catalog}/pyspark_bronze/lab_files"
landing = f"{volume}/landing"
export_path = f"{volume}/exports/completed_order_lines"

print(f"{landing}/orders.csv")
display(dbutils.fs.ls(landing))

# COMMAND ----------

raw_orders = (
    spark.read
    .option("header", True)
    .option("inferSchema", False)
    .csv(f"{landing}/orders.csv")
)

raw_orders.printSchema()

display(raw_orders.orderBy("order_id"))

# COMMAND ----------

(
    raw_orders.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(f"{bronze}.orders")
)

# COMMAND ----------

bronze_orders = spark.table(f"{bronze}.orders")

print(bronze_orders.count())

display(bronze_orders.where("order_id = 'O004'"))

# COMMAND ----------

raw_customers = (
    spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(f"{landing}/customers.csv")
)

display(raw_customers)

(raw_customers.write
    .format("delta")
    .mode("overwrite")
    .saveAsTable(f"{bronze}.customers"))

print(spark.table(f"{bronze}.customers").count())

# COMMAND ----------

def save_delta(df, schema, name):
    (df.write
        .format("delta")
        .mode("overwrite")
        .saveAsTable(f"{schema}.{name}"))

# COMMAND ----------

raw_products = (
    spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(f"{landing}/products.csv")
)

display(raw_products)
save_delta(raw_products, bronze, "products")

# COMMAND ----------

raw_order_items = (
    spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(f"{landing}/order_items.csv")
)

display(raw_order_items)
save_delta(raw_order_items, bronze, "order_items")

# COMMAND ----------

raw_country_region	 = (
    spark.read
        .option("header", True)
        .option("inferSchema", False)
        .csv(f"{landing}/country_region.csv")
)

display(raw_country_region)
save_delta(raw_country_region, bronze, "country_region")

# COMMAND ----------

def read_bronze(name):
    return spark.table(f"{bronze}.{name}")

# COMMAND ----------

from pyspark.sql import functions as F
display(
    read_bronze("customers").select(
        "customer_id",
        "country_code",
        F.upper(F.trim("country_code")).alias("clean_country_code"),
    )
)

# COMMAND ----------

customers = read_bronze("customers").select(
    F.trim("customer_id").alias("customer_id"),
    F.trim("customer_name").alias("customer_name"),
    F.upper(F.trim("country_code")).alias("country_code")
)

# COMMAND ----------

products = read_bronze("products").select(
    F.trim("product_id").alias("product_id"),
    F.trim("product_name").alias("product_name"),
    F.lower(F.trim("category")).alias("category")
)

# COMMAND ----------

display(customers.orderBy("customer_id"))

display(products.orderBy("product_id"))

# COMMAND ----------

orders = read_bronze("orders").select(
    F.trim("order_id").alias("order_id"),
    F.trim("customer_id").alias("customer_id"),
    F.expr("try_cast(trim(order_date) as date)").alias("order_date"),
    F.lower(F.trim("status")).alias("status")
)

# COMMAND ----------

orders.printSchema()

display(
    orders.orderBy("order_id")
)

# COMMAND ----------

items = read_bronze("order_items").select(
    F.trim("order_id").alias("order_id"),
    F.expr("try_cast(line_number as int)").alias("line_number"),
    F.trim("product_id").alias("product_id"),
    F.expr("try_cast(quantity as int)").alias("quantity"),
    F.expr("try_cast(unit_price as decimal(12,2))").alias("unit_price")
)

# COMMAND ----------

items.printSchema()

display(
    items.orderBy("order_id", "line_number")
)

# COMMAND ----------

bad_example = spark.createDataFrame(
    [("two",), ("2",)],
    ["raw_qty"]
)

display(
    bad_example.select(
        "raw_qty",
        F.expr("try_cast(raw_qty as int)").alias("typed_qty")
    )
)

# COMMAND ----------

display(
    items.groupBy("order_id")
         .count()
         .where("count > 1")
)

# COMMAND ----------

display(
    items.groupBy("order_id", "line_number")
         .count()
         .where("count > 1")
)

# COMMAND ----------

regions = read_bronze("country_region").select(
    F.upper(F.trim("country_code")).alias("country_code"),
    F.trim("region").alias("region")
)
display(customers.join(regions, "country_code", "left_anti"))

# COMMAND ----------

def require_empty(df, message):
    if df.take(1):
        raise ValueError(message)

# COMMAND ----------

def check_key(df, *keys):
    for key in keys:
        value = F.col(key)
        missing = value.isNull() | (F.trim(value.cast("string")) == "")
        require_empty(df.where(missing), f"Missing key: {key}")

    duplicates = (
        df.groupBy(*keys)
          .count()
          .where(F.col("count") > 1)
    )

    require_empty(duplicates, f"Duplicate key: {keys}")

# COMMAND ----------

check_key(customers, "customer_id")
check_key(products, "product_id")
check_key(orders, "order_id")
check_key(items, "order_id", "line_number")
check_key(regions, "country_code")

# COMMAND ----------

require_empty(
    orders.where(
        "order_date is null or status is null or "
        "status not in ('completed', 'pending', 'cancelled')"
    ),
    "Invalid order date or status",
)

# COMMAND ----------

require_empty(
    items.where(
        "line_number <= 0 or quantity is null or quantity <= 0 "
        "or unit_price is null or unit_price < 0"
    ),
    "Invalid order-line number, quantity, or price",
)

# COMMAND ----------

require_empty(
    regions.where("region is null or region = ''"),
    "Missing region"
)

# COMMAND ----------

require_empty(
    orders.join(customers, "customer_id", "left_anti"),
    "Unmatched order customer"
)

# COMMAND ----------

require_empty(
    items.join(orders, "order_id", "left_anti"),
    "Unmatched item order"
)

# COMMAND ----------

require_empty(
    items.join(products, "product_id", "left_anti"),
    "Unmatched item product"
)

# COMMAND ----------

require_empty(
    customers.join(regions, "country_code", "left_anti"),
    "Unmatched customer country"
)

# COMMAND ----------

save_delta(customers, silver, "customers")
save_delta(products, silver, "products")
save_delta(orders, silver, "orders")
save_delta(items, silver, "order_items")
save_delta(regions, silver, "country_region")

# COMMAND ----------

def read_silver(name):
    return spark.table(f"{silver}.{name}")

# COMMAND ----------

dim_customers = (
    read_silver("customers")
        .join(
            read_silver("country_region"),
            "country_code",
            "left"
        )
        .select(
            "customer_id",
            "customer_name",
            "country_code",
            "region"
        )
)

# COMMAND ----------

display(
    dim_customers.orderBy("customer_id")
)

# COMMAND ----------

check_key(dim_customers, "customer_id")

# COMMAND ----------

require_empty(
    dim_customers.where("region is null"),
    "Unmapped customer"
)

# COMMAND ----------

save_delta(
    dim_customers,
    gold,
    "dim_customers"
)

# COMMAND ----------

completed = (
    read_silver("orders")
        .where(F.col("status") == "completed")
        .select("order_id", "customer_id", "order_date")
)

display(completed.orderBy("order_id"))

# COMMAND ----------

fact = (
    read_silver("order_items")
        .join(completed, "order_id", "inner")
        .join(
            read_silver("products")
                .select("product_id", "category"),
            "product_id",
            "inner"
        )
        .withColumn(
            "line_revenue",
            (F.col("quantity") * F.col("unit_price"))
                .cast("decimal(18,2)")
        )
        .select(
            "order_id",
            "line_number",
            "customer_id",
            "order_date",
            "product_id",
            "category",
            "quantity",
            "unit_price",
            "line_revenue"
        )
)

# COMMAND ----------

check_key(
    fact,
    "order_id",
    "line_number"
)

# COMMAND ----------

require_empty(
    fact.where("line_revenue is null"),
    "Missing line revenue"
)

# COMMAND ----------

save_delta(
    fact,
    gold,
    "fct_order_lines"
)

# COMMAND ----------

display(
    spark.table(f"{gold}.fct_order_lines")
        .orderBy("order_id", "line_number")
)

# COMMAND ----------

from datetime import date
from decimal import Decimal

# COMMAND ----------

gold_fact = spark.table(f"{gold}.fct_order_lines")

# COMMAND ----------

daily = gold_fact.groupBy("order_date").agg(
    F.countDistinct("order_id").alias("order_count"),
    F.count("*").alias("line_count"),
    F.sum("quantity").alias("units_sold"),
    F.sum("line_revenue").alias("revenue"),
)

display(daily.orderBy("order_date"))

# COMMAND ----------

save_delta(daily, gold, "mart_daily_sales")

# COMMAND ----------

saved_daily = spark.table(f"{gold}.mart_daily_sales").orderBy("order_date")

display(saved_daily)

# COMMAND ----------

expected_daily = [
    (date(2025, 1, 1), 2, 3, 4, Decimal("70.00")),
    (date(2025, 1, 2), 1, 2, 4, Decimal("27.50")),
    (date(2025, 1, 3), 2, 3, 4, Decimal("55.00")),
]

assert [tuple(row) for row in saved_daily.collect()] == expected_daily

# COMMAND ----------

totals = gold_fact.agg(
    F.count("*").alias("lines"),
    F.sum("line_revenue").alias("revenue"),
).first()

assert (totals.lines, totals.revenue) == (8, Decimal("152.50"))

# COMMAND ----------

customer_counts = spark.table(f"{gold}.dim_customers").groupBy("region").count()

assert dict((r.region, r["count"]) for r in customer_counts.collect()) == {
    "APAC": 2,
    "Europe": 1,
    "North America": 1,
}

# COMMAND ----------

print(export_path)

(gold_fact.write
    .mode("overwrite")
    .option("compression", "snappy")
    .partitionBy("order_date")
    .parquet(export_path)
)

# COMMAND ----------

display(dbutils.fs.ls(export_path))

read_back = spark.read.parquet(export_path)
read_back.printSchema()

jan2 = (
    read_back.where(F.col("order_date") == F.lit(date(2025, 1, 2)))
        .select("order_id", "line_number", "quantity", "line_revenue")
)

display(jan2.orderBy("line_number"))
jan2.explain()

# COMMAND ----------

column_order = gold_fact.columns
exported = read_back.select(*column_order)

assert exported.schema.simpleString() == gold_fact.schema.simpleString()

require_empty(gold_fact.exceptAll(exported), "Rows missing from Parquet")
require_empty(exported.exceptAll(gold_fact), "Unexpected Parquet rows")

print("Parquet round trip passed")