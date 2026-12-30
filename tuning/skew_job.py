"""A second job with skew: one customer owns 40% of all orders.

Every order is joined to its customer, so one task gets far more work.
"""
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

SALT = 8


def _tables(spark: SparkSession, data: Path) -> tuple[DataFrame, DataFrame]:
    orders = spark.read.parquet(str(data / "orders_parquet"))
    customers = spark.read.parquet(str(data / "customers_parquet"))
    return orders.select("customer_id", "amount"), customers.select("customer_id", "region")


def _summarise(joined: DataFrame) -> DataFrame:
    return (
        joined.groupBy("region")
        .agg(F.count("*").alias("orders"), F.sum("amount").alias("amount"))
        .orderBy("region")
    )


def s0_skewed(spark: SparkSession, data: Path) -> DataFrame:
    """Both tables are shuffled by customer, so the big customer lands in one task."""
    orders, customers = _tables(spark, data)
    return _summarise(orders.join(customers.hint("merge"), "customer_id"))


def s1_salted(spark: SparkSession, data: Path) -> DataFrame:
    """Split each customer into 8 pieces, and copy the customer row 8 times to match."""
    orders, customers = _tables(spark, data)
    pieces = customers.withColumn("salt", F.explode(F.array(*map(F.lit, range(SALT)))))
    # Hashing keeps the split the same if Spark has to retry a task.
    salted = orders.withColumn("salt", F.pmod(F.xxhash64("amount"), F.lit(SALT)).cast("int"))
    return _summarise(salted.join(pieces.hint("merge"), ["customer_id", "salt"]))


def s2_broadcast(spark: SparkSession, data: Path) -> DataFrame:
    """Skip the shuffle. With no grouping by customer, there is no skew."""
    orders, customers = _tables(spark, data)
    return _summarise(orders.join(F.broadcast(customers), "customer_id"))


VERSIONS = [s0_skewed, s1_salted, s2_broadcast]
