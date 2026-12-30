"""The job: revenue in USD by region and day, for the last 7 days.

Each version changes one thing. All of them must return the same answer.
"""
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import BooleanType, DecimalType

SINCE = "2026-06-23"  # the data ends on 2026-06-29
RATES = {"USD": Decimal("1.00"), "EUR": Decimal("1.10"), "INR": Decimal("0.01")}
ORDERS = "order_id long, customer_id long, order_date date, amount decimal(10,2), currency string, note string"
CUSTOMERS = "customer_id long, name string, email string, region string"


def _summarise(df: DataFrame) -> DataFrame:
    return (
        df.groupBy("order_date", "region")
        .agg(F.count("*").alias("orders"), F.sum("usd").cast("decimal(18,2)").alias("revenue"))
        .orderBy("order_date", "region")
    )


def _usd():
    rate = F.element_at(F.create_map(*[F.lit(x) for kv in RATES.items() for x in kv]), F.col("currency"))
    return F.round(F.col("amount") * rate, 2).cast("decimal(12,2)")


def _read_csv(spark: SparkSession, data: Path) -> tuple[DataFrame, DataFrame]:
    orders = spark.read.csv(str(data / "orders_csv"), header=True, schema=ORDERS)
    customers = spark.read.csv(str(data / "customers_csv"), header=True, schema=CUSTOMERS)
    return orders, customers


def _read_parquet(spark: SparkSession, data: Path) -> tuple[DataFrame, DataFrame]:
    orders = spark.read.parquet(str(data / "orders_parquet"))
    customers = spark.read.parquet(str(data / "customers_parquet"))
    return orders, customers


def v0_original(spark: SparkSession, data: Path) -> DataFrame:
    """CSV files, with the business rules written as Python functions."""
    orders, customers = _read_csv(spark, data)

    @F.udf(BooleanType())
    def is_recent(day):
        return day.isoformat() >= SINCE

    @F.udf(DecimalType(12, 2))
    def to_usd(amount, currency):
        return (amount * RATES[currency]).quantize(Decimal("0.01"), ROUND_HALF_UP)

    joined = orders.join(customers, "customer_id").filter(is_recent("order_date"))
    return _summarise(joined.withColumn("usd", to_usd("amount", "currency")))


def v1_builtin_functions(spark: SparkSession, data: Path) -> DataFrame:
    """Replace the Python functions with Spark's own."""
    orders, customers = _read_csv(spark, data)
    joined = orders.join(customers, "customer_id").filter(F.col("order_date") >= SINCE)
    return _summarise(joined.withColumn("usd", _usd()))


def v2_partitioned_parquet(spark: SparkSession, data: Path) -> DataFrame:
    """Read Parquet split by date, so only 7 of 180 days are opened."""
    orders, customers = _read_parquet(spark, data)
    joined = orders.join(customers, "customer_id").filter(F.col("order_date") >= SINCE)
    return _summarise(joined.withColumn("usd", _usd()))


def v3_broadcast_join(spark: SparkSession, data: Path) -> DataFrame:
    """Send the two customer columns we need to every task, so orders aren't shuffled."""
    orders, customers = _read_parquet(spark, data)
    small = F.broadcast(customers.select("customer_id", "region"))
    joined = orders.filter(F.col("order_date") >= SINCE).join(small, "customer_id")
    return _summarise(joined.withColumn("usd", _usd()))


VERSIONS = [v0_original, v1_builtin_functions, v2_partitioned_parquet, v3_broadcast_join]
