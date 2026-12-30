"""Creates made-up orders and customers, as both CSV and Parquet."""
from pathlib import Path

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

DAYS = 180
FIRST_DAY = "2026-01-01"
BIG_CUSTOMER = 1  # one marketplace account places 40% of all orders


def generate(spark: SparkSession, folder: Path, orders: int, customers: int) -> None:
    # Hashing the id instead of using rand() makes every run identical.
    def pick(column: str, name: str, size: int):
        return F.pmod(F.xxhash64(F.col(column), F.lit(name)), F.lit(size))

    order_rows = spark.range(orders).select(
        F.col("id").alias("order_id"),
        F.when(pick("id", "big", 100) < 40, F.lit(BIG_CUSTOMER))
        .otherwise(pick("id", "customer", customers) + 1)
        .cast("long")
        .alias("customer_id"),
        F.date_add(F.lit(FIRST_DAY), pick("id", "day", DAYS).cast("int")).alias("order_date"),
        ((pick("id", "amount", 50000) + 100) / 100).cast("decimal(10,2)").alias("amount"),
        F.element_at(
            F.array(*map(F.lit, ["USD", "EUR", "INR"])), (pick("id", "cur", 3) + 1).cast("int")
        ).alias("currency"),
        F.concat(F.lit("note "), F.md5(F.col("id").cast("string"))).alias("note"),
    )
    customer_rows = spark.range(1, customers + 1).select(
        F.col("id").alias("customer_id"),
        F.concat(F.lit("Customer "), F.col("id")).alias("name"),
        F.concat(F.md5(F.col("id").cast("string")), F.lit("@example.com")).alias("email"),
        F.element_at(
            F.array(*map(F.lit, ["Asia", "Europe", "Americas", "Africa"])),
            (pick("id", "region", 4) + 1).cast("int"),
        ).alias("region"),
    )
    order_rows.write.mode("overwrite").csv(str(folder / "orders_csv"), header=True)
    customer_rows.write.mode("overwrite").csv(str(folder / "customers_csv"), header=True)
    (
        order_rows.repartition("order_date")
        .write.mode("overwrite")
        .partitionBy("order_date")
        .parquet(str(folder / "orders_parquet"))
    )
    customer_rows.write.mode("overwrite").parquet(str(folder / "customers_parquet"))
