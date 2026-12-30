from pathlib import Path

from pyspark.sql import SparkSession


def get_spark(event_log: Path | None = None, cores: int = 2) -> SparkSession:
    """Start Spark with its default tuning settings.

    Adaptive execution, automatic broadcast joins and 200 shuffle partitions are
    all left as Spark ships them, so the slow version isn't slowed on purpose.
    """
    builder = (
        SparkSession.builder.master(f"local[{cores}]")
        .appName("spark-tuning-lab")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
    )
    if event_log:
        event_log.mkdir(parents=True, exist_ok=True)
        builder = (
            builder.config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", event_log.resolve().as_uri())
            .config("spark.eventLog.rolling.enabled", "false")
            .config("spark.eventLog.compress", "false")
        )
    return builder.getOrCreate()
