from pyspark.sql import SparkSession

SESSION_SETTINGS = {
    "spark.sql.session.timeZone": "UTC",
    "spark.sql.legacy.parquet.nanosAsLong": "true",
}


class SessionSettings:
    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark

    def apply(self) -> None:
        for key, value in SESSION_SETTINGS.items():
            self.spark.conf.set(key, value)
