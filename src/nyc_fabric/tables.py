import os

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

TABLE_FORMAT = os.environ.get("NYC_TABLE_FORMAT", "delta")
STAGE_SCHEMA = "silver_stage"
PROJECT_SCHEMAS = ("bronze", "silver", "gold", "ops", "config", STAGE_SCHEMA)


def replace_table(df: DataFrame, table: str) -> None:
    df.write.format(TABLE_FORMAT).mode("overwrite").option("overwriteSchema", "true").saveAsTable(table)


class Audit:
    def __init__(self, run_id: str) -> None:
        self.run_id = run_id

    def add(self, df: DataFrame) -> DataFrame:
        return df.withColumns({"_batch_id": F.lit(self.run_id), "_processed_at": F.current_timestamp()})


class ObjectName:
    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark

    def bind(self, name: str) -> None:
        self.spark.createDataFrame([(name,)], "name string").createOrReplaceTempView("object_name_value")
        self.spark.sql("DECLARE OR REPLACE VARIABLE object_name STRING")
        self.spark.sql("SET VAR object_name = (SELECT name FROM object_name_value)")


class Schemas:
    def __init__(self, spark: SparkSession) -> None:
        self.spark, self.object_name = spark, ObjectName(spark)

    def create(self) -> None:
        for schema in PROJECT_SCHEMAS:
            self.object_name.bind(schema)
            self.spark.sql("CREATE SCHEMA IF NOT EXISTS IDENTIFIER(object_name)")


class StagedTables:
    def __init__(self, spark: SparkSession, audit: Audit) -> None:
        self.spark, self.audit, self.object_name = spark, audit, ObjectName(spark)

    def stage_name(self, table: str) -> str:
        return f"{STAGE_SCHEMA}.{table.split('.')[1]}"

    def stage(self, df: DataFrame, table: str) -> str:
        writer = self.audit.add(df).write.format(TABLE_FORMAT).mode("overwrite").option("overwriteSchema", "true")
        writer.saveAsTable(self.stage_name(table))
        return self.stage_name(table)

    def publish(self, table: str) -> None:
        self.spark.table(self.stage_name(table)).write.format(TABLE_FORMAT).mode("overwrite").saveAsTable(table)

    def publish_partitions(self, table: str, column: str) -> None:
        writer = self.spark.table(self.stage_name(table)).write.format(TABLE_FORMAT).mode("overwrite")
        writer.partitionBy(column).option("partitionOverwriteMode", "dynamic").saveAsTable(table)

    def drop_stages(self, tables: list[str]) -> None:
        for table in tables:
            self.object_name.bind(self.stage_name(table))
            self.spark.sql("DROP TABLE IF EXISTS IDENTIFIER(object_name)")
