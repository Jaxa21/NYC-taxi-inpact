import os

from pyspark.sql import DataFrame, DataFrameWriter, SparkSession
from pyspark.sql import functions as F

TABLE_FORMAT = os.environ.get("NYC_TABLE_FORMAT", "delta")
STAGE_SCHEMA = "silver_stage"
PROJECT_SCHEMAS = ("bronze", "silver", "gold", "ops", "config", STAGE_SCHEMA)


def table_writer(df: DataFrame, mode: str) -> DataFrameWriter:
    return df.write.format(TABLE_FORMAT).mode(mode)


def append_table(df: DataFrame, table: str) -> None:
    table_writer(df, "append").saveAsTable(table)


def replace_table(df: DataFrame, table: str) -> None:
    table_writer(df, "overwrite").option("overwriteSchema", "true").saveAsTable(table)


def read_text_csv(spark: SparkSession, paths: str | list[str]) -> DataFrame:
    return spark.read.option("header", True).csv(paths)


def bind_object_name(spark: SparkSession, name: str) -> None:
    spark.createDataFrame([(name,)], "name string").createOrReplaceTempView("object_name_value")
    spark.sql("DECLARE OR REPLACE VARIABLE object_name STRING")
    spark.sql("SET VAR object_name = (SELECT name FROM object_name_value)")


class Audit:
    def __init__(self, run_id: str) -> None:
        self.run_id = run_id

    def add(self, df: DataFrame) -> DataFrame:
        return df.withColumns({"_batch_id": F.lit(self.run_id), "_processed_at": F.current_timestamp()})


class Schemas:
    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark

    def create(self) -> None:
        for schema in PROJECT_SCHEMAS:
            bind_object_name(self.spark, schema)
            self.spark.sql("CREATE SCHEMA IF NOT EXISTS IDENTIFIER(object_name)")


class StagedTables:
    def __init__(self, spark: SparkSession, audit: Audit) -> None:
        self.spark, self.audit = spark, audit

    def stage_name(self, table: str) -> str:
        return f"{STAGE_SCHEMA}.{table.split('.')[1]}"

    def stage(self, df: DataFrame, table: str) -> str:
        replace_table(self.audit.add(df), self.stage_name(table))
        return self.stage_name(table)

    def publish(self, table: str) -> None:
        table_writer(self.spark.table(self.stage_name(table)), "overwrite").saveAsTable(table)

    def publish_partitions(self, table: str, column: str) -> None:
        writer = table_writer(self.spark.table(self.stage_name(table)), "overwrite").partitionBy(column)
        writer.option("partitionOverwriteMode", "dynamic").saveAsTable(table)

    def drop_stages(self, tables: list[str]) -> None:
        for table in tables:
            bind_object_name(self.spark, self.stage_name(table))
            self.spark.sql("DROP TABLE IF EXISTS IDENTIFIER(object_name)")
