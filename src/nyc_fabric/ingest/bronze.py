import re

from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from nyc_fabric.tables import TABLE_FORMAT, Audit


def snake_case(df: DataFrame) -> DataFrame:
    names = [re.sub(r"[^0-9a-zA-Z]+", "_", name.replace("1st", "first")).strip("_").lower() for name in df.columns]
    return df.toDF(*names)


class BronzeWriter:
    def __init__(self, audit: Audit) -> None:
        self.audit = audit

    def append(self, df: DataFrame, table: str, source: str) -> None:
        load = {"_loaded_at": F.current_timestamp(), "_load_date": F.current_date(), "_source": F.lit(source)}
        writer = self.audit.add(df.withColumns(load)).write.format(TABLE_FORMAT).mode("append")
        writer.option("mergeSchema", "true").partitionBy("_load_date").saveAsTable(table)
