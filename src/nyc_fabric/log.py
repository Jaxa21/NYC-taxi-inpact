import datetime as dt
import logging
import sys

from pyspark.sql import SparkSession

from nyc_fabric.tables import TABLE_FORMAT

LOG_TABLE = "ops.run_log"
LOG_SCHEMA = "run_id string, notebook string, level string, message string, logged_at timestamp"


class KeptRecords(logging.Handler):
    def __init__(self) -> None:
        super().__init__()
        self.records: list[logging.LogRecord] = []

    def emit(self, record: logging.LogRecord) -> None:
        self.records.append(record)


def printing_handler() -> logging.Handler:
    handler = logging.StreamHandler(sys.stdout)
    handler.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
    return handler


def new_logger(name: str, kept: logging.Handler) -> logging.Logger:
    logger = logging.getLogger(f"nyc_fabric.{name}")
    logger.handlers, logger.propagate = [printing_handler(), kept], False
    logger.setLevel(logging.INFO)
    return logger


class RunLog:
    def __init__(self, spark: SparkSession, run_id: str, notebook: str) -> None:
        self.spark, self.run_id, self.notebook = spark, run_id, notebook
        self.kept = KeptRecords()
        self.logger = new_logger(notebook, self.kept)

    def info(self, message: str) -> None:
        self.logger.info(message)

    def warning(self, message: str) -> None:
        self.logger.warning(message)

    def error(self, message: str) -> None:
        self.logger.error(message)

    def row(self, record: logging.LogRecord) -> tuple[str, str, str, str, dt.datetime]:
        logged_at = dt.datetime.fromtimestamp(record.created, dt.timezone.utc)
        return (self.run_id, self.notebook, record.levelname, record.getMessage(), logged_at)

    def save(self) -> None:
        rows = [self.row(record) for record in self.kept.records]
        if rows:
            self.append(rows)
        del self.kept.records[: len(rows)]

    def append(self, rows: list[tuple[str, str, str, str, dt.datetime]]) -> None:
        self.spark.createDataFrame(rows, LOG_SCHEMA).write.format(TABLE_FORMAT).mode("append").saveAsTable(LOG_TABLE)
