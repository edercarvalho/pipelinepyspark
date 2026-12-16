"""Ponto de entrada: lê o JSON bruto, transforma e grava as tabelas no catálogo do Spark."""
import argparse
import logging
from pathlib import Path

from pyspark.sql import SparkSession

from .schemas import QUESTION_SCHEMA
from .transform import build_exams, property_frequency, question_properties

log = logging.getLogger("questions_pipeline")


def get_spark(app_name: str = "questions-pipeline", warehouse: str = "spark-warehouse") -> SparkSession:
    return (
        SparkSession.builder.appName(app_name)
        .config("spark.sql.warehouse.dir", str(Path(warehouse).resolve()))
        .config("spark.sql.session.timeZone", "UTC")
        .enableHiveSupport()
        .getOrCreate()
    )


def run(spark: SparkSession, source: str, database: str) -> None:
    questions = spark.read.option("multiLine", True).json(source, schema=QUESTION_SCHEMA)
    log.info("questões lidas: %d", questions.count())

    exams = build_exams(spark)
    t1 = question_properties(questions, exams).cache()
    t2 = property_frequency(t1)

    spark.sql(f"CREATE DATABASE IF NOT EXISTS {database}")
    t1.write.mode("overwrite").format("parquet").partitionBy("exam_type").saveAsTable(
        f"{database}.question_properties"
    )
    t2.write.mode("overwrite").format("parquet").saveAsTable(f"{database}.property_frequency")
    log.info("tabelas gravadas em %s: question_properties (%d), property_frequency (%d)",
             database, t1.count(), t2.count())


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--source", default="data/questions.json")
    parser.add_argument("--database", default="questions")
    parser.add_argument("--warehouse", default="spark-warehouse")
    args = parser.parse_args()

    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    spark = get_spark(warehouse=args.warehouse)
    try:
        run(spark, args.source, args.database)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
