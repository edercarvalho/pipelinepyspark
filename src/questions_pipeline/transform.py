"""Transformações puras (DataFrame -> DataFrame), testáveis sem I/O."""
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from .schemas import EXAM_SCHEMA, EXAMS


def build_exams(spark: SparkSession) -> DataFrame:
    return spark.createDataFrame(EXAMS, EXAM_SCHEMA)


def assign_exam(questions: DataFrame, n_exams: int) -> DataFrame:
    """Associa cada questão a um exame de forma determinística (id % n_exams)."""
    return questions.withColumn("exam_id", (F.col("id") % F.lit(n_exams)).cast("int"))


def question_properties(questions: DataFrame, exams: DataFrame) -> DataFrame:
    """Tabela 1: uma linha por (questão, propriedade), enriquecida com o exame.

    `explode_outer` mantém questões sem propriedades (com propriedade nula).
    """
    n_exams = exams.count()
    return (
        assign_exam(questions, n_exams)
        .select(
            F.col("id").alias("question_id"),
            F.col("statement").alias("question"),
            "exam_id",
            F.explode_outer("properties").alias("prop"),
        )
        .select(
            "question_id",
            "question",
            F.col("prop.id").alias("property_id"),
            F.col("prop.key").alias("property_name"),
            "exam_id",
        )
        .join(exams, "exam_id", "inner")
        .select(
            "question_id",
            "question",
            "property_id",
            "property_name",
            "exam_id",
            "exam_type",
            "exam_year",
        )
    )


def property_frequency(question_props: DataFrame) -> DataFrame:
    """Tabela 2: quantas questões de cada exame cobram cada propriedade."""
    return (
        question_props.where(F.col("property_id").isNotNull())
        .groupBy("property_id", "property_name", "exam_id", "exam_type", "exam_year")
        .agg(F.countDistinct("question_id").alias("question_count"))
        .orderBy(F.desc("question_count"), "property_id", "exam_id")
    )
