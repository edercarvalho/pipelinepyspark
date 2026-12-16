import os
import sys

import pytest
from pyspark.sql import SparkSession

# Garante que driver e workers usem o mesmo interpretador (evita PYTHON_VERSION_MISMATCH).
os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

from questions_pipeline.schemas import QUESTION_SCHEMA
from questions_pipeline.transform import build_exams, property_frequency, question_properties


@pytest.fixture(scope="session")
def spark():
    s = (
        SparkSession.builder.master("local[1]")
        .appName("tests")
        .config("spark.sql.shuffle.partitions", "1")
        .config("spark.ui.enabled", "false")
        .getOrCreate()
    )
    yield s
    s.stop()


def q(qid, props):
    return {
        "id": qid,
        "statement": f"questão {qid}",
        "properties": [{"id": p, "key": f"nome_{p}", "value": 1} for p in props],
    }


@pytest.fixture
def questions(spark):
    rows = [q(0, ["a", "b"]), q(5, ["a"]), q(1, ["b"]), q(2, [])]
    return spark.createDataFrame(rows, QUESTION_SCHEMA)


def test_question_properties_explodes_and_joins_exam(spark, questions):
    out = question_properties(questions, build_exams(spark))
    rows = {(r.question_id, r.property_id, r.exam_type, r.exam_year) for r in out.collect()}
    assert rows == {
        (0, "a", "ENEM", 2019),
        (0, "b", "ENEM", 2019),
        (5, "a", "ENEM", 2019),  # 5 % 5 == 0
        (1, "b", "ENEM", 2020),
        (2, None, "FUVEST", 2020),  # sem propriedades: mantida pelo explode_outer
    }


def test_property_frequency_counts_distinct_questions(spark, questions):
    t1 = question_properties(questions, build_exams(spark))
    out = {(r.property_id, r.exam_id): r.question_count for r in property_frequency(t1).collect()}
    assert out == {("a", 0): 2, ("b", 0): 1, ("b", 1): 1}


def test_real_dataset_parses_with_schema(spark):
    df = spark.read.option("multiLine", True).json("data/questions.json", schema=QUESTION_SCHEMA)
    assert df.where("id IS NULL").count() == 0
    assert df.count() > 0
