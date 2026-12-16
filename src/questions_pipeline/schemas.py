"""Schemas explícitos: evitam inferência cara e garantem tipos estáveis no JSON aninhado."""
from pyspark.sql.types import (
    ArrayType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
)

QUESTION_SCHEMA = StructType(
    [
        StructField("answer_key", IntegerType(), True),
        StructField("difficulty", StringType(), True),
        StructField("grade", LongType(), True),
        StructField("id", IntegerType(), True),
        StructField("lecture", IntegerType(), True),
        StructField(
            "options",
            ArrayType(
                StructType(
                    [
                        StructField("description", StringType(), True),
                        StructField("id", IntegerType(), True),
                    ]
                )
            ),
            True,
        ),
        StructField(
            "properties",
            ArrayType(
                StructType(
                    [
                        StructField("id", StringType(), True),
                        StructField("key", StringType(), True),
                        StructField("value", IntegerType(), True),
                    ]
                )
            ),
            True,
        ),
        StructField(
            "skill",
            StructType(
                [
                    StructField("code", LongType(), True),
                    StructField(
                        "heading_topic",
                        StructType(
                            [
                                StructField("id", IntegerType(), True),
                                StructField("name", StringType(), True),
                            ]
                        ),
                    ),
                    StructField("name", StringType(), True),
                ]
            ),
        ),
        StructField("statement", StringType(), True),
    ]
)

EXAM_SCHEMA = StructType(
    [
        StructField("exam_id", IntegerType(), False),
        StructField("exam_type", StringType(), False),
        StructField("exam_year", IntegerType(), False),
    ]
)

# Dimensão de exames de exemplo. As questões são distribuídas entre eles por id % N.
EXAMS = [
    (0, "ENEM", 2019),
    (1, "ENEM", 2020),
    (2, "FUVEST", 2020),
    (3, "FUVEST", 2019),
    (4, "UERJ", 2020),
]
