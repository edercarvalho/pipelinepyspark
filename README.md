# questions-pipeline

[![ci](https://github.com/edercarvalho/pipelinepyspark/actions/workflows/ci.yml/badge.svg)](https://github.com/edercarvalho/pipelinepyspark/actions/workflows/ci.yml)

Pipeline batch em **PySpark** que ingere um JSON aninhado de questões de vestibular, normaliza a estrutura e publica duas tabelas analíticas no catálogo Hive do Spark, em Parquet.

## Arquitetura

```
data/questions.json ──► leitura com schema explícito ──► explode(properties) ──► join dim. exames
   (JSON multilinha,         (StructType, sem               (1 linha por          (ENEM / FUVEST / UERJ)
    arrays aninhados)         inferência)                    questão×propriedade)
                                                                   │
                               ┌───────────────────────────────────┴─────────────────┐
                               ▼                                                     ▼
              questions.question_properties                         questions.property_frequency
              Parquet, particionada por exam_type                   nº de questões por propriedade e exame
```

| Tabela | Grão | Colunas |
|---|---|---|
| `question_properties` | questão × propriedade | `question_id, question, property_id, property_name, exam_id, exam_type, exam_year` |
| `property_frequency` | propriedade × exame | `property_id, property_name, exam_id, exam_type, exam_year, question_count` |

## Decisões técnicas

- **Schema explícito** (`schemas.py`): o JSON tem arrays de structs; declarar o schema evita uma passada extra de inferência e torna o contrato de dados explícito.
- **Transformações puras** (`transform.py`): funções `DataFrame -> DataFrame`, sem I/O, testadas com pytest em Spark local.
- **`explode_outer`**: questões sem propriedades não são descartadas silenciosamente na tabela de detalhe.
- **`countDistinct`** na agregação: a frequência conta questões, não linhas duplicadas.
- **Particionamento por `exam_type`**: o filtro mais comum para consumo analítico.

## Como executar

Requer Java 17 e [uv](https://docs.astral.sh/uv/).

```bash
uv sync
uv run pytest -q
uv run questions-pipeline --source data/questions.json --database questions
```

Com Docker:

```bash
docker build -t questions-pipeline .
docker run --rm questions-pipeline
```

## Estrutura

```
src/questions_pipeline/
  schemas.py     # schemas de entrada e dimensão de exames
  transform.py   # regras de negócio
  pipeline.py    # entrada/saída e CLI
tests/           # testes unitários das transformações
data/            # dataset de exemplo (texto sintético)
```

> A associação questão → exame (`id % 5`) é sintética, pois o dataset de origem não traz essa informação.

## Histórico

A primeira versão (2020) era um notebook Colab com Spark 2.4. Esta versão reorganiza o código em pacote, troca o upload manual por CLI, corrige a agregação (que agrupava pelos arrays inteiros em vez de por propriedade) e adiciona testes, Docker e CI.
