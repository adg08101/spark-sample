from __future__ import annotations

from typing import Dict, Any, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def _literal(value: Any):
    if isinstance(value, (int, float)):
        return value
    try:
        num = float(value)
        if str(value).strip().replace(".", "", 1).isdigit():
            return num
    except Exception:
        pass
    return str(value)


def _comparison(column, operator: str, value):
    if operator == "==":
        return column == value
    if operator == "!=":
        return column != value
    if operator == ">":
        return column > value
    if operator == "<":
        return column < value
    if operator == ">=":
        return column >= value
    if operator == "<=":
        return column <= value
    if operator == "contains":
        return column.cast("string").contains(str(value))
    raise ValueError(f"Unsupported operator: {operator}")


def execute_basic(df: DataFrame, operation_id: str, params: Dict[str, Any]) -> Tuple[DataFrame, str, str, Dict[str, Any]]:
    if operation_id in ["show", "print_schema", "read_csv", "read_json", "read_parquet"]:
        return (
            df,
            "# Dataset loaded and ready",
            "-- Dataset loaded and ready",
            {
                "type": "action",
                "shuffle": False,
                "technical": "Dataset load/inspection operation.",
            },
        )

    if operation_id == "select":
        columns = params.get("columns") or []
        if not columns:
            raise ValueError("`columns` is required for select")
        out = df.select(*columns)
        return (
            out,
            f"result_df = df.select({', '.join([repr(c) for c in columns])})",
            f"SELECT {', '.join(columns)} FROM input_dataset",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": f"Projection selected {len(columns)} columns.",
            },
        )

    if operation_id in ["filter", "where"]:
        column = params.get("column")
        operator = params.get("operator", "==")
        value = _literal(params.get("value"))
        if not column:
            raise ValueError("`column` is required for filter/where")
        condition = _comparison(F.col(column), operator, value)
        out = df.filter(condition)
        return (
            out,
            f"result_df = df.filter(F.col({column!r}) {operator} {value!r})",
            f"SELECT * FROM input_dataset WHERE {column} {operator if operator != '==' else '='} {value!r}",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": f"Predicate applied on column `{column}`.",
            },
        )

    if operation_id == "with_column":
        new_column = params.get("newColumn")
        expression = params.get("expression")
        if not new_column or not expression:
            raise ValueError("`newColumn` and `expression` are required for with_column")

        if expression.get("type") == "multiply":
            src = expression.get("sourceColumn")
            factor = float(expression.get("value", 1))
            out = df.withColumn(new_column, F.col(src) * F.lit(factor))
            pyspark_code = f"result_df = df.withColumn({new_column!r}, F.col({src!r}) * F.lit({factor}))"
            sql_code = f"SELECT *, ({src} * {factor}) AS {new_column} FROM input_dataset"
        elif expression.get("type") == "add":
            src = expression.get("sourceColumn")
            add_value = float(expression.get("value", 0))
            out = df.withColumn(new_column, F.col(src) + F.lit(add_value))
            pyspark_code = f"result_df = df.withColumn({new_column!r}, F.col({src!r}) + F.lit({add_value}))"
            sql_code = f"SELECT *, ({src} + {add_value}) AS {new_column} FROM input_dataset"
        elif expression.get("type") == "uppercase":
            src = expression.get("sourceColumn")
            out = df.withColumn(new_column, F.upper(F.col(src).cast("string")))
            pyspark_code = f"result_df = df.withColumn({new_column!r}, F.upper(F.col({src!r}).cast('string')))"
            sql_code = f"SELECT *, UPPER(CAST({src} AS STRING)) AS {new_column} FROM input_dataset"
        else:
            raise ValueError("Unsupported with_column expression type")

        return (
            out,
            pyspark_code,
            sql_code,
            {
                "type": "transformation",
                "shuffle": False,
                "technical": "Derived column added with deterministic expression.",
            },
        )

    if operation_id == "drop":
        columns = params.get("columns") or []
        if not columns:
            raise ValueError("`columns` is required for drop")
        out = df.drop(*columns)
        return (
            out,
            f"result_df = df.drop({', '.join([repr(c) for c in columns])})",
            f"SELECT * EXCEPT ({', '.join(columns)}) FROM input_dataset",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": f"Dropped {len(columns)} columns.",
            },
        )

    if operation_id == "rename_column":
        old_name = params.get("oldName")
        new_name = params.get("newName")
        if not old_name or not new_name:
            raise ValueError("`oldName` and `newName` are required for rename_column")
        out = df.withColumnRenamed(old_name, new_name)
        return (
            out,
            f"result_df = df.withColumnRenamed({old_name!r}, {new_name!r})",
            f"SELECT * FROM input_dataset -- with `{old_name}` renamed to `{new_name}`",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": "Column rename operation applied.",
            },
        )

    if operation_id == "distinct":
        out = df.distinct()
        return (
            out,
            "result_df = df.distinct()",
            "SELECT DISTINCT * FROM input_dataset",
            {
                "type": "transformation",
                "shuffle": True,
                "technical": "Distinct usually introduces a shuffle to identify unique rows.",
            },
        )

    if operation_id == "count":
        counted = df.count()
        out = df.sparkSession.createDataFrame([{"count": int(counted)}])
        return (
            out,
            "count_value = df.count()",
            "SELECT COUNT(*) AS count FROM input_dataset",
            {
                "type": "action",
                "shuffle": False,
                "technical": f"Action evaluated with row count {counted}.",
            },
        )

    if operation_id == "orderby":
        column = params.get("column")
        direction = params.get("direction", "asc").lower()
        if not column:
            raise ValueError("`column` is required for orderby")
        out = df.orderBy(F.col(column).desc() if direction == "desc" else F.col(column).asc())
        return (
            out,
            f"result_df = df.orderBy(F.col({column!r}).{'desc' if direction == 'desc' else 'asc'}())",
            f"SELECT * FROM input_dataset ORDER BY {column} {direction.upper()}",
            {
                "type": "transformation",
                "shuffle": True,
                "technical": "Global sorting generally requires shuffle.",
            },
        )

    if operation_id == "limit":
        n = int(params.get("limit", 10))
        out = df.limit(n)
        return (
            out,
            f"result_df = df.limit({n})",
            f"SELECT * FROM input_dataset LIMIT {n}",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": f"Limited output to {n} rows.",
            },
        )

    raise ValueError(f"Unsupported basic operation: {operation_id}")
