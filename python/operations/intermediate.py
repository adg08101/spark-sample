from __future__ import annotations

from typing import Dict, Any, Tuple, List

from pyspark.sql import DataFrame
from pyspark.sql import functions as F


SUPPORTED_JOIN_TYPES = {
    "inner": "inner",
    "left": "left",
    "right": "right",
    "full": "full_outer",
    "full_outer": "full_outer",
    "left_anti": "left_anti",
}


def _build_aggregations(aggregations: List[Dict[str, str]]):
    agg_exprs = []
    sql_fragments = []
    for spec in aggregations:
        func = spec.get("function", "count").lower()
        column = spec.get("column")
        alias = spec.get("alias") or f"{func}_{column or 'all'}"

        if func == "count" and (column is None or column == "*"):
            agg_exprs.append(F.count("*").alias(alias))
            sql_fragments.append(f"COUNT(*) AS {alias}")
            continue

        if not column:
            raise ValueError("Aggregation column is required")

        if func == "sum":
            agg_exprs.append(F.sum(column).alias(alias))
        elif func == "avg":
            agg_exprs.append(F.avg(column).alias(alias))
        elif func == "min":
            agg_exprs.append(F.min(column).alias(alias))
        elif func == "max":
            agg_exprs.append(F.max(column).alias(alias))
        elif func == "count":
            agg_exprs.append(F.count(column).alias(alias))
        else:
            raise ValueError(f"Unsupported aggregation function: {func}")

        sql_fragments.append(f"{func.upper()}({column}) AS {alias}")
    return agg_exprs, sql_fragments


def execute_intermediate(
    left_df: DataFrame,
    operation_id: str,
    params: Dict[str, Any],
    *,
    right_df: DataFrame | None = None,
) -> Tuple[DataFrame, str, str, Dict[str, Any]]:
    if operation_id == "groupby":
        group_columns = params.get("groupColumns") or []
        aggregations = params.get("aggregations") or []
        if not group_columns:
            raise ValueError("`groupColumns` is required")
        if not aggregations:
            raise ValueError("`aggregations` is required")

        agg_exprs, sql_agg = _build_aggregations(aggregations)
        out = left_df.groupBy(*group_columns).agg(*agg_exprs)
        return (
            out,
            f"result_df = df.groupBy({', '.join([repr(c) for c in group_columns])}).agg(...)",
            f"SELECT {', '.join(group_columns)}, {', '.join(sql_agg)} FROM input_dataset GROUP BY {', '.join(group_columns)}",
            {
                "type": "transformation",
                "shuffle": True,
                "technical": "GroupBy triggers shuffle by grouping keys.",
            },
        )

    if operation_id == "join":
        if right_df is None:
            raise ValueError("Right dataset is required for join")
        left_column = params.get("leftColumn")
        right_column = params.get("rightColumn")
        join_type = params.get("joinType", "inner").lower()
        if not left_column or not right_column:
            raise ValueError("`leftColumn` and `rightColumn` are required for join")
        if join_type not in SUPPORTED_JOIN_TYPES:
            raise ValueError(f"Unsupported join type: {join_type}")

        spark_join_type = SUPPORTED_JOIN_TYPES[join_type]
        out = left_df.join(right_df, left_df[left_column] == right_df[right_column], spark_join_type)
        return (
            out,
            f"result_df = left_df.join(right_df, left_df[{left_column!r}] == right_df[{right_column!r}], {spark_join_type!r})",
            f"SELECT * FROM left_dataset l {join_type.upper().replace('_', ' ')} JOIN right_dataset r ON l.{left_column} = r.{right_column}",
            {
                "type": "transformation",
                "shuffle": True,
                "technical": f"{join_type} join performed across two datasets.",
            },
        )

    if operation_id == "union_by_name":
        if right_df is None:
            raise ValueError("Right dataset is required for union_by_name")
        out = left_df.unionByName(right_df, allowMissingColumns=True)
        return (
            out,
            "result_df = left_df.unionByName(right_df, allowMissingColumns=True)",
            "SELECT * FROM left_dataset UNION ALL SELECT * FROM right_dataset",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": "Unioned datasets by column names.",
            },
        )

    if operation_id == "drop_duplicates":
        columns = params.get("columns") or None
        out = left_df.dropDuplicates(columns)
        return (
            out,
            f"result_df = df.dropDuplicates({columns!r})",
            "SELECT DISTINCT * FROM input_dataset",
            {
                "type": "transformation",
                "shuffle": True,
                "technical": "DropDuplicates commonly incurs shuffle.",
            },
        )

    if operation_id == "fill_na":
        value = params.get("value")
        columns = params.get("columns") or None
        out = left_df.fillna(value=value, subset=columns)
        return (
            out,
            f"result_df = df.fillna(value={value!r}, subset={columns!r})",
            "-- SQL equivalent varies by column and type",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": "Null fill applied with DataFrameNaFunctions.",
            },
        )

    if operation_id == "drop_na":
        how = params.get("how", "any")
        subset = params.get("subset")
        out = left_df.dropna(how=how, subset=subset)
        return (
            out,
            f"result_df = df.dropna(how={how!r}, subset={subset!r})",
            "-- SQL equivalent typically uses WHERE col IS NOT NULL predicates",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": "Rows with nulls removed by configured policy.",
            },
        )

    if operation_id == "cast":
        column = params.get("column")
        target_type = params.get("targetType")
        if not column or not target_type:
            raise ValueError("`column` and `targetType` are required for cast")
        out = left_df.withColumn(column, F.col(column).cast(target_type))
        return (
            out,
            f"result_df = df.withColumn({column!r}, F.col({column!r}).cast({target_type!r}))",
            f"SELECT CAST({column} AS {target_type}) AS {column}, * FROM input_dataset",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": "Column cast applied in projection.",
            },
        )

    if operation_id == "when_otherwise":
        new_column = params.get("newColumn")
        condition_column = params.get("conditionColumn")
        operator = params.get("operator", ">")
        condition_value = params.get("conditionValue")
        true_value = params.get("trueValue")
        false_value = params.get("falseValue")

        if not new_column or not condition_column:
            raise ValueError("`newColumn` and `conditionColumn` are required")

        col_expr = F.col(condition_column)
        if operator == ">":
            predicate = col_expr > F.lit(condition_value)
        elif operator == "<":
            predicate = col_expr < F.lit(condition_value)
        elif operator == ">=":
            predicate = col_expr >= F.lit(condition_value)
        elif operator == "<=":
            predicate = col_expr <= F.lit(condition_value)
        elif operator == "==":
            predicate = col_expr == F.lit(condition_value)
        elif operator == "!=":
            predicate = col_expr != F.lit(condition_value)
        else:
            raise ValueError("Unsupported operator for when_otherwise")

        out = left_df.withColumn(new_column, F.when(predicate, F.lit(true_value)).otherwise(F.lit(false_value)))
        return (
            out,
            "result_df = df.withColumn(new_col, F.when(condition, true_value).otherwise(false_value))",
            "SELECT *, CASE WHEN ... THEN ... ELSE ... END AS new_col FROM input_dataset",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": "Conditional expression evaluated row by row.",
            },
        )

    if operation_id == "pivot":
        group_column = params.get("groupColumn")
        pivot_column = params.get("pivotColumn")
        agg_column = params.get("aggColumn")
        agg_function = params.get("aggFunction", "sum").lower()

        if not group_column or not pivot_column or not agg_column:
            raise ValueError("groupColumn, pivotColumn, and aggColumn are required for pivot")

        grouped = left_df.groupBy(group_column).pivot(pivot_column)
        if agg_function == "sum":
            out = grouped.sum(agg_column)
        elif agg_function == "avg":
            out = grouped.avg(agg_column)
        elif agg_function == "count":
            out = grouped.count()
        else:
            raise ValueError("Unsupported pivot aggregation")

        return (
            out,
            f"result_df = df.groupBy({group_column!r}).pivot({pivot_column!r}).{agg_function}({agg_column!r})",
            "-- SQL pivot syntax differs by engine; Spark SQL supports PIVOT in SQL form",
            {
                "type": "transformation",
                "shuffle": True,
                "technical": "Pivot reshapes grouped values and requires shuffle.",
            },
        )

    if operation_id == "date_functions":
        date_column = params.get("dateColumn")
        new_column = params.get("newColumn")
        function_name = params.get("function", "month")
        if not date_column or not new_column:
            raise ValueError("dateColumn and newColumn are required")

        if function_name == "month":
            out = left_df.withColumn(new_column, F.month(F.col(date_column)))
        elif function_name == "year":
            out = left_df.withColumn(new_column, F.year(F.col(date_column)))
        elif function_name == "dayofmonth":
            out = left_df.withColumn(new_column, F.dayofmonth(F.col(date_column)))
        else:
            raise ValueError("Unsupported date function")

        return (
            out,
            f"result_df = df.withColumn({new_column!r}, F.{function_name}(F.col({date_column!r})))",
            f"SELECT *, {function_name.upper()}({date_column}) AS {new_column} FROM input_dataset",
            {
                "type": "transformation",
                "shuffle": False,
                "technical": "Date-part extraction applied as projection.",
            },
        )

    raise ValueError(f"Unsupported intermediate operation: {operation_id}")
