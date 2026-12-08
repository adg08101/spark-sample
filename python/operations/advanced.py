from __future__ import annotations

import io
from contextlib import redirect_stdout
from typing import Dict, Any, Tuple

from pyspark.sql import DataFrame
from pyspark.sql import functions as F
from pyspark.sql.window import Window


def execute_advanced(df: DataFrame, operation_id: str, params: Dict[str, Any]) -> Tuple[DataFrame, str, str, Dict[str, Any]]:
    if operation_id == "window_examples":
        partition_column = params.get("partitionColumn")
        order_column = params.get("orderColumn")
        value_column = params.get("valueColumn")
        if not partition_column or not order_column or not value_column:
            raise ValueError("partitionColumn, orderColumn, and valueColumn are required")

        base_window = Window.partitionBy(partition_column).orderBy(F.col(order_column).asc())
        running_window = base_window.rowsBetween(Window.unboundedPreceding, Window.currentRow)

        out = (
            df.withColumn("row_number", F.row_number().over(base_window))
            .withColumn("rank", F.rank().over(base_window))
            .withColumn("dense_rank", F.dense_rank().over(base_window))
            .withColumn("lag_value", F.lag(F.col(value_column), 1).over(base_window))
            .withColumn("lead_value", F.lead(F.col(value_column), 1).over(base_window))
            .withColumn("running_total", F.sum(F.col(value_column)).over(running_window))
        )

        return (
            out,
            "result_df = df.withColumn(...window expressions...)",
            "-- SQL equivalent uses OVER(PARTITION BY ... ORDER BY ...) window clauses",
            {
                "type": "transformation",
                "shuffle": True,
                "technical": "Window functions typically require partition and ordering shuffle/sort stages.",
            },
        )

    if operation_id == "execution_plan":
        mode = params.get("mode", "formatted")
        buffer = io.StringIO()
        with redirect_stdout(buffer):
            if mode:
                df.explain(mode=mode)
            else:
                df.explain()
        plan = buffer.getvalue()

        out = df
        return (
            out,
            "df.explain(mode='formatted')",
            "-- No direct SQL equivalent for explain API output",
            {
                "type": "action",
                "shuffle": False,
                "technical": "Execution plan collected via Spark explain output.",
                "executionPlan": plan,
            },
        )

    raise ValueError(f"Unsupported advanced operation: {operation_id}")
