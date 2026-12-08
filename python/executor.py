from __future__ import annotations

import json
import os
import re
import sys
import time
from typing import Dict, Any
from uuid import uuid4

from pyspark.sql import DataFrame

from dataset_manager import (
    append_history,
    clear_history,
    ensure_directories,
    export_result_dataset,
    get_dataset,
    list_registered_datasets,
    load_dataframe,
    persist_result_dataframe,
    read_history,
    register_dataset,
    seed_sample_datasets,
)
from operation_registry import OPERATIONS, get_operation
from serializers import dataframe_summary, schema_to_dict
from spark_session import spark_health, create_spark_session
from operations.basic import execute_basic
from operations.intermediate import execute_intermediate
from operations.advanced import execute_advanced


READ_ONLY_SQL_PATTERN = re.compile(r"^\s*select\b", re.IGNORECASE | re.DOTALL)


def fail(message: str, details: Dict[str, Any] | None = None):
    payload = {"success": False, "error": message}
    if details:
        payload["details"] = details
    print(json.dumps(payload))
    sys.exit(1)


def ok(data: Dict[str, Any]):
    payload = {"success": True, **data}
    print(json.dumps(payload, default=str))
    sys.exit(0)


def ensure_payload() -> Dict[str, Any]:
    if len(sys.argv) < 2:
        return {}
    try:
        return json.loads(sys.argv[1])
    except Exception as exc:
        fail("Invalid payload JSON", {"reason": str(exc)})


def explain_for_operation(operation_id: str, meta: Dict[str, Any], input_rows: int, output_rows: int) -> str:
    kind = meta.get("type", "transformation")
    shuffle = meta.get("shuffle", False)
    shuffle_text = "may introduce a shuffle" if shuffle else "does not require a shuffle in typical plans"
    return (
        f"Operation `{operation_id}` executed as a {kind}. "
        f"Input rows: {input_rows}, output rows: {output_rows}. "
        f"Based on Spark behavior, this operation {shuffle_text}."
    )


def operation_dispatch(spark, operation_id: str, payload: Dict[str, Any]):
    op = get_operation(operation_id)
    params = payload.get("params", {})

    left_dataset_id = payload.get("datasetId") or payload.get("leftDatasetId")
    if not left_dataset_id and operation_id not in {"read_csv", "read_json", "read_parquet"}:
        fail("datasetId is required")

    left_dataset = get_dataset(left_dataset_id) if left_dataset_id else None
    left_df: DataFrame | None = load_dataframe(spark, left_dataset) if left_dataset else None

    right_df = None
    right_dataset_id = payload.get("rightDatasetId")
    if right_dataset_id:
        right_df = load_dataframe(spark, get_dataset(right_dataset_id))

    if operation_id in {
        "show",
        "print_schema",
        "select",
        "filter",
        "where",
        "with_column",
        "drop",
        "rename_column",
        "distinct",
        "count",
        "orderby",
        "limit",
        "read_csv",
        "read_json",
        "read_parquet",
    }:
        out_df, pyspark_code, sql_code, meta = execute_basic(left_df, operation_id, params)
    elif operation_id in {
        "groupby",
        "join",
        "union_by_name",
        "drop_duplicates",
        "fill_na",
        "drop_na",
        "cast",
        "when_otherwise",
        "pivot",
        "date_functions",
    }:
        out_df, pyspark_code, sql_code, meta = execute_intermediate(
            left_df,
            operation_id,
            params,
            right_df=right_df,
        )
    elif operation_id in {"window_examples", "execution_plan"}:
        out_df, pyspark_code, sql_code, meta = execute_advanced(left_df, operation_id, params)
    else:
        fail("Operation not implemented", {"operation": operation_id})

    return op, left_df, out_df, pyspark_code, sql_code, meta


def execute_operation(payload: Dict[str, Any]):
    ensure_directories()
    operation_id = payload.get("operation")
    if not operation_id:
        fail("operation is required")

    spark = create_spark_session("SparkAcademyOperationExecutor")
    start = time.perf_counter()

    op, input_df, output_df, pyspark_code, sql_code, meta = operation_dispatch(spark, operation_id, payload)

    input_rows = input_df.count()
    output_summary = dataframe_summary(output_df, preview_size=int(payload.get("previewSize", 100)))
    output_rows = output_summary["recordCount"]

    result_dataset = persist_result_dataframe(
        output_df,
        base_name=operation_id,
        file_format="parquet",
        parent_dataset_id=payload.get("datasetId") or payload.get("leftDatasetId"),
    )

    duration_ms = int((time.perf_counter() - start) * 1000)
    explanation = explain_for_operation(operation_id, meta, input_rows, output_rows)

    history_entry = {
        "id": f"exec_{uuid4().hex[:12]}",
        "timestamp": time.time(),
        "datasetId": payload.get("datasetId") or payload.get("leftDatasetId"),
        "operation": operation_id,
        "parameters": payload.get("params", {}),
        "executionTimeMs": duration_ms,
        "inputRows": input_rows,
        "outputRows": output_rows,
        "success": True,
        "pysparkCode": pyspark_code,
        "sqlCode": sql_code,
        "resultDatasetId": result_dataset["id"],
    }
    append_history(history_entry)

    ok(
        {
            "operation": operation_id,
            "executionMode": "spark",
            "executionTimeMs": duration_ms,
            "inputRows": input_rows,
            "outputRows": output_rows,
            "inputColumns": len(input_df.columns),
            "outputColumns": output_summary["columnCount"],
            "columns": output_summary["columns"],
            "records": output_summary["records"],
            "schema": output_summary["schema"],
            "pysparkCode": pyspark_code,
            "sqlCode": sql_code,
            "explanation": explanation,
            "resultDatasetId": result_dataset["id"],
            "sparkVersion": spark.version,
            "meta": {
                "operationName": op["name"],
                "level": op["level"],
                "category": op["category"],
                "requiresShuffle": op["requiresShuffle"],
                "technical": meta.get("technical"),
                "executionPlan": meta.get("executionPlan"),
            },
        }
    )


def execute_sql(payload: Dict[str, Any]):
    ensure_directories()
    dataset_id = payload.get("datasetId")
    sql = payload.get("sql", "")
    if not dataset_id:
        fail("datasetId is required")
    if not sql:
        fail("sql is required")
    if not READ_ONLY_SQL_PATTERN.match(sql):
        fail("Only read-only SELECT SQL statements are allowed")

    spark = create_spark_session("SparkAcademySqlExecutor")
    dataset = get_dataset(dataset_id)
    df = load_dataframe(spark, dataset)
    view_name = "input_dataset"
    df.createOrReplaceTempView(view_name)

    start = time.perf_counter()
    result_df = spark.sql(sql)
    result_summary = dataframe_summary(result_df, preview_size=int(payload.get("previewSize", 100)))
    result_dataset = persist_result_dataframe(result_df, base_name="sql_result", file_format="parquet", parent_dataset_id=dataset_id)
    duration_ms = int((time.perf_counter() - start) * 1000)

    history_entry = {
        "id": f"exec_{uuid4().hex[:12]}",
        "timestamp": time.time(),
        "datasetId": dataset_id,
        "operation": "spark_sql",
        "parameters": {"sql": sql},
        "executionTimeMs": duration_ms,
        "inputRows": df.count(),
        "outputRows": result_summary["recordCount"],
        "success": True,
        "pysparkCode": f"spark.sql({sql!r})",
        "sqlCode": sql,
        "resultDatasetId": result_dataset["id"],
    }
    append_history(history_entry)

    ok(
        {
            "operation": "spark_sql",
            "executionMode": "spark",
            "executionTimeMs": duration_ms,
            "inputRows": df.count(),
            "outputRows": result_summary["recordCount"],
            "columns": result_summary["columns"],
            "records": result_summary["records"],
            "schema": result_summary["schema"],
            "pysparkCode": f"spark.sql({sql!r})",
            "sqlCode": sql,
            "explanation": "Read-only Spark SQL query executed against registered dataset view.",
            "resultDatasetId": result_dataset["id"],
        }
    )


def main():
    ensure_directories()
    payload = ensure_payload()
    command = payload.get("command")
    if not command:
        fail("command is required")

    if command == "spark_health":
        health = spark_health()
        ok(health)
    elif command == "seed_samples":
        seeded = seed_sample_datasets()
        ok({"seeded": seeded})
    elif command == "list_datasets":
        seed_sample_datasets()
        ok({"datasets": list_registered_datasets()})
    elif command == "register_dataset":
        file_name = payload.get("fileName")
        host_path = payload.get("hostPath")
        file_format = payload.get("format")
        options = payload.get("options", {})
        source = payload.get("source", "uploads")
        if not file_name or not host_path or not file_format:
            fail("fileName, hostPath and format are required")
        dataset = register_dataset(
            file_name=file_name,
            host_path=os.path.abspath(host_path),
            file_format=file_format,
            options=options,
            source=source,
        )
        ok({"dataset": dataset})
    elif command == "load_dataset":
        dataset_id = payload.get("datasetId")
        if not dataset_id:
            fail("datasetId is required")
        spark = create_spark_session("SparkAcademyLoadDataset")
        dataset = get_dataset(dataset_id)
        df = load_dataframe(spark, dataset)
        summary = dataframe_summary(df, preview_size=int(payload.get("previewSize", 100)))
        ok({"dataset": dataset, **summary, "sparkVersion": spark.version})
    elif command == "dataset_schema":
        dataset_id = payload.get("datasetId")
        if not dataset_id:
            fail("datasetId is required")
        spark = create_spark_session("SparkAcademyDatasetSchema")
        dataset = get_dataset(dataset_id)
        df = load_dataframe(spark, dataset)
        ok({
            "dataset": dataset,
            "schema": schema_to_dict(df.schema),
            "recordCount": df.count(),
            "columnCount": len(df.columns),
        })
    elif command == "dataset_preview":
        dataset_id = payload.get("datasetId")
        if not dataset_id:
            fail("datasetId is required")
        spark = create_spark_session("SparkAcademyDatasetPreview")
        dataset = get_dataset(dataset_id)
        df = load_dataframe(spark, dataset)
        summary = dataframe_summary(df, preview_size=int(payload.get("previewSize", 100)))
        ok({"dataset": dataset, **summary})
    elif command == "operations":
        ok({"operations": OPERATIONS})
    elif command == "operation_detail":
        operation_id = payload.get("operation")
        if not operation_id:
            fail("operation is required")
        ok({"operation": get_operation(operation_id)})
    elif command == "execute_operation":
        execute_operation(payload)
    elif command == "execute_sql":
        execute_sql(payload)
    elif command == "history":
        ok({"history": read_history()})
    elif command == "history_clear":
        clear_history()
        ok({"cleared": True})
    elif command == "export_result":
        dataset_id = payload.get("datasetId")
        export_format = payload.get("format", "parquet")
        if not dataset_id:
            fail("datasetId is required")
        spark = create_spark_session("SparkAcademyExport")
        dataset = get_dataset(dataset_id)
        export_info = export_result_dataset(spark, dataset, export_format)
        ok({"export": export_info})
    else:
        fail(f"Unknown command: {command}")


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        fail("Executor failed", {"exception": str(exc)})
