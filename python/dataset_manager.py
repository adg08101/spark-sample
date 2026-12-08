from __future__ import annotations

import json
import os
import shutil
from datetime import datetime
from pathlib import Path
from typing import Dict, Any, List
from uuid import uuid4

from pyspark.sql import DataFrame, SparkSession


ROOT_DIR = Path(__file__).resolve().parents[1]
DATA_DIR = ROOT_DIR / "data"
SAMPLES_DIR = DATA_DIR / "samples"
UPLOADS_DIR = DATA_DIR / "uploads"
OUTPUT_DIR = DATA_DIR / "output"
REGISTRY_FILE = OUTPUT_DIR / "datasets_registry.json"
HISTORY_FILE = OUTPUT_DIR / "execution_history.json"
EXPORT_DIR = OUTPUT_DIR / "exports"


def ensure_directories() -> None:
    for path in [DATA_DIR, SAMPLES_DIR, UPLOADS_DIR, OUTPUT_DIR, EXPORT_DIR]:
        path.mkdir(parents=True, exist_ok=True)
    if not REGISTRY_FILE.exists():
        REGISTRY_FILE.write_text("{}", encoding="utf-8")
    if not HISTORY_FILE.exists():
        HISTORY_FILE.write_text("[]", encoding="utf-8")


def now_iso() -> str:
    return datetime.utcnow().isoformat() + "Z"


def is_safe_data_path(candidate: Path) -> bool:
    candidate_resolved = candidate.resolve()
    data_resolved = DATA_DIR.resolve()
    return str(candidate_resolved).startswith(str(data_resolved))


def host_to_spark_path(host_path: Path) -> str:
    relative = host_path.resolve().relative_to(DATA_DIR.resolve())
    return f"/data/{relative.as_posix()}"


def read_registry() -> Dict[str, Any]:
    ensure_directories()
    return json.loads(REGISTRY_FILE.read_text(encoding="utf-8"))


def write_registry(payload: Dict[str, Any]) -> None:
    ensure_directories()
    REGISTRY_FILE.write_text(json.dumps(payload, indent=2), encoding="utf-8")


def read_history() -> List[Dict[str, Any]]:
    ensure_directories()
    return json.loads(HISTORY_FILE.read_text(encoding="utf-8"))


def write_history(entries: List[Dict[str, Any]]) -> None:
    ensure_directories()
    HISTORY_FILE.write_text(json.dumps(entries, indent=2), encoding="utf-8")


def append_history(entry: Dict[str, Any]) -> None:
    history = read_history()
    history.append(entry)
    write_history(history)


def clear_history() -> None:
    write_history([])


def detect_format(file_name: str) -> str:
    suffix = Path(file_name).suffix.lower()
    if suffix == ".csv":
        return "csv"
    if suffix == ".json":
        return "json"
    if suffix == ".parquet":
        return "parquet"
    raise ValueError(f"Unsupported file format for file: {file_name}")


def register_dataset(
    *,
    file_name: str,
    host_path: Path,
    file_format: str,
    options: Dict[str, Any] | None = None,
    source: str = "samples",
    parent_dataset_id: str | None = None,
) -> Dict[str, Any]:
    ensure_directories()
    if not host_path.exists():
        raise FileNotFoundError(f"Dataset file not found: {host_path}")
    if not is_safe_data_path(host_path):
        raise ValueError("Unsafe dataset path")

    registry = read_registry()
    dataset_id = f"ds_{uuid4().hex[:10]}"
    size_bytes = host_path.stat().st_size
    entry = {
        "id": dataset_id,
        "name": file_name,
        "format": file_format,
        "source": source,
        "hostPath": str(host_path),
        "sparkPath": host_to_spark_path(host_path),
        "options": options or {},
        "createdAt": now_iso(),
        "sizeBytes": size_bytes,
        "parentDatasetId": parent_dataset_id,
    }
    registry[dataset_id] = entry
    write_registry(registry)
    return entry


def list_registered_datasets() -> List[Dict[str, Any]]:
    registry = read_registry()
    return sorted(registry.values(), key=lambda item: item.get("createdAt", ""), reverse=True)


def get_dataset(dataset_id: str) -> Dict[str, Any]:
    registry = read_registry()
    if dataset_id not in registry:
        raise KeyError(f"Dataset not found: {dataset_id}")
    return registry[dataset_id]


def seed_sample_datasets() -> List[Dict[str, Any]]:
    ensure_directories()
    seeded = []
    existing = read_registry()
    existing_paths = {Path(v.get("hostPath", "")).resolve() for v in existing.values() if v.get("hostPath")}

    for file_path in SAMPLES_DIR.glob("*"):
        if not file_path.is_file():
            continue
        if file_path.resolve() in existing_paths:
            continue
        file_format = detect_format(file_path.name)
        seeded.append(
            register_dataset(
                file_name=file_path.name,
                host_path=file_path,
                file_format=file_format,
                options={},
                source="samples",
            )
        )
    return seeded


def load_dataframe(spark: SparkSession, dataset: Dict[str, Any]) -> DataFrame:
    file_format = dataset["format"]
    spark_path = dataset["sparkPath"]
    options = dataset.get("options", {}) or {}

    reader = spark.read
    if file_format == "csv":
        reader = reader.options(
            header=str(options.get("header", True)).lower(),
            inferSchema=str(options.get("inferSchema", True)).lower(),
            sep=options.get("delimiter", ","),
            encoding=options.get("encoding", "UTF-8"),
        )
        return reader.csv(spark_path)
    if file_format == "json":
        reader = reader.options(
            multiLine=str(options.get("multiLine", False)).lower(),
        )
        return reader.json(spark_path)
    if file_format == "parquet":
        return reader.parquet(spark_path)

    raise ValueError(f"Unsupported dataset format: {file_format}")


def persist_result_dataframe(
    df: DataFrame,
    *,
    base_name: str,
    file_format: str = "parquet",
    parent_dataset_id: str | None = None,
) -> Dict[str, Any]:
    ensure_directories()
    output_dataset_id = f"result_{uuid4().hex[:10]}"
    target_dir = OUTPUT_DIR / output_dataset_id
    if target_dir.exists():
        shutil.rmtree(target_dir)

    if file_format == "parquet":
        df.write.mode("overwrite").parquet(host_to_spark_path(target_dir))
    elif file_format == "json":
        df.write.mode("overwrite").json(host_to_spark_path(target_dir))
    elif file_format == "csv":
        df.write.mode("overwrite").option("header", "true").csv(host_to_spark_path(target_dir))
    else:
        raise ValueError(f"Unsupported export format: {file_format}")

    return register_dataset(
        file_name=f"{base_name}_{output_dataset_id}",
        host_path=target_dir,
        file_format=file_format,
        options={},
        source="output",
        parent_dataset_id=parent_dataset_id,
    )


def export_result_dataset(
    spark: SparkSession,
    dataset: Dict[str, Any],
    export_format: str,
) -> Dict[str, Any]:
    ensure_directories()
    df = load_dataframe(spark, dataset)
    export_id = f"export_{uuid4().hex[:10]}"
    export_target = EXPORT_DIR / export_id

    if export_target.exists():
        shutil.rmtree(export_target)

    spark_target = host_to_spark_path(export_target)
    if export_format == "parquet":
        df.write.mode("overwrite").parquet(spark_target)
    elif export_format == "json":
        df.write.mode("overwrite").json(spark_target)
    elif export_format == "csv":
        df.write.mode("overwrite").option("header", "true").csv(spark_target)
    else:
        raise ValueError("Unsupported export format")

    return {
        "exportId": export_id,
        "format": export_format,
        "hostPath": str(export_target),
        "sparkPath": spark_target,
        "createdAt": now_iso(),
    }
