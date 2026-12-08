from __future__ import annotations

import json
from typing import Dict, Any, List

from pyspark.sql import DataFrame
from pyspark.sql import Row


def schema_to_dict(schema) -> List[Dict[str, Any]]:
    out = []
    for field in schema.fields:
        out.append(
            {
                "name": field.name,
                "type": field.dataType.simpleString(),
                "nullable": field.nullable,
            }
        )
    return out


def dataframe_preview(df: DataFrame, preview_size: int = 100) -> List[Dict[str, Any]]:
    bounded = max(1, min(int(preview_size), 1000))
    raw_rows = df.limit(bounded).toJSON().collect()
    records: List[Dict[str, Any]] = []

    for item in raw_rows:
        if isinstance(item, str):
            records.append(json.loads(item))
        elif isinstance(item, Row):
            row_dict = item.asDict(recursive=True)
            if list(row_dict.keys()) == ["value"] and isinstance(row_dict["value"], str):
                try:
                    records.append(json.loads(row_dict["value"]))
                except Exception:
                    records.append(row_dict)
            else:
                records.append(row_dict)
        elif isinstance(item, dict):
            records.append(item)
        else:
            records.append(json.loads(str(item)))

    return records


def dataframe_summary(df: DataFrame, preview_size: int = 100) -> Dict[str, Any]:
    records = dataframe_preview(df, preview_size=preview_size)
    return {
        "columns": [f.name for f in df.schema.fields],
        "schema": schema_to_dict(df.schema),
        "records": records,
        "recordCount": df.count(),
        "columnCount": len(df.columns),
        "previewSize": len(records),
    }
