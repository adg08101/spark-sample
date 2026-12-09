# Spark Data Engineering Academy

A locally hosted interactive Spark learning platform using real execution through:

- **Frontend:** HTML/CSS/Vanilla JS
- **Backend:** Node.js + Express
- **Execution Engine:** Python + PySpark (Spark Connect)
- **Runtime:** Spark 4.2.1 in Docker (`spark:4.2.1-python3`)

---

## Current Status

This repository is now running in **live execution mode** (not browser simulation).

Implemented and validated:

- Spark Connect health checks via API
- Dataset registration/listing/loading/preview/schema
- File uploads (`csv`, `json`, `parquet`) with backend persistence
- Operation registry + real Spark execution (basic/intermediate/selected advanced)
- SQL execution endpoint (`SELECT` only)
- Result dataset persistence as Parquet
- Execution history tracking
- Frontend wired to backend APIs for real runs

---

## Architecture

```mermaid
flowchart LR
    A[Browser UI] --> B[Express API :3000]
    B --> C[Python Executor]
    C --> D[Spark Connect sc://localhost:15002]
    D --> E[Spark Runtime in Docker]
    E --> F[/data mount]
```

Container details:

- Container name: `spark-academy`
- Image: `spark:4.2.1-python3`
- Ports: `127.0.0.1:4040->4040`, `127.0.0.1:15002->15002`
- Host/Container data mapping: `./data` ↔ `/data`

---

## Repository Structure

```text
spark-sample/
├── data/
│   ├── samples/
│   ├── uploads/
│   └── output/
├── public/
│   ├── index.html
│   └── js/
│       ├── app.js
│       ├── mock-data.js
│       └── operations.js
├── python/
│   ├── executor.py
│   ├── spark_session.py
│   ├── dataset_manager.py
│   ├── serializers.py
│   ├── operation_registry.py
│   └── operations/
│       ├── basic.py
│       ├── intermediate.py
│       └── advanced.py
├── server.js
├── package.json
└── PROJECT_PROGRESS.md
```

---

## Prerequisites

- Windows + WSL2-enabled Docker Desktop
- Docker CLI
- Node.js
- Python 3.11

---

## Quick Start

### 1) Start Spark container

PowerShell:

```powershell
docker run -d --name spark-academy -p 127.0.0.1:4040:4040 -p 127.0.0.1:15002:15002 -v "${PWD}/data:/data" spark:4.2.1-python3 sleep infinity
```

### 2) Start Spark Connect server in container

```powershell
docker exec spark-academy /opt/spark/sbin/start-connect-server.sh
```

### 3) Install Node dependencies

```powershell
npm install
```

### 4) Create Python environment and install required packages

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install --upgrade pip
python -m pip install pyspark==4.2.1 pytest pandas pyarrow grpcio grpcio-status zstandard
```

### 5) Run backend server

```powershell
npm start
```

Application URL:

- `http://127.0.0.1:3000`

---

## API Endpoints

### Health

- `GET /api/health`
- `GET /api/spark/health`

### Datasets

- `GET /api/datasets`
- `POST /api/datasets/upload`
- `POST /api/datasets/load`
- `GET /api/datasets/:id/schema`
- `GET /api/datasets/:id/preview`

### Operations

- `GET /api/operations`
- `GET /api/operations/:id`
- `POST /api/operations/execute`

### SQL

- `POST /api/sql/execute` (read-only `SELECT` policy)

### History and Export

- `GET /api/history`
- `DELETE /api/history`
- `POST /api/results/export`

---

## Validated Workflow (Real Spark)

Using the sample dataset `transactions.csv`:

- Dataset load returns `recordCount = 8`
- Operation `filter` with `amount > 1000` returns `outputRows = 4`

Example payload:

```json
{
  "operation": "filter",
  "datasetId": "<transactions_dataset_id>",
  "params": {
    "column": "amount",
    "operator": ">",
    "value": 1000
  },
  "previewSize": 25
}
```

---

## Notes on Execution Model

- Each backend request invokes `python/executor.py` with structured JSON payload.
- Operations run against Spark through Spark Connect.
- Result DataFrames are persisted and registered as new datasets for chaining.
- History entries include operation metadata, timing, input/output rows, and generated code.

---

## Known Constraints

- Frontend dynamic forms are generic; some advanced operations may require careful parameter selection.
- SQL endpoint intentionally blocks non-`SELECT` statements.
- Spark UI port may auto-switch internally if port conflicts occur in-container; API execution remains unaffected if Spark Connect is healthy.

---

## Next Milestones

- Add automated Python tests for operation payload permutations and edge cases.
- Add API integration tests for critical routes.
- Add richer frontend controls for complex operations (multi-aggregation `groupby`, window config presets).
- Add downloadable export links in UI.

---

## Databricks Notes (from your new files)

I reviewed the new notebook archive `8.+Dataframes+y+Datasets+en+Databricks.dbc` (contains `Dataframes y Datasets en Databricks.sql`).

Key learning flow in that notebook:

- Create nested `Row` objects and build DataFrames with arrays/structs.
- Use `display(df)` to inspect tables in Databricks notebooks.
- Combine DataFrames with `union`.
- Persist and reload Parquet files.
- Flatten nested arrays with `explode` + `selectExpr`.
- Filter with `filter` / `where` and boolean conditions.
- Handle nulls with `fillna` and null checks (`isNull`).
- Aggregate with `groupBy`, `agg`, `countDistinct`, `describe`.
- Convert to pandas for plotting and visualize in notebook output.

### How Databricks works (quick view)

- **Workspace + notebooks:** You develop in notebooks (Python/SQL/Scala/R) and run cells interactively.
- **Compute clusters:** Code runs on managed Spark clusters; sessions share Spark context per attached compute.
- **Lakehouse data model:** Typical storage is Delta/Parquet on cloud object storage with ACID support via Delta Lake.
- **Job orchestration:** Notebooks/scripts can be productionized as scheduled Jobs.
- **Data + ML platform:** Databricks combines ETL, SQL analytics, governance, and ML workflows in one platform.

### `dbutils` focus

Your notebook already uses:

```python
dbutils.fs.rm("/tmp/databricks-df-example.parquet", True)
```

That command recursively removes a path (second argument `True` = recursive).

Common `dbutils` utilities you’ll use most:

- **`dbutils.fs`**: file operations in DBFS/mounted storage (`ls`, `rm`, `cp`, `mv`, `mkdirs`, `head`, `put`).
- **`dbutils.widgets`**: notebook parameters (`text`, `dropdown`, `get`) for reusable pipelines.
- **`dbutils.secrets`**: read secrets safely from secret scopes (`get`) instead of hardcoding credentials.
- **`dbutils.notebook`**: compose notebook workflows (`run`, `exit`).

Path tips:

- Use `dbfs:/...` for DBFS URIs (portable style).
- `/dbfs/...` maps DBFS to local driver filesystem view.
- Keep production paths outside temporary folders (`/tmp`) when data should persist.

### Official URLs

- Databricks base page: `https://www.databricks.com/`
- Databricks docs home: `https://docs.databricks.com/`
- Databricks Utilities (`dbutils`) docs: `https://docs.databricks.com/en/dev-tools/databricks-utils.html`
- Databricks learning hub: `https://www.databricks.com/learn`

---

## Progress Tracking

See `PROJECT_PROGRESS.md` for phase-level checklist and verification summary.
