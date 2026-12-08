# Spark Data Engineering Academy

Professional learning repository for Apache Spark and PySpark, focused on practical Data Engineering skills and a real-world sales ETL pipeline.

## 1) Project Overview and Learning Objectives

This project teaches Apache Spark through hands-on infrastructure setup, Spark Connect fundamentals, DataFrame operations, Spark SQL, and file-based data engineering workflows.

### Learning Objectives

- Build a reproducible Spark environment on Windows using WSL 2 and Docker.
- Connect Python to Spark remotely through Spark Connect.
- Practice DataFrame and Spark SQL patterns used in ETL pipelines.
- Validate Parquet read/write workflows.
- Apply testing and troubleshooting best practices.

### Current Iteration Scope

This iteration documents infrastructure and Python environment setup only.

- ✅ Included: WSL 2, Docker Desktop, Spark image/container, Python `venv`, Spark Connect setup guidance.
- ⏳ Deferred intentionally: ETL implementation and additional Python dependencies.

## 2) Technology Stack

| Layer | Technology | Version / Status |
| --- | --- | --- |
| Host OS | Windows | In use |
| Linux compatibility | WSL 2 | Required |
| Container runtime | Docker Desktop | Required |
| Spark image | `spark:4.2.1-python3` | Verified locally |
| Spark runtime | Apache Spark `4.2.1` | Verified in container |
| Spark runtime details | Scala `2.13.18`, OpenJDK `21` | Verified in container |
| Python environment | `venv` | Verified locally |
| Python version | `3.11.0` | Verified locally |
| Installed Python packages | `pip 26.3`, `setuptools 65.5.0` | Verified locally |
| IDE | Visual Studio Code | Required |
| Source control | Git | Required |
| Testing framework | Pytest | Planned for next phase |
| Data formats | CSV, JSON, Parquet | Target formats |

## 3) Architecture Diagram (Mermaid)

```mermaid
flowchart LR
    A[Windows Host] --> B[Python 3.11 venv\nVS Code + scripts]
    B -->|Spark Connect gRPC\nsc://localhost:15002| C[Spark Connect Server in Docker]
    C --> D[Apache Spark 4.2.1 Runtime]
    D --> E[Local files\nCSV / JSON / Parquet]
    D --> F[Spark UI container:4040]
    F --> G[Host browser localhost:4041]
```

### Port Clarification

- Spark Connect endpoint: `15002` (gRPC API for clients).
- Spark UI endpoint: `4040` (inside container, HTTP UI).
- Current host mapping in this workspace: `4041 -> 4040`.

## 4) Technical Prerequisites

- Windows with virtualization enabled in BIOS/UEFI.
- WSL 2 support enabled on Windows.
- Docker Desktop configured for Linux containers with WSL 2 backend.
- Python 3.11 installed on Windows.
- Git and Visual Studio Code installed.

## 5) WSL 2 Installation and Verification

Use an Administrator shell.

### CMD Commands (WSL)

```cmd
wsl --install
wsl --set-default-version 2
wsl --version
wsl -l -v
```

### PowerShell Commands (WSL)

```powershell
wsl --install
wsl --set-default-version 2
wsl --version
wsl -l -v
```

Why these commands are needed:

- `wsl --install`: installs WSL components.
- `wsl --set-default-version 2`: enforces WSL 2 for new distros.
- `wsl --version`: verifies runtime installation.
- `wsl -l -v`: confirms distro list and version.

Expected output:

- At least one distro appears (for example `Ubuntu`).
- `VERSION` should be `2`.

## 6) Docker Desktop Installation and Configuration

Install Docker Desktop from official docs and enable:

- **Use the WSL 2 based engine**.
- Integration with your selected WSL distro.

### CMD Commands (Docker verification)

```cmd
docker --version
docker compose version
docker info
docker run --rm hello-world
```

### PowerShell Commands (Docker verification)

```powershell
docker --version
docker compose version
docker info
docker run --rm hello-world
```

Why these commands are needed:

- Validate CLI and daemon availability.
- Validate Compose plugin.
- Validate container runtime execution path.

Expected output:

- Docker version and daemon metadata are displayed.
- `hello-world` prints a successful container execution message.

## 7) Apache Spark Docker Image Download

### Verified Local Spark Image

The current repository environment has this image:

- `spark:4.2.1-python3` (verified with `docker images`).
- Spark runtime `4.2.1` (verified with `docker exec spark-connect /opt/spark/bin/spark-submit --version`).

### CMD Commands (Spark image pull)

```cmd
set "SPARK_IMAGE=spark:4.2.1-python3"
docker pull %SPARK_IMAGE%
```

### PowerShell Commands (Spark image pull)

```powershell
$env:SPARK_IMAGE="spark:4.2.1-python3"
docker pull $env:SPARK_IMAGE
```

Why this is needed:

- Keeps runtime versions explicit and repeatable.
- Prevents Spark client/server version mismatch later.

## 8) Docker Container Creation and Management

### Verified Current Container

- Name: `spark-connect`
- Image: `spark:4.2.1-python3`
- Ports: `127.0.0.1:15002->15002/tcp`, `127.0.0.1:4041->4040/tcp`

### CMD Commands (container create/start)

```cmd
docker run -d --name spark-connect -p 127.0.0.1:15002:15002 -p 127.0.0.1:4041:4040 spark:4.2.1-python3 sleep infinity
```

### PowerShell Commands (container create/start)

```powershell
docker run -d --name spark-connect -p 127.0.0.1:15002:15002 -p 127.0.0.1:4041:4040 spark:4.2.1-python3 sleep infinity
```

### CMD Commands (container management)

```cmd
docker ps
docker ps -a
docker logs spark-connect
docker stop spark-connect
docker start spark-connect
docker rm spark-connect
```

### PowerShell Commands (container management)

```powershell
docker ps
docker ps -a
docker logs spark-connect
docker stop spark-connect
docker start spark-connect
docker rm spark-connect
```

Why this is needed:

- Ensures deterministic container lifecycle management.
- Helps diagnose state, logs, and port mappings quickly.

## 9) Spark Installation Verification

### CMD Commands (Spark runtime version)

```cmd
docker exec spark-connect /opt/spark/bin/spark-submit --version
```

### PowerShell Commands (Spark runtime version)

```powershell
docker exec spark-connect /opt/spark/bin/spark-submit --version
```

Expected output:

- Spark banner including `version 4.2.1`.
- Scala and Java version details.

## 10) Spark UI Configuration

Spark UI and Spark Connect are different endpoints:

- Spark Connect: `sc://localhost:15002` (gRPC).
- Spark UI: `http://localhost:4041` in current mapping (`4041 -> 4040`).

If you prefer host port `4040`, recreate the container with:

```cmd
-p 127.0.0.1:4040:4040
```

## 11) Python Virtual Environment Creation and Activation

### CMD Commands (Python venv)

```cmd
py -3.11 -m venv .venv
.venv\Scripts\activate.bat
python --version
where python
```

### PowerShell Commands (Python venv)

```powershell
py -3.11 -m venv .venv
.\.venv\Scripts\Activate.ps1
python --version
Get-Command python
```

Why this is needed:

- Isolates dependencies per project.
- Ensures commands run against the intended interpreter.

Expected output:

- Python `3.11.x`.
- Interpreter path under `.venv\Scripts\python.exe`.

## 12) Python Dependency Management

### Verified Current State

- Environment type: `venv`
- Python version: `3.11.0`
- Installed packages: `pip 26.3`, `setuptools 65.5.0`

### CMD Commands (dependency management)

```cmd
python -m pip install --upgrade pip
python -m pip list
python -m pip freeze > requirements.txt
```

### PowerShell Commands (dependency management)

```powershell
python -m pip install --upgrade pip
python -m pip list
python -m pip freeze > requirements.txt
```

Why this is needed:

- Keeps dependencies traceable and reproducible.
- Establishes a lock baseline before adding project libraries.

> For this iteration, do not add extra Python dependencies yet.

## 13) Spark Connect Server and Client Configuration

### Server (container)

- Server endpoint target: `sc://localhost:15002`.
- Current container exposes `15002` on localhost.
- Keep Spark and client versions aligned (`4.2.1`).

### Client (Python)

- Client package for Spark Connect has **not** been installed in this iteration.
- Planned version to match server: `pyspark==4.2.1`.

## 14) Connection Validation

### Status

- Container endpoint exposure: **Verified** (`15002` mapped).
- Python Spark Connect client session: **Pending** (client package not installed yet).

### Validation script (run after client installation)

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()
print(spark.version)
spark.range(5).show()
spark.stop()
```

Expected output highlights:

- Prints Spark version `4.2.1`.
- Displays numbers `0` to `4` in a DataFrame.

## 15) DataFrame and Spark SQL Examples

These are reference examples for the next step once Spark Connect client is active.

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()

df = spark.createDataFrame(
    [(1, "A", 100.0), (2, "B", 250.0), (3, "A", 75.0)],
    ["order_id", "segment", "amount"],
)

df.groupBy("segment").sum("amount").show()

df.createOrReplaceTempView("sales")
spark.sql("SELECT segment, COUNT(*) AS n_orders, SUM(amount) AS total FROM sales GROUP BY segment").show()

spark.stop()
```

Status: **Pending execution** in this repository.

## 16) Parquet Read/Write Validation

Reference validation (post Spark Connect client setup):

```python
from pyspark.sql import SparkSession

spark = SparkSession.builder.remote("sc://localhost:15002").getOrCreate()

output_path = "data/tmp/parquet_validation"

spark.range(0, 10).write.mode("overwrite").parquet(output_path)
loaded = spark.read.parquet(output_path)

loaded.printSchema()
loaded.show(5)

spark.stop()
```

Status: **Pending execution** in this repository.

## 17) Recommended Repository Structure

### Current observed structure

```text
spark-sample/
├── .git/
├── .gitignore
├── .venv/
└── README.md
```

### Recommended target structure (incremental)

```text
spark-sample/
├── .gitignore
├── README.md
├── requirements.txt
├── src/
│   ├── academy/
│   │   ├── __init__.py
│   │   └── spark_session.py
├── exercises/
│   ├── 01_environment/
│   ├── 02_dataframe_basics/
│   └── 03_spark_sql/
├── tests/
│   ├── unit/
│   └── integration/
└── data/
    ├── raw/
    ├── staging/
    └── curated/
```

## 18) Testing Strategy

For setup phase:

1. **Environment checks**: verify WSL, Docker, Python versions and paths.
2. **Container checks**: verify image tag, running state, and port mappings.
3. **Runtime checks**: verify Spark version from inside container.
4. **Connection checks**: validate Spark Connect session creation (next phase).
5. **Data checks**: validate DataFrame and Parquet behavior (next phase).

Recommended test layering:

- Unit tests for local helper functions.
- Integration tests for Spark Connect and file IO behavior.

Status in this iteration:

- Infrastructure verification: **Completed**.
- Automated pytest suite: **Pending implementation**.

## 19) Troubleshooting Common Errors

| Symptom | Likely cause | Resolution |
| --- | --- | --- |
| `docker: Cannot connect to the Docker daemon` | Docker Desktop not running | Start Docker Desktop and rerun `docker info`. |
| WSL distro shows version `1` | WSL2 not enabled/default | Run `wsl --set-default-version 2` and convert distro if needed. |
| Port binding error on `4040` or `15002` | Port already in use | Change host port mapping (for example UI `4041:4040`). |
| Python not from `.venv` | Environment not activated | Activate `.venv` and verify with `where python` / `Get-Command python`. |
| Spark Connect session fails | Client package mismatch or server unavailable | Align `pyspark` with Spark server version and verify container is running. |
| Spark UI unreachable | Wrong URL/port mapping | Check `docker ps` and open mapped host port, not container internal port directly. |

## 20) Learning Roadmap

1. Finalize and validate Spark Connect client setup.
2. Implement DataFrame transformation exercises.
3. Introduce Spark SQL exercises with realistic sales datasets.
4. Add Parquet-focused read/write and partitioning exercises.
5. Build incremental ETL layers (`raw` -> `staging` -> `curated`).
6. Add pytest-based data quality checks.
7. Optimize with execution plans and performance tuning basics.

## 21) Official Documentation References

- [WSL installation](https://learn.microsoft.com/windows/wsl/install)
- [Docker Desktop on Windows](https://docs.docker.com/desktop/setup/install/windows-install/)
- [Docker + WSL 2 backend](https://docs.docker.com/desktop/features/wsl/)
- [Apache Spark documentation](https://spark.apache.org/docs/latest/)
- [Spark Connect overview](https://spark.apache.org/docs/latest/spark-connect-overview.html)
- [Spark Connect Python quickstart](https://spark.apache.org/docs/latest/api/python/getting_started/quickstart_connect.html)
- [PySpark API reference](https://spark.apache.org/docs/latest/api/python/)
- [Pytest documentation](https://docs.pytest.org/)

---

## Setup Status Summary (This Iteration)

### Completed and verified

- WSL/Docker/Python setup documentation.
- Spark Docker image tag verification (`spark:4.2.1-python3`).
- Spark runtime verification (`4.2.1`) from inside container.
- Running container and port mapping verification (`15002`, `4041->4040`).

### Pending (intentionally deferred)

- Installing `pyspark` in the local Python environment.
- Running Spark Connect client validation from Python.
- Executing DataFrame, Spark SQL, and Parquet validations from the local client.
- ETL pipeline implementation.

This README will be updated incrementally as new modules, dependencies, and exercises are introduced.

## 22) Web Application Setup

This section documents the initial local web application for interactive Spark learning in **mock mode**.

### Purpose of This Iteration

- Build a lightweight local dashboard for Spark learning workflows.
- Simulate Spark-style operations using JavaScript only.
- Keep backend minimal with Node.js + Express.
- Do **not** integrate Python, PySpark, Spark Connect, or Docker runtime execution yet.

### Node.js Prerequisites

- Node.js `>= 18` recommended.
- NPM installed with Node.js.

Verification commands:

```powershell
node -v
npm -v
```

Expected output:

- `node -v` prints a valid Node version.
- `npm -v` prints a valid NPM version.

### NPM Initialization and Dependency Management

This repository now includes:

- `package.json`
- `package-lock.json`

Installed dependencies:

- Production: `express`
- Development: `nodemon`

Install command:

```powershell
npm install
```

### Available NPM Scripts

- `npm start`: starts the local Express server.
- `npm run dev`: starts development mode with Nodemon auto-reload.

### Web Application Project Structure

```text
spark-sample/
├── public/
│   ├── index.html
│   ├── css/
│   │   └── styles.css
│   └── js/
│       ├── app.js
│       ├── mock-data.js
│       └── operations.js
├── server.js
├── package.json
├── package-lock.json
├── README.md
└── .gitignore
```

### Application Startup

From repository root:

```powershell
npm install
npm start
```

Development mode:

```powershell
npm run dev
```

Local URL:

- Application: `http://localhost:3000`
- Health endpoint: `http://localhost:3000/api/health`

### Health Check API

Endpoint:

- `GET /api/health`

Response example:

```json
{
  "status": "ok",
  "app": "Spark Academy - Financial Data Playground",
  "mode": "mock",
  "sparkConnection": "not_connected",
  "timestamp": "2026-12-08T00:00:00.000Z"
}
```

### Mock UI Functionality

Implemented sections:

- Header with version, mock mode, Spark status, and learning levels.
- Sidebar with Basic, Intermediate, and Advanced operation catalog.
- Dataset explorer with synthetic financial datasets.
- Operation configuration panel with dynamic parameters.
- Code viewer for generated PySpark/SQL examples.
- Results panel with simulated DataFrame outputs and metrics.
- Educational explanation panel per operation.

Predefined datasets:

- Customers
- Accounts
- Transactions
- Invoices
- Payments
- Exchange Rates

Supported mock operations (implemented):

- Select
- Filter
- WithColumn
- Count
- Distinct
- OrderBy
- Limit
- GroupBy
- Sum
- Average
- Inner Join

Planned operations are visible and explicitly labeled as **Planned** in the UI.

### Current Implementation Limitations

- All processing is simulated in browser JavaScript.
- No real Spark execution.
- No Spark Connect calls.
- No Python execution.
- No Docker runtime interaction from web app.
- Mock upload area does not persist or parse files in this iteration.

### Current vs Planned Architecture (Mermaid)

```mermaid
flowchart LR
    subgraph Current_Implementation[Current Implementation - Mock Only]
        A[Browser UI]
        B[Express Server\nlocalhost:3000]
        C[Mock Data + JS Operations]
        A --> B
        B --> C
    end

    subgraph Planned_Integration[Planned Integration - Future Iteration]
        D[Python Client]
        E[Spark Connect\nlocalhost:15002]
        F[Spark Runtime in Docker]
        G[Parquet/CSV/JSON Storage]
        D --> E
        E --> F
        F --> G
    end

    A -. future API/bridge .-> D
```

### Future Python and Spark Integration (Not Implemented Yet)

Planned next steps:

1. Add backend routes to trigger controlled Python workflows.
2. Connect those workflows to Spark Connect.
3. Execute operations on real datasets with Spark.
4. Preserve current educational UI while replacing simulated result engine.

Status note:

- The web application is currently a **local educational simulator** and should not be interpreted as a real Spark execution environment.
