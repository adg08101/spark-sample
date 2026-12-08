# Spark Data Engineering Academy — Project Progress

Last updated: 2026-12-08

This tracker reflects implementation verified in code and validated through runtime checks.

## Phase 1 — Infrastructure

- [x] Docker environment
- [x] Apache Spark Docker image (`spark:4.2.1-python3`)
- [x] Persistent Docker container (`spark-academy`)
- [x] Shared data directory mapping (`./data` ↔ `/data`)
- [x] Spark Connect endpoint exposed on `15002`
- [x] Spark Connect server running in container
- [x] Python environment configured with required Spark Connect dependencies

## Phase 2 — Backend platform

Verification basis: `server.js`, `python/*`.

- [x] Express server with API routing
- [x] Python subprocess execution bridge
- [x] Spark health endpoint (`/api/health`, `/api/spark/health`)
- [x] Operation registry and operation detail endpoints
- [x] Real Spark operation execution endpoint
- [x] Read-only SQL execution endpoint
- [x] Execution history endpoints
- [x] Result export endpoint

## Phase 3 — Dataset lifecycle

- [x] Dataset registration and listing
- [x] Sample dataset seeding
- [x] Dataset upload (`csv`, `json`, `parquet`)
- [x] Dataset load/preview
- [x] Dataset schema inspection
- [x] Persisting derived result datasets (Parquet)

## Phase 4 — Frontend integration

Verification basis: `public/index.html`, `public/js/app.js`.

- [x] Replaced mock execution path with API-driven live execution
- [x] Live Spark health badges in UI
- [x] Dataset explorer bound to backend datasets
- [x] Operation configuration bound to backend operation metadata
- [x] Real result rendering from Spark API responses
- [x] Code viewer populated from backend-generated PySpark/SQL

## Phase 5 — Operation coverage

### Basic

- [x] `select`
- [x] `filter`
- [x] `where`
- [x] `with_column`
- [x] `drop`
- [x] `rename_column`
- [x] `distinct`
- [x] `count`
- [x] `orderby`
- [x] `limit`

### Intermediate

- [x] `groupby`
- [x] `join`
- [x] `union_by_name`
- [x] `drop_duplicates`
- [x] `fill_na`
- [x] `drop_na`
- [x] `cast`
- [x] `when_otherwise`
- [x] `pivot`
- [x] `date_functions`
- [x] Spark SQL (`SELECT` only)

### Advanced (implemented)

- [x] `window_examples`
- [x] `execution_plan`

## Phase 6 — Validation evidence

- [x] API lint/diagnostics for changed files passed
- [x] Backend boot smoke check passed
- [x] Spark health verified connected (`sparkVersion: 4.2.1`)
- [x] Sample load verified (`transactions.csv` record count = `8`)
- [x] Filter workflow verified (`amount > 1000` output rows = `4`)

## Phase 7 — Remaining work

- [ ] Add automated unit tests for Python operation handlers
- [ ] Add API integration tests
- [ ] Improve complex frontend parameter UX (multi-aggregation, advanced presets)
- [ ] Add direct export download actions in UI
