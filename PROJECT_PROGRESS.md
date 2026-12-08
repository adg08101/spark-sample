# Spark Data Engineering Academy — Project Progress

Last updated: 2026-12-08

This tracker reflects only implementation that can be verified from the repository and validated runtime evidence.

## Phase 1 — Infrastructure

- [x] Docker environment
- [x] Apache Spark Docker image
- [x] Persistent Docker container
- [x] Shared data directory
- [x] Interactive PySpark console
- [x] CSV ingestion
- [x] DataFrame creation
- [x] Schema inference
- [x] Record count validation
- [ ] Parquet read/write validation

## Phase 2 — Web application

Verification basis: `package.json`, `server.js`, `public/index.html`, `public/js/*`.

- [x] Node.js environment
- [x] Express server
- [x] Mock dashboard
- [x] Dataset explorer
- [x] Basic, Intermediate, and Advanced learning modules
- [x] Mock Spark operations
- [x] PySpark code viewer
- [x] SQL code viewer
- [x] Educational explanations

Notes:

- Implemented operations are simulated in JavaScript and do not execute real Spark jobs.
- Planned operations are present in the UI and marked as planned.

## Phase 3 — Spark integration

- [ ] Start Spark Connect server
- [ ] Install compatible Python Spark Connect dependencies
- [ ] Validate remote Python connection
- [ ] Implement Python execution service
- [ ] Integrate Express with Python
- [ ] Implement Spark connection health check
- [ ] Display real Spark DataFrames in the UI

## Phase 4 — Dataset management

- [x] Initial financial CSV dataset
- [ ] CSV upload
- [ ] JSON upload
- [ ] Parquet upload
- [ ] Dynamic schema inspection
- [ ] Real DataFrame preview
- [ ] Financial dataset generator

## Phase 5 — Basic Spark operations

- [ ] Select
- [ ] Filter
- [ ] Where
- [ ] WithColumn
- [ ] Drop
- [ ] Distinct
- [ ] Count
- [ ] OrderBy
- [ ] Limit

## Phase 6 — Intermediate Spark operations

- [ ] GroupBy
- [ ] Aggregations
- [ ] Joins
- [ ] Unions
- [ ] Data cleaning
- [ ] Type casting
- [ ] Pivot
- [ ] Spark SQL

## Phase 7 — Advanced Spark operations

- [ ] Window Functions
- [ ] Running totals
- [ ] Rank
- [ ] Lag and Lead
- [ ] Broadcast Join
- [ ] Repartition
- [ ] Coalesce
- [ ] Cache and Persist
- [ ] Shuffle
- [ ] Execution plans
- [ ] Financial reconciliation
- [ ] Medallion Architecture

## Phase 8 — Testing and quality

- [ ] Unit testing
- [ ] Integration testing
- [ ] Data quality validation
- [ ] Financial data reconciliation testing
- [ ] End-to-end UI testing
