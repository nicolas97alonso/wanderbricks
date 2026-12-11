Master architecture & source-generation brief \| 10 December 2026

Databricks Certified Data Engineer Associate • Azure Premium • Development environment

> **Decision 2026-12-11:** the operational database is Azure SQL Database (T-SQL), not PostgreSQL, to keep cost near zero. Wherever this brief says PostgreSQL, read Azure SQL Database. Details: `source_init/AZURE_SQL.md`.

# 1. Objective and working agreement

Build a challenging end-to-end lakehouse from simulated external source systems derived from samples.wanderbricks. The student knows SQL, Python and basic Spark. Work requirement → design → implementation → validation. The mentor provides technical requirements, decisions, failure scenarios and acceptance criteria, not implementation solutions. Source generation is the exception: Claude may write runnable scaffolding. Avoid generic project management and corporate storytelling. Target the August 2026 exam guide; full August-specific alignment has not been independently confirmed. Official certification: https://www.databricks.com/learn/certification/data-engineer-associate

# 2. Current Azure infrastructure

| Resource | Configuration / status |
|----|----|
| Subscription / resource group | sub-wanderbricks-dev / rg-wanderbricks-dev |
| Workspace | Azure Databricks Premium, France Central |
| Storage | sawanderbricksdev; ADLS Gen2, Standard LRS, Hot |
| Security | Anonymous and shared-key access disabled; Entra, TLS 1.2, Microsoft-managed encryption. Public network access for isolated practice only. |
| Identity | Existing Access Connector; Storage Blob Data Contributor assigned; storage credential sc_wanderbricks_dev (the workspace default credential ws_wanderbricks_dev_7405614701125276 cannot be used for external locations). |
| External locations | el_wanderbricks_dev_landing; el_wanderbricks_dev_managed |
| Git / PostgreSQL | Git connected; PostgreSQL not yet provisioned. |
| Governance | Deferred until data exists. |

Keep the workspace-provisioned storage and default catalog untouched. ~~Reuse the existing credential ws_wanderbricks_dev_7405614701125276.~~ Correction (2026-12-11): that is the workspace default credential, which Unity Catalog restricts to the workspace's own storage (PERMISSION_DENIED on `sawanderbricksdev`). Both external locations now use the storage credential sc_wanderbricks_dev. Two custom containers only: landing and managed. No additional storage resources are necessary for the agreed architecture.

# 3. Unity Catalog and physical storage

Access Connector provides Azure identity; storage credential represents authentication; external location pairs a path with a credential and UC privileges; external volume exposes externally managed files. An ADLS external location requires a container in its URL. Managed storage inheritance: schema overrides catalog, which overrides metastore. Catalog-level storage is the simpler production default; explicit schema roots are an educational choice.

| Logical object       | Physical storage root                        |
|----------------------|----------------------------------------------|
| wanderbricks_dev     | managed/catalog/ (intended)                  |
| bronze               | managed/bronze/                              |
| silver               | managed/silver/                              |
| gold                 | managed/gold/                                |
| ops                  | managed/ops/ (explicit override)             |
| landing              | Inherits catalog storage for managed objects |
| landing.source_files | External volume: landing/source_files/       |

All paths use abfss://\<container\>@sawanderbricksdev.dfs.core.windows.net/\<folder\>/. Confirm actual configured catalog and schema roots in Catalog Explorer; existence of catalog and schemas is confirmed, exact Bronze/Silver/Gold roots were not independently verified. Do not manipulate \_\_unitystorage directories.

Active source volume: /Volumes/wanderbricks_dev/landing/source_files/\
Managed checkpoints: /Volumes/wanderbricks_dev/ops/checkpoints/\
Managed schema tracking: /Volumes/wanderbricks_dev/ops/schema_tracking/

Use separate checkpoint and schema tracking paths per streaming query, outside watched source directories. Lakeflow Spark Declarative Pipelines manages its own state. Later create ops.watermarks and ops.audit_logs as managed Delta tables. Use managed tables by default, with a disposable external table lab. Start with one dev catalog; introduce isolated deployment targets later.

# 4. Source-system architecture

| Source | Entities | Delivery / behavior |
|----|----|----|
| Operational DB | users, bookings, booking_updates | PostgreSQL JDBC/CDC; snapshot users, booking upserts/deletes, append change events |
| Web analytics | clickstream, page_views | Nested NDJSON; append-only streaming |
| Payment provider | payments | CSV incremental upserts |
| Review provider | reviews | Parquet incremental upserts; delete/tombstone tests |
| Reference provider | destinations | CSV full snapshot |
| External APIs | hosts, properties, customer_support_logs | Complex JSON; snapshots for master data, incremental logs, pagination |

These are simulated source behaviors. Discover the actual Wanderbricks schema first; derive synthetic equivalents when necessary. Extraction (snapshot/incremental/CDC), processing (batch/streaming) and writing (append/overwrite/upsert/delete) are distinct choices.

Flow: PostgreSQL/JDBC/CDC + files + web events + API → external landing or direct DB ingestion → Bronze raw managed Delta (provenance, batch, raw payload, rescued data) → Silver typed, deduplicated and conformed entities, quarantine and CDC history → Gold facts, dimensions, materialized views and aggregates → SQL dashboard. Orchestrate with Lakeflow Jobs; declarative vertical slice with Lakeflow Spark Declarative Pipelines; deploy with Declarative Automation Bundles.

# 5. Governance plan (deferred)

| Account-level group | Access |
|----|----|
| wanderbricks_admins | Ownership and administration |
| wanderbricks_engineers | Required schemas: USE, SELECT, MODIFY, CREATE TABLE; relevant READ/WRITE VOLUME |
| wanderbricks_analysts | USE CATALOG, USE SCHEMA gold, SELECT on Gold |
| wanderbricks_restricted | Selected Gold tables, masked email and Spain-only row filter |

Test with separate non-admin Entra users or suitable service principals; avoid overlapping group membership that broadens grants. Configure workspace and compute access separately. No direct storage permissions for analysts. Practice inheritance, grants/revokes, masks, row filters, dynamic views, governed tags/ABAC, job identity and managed/external lifecycle. Legacy hive_metastore DENY differs from UC privileges and ABAC policies. Azure IAM and UC governance are independent.

# 6. Implementation roadmap

- Verify existing architecture; do not recreate infrastructure. Generate fixtures and release baseline payments only.

- COPY INTO: historical CSV, unchanged replay adds no rows, new files only, duplicate business key under a different filename remains detectable.

- Auto Loader: schema inference/hints/rescue/evolution, AvailableNow, persistent checkpoint and schema path, restart and malformed-record tests.

- JDBC and Delta: real PostgreSQL, incremental watermark and tie-breaker, commit before advancing, retry, hard-delete limitation, optional true CDC, MERGE, history, time travel, CDF.

- Hard JSON: nested structs/maps/arrays, double encoding, explode/outer/positional explode, preserve parent/child grain, avoid Cartesian multiplication.

- Quality: warn/drop/fail expectations, quarantine and reasons, independent counts, poisoned-batch recovery.

- Declarative SQL/Python pipelines: streaming tables, materialized views, graph, incremental refresh, AUTO CDC, SCD1/SCD2, delete/reinsert and out-of-order updates.

- Gold: fact_booking, fact_payment, dim_property, dim_user, daily destination and funnel aggregates. Distinguish booked and paid revenue; reconcile totals.

- Jobs: parallel dependencies, task values, branches, For each, retries, timeout, schedules/file/table triggers, repair, dashboard refresh.

- Git and bundles: CLI OAuth, variables, dev/test/prod targets, validate/deploy/run, isolation and CI/CD.

- Optimization and governance: Spark UI, shuffle/skew/spill, broadcast, liquid clustering, predictive optimization, failure diagnosis, permissions and masking.

- Final gate: clean isolated deployment, controlled replay, recover fault, independently validate counts and final state, prove security. Shut down compute and database/gateway. Budget alerts are not hard spending limits.

Official references: https://learn.microsoft.com/en-us/azure/databricks/ (ingestion, Unity Catalog, Lakeflow, Jobs, bundles and Delta).

# 7. Claude prompt — source data generation

Act as a senior Databricks Data Engineer. I am preparing for the Databricks Certified Data Engineer Associate certification through a technically challenging end-to-end capstone. Create source-data generation notebooks and scripts only. I will implement the actual ingestion, transformation and orchestration. Use the architecture and exact object names in sections 2–5. Do not recreate or modify infrastructure.

## 7.1 Discover the source

Use samples.wanderbricks. Before writing generation code, investigate actual available tables, schemas, column names, data types, key uniqueness and relationships. Do not invent existing source columns. If unable to inspect directly, create a discovery notebook first and fail clearly if required columns are absent. Identify alternatives or generate synthetic equivalents using existing keys if proposed tables do not exist. Preserve referential integrity except intentional defects. Use deterministic bounded samples, related parents and synthetic personal values.

## 7.2 Source-system deliverables

Operational database: users, bookings, booking_updates → PostgreSQL. Web analytics: clickstream, page_views → nested NDJSON. External payments: payments → CSV. Reviews: reviews → Parquet. Reference data: destinations → CSV. External APIs: hosts, properties, customer_support_logs → complex JSON with pagination. Make contracts explicit, aligned with actual schemas and configurable student-sized datasets. Static API pages are acceptable scaffolding, not a live HTTP endpoint; optionally provide a local mock server.

## 7.3 Historical and incremental batches

- 001: Initial historical load.

- 002: New records.

- 003: Updates and business-key duplicates.

- 004: Schema evolution and quality problems.

- 005: Late records, deletes where applicable and recovery scenarios.

Adapt each batch to the source behavior; do not introduce updates or deletes into inherently immutable streams. Distinguish complete snapshots from incremental feeds. Record exact expected changes per batch.

## 7.4 CSV, JSON, Parquet and relational complexity

CSV: headers, quoted delimiters, nulls, inconsistent dates, duplicates, invalid amounts and changing columns.

Complex JSON/NDJSON: deeply nested structs, arrays of structs, nested arrays, maps with dynamic keys, multiple independent arrays per record, double-encoded JSON strings, multiline JSON documents, newline-delimited JSON, missing fields, null/empty arrays, malformed JSON, unexpected types, new top-level and nested fields, out-of-order and late events, duplicate IDs. Require genuine knowledge of explicit schemas, explode, positional explode, nested transforms, schema evolution and DQ. Preserve parent-child keys/ordinals and expected cardinalities. Distinguish malformed outer JSON, valid incompatible fields and invalid inner JSON.

Parquet: historical snapshots, incremental deliveries, additional columns and compatible/incompatible type changes in separate test batches.

PostgreSQL: relational source tables, initialization scripts, independently executable change scripts, inserts/updates/deletes, PK/FK constraints, incremental timestamps, identical update timestamps across records and transactions suitable for CDC. Include late update and hard delete. Do not provision paid Azure infrastructure. Generate artifacts and secure TLS connection instructions; no passwords in Git. Small PostgreSQL Flexible Server later, subject to quota and networking.

## 7.5 Landing and batch release

Use /Volumes/wanderbricks_dev/landing/source_files/ as delivery volume. Organize each source in its own directory with immutable delivery batches. Keep unreleased batches outside actively monitored paths. Because infrastructure must not change, use excluded prefixes in the existing volume: \_staged/\<run_id\>/ for generation, inbox/\<run_id\>/\<source\>/batch_001/ for active deliveries, \_manifests/\<run_id\>/ for validation. No stream watches the common root. If staging outside the entire landing volume is required, propose it rather than silently creating resources.

Provide configurable release helper to publish one batch at a time; refuse overwrites and repeated releases. Publish while processing is stopped unless using a tested atomic publication method. Never touch checkpoints or schema tracking. Never release all batches simultaneously.

## 7.6 Reproducibility and independent validation

- Configurable size, fixed random seed, unique run ID, independent release controls and safe reset scoped only to generated source data with explicit confirmation.

- Manifest: expected file and row counts, known duplicate counts, invalid records/reasons, schema changes, expected parent-child relationships and nested-array cardinalities, final source state after updates and deletes. Include hashes where feasible.

- Expected results computed independently of student pipelines. Track defects by stable IDs and document grain, keys, ordering, timestamp semantics, file format and delete semantics per feed.

## 7.7 Repository organization

Inspect existing Git repo and preserve its structure. Suggested source_init/ notebooks:

- 00_discover_sources

- 01_generate_payments

- 02_generate_reviews

- 03_generate_reference_data

- 04_generate_web_events

- 05_generate_api_payloads

- 06_prepare_postgresql

- 07_release_batch

- 08_validate_generated_data

- README.md

Use shared configuration/utilities. Parameterize catalog, active source root, staging root, seed, size and run ID. Keep generated data, credentials and pipeline state out of Git. Use a compatible Databricks notebook format.

## 7.8 Certification coverage

Fixtures must support COPY INTO, Auto Loader, inference/evolution, rescued data, Structured Streaming, checkpoint recovery, watermarking/deduplication, JDBC incremental extraction, Delta MERGE, Change Data Feed, AUTO CDC, SCD Type 1 and Type 2, Lakeflow Spark Declarative Pipelines, data quality expectations, quarantine, complex Spark SQL/PySpark transformations, batch reprocessing and idempotency. These are input requirements, not permission to implement solutions. Use current official terminology and documentation; verify the August 2026 guide where accessible.

## 7.9 Strict boundaries and final deliverables

- Generate source data only; no Bronze/Silver/Gold tables, Auto Loader/COPY INTO implementation, MERGE, CDC consumption, declarative pipelines or jobs.

- Do not provision Azure resources, alter Unity Catalog or publish all batches.

- Inspect the repository and source schemas first. Create the required notebooks, scripts, README, independent manifest and replay instructions. Verify generated code and source contracts, and identify anything not executed or validated.

- Prioritize technical complexity, realism, reproducibility and cost efficiency. Do not give the student engineering implementation code.

# 8. Immediate next action

Run discovery and inspect the payment schema and five example records. Generate and validate the source fixtures. Release baseline payments only and implement COPY INTO as the first ingestion exercise. Defer PostgreSQL until the JDBC lab and permissions until Gold data exists. This master brief supersedes earlier generic catalog/path assumptions; the earlier detailed manuals remain reference material.
