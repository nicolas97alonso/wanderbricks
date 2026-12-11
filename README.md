# wanderbricks

End-to-end lakehouse capstone on Azure Databricks, built to prepare for the
[Databricks Certified Data Engineer Associate](https://www.databricks.com/learn/certification/data-engineer-associate)
exam (August 2026 guide).

Simulated external source systems are generated from `samples.wanderbricks`,
delivered in batches to a landing volume, and ingested through Bronze → Silver →
Gold into a SQL dashboard.

The full brief is in [`docs/master_brief.md`](docs/master_brief.md).
[`config/config.ipynb`](config/config.ipynb) is the source of truth for the
catalog, schemas, volumes and storage paths; where the brief differs, the
config wins.

## Status

| Area | State |
|---|---|
| Azure workspace, storage, external locations | Done |
| Catalog, schemas, volumes ([`config/config.ipynb`](config/config.ipynb)) | Done |
| Source discovery (`source_init/00_discover_sources`) | Empty, next step |
| Source data generation | Not started |
| Ingestion, pipelines, jobs, bundles | Not started |
| PostgreSQL | Not provisioned (deferred to the JDBC lab) |
| Governance | Deferred until Gold data exists |

## Infrastructure

| Resource | Value |
|---|---|
| Resource group | `rg-wanderbricks-dev` (subscription `sub-wanderbricks-dev`) |
| Workspace | Azure Databricks Premium, France Central |
| Storage account | `sawanderbricksdev` (ADLS Gen2), containers `landing` and `managed` |
| Storage credential | `ws_wanderbricks_dev_7405614701125276` (existing Access Connector) |
| External locations | `el_wanderbricks_dev_landing`, `el_wanderbricks_dev_managed` |

The infrastructure already exists. Do not recreate it.

## Unity Catalog layout

As defined in `config/config.ipynb`. Catalog: `wanderbricks_dev`. Paths are
`abfss://<container>@sawanderbricksdev.dfs.core.windows.net/<folder>`.

| Object | Storage |
|---|---|
| `wanderbricks_dev` | `managed/catalog/` |
| `bronze` | `managed/bronze` |
| `silver` | `managed/silver` |
| `gold` | `managed/gold` |
| `ops` | `managed/ops` |
| `landing` | inherits catalog storage |
| `landing.source_files` | external volume on `landing/source_files/` |
| `ops.checkpoints` | managed volume |
| `ops.schema_tracking` | managed volume |

Volume paths:

- Sources: `/Volumes/wanderbricks_dev/landing/source_files/`
- Checkpoints: `/Volumes/wanderbricks_dev/ops/checkpoints/`
- Schema tracking: `/Volumes/wanderbricks_dev/ops/schema_tracking/`

Each streaming query gets its own checkpoint and schema tracking path, outside
any watched source directory.

## Source systems

| Source | Entities | Format | Behaviour |
|---|---|---|---|
| Operational DB | users, bookings, booking_updates | PostgreSQL | users snapshot, booking upserts/deletes, append-only change events |
| Web analytics | clickstream, page_views | nested NDJSON | append-only stream |
| Payment provider | payments | CSV | incremental upserts |
| Review provider | reviews | Parquet | incremental upserts, delete/tombstone tests |
| Reference provider | destinations | CSV | full snapshot |
| External APIs | hosts, properties, customer_support_logs | paginated JSON | master data snapshots, incremental logs |

### Batches

| Batch | Content |
|---|---|
| 001 | Initial historical load |
| 002 | New records |
| 003 | Updates and business-key duplicates |
| 004 | Schema evolution and quality problems |
| 005 | Late records, deletes, recovery scenarios |

Each batch only contains changes that fit the source (no updates or deletes in
append-only streams). Every run writes a manifest with expected counts,
duplicates, defects (stable IDs), schema changes and final state.

### Landing layout

Inside `/Volumes/wanderbricks_dev/landing/source_files/`:

```
_staged/<run_id>/                          generated, not yet released
inbox/<run_id>/<source>/batch_NNN/         released deliveries (watched by ingestion)
_manifests/<run_id>/                       expected results for validation
```

Batches are released one at a time with `07_release_batch`, which refuses
overwrites and repeat releases. Release while ingestion is stopped.

## Data flow

```
PostgreSQL (JDBC/CDC) ─┐
CSV / Parquet files ───┤
Web events (NDJSON) ───┼─► landing ─► Bronze ─► Silver ─► Gold ─► SQL dashboard
API payloads (JSON) ───┘
```

- **Bronze**: raw managed Delta, with provenance, batch ID, raw payload and rescued data.
- **Silver**: typed, deduplicated, conformed entities; quarantine; CDC history.
- **Gold**: `fact_booking`, `fact_payment`, `dim_property`, `dim_user`, daily destination and funnel aggregates. Booked and paid revenue are kept separate and reconciled.

Orchestration: Lakeflow Jobs. Declarative slice: Lakeflow Spark Declarative
Pipelines. Deployment: Declarative Automation Bundles.

## Repository layout

```
config/config.ipynb      catalog, schema and volume DDL (source of truth, already applied)
source_init/             source data generation notebooks
docs/master_brief.md     architecture and working brief
```

Planned `source_init/` notebooks:

| Notebook | Purpose |
|---|---|
| `00_discover_sources` | inspect `samples.wanderbricks` tables, columns, keys |
| `01_generate_payments` | payments CSV |
| `02_generate_reviews` | reviews Parquet |
| `03_generate_reference_data` | destinations CSV |
| `04_generate_web_events` | clickstream and page_views NDJSON |
| `05_generate_api_payloads` | hosts, properties, support logs JSON |
| `06_prepare_postgresql` | init and change SQL scripts |
| `07_release_batch` | publish one batch to `inbox/` |
| `08_validate_generated_data` | check generated files against the manifest |

All generators share configuration (catalog, source root, staging root, seed,
size, run ID). Generated data, credentials and pipeline state stay out of Git.

## Roadmap

1. Discovery, generate fixtures, release baseline payments only.
2. COPY INTO on payments CSV.
3. Auto Loader: inference, hints, rescue, evolution, `AvailableNow`, restarts.
4. JDBC from PostgreSQL: watermark, MERGE, time travel, Change Data Feed.
5. Nested JSON: explode, positional explode, grain preservation.
6. Data quality: expectations, quarantine, poisoned-batch recovery.
7. Lakeflow Declarative Pipelines: streaming tables, materialized views, AUTO CDC, SCD1/SCD2.
8. Gold model and reconciliation.
9. Lakeflow Jobs: dependencies, task values, branches, For each, triggers, repair.
10. Git and bundles: dev/test/prod targets, CI/CD.
11. Optimization and governance: Spark UI, liquid clustering, grants, masks, row filters.
12. Final gate: clean deployment, controlled replay, fault recovery, independent validation. Shut down compute afterwards.

## Cost

Shut down compute and any database or gateway after each session. Azure budget
alerts do not cap spending.
