# AGENTS.md

Instructions for coding agents in this repo. `CLAUDE.md` is a symlink to this
file. Project overview is in `README.md`; the full brief is
`docs/master_brief.md`. `config/config.ipynb` is the source of truth for
catalog, schemas, volumes and storage paths: when the brief or these docs
disagree with it, follow `config.ipynb`.

## Role

The user is preparing for the Databricks Certified Data Engineer Associate
exam. They know SQL, Python and basic Spark. They implement the lakehouse
themselves.

- **Source data generation (`source_init/`)**: write runnable code.
- **Everything else** (Bronze/Silver/Gold, COPY INTO, Auto Loader, MERGE, CDC
  consumption, declarative pipelines, jobs, bundles): act as a mentor. Give
  requirements, design decisions, failure scenarios and acceptance criteria.
  Do not write the implementation unless the user explicitly asks for it.
- No generic project management or corporate storytelling.

## Hard rules

- Do not provision Azure resources or change Unity Catalog objects. Catalog,
  schemas, volumes and external locations already exist as defined in
  `config/config.ipynb`. Do not edit it unless the user asks.
- Do not touch the workspace default catalog or `__unitystorage` directories.
- Never write to `ops.checkpoints` or `ops.schema_tracking`.
- Never release more than one batch at a time. The release helper must refuse
  overwrites and repeated releases.
- No passwords, tokens or connection strings in Git. No generated data or
  pipeline state in Git.
- Do not invent `samples.wanderbricks` columns. Read them in discovery first;
  fail clearly if a required column is missing.
- Use current Databricks terminology: Lakeflow Jobs, Lakeflow Spark
  Declarative Pipelines, Declarative Automation Bundles, AUTO CDC.

## Object names

| Thing | Name |
|---|---|
| Catalog | `wanderbricks_dev` |
| Schemas | `bronze`, `silver`, `gold`, `ops`, `landing` |
| Source volume | `/Volumes/wanderbricks_dev/landing/source_files/` |
| Checkpoints | `/Volumes/wanderbricks_dev/ops/checkpoints/` |
| Schema tracking | `/Volumes/wanderbricks_dev/ops/schema_tracking/` |
| Storage account | `sawanderbricksdev` (containers `landing`, `managed`) |
| Credential | `sc_wanderbricks_dev` (both external locations). `ws_wanderbricks_dev_7405614701125276` is the workspace default credential: Unity Catalog only lets it reach the workspace's own storage, so never use it for `sawanderbricksdev` |
| External locations | `el_wanderbricks_dev_landing`, `el_wanderbricks_dev_managed` |
| Future ops tables | `ops.watermarks`, `ops.audit_logs` (managed Delta) |

## Landing layout

Under the source volume:

- `_staged/<run_id>/` — generator output, not watched.
- `inbox/<run_id>/<source>/batch_NNN/` — released deliveries, watched by ingestion.
- `_manifests/<run_id>/` — expected results.

No stream watches the volume root. If staging must live outside the volume,
propose it; do not create resources.

## Source generation requirements

Sources, formats and per-source behaviour are in `README.md` and section 4 and
7 of the brief. Key points:

- Batches `001`–`005`: historical load, new records, updates + business-key
  duplicates, schema evolution + quality problems, late records + deletes +
  recovery. Only add changes that fit the source (no updates in append-only
  streams). Distinguish full snapshots from incremental feeds.
- Deterministic: fixed seed, configurable size, unique run ID, bounded samples.
- Keep referential integrity except for intentional, documented defects.
- Synthetic personal values only.
- Manifest per run: file and row counts, duplicate counts, invalid records and
  reasons, schema changes, parent-child relationships, nested array
  cardinalities, final state after updates/deletes, hashes where feasible.
  Defects have stable IDs. Expected results are computed independently of the
  student's pipelines.
- Document per feed: grain, keys, ordering, timestamp semantics, format, delete
  semantics.
- Shared config/utilities parameterize catalog, source root, staging root,
  seed, size and run ID.
- Operational database: Azure SQL Database (T-SQL), not PostgreSQL (decision
  2026-12-11, cost). Generate init and independently runnable change scripts
  with PK/FK, incremental timestamps, identical update timestamps across
  rows, late update and hard delete. Provide connection instructions. Do not
  provision the server.
- API payloads: static paginated JSON files are enough; a local mock server is
  optional.

Format-specific complexity to include is listed in brief section 7.4.

## Notebooks

- Databricks `.ipynb` with `application/vnd.databricks.v1+notebook` metadata,
  Python default language, SQL cells via `%sql`. Match `config/config.ipynb`.
- Existing notebooks use environment version 6 (`environmentMetadata`).
- Notebooks cannot run locally. After writing one, state what was not executed
  and how the user should verify it in the workspace.

## Current state

- Infrastructure and UC objects: done.
- `source_init/`: notebooks 00-08 and `wb_gen/` written and tested locally
  (`uv run --python 3.12 pytest -q`); not yet run in Databricks. Next step:
  run `00_discover_sources`, generate, validate, release payments batch 1 only.
  COPY INTO is the first ingestion exercise.
- Generator logic lives in `source_init/wb_gen/` (pure Python, testable
  locally); notebooks only sample with Spark and call it. Keep it that way.
- Azure SQL Database deferred to the JDBC lab. Governance deferred until Gold exists.
