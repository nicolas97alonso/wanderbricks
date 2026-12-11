# source_init: simulated source systems

Generates the source data for the capstone from `samples.wanderbricks`: files for the
landing volume and T-SQL scripts for Azure SQL Database. Nothing here ingests, transforms or
creates infrastructure.

## Layout

```
_common.ipynb                    widgets + cfg, used by every notebook via %run
00_discover_sources.ipynb        live schema vs contract, counts, keys, FKs, value domains (read-only)
01_generate_payments.ipynb       payments, CSV
02_generate_reviews.ipynb        reviews, Parquet
03_generate_reference_data.ipynb destinations, CSV snapshot
04_generate_web_events.ipynb     clickstream + page_views, NDJSON
05_generate_api_payloads.ipynb   api_hosts, api_properties, api_customer_support_logs, paginated JSON
06_prepare_azure_sql.ipynb        users, bookings, booking_updates, T-SQL scripts
07_release_batch.ipynb           release one feed batch to the inbox; status; reset
08_validate_generated_data.ipynb independent checks of every staged/released file
09_apply_azure_sql.ipynb         applies one staged T-SQL script to the Azure SQL database (JDBC lab)
AZURE_SQL.md                     creating the database, applying the scripts, secrets for JDBC, cost
wb_gen/                          Python package used by the notebooks (pure Python except sampling.py)
```

## Run order

1. `00_discover_sources`. It stops if a column in `wb_gen/contracts.py` is missing or has another type.
2. `01` to `06` with the same widgets (`run_id`, `seed`, `size`). Each one writes to staging only.
3. `08_validate_generated_data`. All checks must pass.
4. `07_release_batch`, one feed and one batch at a time, with ingestion for that feed stopped.

The first exercise needs only `01` and then a release of `payments` batch 1.

## Paths

All paths are under `/Volumes/wanderbricks_dev/landing/source_files/`:

| Path | Content | Watched by ingestion |
|---|---|---|
| `_staged/<run_id>/<feed>/batch_NNN/` | generated, not released | no |
| `inbox/<run_id>/<feed>/batch_NNN/` | released deliveries | yes, per feed: `inbox/<run_id>/<feed>/` |
| `_manifests/<run_id>/<feed>/manifest.json` | contract, files, hashes, defects, expected changes | no |
| `_manifests/<run_id>/<feed>/expected_state_batch_NNN.jsonl` | correct source state after each batch | no |
| `_manifests/<run_id>/_releases.jsonl` | release log | no |

Checkpoints and schema tracking (`/Volumes/wanderbricks_dev/ops/...`) are never touched.

## Reproducibility

- `seed` + `size` give byte-identical files in any run. `run_id` only isolates the paths.
- `size`: `small` (400 bookings), `medium` (2000), `large` (10000). Limits are in `wb_gen/config.py`.
- Sampling is `ORDER BY xxhash64(key, seed)`, and every child row references a sampled parent.
- Names, emails and phones are replaced with synthetic values.
- Value domains (statuses, payment methods, events) are read from the data, not hardcoded.
- Re-generating a feed for an existing `run_id` fails on purpose. To start over, run `07` with
  `action = reset` and `reset_confirm = RESET <run_id>`. That deletes this run's `_staged/`,
  `inbox/` and `_manifests/` only; reset your own checkpoints and tables separately.

## Feeds

Batch 001 is window-1 entities, 002 is window-2 entities (the newest 20% of bookings by
`created_at`; parents follow their earliest child). Changes in 003+ are timestamped between
deliveries. Each manifest documents grain, keys, ordering, timestamp semantics and delete
semantics, plus every synthetic field.

| Feed | Format | Delivery | Key | Batches |
|---|---|---|---|---|
| `payments` | CSV | incremental upserts | `payment_id` | 5 |
| `destinations` | CSV | full snapshot | `destination_id` | 5 |
| `reviews` | Parquet | incremental upserts, tombstones | `review_id` | 6 |
| `clickstream` | NDJSON | append-only | `event_id` (synthetic) | 5 |
| `page_views` | NDJSON | append-only | `view_id` | 5 |
| `api_hosts` | paginated JSON | full snapshot | `host_id` | 5 |
| `api_properties` | paginated JSON | full snapshot | `property_id` | 5 |
| `api_customer_support_logs` | paginated JSON | incremental upserts | `ticket_id` | 5 |
| `azure_sql` | T-SQL scripts | CDC-style transactions | per table | 5 (applied to the database, not released) |

What each batch does:

| Batch | Meaning | Examples |
|---|---|---|
| 001 | historical load | payments 001 is the COPY INTO baseline |
| 002 | new records | window-2 entities |
| 003 | updates and business-key duplicates | re-delivery under a new file name, page-overlap duplicates, shared `updated_at` |
| 004 | schema evolution and quality problems | added and reordered columns, type changes, malformed lines and files, invalid values, orphans |
| 005 | late records, deletes, recovery | late events, tombstones, snapshot deletes, hard deletes, corrected re-deliveries |
| 006 | reviews only | incompatible type change in its own batch |

The exact files, row counts, defect IDs (e.g. `PAY-004-06`) and expected changes per
batch are in each feed's `manifest.json`. The notebooks display them after generation.

## Validation

`08_validate_generated_data` (`wb_gen/validate.py`) does not use Spark or your pipelines. It checks:

- every manifest file exists and its sha256 matches;
- record counts match: CSV records, NDJSON lines, `len(data)` per JSON page, Parquet rows;
- files declared `malformed_file` really fail to parse;
- expected-state files match their hashes, row counts and unique keys;
- released copies are byte-identical to staging;
- there are no unlisted files.

To check your pipeline, compare its final tables with `expected_state_batch_NNN.jsonl`
and `expected_changes`.

## Local tests

```sh
uv run --python 3.12 pytest -q
```

The tests run every generator on a fake universe with the real column names and types
(`tests/fixtures.py`). They cover determinism, parsing, defects, expected state, and
release/reset/validation. The Azure SQL test applies every script to a throwaway local SQL
server and is skipped unless `WB_TEST_MSSQL` is set (see `AZURE_SQL.md`).

## Not verified yet

These depend on the live workspace and were not run:

- `sampling.py` and all notebooks have not run on Databricks. Nothing has queried `samples.wanderbricks` yet.
- The contract comes from a public schema snapshot dated 2026-08-01. `00_discover_sources` checks it.
- Real value domains, null rates and sizes are unknown. Some generators raise a clear
  `ValueError` if the sample is too small for a scenario, e.g. too few reviews after batch 002.
- Spark reader behaviour on some edge cases, which you will meet in the exercises:
  - CSV: quotes are doubled as in RFC4180, not escaped with `\`. Literal `NULL` and `\N` appear in payments 004. destinations 004 has a multiline field.
  - Parquet: `helpful_votes` is int32 in one file of reviews 004 and int64 in the other.
  - JSON: map-like objects (`experiments`, `attributes`, `response_stats`) are inferred as structs unless declared. Numeric values arrive as strings in clickstream/page_views 004.
- Azure SQL: the scripts were tested on Azure SQL Edge (arm64 build of the same engine), not on Azure SQL Database. Networking, the JDBC driver on serverless and the free offer are unverified (see `AZURE_SQL.md`).
