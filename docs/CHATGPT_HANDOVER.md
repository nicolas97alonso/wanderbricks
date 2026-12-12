# ChatGPT mentor handover — Wanderbricks

Updated: 2026-12-12, approximately 12:52 Spain time. Read this first when continuing in a new chat. This is the latest **learning progress and mentorship plan**, not a substitute for checking current repository code or workspace results. Older status in README/AGENTS/master brief predates the student's successful generation and Bronze work.

## Mission and teaching style

Student is preparing for the Databricks Certified Data Engineer Associate exam on **Monday 14 December 2026** (user explicitly corrected the older 15 December date). Knows SQL, Python and basic Spark, with data engineering experience. Teach in English, direct, concise, conversational, step by step. Explain WHY a mechanism works before moving on. Use concrete examples in this project and contrast similar technologies. Student implements the pipelines; give requirements, hints, acceptance criteria, and code review, not complete solutions unless requested or needed to unblock an incidental issue. Source-generation code is the exception. Alternate SQL and PySpark, and show both for high-value concepts. No corporate storytelling. Review GitHub commits when asked; never claim execution from static review. Do not modify code or infrastructure without a request.

**Important change of strategy:** original project is a deep production-like capstone; until Monday it is an exam-focused practical bootcamp. Do not spend precious time troubleshooting CSV quoting, malformed timestamps, exotic schema conflicts, event queues, network plumbing or full production-grade architecture. Provide incidental configuration directly. Timebox exercises to roughly 15–25 minutes, prioritize concepts, move on if infrastructure blocks progress, and defer difficult production scenarios. Do not provision a database before the exam merely for realism. Continue the full capstone after certification.

## Repositories and authoritative references

- Project: https://github.com/nicolas97alonso/wanderbricks (main).
- In this repo: config/config.ipynb defines UC architecture; source_init/README.md explains generation/release; docs/master_brief.md is the original full project; AGENTS.md is coding-agent guidance (older status section is stale).
- Exam notes: https://github.com/nicolas97alonso/databricks-associate-prep, Obsidian vault databricks-prep/. Seven topic folders, exam blueprint, progress tracker, question bank, mock exams.
- Exam revision files already added to main: databricks-prep/_exam/personal-mistake-bank.md, technology-decision-cheatsheet.md, syntax-cheatsheet.md. Six core notes were also corrected for metastore storage, CT/CDC scope, batch/stream distinctions, Auto Loader file events, broadcast/tie-breaking, grants and group membership. Pull before editing.
- Additional older notes: https://github.com/nicolas97alonso/databricksdemo and hands-on notebooks https://github.com/nicolas97alonso/databricksdemo-hands.
- Cached blueprint: databricks-prep/_exam/exam-blueprint-may-2026.md, May 4 exam with Aug 6 guide update according to repo. Official certification https://www.databricks.com/learn/certification/data-engineer-associate. Verify current technical details with official docs if material. No need to reread the entire notes vault every turn.

## Exam readiness and priorities

Recorded mock 03: 39/55 (70.9%); mock 04: 48/55 (87.3%) on Dec 2; official updated sample questions Dec 10: 8/10. Most recent domain results: platform 9/9, ingestion 7/7, transformation 11/13, Jobs 5/6, CI/CD 6/6, troubleshooting 4/5, governance 6/9. Confirmed official misses: skewed groupBy with AQE already enabled (salt/partial aggregate/combine), undo SET MANAGED (UNSET MANAGED within documented 14-day window and prerequisites). Full mock misses not individually logged. Mock scores are not a pass guarantee. Despite good ingestion mock scores, student explicitly identifies streaming/Auto Loader as weakest conceptual topic; prioritize it along with governance. Exam weights per cached blueprint: platform 6%, ingestion 21%, transformation 22%, Jobs 16%, CI/CD 10%, troubleshooting 10%, governance 15%. Recommend fresh timed mock and mistake review Sunday; no entire new course or full project before Monday.

## Architecture (already provisioned; do not recreate)

Azure subscription sub-wanderbricks-dev, resource group rg-wanderbricks-dev, France Central, Azure Databricks Premium, ADLS Gen2 sawanderbricksdev (Standard/LRS/HNS, shared keys disabled, Entra auth). Two containers: landing and managed. Existing Access Connector identity with Storage Blob Data Contributor on custom storage account. Custom UC credential sc_wanderbricks_dev for both external locations el_wanderbricks_dev_landing and el_wanderbricks_dev_managed. **Do not use the automatically created workspace default credential for custom storage**: it has a UC path restriction to workspace storage even if IAM grants access. Student hit that error Dec 11, created custom credential, and attempted updating locations; managed file events queue blocked change until disabled or appropriately migrated. Subsequent payments execution succeeded. Repo README records custom credential for both; exact live file-events settings not independently checked. No need to re-enable notifications for exam; directory listing is fine. Never delete existing source data, default catalog or __unitystorage.

Catalog wanderbricks_dev with managed root abfss://managed@sawanderbricksdev.dfs.core.windows.net/catalog/. Schemas bronze, silver, gold, ops each explicit sibling managed root managed/<schema>; landing inherits catalog managed root. UC manages internal ID-based folders. External volume landing.source_files points to abfss://landing@sawanderbricksdev.dfs.core.windows.net/source_files/. Managed volumes ops.checkpoints and ops.schema_tracking. Logical volume path = /Volumes/catalog/schema/volume/subdirectory; container name is NOT a path component. Future ops.watermarks/audit_logs tables deferred. Managed Delta tables by default.

Paths:
- /Volumes/wanderbricks_dev/landing/source_files/
- /Volumes/wanderbricks_dev/ops/checkpoints/
- /Volumes/wanderbricks_dev/ops/schema_tracking/

## Source simulator (done)

Claude created source_init/00_discover_sources through 09_apply_azure_sql, shared wb_gen Python package, local tests and manifests. Student reports successful initialization on Databricks; screenshot showed 8 file feeds staged. No independent execution of local tests by ChatGPT or workspace access. Current run_id **run_001**. Read source_init/README.md for contracts. Actual page_views original view_id not unique; generator adds synthetic event_id; consult code/manifest rather than assume view_id uniqueness. PostgreSQL originally planned, replaced with Azure SQL Database (T-SQL) for cost; not yet provisioned. Static JSON API pages, not live API. Support logs incremental upserts, not immutable append. True DB CDC still separate from simulated change scripts.

Under source volume:
- _staged/run_001/<feed>/batch_NNN/ — all generated fixtures.
- inbox/run_001/<feed>/batch_NNN/ — released only; ingestion reads per-feed inbox root.
- _manifests/run_001/<feed>/manifest.json and expected_state_batch_NNN.jsonl; counts, defects, changes, file hashes, expected final source state. Expected state is not Bronze raw row count.
- _manifests/run_001/_releases.jsonl release log.

Release with source_init/07_release_batch.ipynb widgets action=release, feed=<feed>, batch=1/2/etc, dry_run=false, reset_confirm empty. action=status to inspect. Changing parameters may auto-run; repeated release raises FileExistsError by design. Check files/status instead of resetting. Release only with ingestion stopped (copy non-atomic). Never release all batches at once; do not delete checkpoints for normal reruns. Manifest validator checks hashes/counts, not every semantic defect. No ingestion scans staging/manifest roots.

| Feed | Format | Behavior |
|---|---|---|
| payments | CSV | upserts; 5 batches |
| reviews | Parquet | upserts/tombstones; 6 batches |
| destinations | CSV | full snapshots; 5 batches |
| clickstream, page_views | NDJSON | append-only; 5 batches each |
| api_hosts, api_properties | paginated JSON | snapshots; 5 batches each |
| api_customer_support_logs | paginated JSON | incremental upserts; 5 batches |
| azure_sql | T-SQL | users, bookings, booking_updates; apply scripts not file release; deferred |

001 historical, 002 new, 003 duplicates/updates where applicable, 004 evolution and defects, 005 late/corrected/deleted where applicable, reviews 006 incompatible type change. Use clean batches 001–002 initially; advanced defects deferred except representative schema evolution or quality exercises.

## Progress — resume here

### Lab 01: payments COPY INTO (SQL) — substantially complete

Committed notebook bronze/01_ingest_payments.ipynb, reviewed commit d14c70965d4f2b9c3a5ca53066d61aebfce4c882. Explicit empty managed table wanderbricks_dev.bronze.payments with payment_id BIGINT, booking_id BIGINT, amount DECIMAL(15,4), payment_method/status STRING, payment_date/last_modified_at TIMESTAMP, statement_descriptor STRING, _file_name STRING, _ingestion_timestamp TIMESTAMP. COPY INTO uses SELECT explicit casts, metadata, current_timestamp, source inbox/run_001/payments/. CSV boilerplate header=true, delimiter=',', escape='"' for generated RFC4180 descriptors, recursiveFileLookup=true for nested batch folders. inferSchema=true still present in reviewed commit; recommended remove because explicit casts suffice. Do not rework for exam. Earlier CTAS plus COPY INTO was wrong (CTAS loads rows without COPY INTO tracking). Corrected to empty CREATE TABLE + COPY INTO. Initial mismatch on payment_id fixed with casts. Student showed count 233 then 282; consistent with batch 002 adding 49; release/manifest not independently checked. Final no-new-file rerun should remain 282, not explicitly confirmed. No need to repeat whole lab. Exam: file-level idempotency is not business-key dedup; new file with same payment version is still ingested. Typed Bronze acceptable for clean batches; raw strings or rescued values for production.

### Lab 02: reviews Auto Loader (PySpark) — CURRENT

Reviews batch 001 appears available: screenshot Dec 12 showed successful readStream with inferred schema (review_id long, booking_id long, 8 more fields). Notebook intended bronze/02_ingest_reviews; not in Git tree at handover (may be uncommitted in Databricks). User code:
~~~python
df_reviews = (
    spark.readStream.format("cloudFiles")
    .option("cloudFiles.format", "parquet")
    .option("cloudFiles.schemaLocation", "/Volumes/wanderbricks_dev/ops/schema_tracking/reviews/")
    .option("recursiveFileLookup", "true")
    .load("/Volumes/wanderbricks_dev/landing/source_files/inbox/run_001/reviews/")
)
~~~
This succeeded. User drafted writeStream with wrong checkpoint /Volumes/wanderbricks_dev/managed/ops/ and no trigger; assistant provided correction (below). **Write execution NOT confirmed.** Resume by asking for result or guide to run this, not re-explain setup or regenerate anything:
~~~python
query = (
    df_reviews.writeStream
    .option("checkpointLocation", "/Volumes/wanderbricks_dev/ops/checkpoints/reviews/")
    .trigger(availableNow=True)
    .toTable("wanderbricks_dev.bronze.reviews")
)
query.awaitTermination()
~~~
1. Run corrected write, count table rows; verify baseline if needed.
2. Run again same checkpoint, no new files, count unchanged.
3. Release reviews batch 002, rerun with SAME checkpoint, only new rows.
4. Commit student notebook if desired. Do not require schema evolution exercise with incompatible batch 004/006 immediately.
5. Next high-value task: equivalent declarative SQL streaming table using page_views (separate source/target, not reusing reviews checkpoint). Compare regular Delta table populated by streaming query vs actual streaming table. Then materialized view and expectations.

## Concepts student repeatedly struggles with — teach these carefully

### Streaming mental model
- spark.read = batch DataFrame; spark.readStream = streaming DataFrame (defines input, may infer schema; not a running ingestion or persisted table).
- Structured Streaming = processing engine; Auto Loader = incremental file source on that engine (cloudFiles); writeStream configures sink, checkpoint and trigger; toTable/start starts a query; awaitTermination waits.
- Ordinary Delta table written via writeStream is NOT a declaratively managed streaming table. Reading a regular append-only Delta table via readStream or FROM STREAM is possible; source need not be streaming table. Delta updates/deletes require appropriate change handling (CDF/CDC), not automatic propagation through append-only read.
- schemaLocation stores inferred source schema/version history; checkpointLocation stores progress/offsets/commits/state; can colocate but per-query separate paths chosen for clarity. Explicit schema with no automatic schema evolution can omit schemaLocation; inferred/evolving source needs it; SDP manages these automatically. Parquet self-describing but Auto Loader inference tracking still needs location.
- AvailableNow processes available backlog then terminates; processingTime runs repeated micro-batches while query remains running (compute support varies, serverless favors AvailableNow). Not the same as Spark continuous processing trigger. Streaming does not mean always running.
- Auto Loader schema evolution and Delta target mergeSchema are independent; addNewColumns may update tracked schema then fail until restart; rescue mode vs fail. Do not assume arbitrary type change supported.
- COPY INTO = incremental batch SQL, tracks previously ingested files in target context; Auto Loader = streaming source, tracks progress via checkpoint, scalable file discovery/notifications, can run incremental batch via AvailableNow. Both file-level, not row dedup.
- SQL declarative CREATE OR REFRESH STREAMING TABLE ... AS SELECT ... FROM STREAM read_files(...) = Auto Loader underneath; FROM STREAM table = incremental table read. Lakeflow Spark Declarative Pipelines (SDP, old DLT) manages lifecycle/checkpoints. Python dp.table with readStream; dp.materialized_view with batch read. MV reflects current query result, incremental refresh when eligible, not necessarily full rescan. Triggered pipeline stops, continuous stays running. AUTO CDC handles ordered updates/deletes, SCD1 current state, SCD2 history.

### UC privileges
Hierarchy metastore > catalog > schema > table/view/volume/function. Usage and data privileges are distinct. Read = USE CATALOG + USE SCHEMA + SELECT; write = usage + SELECT + MODIFY; create table = usage + CREATE TABLE; create schema = USE CATALOG + CREATE SCHEMA. Grant inheritable SELECT on catalog/schema applies to all applicable descendants current/future, not necessary to grant table individually. USE SCHEMA can inherit from catalog; SELECT doesn't imply usage. BROWSE discovers metadata, MANAGE administers grants not automatic SELECT. Additive group memberships; revoke one grant doesn't override others. ALL PRIVILEGES has exclusions. Row filters and column masks attach UDF to table/column; ABAC policies use governed tags at scale. is_account_group_member for UC. Managed/external drop lifecycle and SET MANAGED / UNSET MANAGED. Azure IAM vs UC independent.

## Exam-focused remaining roadmap (adapt to time, don't force all)

1. Finish reviews Auto Loader (above).
2. Page views SQL streaming table + MV, compare DLT vs manual query. Use representative clean data.
3. Transformations: simple JSON nested struct/array, from_json/explode, null handling, casts, joins incl broadcast, union vs unionByName, deterministic dedup using row_number, aggregations including approx_count_distinct. Use API properties or web events; provide boilerplate. Destinations batch full refresh if useful.
4. Payments Silver MERGE and duplicates (release batch 003 only when useful), explain current vs historical. AUTO CDC/SCD1/2 with simple change events, no database provisioning necessary; can use tiny synthetic in-workspace source. Expectations warn/drop/fail.
5. **Governance high priority**: grant usage/data at different levels, test with appropriate non-admin principal if available; masks, filters, ABAC; explain if no principals available rather than spend hours provisioning. Original groups wanderbricks_admins/engineers/analysts/restricted not yet created/verified.
6. Jobs: small DAG, dependencies, parameters/task values, Run if vs If/Else vs For each, schedules vs file/table triggers, retry vs repair. 
7. Bundles: minimal YAML, target/variable overrides, CLI validate/deploy/run. Avoid full CI/CD setup.
8. Troubleshooting: Spark UI metrics, skew vs spill, OOM, liquid clustering, predictive optimization; scenario-based.
9. JDBC/REST and Lakeflow Connect selection: conceptual syntax and limitations; real Azure SQL deployment after exam.
10. Fresh mock, mistake bank, syntax/decision sheets. Stop adding notes unless correction necessary.

Original full capstone remains available after exam: Bronze raw provenance → Silver typed/deduped/conformed/quarantine/CDC history → Gold fact_booking, fact_payment, dim_property, dim_user, destination/funnel aggregates and dashboard; orchestration, bundles, governance, performance, validation and recovery.

## Handover maintenance

This file intentionally contains only project and study context, not personal contact details, secrets, tokens or passwords. Repository is public per GitHub metadata. Update the progress section after confirmed milestones if requested; distinguish committed code, screenshots, student-reported execution and independently verified results. When opening a new chat, point to this file and ask to resume the current lab; inspect latest commits if student says new code was pushed.
