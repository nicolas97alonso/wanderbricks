# Azure SQL Database operational source

`wb_gen/azure_sql.py` (`generate_azure_sql`) writes the operational database
(`users`, `bookings`, `booking_updates`) as T-SQL scripts. Nothing here creates
a server. The Azure SQL Database is a later, manual step, for the JDBC lab.

The brief said PostgreSQL. It was changed to Azure SQL Database to keep cost
near zero (see "Cost").

## Scripts and order

Generated under `<staging_dir>/azure_sql/batch_NNN/`. Apply them in this
order, one batch at a time, ingesting between batches:

| Order | File | What it does |
|---|---|---|
| 1 | `batch_001/azure_sql_001_01_schema.sql` | Schema `wanderbricks_src`, guard table, tables, PK/FK, indexes on `(updated_at, pk)` |
| 2 | `batch_001/azure_sql_001_02_load.sql` | Historical load (window 1), source timestamps |
| 3 | `batch_002/azure_sql_002_01_changes.sql` | New users, bookings and their booking_updates (window 2) |
| 4 | `batch_003/azure_sql_003_01_changes.sql` | User updates, bulk status change sharing one `updated_at`, duplicate users by email |
| 5 | `batch_004/azure_sql_004_01_schema_evolution.sql` | `ALTER TABLE bookings ADD currency, cancellation_reason` |
| 6 | `batch_004/azure_sql_004_02_changes.sql` | Cancellations, new bookings incl. invalid ones (check_out < check_in, 0 guests, negative amount) |
| 7 | `batch_005/azure_sql_005_01_changes.sql` | Late update (old `updated_at`), hard deletes, fixes for 004's invalid rows |

Each script is one batch and one transaction (`SET XACT_ABORT ON; BEGIN
TRANSACTION; ... COMMIT TRANSACTION;`) with no `GO`, so it runs the same in
`sqlcmd`, VS Code and the portal query editor. The guard at the top checks
`wanderbricks_src.applied_batches`: the script throws and rolls back if it was
already applied or if the previous script is missing. The schema change and
its data scripts are separate files because a batch cannot use a column in the
same batch that adds it.

`applied_batches` is a control table. Exclude it from extraction.

Exact row counts, defects and the expected table state per batch are in
`<manifest_dir>/azure_sql/manifest.json` and `expected_state_batch_NNN.jsonl`.

## What to expect in the JDBC lab

| Batch | Trap |
|---|---|
| 003 | Several bookings and their events share one `updated_at`. Paging with `updated_at > :wm` alone loses rows at the boundary; `(updated_at, booking_id) > (:ts, :id)` does not. |
| 003 | Two users duplicate another user's email (one exact, one upper case). The PK cannot stop it. The default collation is case-insensitive, so use `lower(email)` anyway. |
| 004 | `ADD ... NULL` without default: old rows get NULL and their `updated_at` does not change. |
| 005 | Late update: `updated_at` older than the max already extracted. A plain watermark misses it. |
| 005 | Hard delete of bookings. `booking_updates` has `ON DELETE CASCADE`, so the booking's events disappear in the same transaction. No watermark query sees a delete. |

Timestamps are `datetime2(6)` with no offset: every value is UTC by
convention. For true CDC (optional exercise) Azure SQL offers Change Tracking
and CDC. UNVERIFIED: which of them the free tier and your service level
allow.

## Cost

Cheapest options in France Central, from the public Azure price list:

| Option | Price |
|---|---|
| Azure SQL Database free offer | $0 (as remembered: 100,000 vCore-seconds and 32 GB per month, serverless) |
| Azure SQL Database Basic (5 DTU, 2 GB) | $0.201 per day, about $6 a month |

Confirmed in the portal (2026-12-11): the free offer gives 100,000 vCore seconds, 32 GB of data and 32 GB of
backup storage per month for the lifetime of the subscription. With overage billing disabled there is no charge:
the database pauses when the free amount is used up. A paused database takes a while to resume, so the first
JDBC connection after a pause can fail (error 40613). Retry it. Add a budget alert anyway; it does not cap spending.

## Create the database (manual, not done here)

In the Azure portal: create an **SQL database** in `rg-wanderbricks-dev`,
France Central, with a new logical server. Choose the free offer if shown,
otherwise serverless or Basic. Use SQL authentication with a strong password
for the lab. Put the password in a secret scope (below), never in Git.

Networking: the server firewall must allow your Mac's IP (for applying the
scripts) and Databricks (for JDBC). "Allow Azure services and resources to
access this server" covers Databricks compute running in Azure. UNVERIFIED:
whether it also covers serverless compute; if not, serverless needs a stable
egress IP (Network Connectivity Configuration) or you use a classic cluster.

## Apply one batch

Nothing has to connect from your own machine.

**Option 1: Databricks notebook `09_apply_azure_sql`.** Set the widgets `server` (the full
`<name>.database.windows.net`), `database` and `script` (for example `batch_001/azure_sql_001_01_schema.sql`)
and run it. It reads the staged script from the volume and runs it with the login stored in the secret scope
(see below). Run the files of a batch one after the other, in the order of the table above.
UNVERIFIED: the notebook has only been tested against a local SQL engine, not against Azure SQL Database or
your compute. If the connection fails, paste the error.

**Option 2: Azure portal.** Open the database, then Query editor, sign in, paste the script text and run it.

**Option 3: `sqlcmd` from a machine that may connect:**

```sh
read -rs SQLCMDPASSWORD && export SQLCMDPASSWORD
cd <local copy of staging>/azure_sql
for f in batch_001/*.sql; do
  sqlcmd -S <server>.database.windows.net -d <database> -U <login> -b -i "$f" || break
done
```

`-b` makes sqlcmd stop with a non-zero exit code on an error. UNVERIFIED: that this sqlcmd reads the UTF-8
files correctly for non-ASCII names.

Repeat with `batch_002`, ... only after the previous batch has been ingested.
Re-running a script fails with `already applied`; skipping one fails with
`needs script ... applied first`. Neither changes data.

Reset (destroys the source tables, only with explicit intent):

```sql
DROP TABLE wanderbricks_src.booking_updates;
DROP TABLE wanderbricks_src.bookings;
DROP TABLE wanderbricks_src.users;
DROP TABLE wanderbricks_src.applied_batches;
DROP SCHEMA wanderbricks_src;
```

## Credentials in Databricks (JDBC)

Store the login and password in a secret scope, never in a notebook, a file or Git. The Databricks CLI
(`databricks secrets put-secret wanderbricks-sql sql-password`, which prompts for the value) is one way. Without
the CLI, run this once in a scratch notebook that you do not commit. Type the password into the widget, run the
cell, then remove the widget and clear the cell output:

```python
from databricks.sdk import WorkspaceClient
w = WorkspaceClient()
dbutils.widgets.text("pw", "")
w.secrets.create_scope("wanderbricks-sql")
w.secrets.put_secret("wanderbricks-sql", "sql-user", string_value="wbadmin")
w.secrets.put_secret("wanderbricks-sql", "sql-password", string_value=dbutils.widgets.get("pw"))
dbutils.widgets.remove("pw")
```

Read them at runtime with `dbutils.secrets.get("wanderbricks-sql", "sql-password")`;
Databricks redacts the value in notebook output. JDBC URL:

```
jdbc:sqlserver://<server>.database.windows.net:1433;database=<database>;encrypt=true;trustServerCertificate=false;hostNameInCertificate=*.database.windows.net;loginTimeout=30
```

Azure SQL uses a certificate from a public authority, so no root certificate
file is needed (unlike PostgreSQL). Keep `trustServerCertificate=false`.
UNVERIFIED: that the Microsoft SQL Server JDBC driver is available on your
compute, including serverless. If it is not, the Databricks SQL Server
connector or Lakehouse Federation is the alternative.

## Local check without Azure

Tested on Azure SQL Edge 15.0 (arm64), a retired image with the same T-SQL engine. It was not tested on
Azure SQL Database itself; the features used (`THROW`, `datetime2`, `EXEC`, FK cascade) are standard,
but that is not verified.

`tests/test_azure_sql.py::test_scripts_apply_on_real_sql_server` applies every
script to a throwaway SQL Server, compares every table with the expected
state, and checks that re-applying and skipping scripts fail. It is skipped
unless you start a local SQL Server container yourself and set
`WB_TEST_MSSQL=127.0.0.1:<port>` and `WB_TEST_MSSQL_PASSWORD=<sa password>`.
The `mssql/server` image is amd64-only and crashed under emulation on Apple silicon here; the Azure SQL
Edge image runs natively. Never point
those variables at Azure: the test creates and drops databases.
