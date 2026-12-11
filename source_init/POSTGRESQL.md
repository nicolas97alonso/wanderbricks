# PostgreSQL operational source

`wb_gen/postgres.py` (`generate_postgres`) writes the operational database
(`users`, `bookings`, `booking_updates`) as psql scripts. Nothing here creates
a server. The Azure Database for PostgreSQL Flexible Server is a later,
manual step.

## Scripts and order

Generated under `<staging_dir>/postgresql/batch_NNN/`. Apply them in this
order, one batch at a time, ingesting between batches:

| Order | File | What it does |
|---|---|---|
| 1 | `batch_001/postgresql_001_01_schema.sql` | Schema `wanderbricks_src`, guard table, tables, PK/FK, indexes on `(updated_at, pk)` |
| 2 | `batch_001/postgresql_001_02_load.sql` | Historical load (window 1), source timestamps |
| 3 | `batch_002/postgresql_002_01_changes.sql` | New users, bookings and their booking_updates (window 2) |
| 4 | `batch_003/postgresql_003_01_changes.sql` | User updates, bulk status change sharing one `updated_at`, duplicate users by email |
| 5 | `batch_004/postgresql_004_01_schema_evolution.sql` | `ALTER TABLE bookings ADD COLUMN currency, cancellation_reason` |
| 6 | `batch_004/postgresql_004_02_changes.sql` | Cancellations, new bookings incl. invalid ones (check_out < check_in, 0 guests, negative amount) |
| 7 | `batch_005/postgresql_005_01_changes.sql` | Late update (old `updated_at`), hard deletes, fixes for 004's invalid rows |

Each script is one transaction (`BEGIN ... COMMIT`). Its first statement is a
guard on `wanderbricks_src.applied_batches`: the script raises an exception
and rolls back if it was already applied or if the previous script is
missing. Always run with `-v ON_ERROR_STOP=1` so psql stops at the first error.

`applied_batches` is a control table. Exclude it from extraction.

Exact row counts, defects and the expected table state per batch are in
`<manifest_dir>/postgresql/manifest.json` and `expected_state_batch_NNN.jsonl`.

## Behaviour to expect in the JDBC lab

| Batch | Trap |
|---|---|
| 003 | Several bookings and their events share one `updated_at`. Paging with `updated_at > :wm` alone loses rows at the boundary; `(updated_at, booking_id) > (:ts, :id)` does not. |
| 003 | Two users duplicate another user's email (one exact, one upper case). The PK cannot stop it. |
| 004 | `ADD COLUMN` without default: old rows get NULL and their `updated_at` does not change. |
| 005 | Late update: `updated_at` older than the max already extracted. A plain watermark misses it. |
| 005 | Hard delete of bookings. `booking_updates` has `ON DELETE CASCADE`, so the booking's events disappear in the same transaction. No watermark query sees a delete. |

For logical replication (optional true CDC) the server needs `wal_level =
logical`. The tables keep `REPLICA IDENTITY DEFAULT`, so a DELETE carries only
the primary key.

## Running against Azure Database for PostgreSQL Flexible Server

Prerequisite (not done here): a server, a database (e.g. `wanderbricks`), an
admin or application login, and a firewall rule or private endpoint that
lets your machine and Databricks reach port 5432.

### 1. Download the root CA certificates

Flexible Server certificates chain to DigiCert and Microsoft roots. Keep the
bundle outside the repository.

```sh
mkdir -p ~/.postgresql
curl -fsSL https://cacerts.digicert.com/DigiCertGlobalRootG2.crt.pem -o /tmp/digicert-g2.pem
curl -fsSL "https://www.microsoft.com/pkiops/certs/Microsoft%20RSA%20Root%20Certificate%20Authority%202017.crt" \
  | openssl x509 -inform DER -out /tmp/ms-rsa-2017.pem
cat /tmp/digicert-g2.pem /tmp/ms-rsa-2017.pem > ~/.postgresql/azure-pg-root.pem
```

UNVERIFIED: which roots Microsoft currently requires. Check the list in
<https://learn.microsoft.com/en-us/azure/postgresql/flexible-server/concepts-networking-ssl-tls>
before the lab and add any missing root to the bundle.

### 2. Connect with psql over TLS

`sslmode=verify-full` checks both the certificate chain and that the host
name matches the certificate. Do not use `require` (encrypts but trusts any
certificate).

The password comes from the environment, typed at runtime, never from a file
in Git:

```sh
read -rs PGPASSWORD && export PGPASSWORD
export PGCONN="host=<server>.postgres.database.azure.com port=5432 dbname=wanderbricks user=<login> sslmode=verify-full sslrootcert=$HOME/.postgresql/azure-pg-root.pem"
psql "$PGCONN" -c "SELECT version(), ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid();"
```

Alternative without a password: Microsoft Entra authentication, with the
token as the password:
`export PGPASSWORD="$(az account get-access-token --resource-type oss-rdbms --query accessToken -o tsv)"`.

### 3. Apply one batch

```sh
cd <local copy of staging>/postgresql
for f in batch_001/*.sql; do
  psql "$PGCONN" -v ON_ERROR_STOP=1 -f "$f" || break
done
```

Repeat with `batch_002`, ... only after the previous batch has been ingested.
Re-running a script fails with `already applied`; skipping one fails with
`needs script ... applied first`. Neither changes data.

Reset (destroys the source tables, only with explicit intent):
`psql "$PGCONN" -c "DROP SCHEMA wanderbricks_src CASCADE"`.

### 4. Credentials in Databricks (JDBC)

Store the password in a secret scope, never in a notebook or bundle:

```sh
databricks secrets create-scope wanderbricks-pg
databricks secrets put-secret wanderbricks-pg pg-password   # prompts for the value
databricks secrets put-secret wanderbricks-pg pg-user
```

Read it at runtime with `dbutils.secrets.get("wanderbricks-pg", "pg-password")`;
Databricks redacts the value in notebook output. JDBC URL:

```
jdbc:postgresql://<server>.postgres.database.azure.com:5432/wanderbricks?sslmode=verify-full&sslrootcert=<path to azure-pg-root.pem>
```

The root CA file must be readable by the cluster, e.g. uploaded to a Unity
Catalog volume that is not a checkpoint or schema-tracking path.
UNVERIFIED: whether serverless compute can read `sslrootcert` from a
`/Volumes/...` path. If it cannot, try
`sslfactory=org.postgresql.ssl.DefaultJavaSSLFactory` (uses the JVM trust
store, still verifies the host name with `verify-full`) and confirm with
`SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()` through the
connection.

## Local check without Azure

`tests/test_postgres.py::test_scripts_apply_on_real_postgres` starts a
throwaway PostgreSQL 17 cluster (`brew install postgresql@17`) on a unix
socket in a temp dir, applies all scripts, compares every table with the
expected state, checks that re-applying and skipping scripts fail, then stops
the cluster and deletes the temp dir. It is skipped when the binaries are
missing.
