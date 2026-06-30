# DB-to-DB Sync Tool — SQL Server → PostgreSQL

A .NET 9 console tool that streams rows from a SQL Server source into PostgreSQL using a
re-runnable **upsert** (`INSERT ... ON CONFLICT DO UPDATE`). Built for large tables.

## Why it's built this way
- **Forward-only `DataReader`** — streams rows instead of loading the whole table into memory, so it scales to millions of rows.
- **Batched transactions** — commits every `BatchSize` rows, balancing throughput and lock duration.
- **Idempotent** — re-running the job updates existing rows instead of duplicating them.

## Tech
- `Microsoft.Data.SqlClient` (source) · `Npgsql` (destination)
- Configuration via `appsettings.json`

## Run it
1. Have the `SalesDemo` SQL Server DB (see the `sqlserver-tsql-scripts` repo) and a local PostgreSQL.
2. Update connection strings in `appsettings.json`.
3. `dotnet run`

## What this demonstrates
Cross-database ETL, streaming reads, batched/transactional writes, upsert semantics, and
configuration-driven design — the core skills behind real DB-to-DB pipelines.
