# Iceberg Go SQL features

[Quick start](README.md#quickstart) · [iceberg-go-sql](README.md)

## Connect data

- Attach an Iceberg catalog, register an existing table or use an in-memory table for tests.
- Select the default catalog and namespace for each session.

## Execute SQL

- Bind parameters, return rows with `Query` and inspect physical plans with `Explain`.
- Run writes and catalog changes with `Exec` and inspect the affected row count.

## Bound resource use

- Read incrementally through a closeable cursor and stop after the required rows.
- Configure result, scan, working memory and spill budgets on read-only sessions.

[Query and write](README.md#query-and-write) · [Streaming](README.md#streaming) · [Read-only sessions](README.md#read-only-sessions)
