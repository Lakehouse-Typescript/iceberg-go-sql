# Iceberg Go SQL features

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Guide](GUIDE.md)

## Connect data

- Attach an Iceberg catalog, register an existing table or use an in-memory table for tests.
- Select the default catalog and namespace for each session.

## Execute SQL

- Bind parameters, return rows with `Query` and inspect physical plans with `Explain`.
- Run writes and catalog changes with `Exec` and inspect the affected row count.

## Bound resource use

- Read incrementally through a closeable cursor and stop after the required rows.
- Configure result, scan, working memory and spill budgets on read-only sessions.

[Query and write](GUIDE.md#query-and-write) · [Streaming](GUIDE.md#streaming) · [Read-only sessions](GUIDE.md#read-only-sessions)
