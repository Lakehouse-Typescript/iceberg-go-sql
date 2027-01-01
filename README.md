# Iceberg Go SQL

Query and update Apache Iceberg tables directly from Go. Write SQL using Spark 4 ANSI syntax and Iceberg extensions. The engine uses `iceberg-go` for catalog access, scans and commits.

Go 1.26.3+ · [Quick start](#quick-start) · [Compare the same table across languages](#compare-the-same-table-across-languages) · [Features](https://github.com/Lakehouse-Typescript/iceberg-go-sql/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/iceberg-go-sql/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Fixture notices](testdata/NOTICE)

<a id="quickstart"></a>

## Quick start

Use a bound SQL parameter to select the second of two events. Run the [Go example](example_test.go) from the repository root to create a temporary warehouse, write both events and check the query result.

```sh
go test -run '^ExampleSession$' -v .
```

The events are a view (ID `1`) and a purchase (ID `2`). The query starts at ID `2`, which the example passes as `$1`.

```sql
SELECT id, kind FROM db.events WHERE id >= $1 ORDER BY id
```

`PASS` means the query returned `[[2 purchase]]`. The test removes the warehouse when it finishes.

## Try a row limit

Run the [read-only session example](example_test.go) to cap a two-row query at one row.

```sh
go test -run '^ExampleDefaultReadOnlyLimits$' -v .
```

The example checks `LimitError` for the one-row budget, then repeats the query with the result limit lifted. Both rows come back and the scan budget stays at one million rows. See [Validate a resource budget](GUIDE.md#validate-a-resource-budget) for configuration checks.

## Use the Go module

Import `github.com/iceberg-capybara/iceberg-go-sql` as `icebergsql`. The [complete program](GUIDE.md#run-the-program) shows how to open a local catalog, write two rows and query them with a parameter.

## Compare the same table across languages

In the [shared warehouse example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/iceberg-local.md), Go writes two rows and the TypeScript and C# readers open the same table. Check that both readers preserve the null and the ID `9007199254740993`.

## Guides

[Stream rows](GUIDE.md#streaming) · [Read-only sessions](GUIDE.md#read-only-sessions) · [Engine design](docs/design.md) · [Development](GUIDE.md#development)
