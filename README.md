# Iceberg Go SQL — Embedded SQL for Apache Iceberg

Query and update Apache Iceberg tables from Go. The engine uses iceberg-go for catalogs, scans and commits, with SQL syntax based on Spark 4 ANSI mode and Iceberg extensions.

Go 1.26.3+ · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/iceberg-go-sql/blob/main/FEATURES.md) · [Guide](https://github.com/Lakehouse-Typescript/iceberg-go-sql/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE) · [Fixture notices](testdata/NOTICE)

<a id="quickstart"></a>

## Quick start

Run the [Go example](example_test.go) from this checkout.

```sh
go test -run '^ExampleSession$' -v .
```

The example writes two events to a temporary warehouse and runs this query with `2` bound to `$1`.

```sql
SELECT id, kind FROM db.events WHERE id >= $1 ORDER BY id
```

The test checks that the result is `[[2 purchase]]` and removes the warehouse on exit.

## Use the Go module

Import `github.com/iceberg-capybara/iceberg-go-sql` as `icebergsql`. The [complete program](GUIDE.md#run-the-program) opens a local catalog, writes two rows and runs a parameterized query.

## Guides

[Stream rows](GUIDE.md#streaming) · [Read-only sessions](GUIDE.md#read-only-sessions) · [Engine design](docs/design.md) · [Development](GUIDE.md#development)
