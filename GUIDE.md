# Iceberg SQL sessions and Go examples

[Project overview](README.md) · [Quick start](README.md#quick-start) · [Features](FEATURES.md)

- [Run the program](#run-the-program)
- [Query and write](#query-and-write)
- [Streaming](#streaming)
- [Read-only sessions](#read-only-sessions)
- [Development](#development)

## Run the program

```go
package main

import (
	"context"
	"fmt"
	"os"

	"github.com/apache/iceberg-go/catalog/hadoop"
	icebergsql "github.com/iceberg-capybara/iceberg-go-sql"
)

func main() {
	ctx := context.Background()
	warehouse, err := os.MkdirTemp("", "iceberg-sql-")
	check(err)
	defer os.RemoveAll(warehouse)

	catalog, err := hadoop.NewCatalog(ctx, "local", warehouse, nil)
	check(err)
	defer catalog.Close()

	sql := icebergsql.NewSession()
	check(sql.AttachCatalog("local", icebergsql.NewIcebergCatalog(catalog)))

	_, err = sql.Exec(ctx, "CREATE NAMESPACE db")
	check(err)
	_, err = sql.Exec(ctx, "CREATE TABLE db.events (id BIGINT, kind STRING) USING ICEBERG")
	check(err)
	_, err = sql.Exec(ctx, "INSERT INTO db.events VALUES (1, 'view'), (2, 'purchase')")
	check(err)

	result, err := sql.Query(ctx, "SELECT id, kind FROM db.events WHERE id >= $1 ORDER BY id", int64(2))
	check(err)
	fmt.Println(result.Rows)
}

func check(err error) {
	if err != nil {
		panic(err)
	}
}
```

To run the program in another project, add this checkout to your Go workspace
or point a Go module replacement at this directory.

The suite also runs against a local `iceberg-go` checkout. To develop both
modules together, include them in the same Go workspace.

```sh
cd /path/to/workspace
go work init ./iceberg-go ./iceberg-go-sql
cd iceberg-go-sql
go test ./...
```

## Query and write

- `Query` returns columns and rows. `Stream` returns a closeable cursor for
  incremental consumption.
- `Exec` runs writes and catalog changes and reports affected rows.
- `Explain` returns a physical plan. Pass `true` for execution statistics.
- Parameters use `$1`, `$2` or `?`.
- `USE CATALOG` and `USE NAMESPACE` select the session's default location.
- Attach an iceberg-go catalog with `NewIcebergCatalog`, or register a loaded
  table with `NewIcebergTable`. A `MemoryTable` is useful for local data and
  tests.

```sql
SELECT kind, COUNT(*) AS events
FROM db.events
GROUP BY kind
ORDER BY events DESC;

SELECT * FROM db.events VERSION AS OF 123456789;

MERGE INTO db.events AS target
USING db.incoming AS source
ON target.id = source.id
WHEN MATCHED THEN UPDATE SET kind = source.kind
WHEN NOT MATCHED THEN INSERT (id, kind) VALUES (source.id, source.kind);

SELECT * FROM db.events.snapshots;
```

## Streaming

```go
cursor, err := sql.Stream(ctx, "SELECT * FROM db.events")
if err != nil {
	return err
}
defer cursor.Close()

for {
	row, err := cursor.Next()
	if err == io.EOF {
		break
	}
	if err != nil {
		return err
	}
	consume(row)
}
```

Rows use `int64` for integers, `float64` for floating-point values and `nil`
for SQL NULL. Exact decimals and temporal values have dedicated Go types.
Iceberg v3 spatial values use `Geometry` and `Geography` WKB types. SQL offers
`ST_Point`, `ST_GeomFromText`, `ST_GeogFromText`, `ST_AsText`, and planar
geometry predicates and distance.
See [the compatibility guide](docs/compatibility.md) for behavior, supported
statements and current scope.

## Read-only sessions

Use `NewReadOnlySession` for query-only applications. It permits queries,
inspection and explain plans, and disables SQL writes and procedure calls.
The default limits are 10,000 result rows and 1,000,000 scanned rows per
statement. Use `NewReadOnlySessionWithLimits` to configure them.

Start with `limits := icebergsql.DefaultReadOnlyLimits()` and set
`limits.MaxResultRows = 1`. A query returning two rows now exceeds the budget.
Set `limits.MaxResultRows = 0` and create a new session to allow both rows
while keeping the 1,000,000-row scan limit and the memory and spill budgets.
Run the [worked example](example_test.go) with
`go test -run '^ExampleDefaultReadOnlyLimits$'` from this checkout.

```go
sql := icebergsql.NewReadOnlySession()
check(sql.AttachCatalog("prod", icebergsql.NewIcebergCatalog(catalog)))
result, err := sql.Query(ctx, "SELECT id FROM analytics.events WHERE id = $1", int64(42))
check(err)
fmt.Println(result.Rows)
```

Apply catalog authorization and request deadlines in the embedding application.
The engine's working-memory estimates cover tracked operators and results.
Storage clients and Arrow manage their own allocations.

`DefaultLimits()` also sets a 1 GiB temporary spill budget for `MERGE` sources
and file mutation prefixes. Configure `MaxSpillBytes`, `SpillDirectory`, or
`DisableSpill` with `NewSessionWithLimits`. Iceberg create-as-select streams its
source once and publishes the table with its initial snapshot.

## Validate a resource budget

Start with `DefaultLimits()`, `DefaultReadOnlyLimits()` or a copy from
`session.Limits()`. Call `limits.Validate()` to check a configuration before
opening a session. Both constructors that accept limits perform the same
check and use the supplied values exactly. Zero disables the individual budget.

Use `errors.As` with `*icebergsql.InvalidLimitError` to read the configuration
field and value. During execution, `*icebergsql.LimitError` reports the
resource name, limit and actual usage. Compare `exceeded.Field()` with
`icebergsql.MaxResultRowsField` to handle a row budget. The same constant
works with `invalid.Field` during validation. See the
[validation and query examples](example_test.go).

## Development

```sh
go test ./...
go vet ./...
CGO_ENABLED=0 go test ./...
go test -race ./...
go test -run '^$' -fuzz FuzzParse -fuzztime 30s
go test -run '^$' -bench . -benchmem
make lint
golangci-lint run
```

Install [golangci-lint v2.16.0](https://github.com/golangci/golangci-lint/releases/tag/v2.16.0)
to match CI. The [lint configuration](.golangci.yml) checks production code and
tests for standard Go issues, unchecked type assertions and error handling.
Lint reports warnings. Keep complexity at 25 or less and nesting within four
levels. `make lint` checks the error catalog, file and function sizes (500 and
120 code lines), and packages with more than 25 source files.

The CI workflow runs lint, formatting, vet, standard, race, pure-Go and parser
fuzz checks. The manually dispatched Spark interoperability workflow uses
Spark 4.1.4 and Iceberg 1.12.0.
See [the release guide](docs/releasing.md) for release preparation.

The integration tests use a temporary Hadoop catalog. The [design notes](docs/design.md)
explain the engine choices and compatibility priorities.

An optional Spark 4 round trip checks reads, writes, schema evolution and
timestamp travel across both engines. With PySpark and the matching Iceberg
Spark runtime installed, set `SPARK_ICEBERG_JAR` to the runtime JAR.

```sh
SPARK_ICEBERG_JAR=/path/to/iceberg-spark-runtime.jar \
  go test -tags sparkinterop -run TestSparkInterop -count=1
```
