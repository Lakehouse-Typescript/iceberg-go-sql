# Design

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

The engine runs in process in Go. The parser produces a syntax tree, the binder
resolves names and types, and execution operators expose results through a
closeable row cursor. Blocking operators track their working memory through a
statement budget.

The Iceberg adapter uses iceberg-go for catalog operations, table scans and
transactions. Projection and conservative filters can be passed to scans. SQL
predicates are evaluated by the engine as well, preserving SQL null semantics.
A statement captures each table's snapshot for consistent reads and writes.
It also captures the session's catalog and namespace resolution before planning.

## Compatibility priorities

The Iceberg specification guides storage correctness. The Java implementation
guides details where the specification leaves room for interpretation. Go
conventions guide the public API and implementation. Spark 4 ANSI SQL provides
the expression and query behavior target.

The specification, Java and practical implementation priorities carry relative
weights of 100, 60 and 40. These weights guide decisions when several approaches
are valid.

## Engine choices

Scores are design estimates on a 0–100 scale. The weighted total uses SQL and
Iceberg compatibility at 30% each, portability and delivery at 15% each, and
performance potential at 10%. Delivery scores reflect the relative ease of
implementation and maintenance.

| Approach | SQL | Iceberg | Portability | Delivery | Performance | Total |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Native Go parser and engine | 90 | 95 | 100 | 40 | 80 | 85 |
| Existing Go SQL parser and native operators | 70 | 95 | 95 | 65 | 80 | 82 |
| Go MySQL-compatible engine | 55 | 80 | 90 | 80 | 75 | 74 |
| DuckDB | 65 | 70 | 30 | 85 | 95 | 67 |
| SQLite | 45 | 55 | 95 | 85 | 55 | 63 |
| Remote SQL engine | 65 | 55 | 20 | 65 | 85 | 57 |

The native implementation keeps dialect behavior, storage integration and
portability under one API. The other approaches offer different tradeoffs in
syntax, deployment and delivery effort.

## Transaction behavior

Iceberg writes use iceberg-go transactions and validate the expected snapshot.
Updates, deletes and merges rewrite affected data files while retaining
unrelated files. Supported predicates prune candidate files. Each selected file
is read in full with its complete delete set. A bounded prefix spool delays
writing until the first changed row. V3 row lineage is preserved across rewrites.

Create-as-select stages data files and publishes the table with its initial
snapshot in one catalog commit. A staging resolver can supply catalog-specific
locations and FileIO. Failed publication may leave unreferenced files for
orphan cleanup. Catalog operations expose conflicts and storage errors to the
caller for handling.

`MERGE` keeps a source index in memory while it fits and moves it to a private
temporary database as needed. Mutation prefixes use a temporary row spool.
Both share the statement's spill budget and release temporary resources on close.

Operators close consumed inputs before publishing results or applying writes.
Schema metadata returned by tables and views owns its nested types and defaults.

Iceberg v3 defaults retain their specification encoding in table metadata.
The scan adapter supplies native temporal values to iceberg-go when reading
older files. Nested Variant scans project fields by Iceberg ID and use
iceberg-go's delete processing to identify live rows. Deletion vectors apply to
physical row positions directly. Equality and position deletes use an ID scan
before the nested values are read.

## Verification

The test suite exercises query semantics, resource limits, cancellation,
snapshot conflicts, local catalog lifecycle, schema and partition evolution,
references, view metadata, metadata tables and system procedures. Parser fuzzing covers
arbitrary SQL input. Pure-Go builds are checked with `CGO_ENABLED=0`.
Snapshot-range and historical metadata reads are checked against the released
dependency and a local iceberg-go checkout.
Spark reference fixtures cover ANSI expressions and interval behavior. The
interval fixture was collected with Spark 4.0.1 using ANSI mode and UTC.
Hash fixtures use the same Spark version. Local catalog tests cover column
defaults, nested Variant evolution, deletion vectors and equality deletes.
The optional Spark round trip checks cross-engine reads, writes, schema
evolution and timestamp travel. The manual interoperability workflow pins
the Spark and Iceberg runtime versions and verifies the runtime JAR checksum.
