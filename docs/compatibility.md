# SQL compatibility

[Project overview](../README.md) · [Quick start](../README.md#quick-start) · [Features](../FEATURES.md) · [Guide](../GUIDE.md)

[Queries](#queries) · [Expressions](#expressions) · [Iceberg tables](#iceberg-tables) · [Go values and errors](#go-values-and-errors) · [Resource limits](#resource-limits) · [Expansion areas](#expansion-areas) · [References](#references)

Iceberg Go SQL targets Spark 4 ANSI SQL and the Iceberg SQL extensions.
The Iceberg table specification guides storage behavior, followed by the
corresponding Java implementation and practical Go conventions.

The sections below describe the implemented surface. Spark provides a larger
SQL environment, and the expansion areas at the end track the remaining work.

## Queries

| Area | Supported forms |
| --- | --- |
| Selection | `SELECT`, aliases, `DISTINCT`, `WHERE`, `HAVING`, `ORDER BY`, `LIMIT`, `OFFSET`, `FETCH` |
| Relations | Tables, views, subqueries, `VALUES`, common table expressions, recursive CTEs |
| Joins | Inner, left, right, full, cross, semi, anti, natural and `USING` |
| Sets | `UNION`, `INTERSECT`, `EXCEPT`, including `ALL` |
| Grouping | `GROUP BY`, `ROLLUP`, `CUBE`, `GROUPING SETS`, `GROUPING`, `GROUPING_ID` |
| Subqueries | Scalar, `EXISTS`, `IN` and correlated references |
| Windows | Ranking, distribution, lag, lead, value and aggregate functions, row and range frames |
| Collections | Array and map indexing, struct fields, `UNNEST`, `EXPLODE`, `POSEXPLODE`, `INLINE`, lateral views |
| Session | `USE CATALOG`, `USE NAMESPACE`, `USE SCHEMA`, `USE DATABASE`, `CURRENT_CATALOG`, `CURRENT_DATABASE`, `CURRENT_SCHEMA` |
| Inspection | `EXPLAIN`, `EXPLAIN ANALYZE`, `SHOW CATALOGS`, `SHOW NAMESPACES`, `SHOW TABLES`, `SHOW VIEWS`, `SHOW TBLPROPERTIES`, `DESCRIBE TABLE` |

Use backticks for identifiers and single or double quotes for strings. Names
resolve case-insensitively. For example, ``SELECT `order` FROM events`` selects a
column named `order`. SQL statements run one at a time.

## Expressions

The engine supports arithmetic, comparisons, Boolean logic, null-safe equality
(`<=>`), `CASE`, `BETWEEN`, `IN`, `LIKE`, regular expressions, casts and
`TRY_CAST`. Integer arithmetic checks overflow. Decimal values retain exact
base-ten precision up to 38 digits. Nulls follow SQL three-valued logic.
ANSI year-month and day-time intervals support single-field and multi-unit
literals, casts, arithmetic, extraction, aggregates and temporal range frames.
`MAKE_INTERVAL` constructs calendar intervals with separate month, day and
microsecond components.
Date and timestamp arithmetic uses UTC and clamps month additions to the last
day of the target month.
`FROM_UTC_TIMESTAMP` and `TO_UTC_TIMESTAMP` convert using IANA time zones
or fixed offsets such as `+05:30`. Local times in a daylight-saving gap move
forward by the transition size. Overlaps use the earlier instant.

Built-ins include the following groups.

- Conditional functions such as `COALESCE`, `IF`, `NVL`, `NVL2`,
  `NULLIF`, `NULLIFZERO`, `ZEROIFNULL`, `NANVL`, `GREATEST` and `LEAST`.
- Numeric functions such as `ABS`, `FLOOR`, `CEIL`, `ROUND`, `BROUND`,
  `SQRT`, `POWER`, `SIGN`, `PMOD`, `ISNAN` and `TRY_DIVIDE`.
- String functions such as `LOWER`, `UPPER`, `TRIM`, `CONCAT`, `CONCAT_WS`,
  `SUBSTRING`, `REPLACE`, `REPEAT`, `LPAD`, `RPAD`, `SPLIT`,
  `SPLIT_PART`, `SUBSTRING_INDEX`, `TRANSLATE`, `REGEXP_EXTRACT_ALL` and
  `REGEXP_SUBSTR`.
- Date functions such as `EXTRACT`, `DATE_PART`, `DATE_TRUNC`, `TRUNC`,
  `DATE_ADD`, `DATE_SUB`, `DATEDIFF`, `TO_DATE`, `TO_TIMESTAMP`, `ADD_MONTHS`,
  `MONTHS_BETWEEN`, `NEXT_DAY`, `LAST_DAY`, `MAKE_DATE` and `DATE_FORMAT`.
- Collection functions such as `ARRAY`, `MAP`, `NAMED_STRUCT`, `SIZE`,
  `CARDINALITY`, `ARRAY_LENGTH`, `ELEMENT_AT`, `TRY_ELEMENT_AT` and
  `ARRAY_CONTAINS`, `ARRAY_REMOVE`, `ARRAY_DISTINCT`, `ARRAY_UNION`,
  `ARRAY_INTERSECT`, `ARRAY_EXCEPT`, `ARRAYS_OVERLAP` and `SEQUENCE`.
  `ARRAY_LENGTH` returns `NULL` for an empty array or a
  dimension other than 1.
- Aggregates including `COUNT`, `COUNT_IF`, `SUM`, `AVG`, `MIN`, `MAX`,
  `MIN_BY`, `MAX_BY`, collection, Boolean, bitwise and statistical aggregates,
  including `SKEWNESS` and `KURTOSIS`.
- Hash functions include `HASH`, `XXHASH64`, `MD5`, `SHA1`, `SHA2` and `CRC32`.
- JSON functions include `PARSE_JSON`, `VARIANT_GET`, `TRY_VARIANT_GET`,
  `FROM_JSON`, `TO_JSON` and `GET_JSON_OBJECT`.

Use `MAX RECURSION LEVEL` on a recursive CTE to set a binding-level limit.
The anchor counts as level 1. The session's recursion ceiling also applies.

```sql
WITH RECURSIVE counts(n) MAX RECURSION LEVEL 5 AS (
  SELECT 1
  UNION ALL
  SELECT n + 1 FROM counts WHERE n < 5
)
SELECT n FROM counts;
```

`APPROX_COUNT_DISTINCT` currently computes an exact distinct count. Regular
expressions use Go's RE2 syntax. Temporal evaluation uses UTC. The query start
time is shared by `CURRENT_DATE` and `CURRENT_TIMESTAMP` within a statement.

## Iceberg tables

Attach an iceberg-go catalog through `NewIcebergCatalog`. The first attached
catalog is the default. An optional namespace supplied to `AttachCatalog`
resolves unqualified table names.

```go
sql := icebergsql.NewSession()
err := sql.AttachCatalog("prod", icebergsql.NewIcebergCatalog(catalog), "analytics")
```

The following statements use the attached catalog.

```sql
CREATE NAMESPACE analytics;
CREATE TABLE analytics.events (
  id BIGINT NOT NULL,
  kind STRING,
  occurred_at TIMESTAMP
) USING ICEBERG
PARTITIONED BY (days(occurred_at))
TBLPROPERTIES ('owner' = 'analytics');

INSERT INTO analytics.events VALUES
  (1, 'view', TIMESTAMP '2025-01-01 12:00:00');

SELECT * FROM analytics.events TIMESTAMP AS OF '2025-01-02 00:00:00';
SELECT * FROM analytics.events VERSION AS OF 'audit';
SELECT * FROM analytics.events.snapshots;

ALTER TABLE analytics.events ADD COLUMN source STRING;
ALTER TABLE analytics.events CREATE BRANCH audit;
USE NAMESPACE analytics;
SELECT CURRENT_CATALOG(), CURRENT_DATABASE();
```

### Writes and administration

| Area | Supported forms |
| --- | --- |
| Row changes | `INSERT INTO`, `INSERT OVERWRITE`, `UPDATE`, `DELETE`, `MERGE` |
| Tables | `CREATE TABLE`, `CREATE TABLE AS SELECT`, `DROP TABLE`, `RENAME TO` |
| Views | `CREATE VIEW`, `CREATE OR REPLACE VIEW`, `CREATE TEMP VIEW`, `ALTER VIEW ... AS`, `DROP VIEW` |
| Namespaces | `CREATE NAMESPACE`, `ALTER NAMESPACE`, `DROP NAMESPACE` |
| Schema | Add, drop, rename and promote columns, set and drop identifier fields and v3 column defaults |
| Partitioning | Identity, bucket, truncate, year, month, day and hour transforms, plus partition-field evolution |
| Write order | `WRITE ORDERED BY`, `LOCALLY ORDERED BY`, `UNORDERED`, `DISTRIBUTED BY PARTITION` |
| Location | `ALTER TABLE ... SET LOCATION` where the catalog and FileIO support it |
| Properties | Set and unset table, view and namespace properties through their catalog capabilities |
| References | Create, replace and drop branches and tags, with retention settings |
| Time travel | `VERSION AS OF`, `TIMESTAMP AS OF`, `FOR SYSTEM_VERSION AS OF`, `FOR SYSTEM_TIME AS OF`, and `branch_` or `tag_` table suffixes |
| Incremental reads | `TABLE_APPENDS` and `TABLE_CHANGES` over snapshot IDs or tags |

Iceberg v3 column defaults can be declared with `DEFAULT` in `CREATE TABLE` and
`ADD COLUMN`. `ALTER COLUMN ... SET DEFAULT` and `DROP DEFAULT` change the write
default. `INSERT` and `UPDATE` accept `DEFAULT` for a column value.

Iceberg v3 `VARIANT` columns support JSON parsing and extraction. Nested
Variants are read from unencrypted Parquet files, including files with position,
equality or deletion-vector records. Field IDs preserve nested schema evolution.
Use `FIXED(n)` to declare an Iceberg fixed-width binary column.

```sql
SELECT variant_get(parse_json('{"id":42}'), '$.id', 'bigint');
```

Iceberg v3 `GEOMETRY` and `GEOGRAPHY` columns use ISO WKB in Go and GeoArrow
metadata in Parquet. Both types accept a CRS, such as `GEOMETRY('EPSG:3857')`.
Declare spatial columns with `TBLPROPERTIES ('format-version'='3')`.
Geography also accepts an edge algorithm, such as
`GEOGRAPHY('OGC:CRS84', 'karney')`. A `projjson:property` CRS resolves its
PROJJSON from a table property of that name. Casts preserve coordinates and set
the declared CRS. Spatial constructors and text and binary conversion support
both types. Planar predicates and distance operate on geometry values with
matching coordinate systems.

```sql
SELECT ST_AsText(ST_Point(1, 2)),
       ST_Distance(ST_Point(0, 0), ST_Point(3, 4));
```

Use `ST_GeogFromText` or `ST_GeogFromWKB` to construct geography values.
Geodesic predicates and distance are outside the current scalar function set.

Incremental reads start after the first snapshot and include the second.
`TABLE_CHANGES` exposes `_change_type`, `_commit_snapshot_id` and
`_change_ordinal`. Its optional fourth argument enables update images using the
table's identifier fields. Carry-over rows are removed within each snapshot.
Update images require identifier fields and use iceberg-go's bounded changelog
buffer. Range names refer to tags.

```sql
SELECT id FROM TABLE_APPENDS(analytics.events, 'start_tag', 'end_tag');
SELECT * FROM TABLE(TABLE_CHANGES(analytics.events, 'start_tag', 'end_tag', TRUE));
```

Writes commit against the snapshot used to compute the change. Updates and
deletes rewrite affected data files and preserve untouched files. Integer
comparisons, string equality or inequality, `BETWEEN`, `IN`, `IS NULL`,
`IS NOT NULL`, and combinations of these predicates can prune candidate files.
Other predicates and `MERGE` inspect target files and rewrite only those with
changes. Iceberg v3 row IDs are preserved for existing rows. `INSERT OVERWRITE` uses
Spark's static default and replaces the table's rows. Set `DynamicPartitionOverwrite` with
`Session.SetPartitionOverwriteMode` to replace only partitions present in the
input. Empty input leaves the table unchanged in dynamic mode.

Iceberg create-as-select streams the source once and publishes the new table and
its initial snapshot together. Catalogs that provide a namespace location or an
explicit table location can use the default staging path. For catalog-specific
locations or storage credentials, supply `WithCreateTableAsStager` to
`NewIcebergCatalog`. Create-as-select supports v2 and v3 with create-via-commit
catalogs and v1 through REST staged creation. Custom non-Iceberg managed catalogs
use their existing create and append capabilities.

Iceberg inserts and rewrites stream rows in batches. Nested Variant scans apply
deletion vectors directly. Files with equality or position deletes use an
additional ID scan to apply those deletes. Iceberg create-as-select also streams
custom table sources through the same row interface.

Temporary views are scoped to a session. Persistent views use the Iceberg view
specification when the attached catalog supports views. They store a Spark SQL
representation, output schema and default catalog and namespace. References are
resolved when the view is queried, and output values are cast to the stored
schema. View updates require catalog support for metadata updates.

```sql
CREATE VIEW analytics.event_counts AS
SELECT kind, COUNT(*) AS events FROM analytics.events GROUP BY kind;

CREATE TEMP VIEW recent AS SELECT * FROM analytics.events WHERE id > 10;
SHOW VIEWS IN analytics;
```

### Metadata and procedures

Metadata tables use the form `catalog.namespace.table.metadata_table`.
Available names include `history`, `snapshots`, `refs`,
`metadata_log_entries`, `manifests`, `all_manifests`, `files`, `data_files`,
`delete_files`, `all_files`, `all_data_files`, `all_delete_files`, `entries`,
`all_entries`, `partitions` and `position_deletes`.
Time travel is available for `manifests`, `files`, `data_files`, `delete_files`,
`entries`, `partitions` and `position_deletes`.

```sql
SELECT * FROM analytics.events.files VERSION AS OF 'audit';
SELECT * FROM analytics.events.branch_audit;
```

Numeric SQL timestamps in `TIMESTAMP AS OF` and `FOR SYSTEM_TIME AS OF` use
Unix seconds, following Spark's timestamp cast. Timestamp strings use UTC when
they omit a zone and preserve subsecond precision.

System procedures accept positional or named arguments.

```sql
CALL prod.system.rollback_to_snapshot('analytics.events', 123456789);
CALL prod.system.fast_forward(
  table => 'analytics.events',
  branch => 'main',
  to => 'audit'
);
```

Implemented procedures are `rollback_to_snapshot`, `rollback_to_timestamp`,
`set_current_snapshot`, `cherrypick_snapshot`, `publish_changes`,
`fast_forward`, `rewrite_manifests`, `rewrite_data_files` and
`rewrite_position_delete_files`, `expire_snapshots`, `remove_orphan_files`,
`ancestors_of`, `register_table` and `upgrade_table`. Registration uses the
catalog's registration capability. Format upgrades support versions 2 and 3.

Data rewrites support bin-packing and column sort orders, branch selection,
file-level filters and size options. Orphan cleanup supports a dry run,
age thresholds, locations and URI equivalences. Cleanup removes files from
storage when `dry_run` is false. Choose an age threshold longer than the
longest expected write.

Manifest rewrites can cluster entries by selected partition fields.

```sql
CALL prod.system.rewrite_manifests(
  table => 'analytics.events',
  sort_by => array('occurred_at_day')
);
```

Manifest rewrites use the current partition spec unless `spec_id` is supplied.
Choose fields with manageable cardinality to keep the number of output
manifests and open writers small.

Snapshot expiration supports age and retention settings and reports deleted
files by type. Referenced snapshots remain available. Position-delete rewrites
support `min-input-files`, `max-file-group-size-bytes` and `rewrite-all`.
Explicit snapshot IDs, expired schema cleanup and position-delete filters are
expansion areas. Position-delete rewrites currently target compatible v2
Parquet files in the current partition spec.

```sql
CALL prod.system.remove_orphan_files(table => 'analytics.events', dry_run => true);
CALL prod.system.rewrite_data_files(
  table => 'analytics.events',
  options => map('min-input-files', '2')
);
```

Manifest sorting by `sort_by`, Spark's spatial sort strategies and alternate
file-list sources are expansion areas.

## Go values and errors

| SQL value | Go representation |
| --- | --- |
| Integer, bigint | `int64` |
| Float, double | `float64` |
| Decimal | `Decimal`, with `ParseDecimal` for exact input |
| Date, time, timestamp | `Date`, `Time`, `Timestamp`, `TimestampTZ` |
| Interval | `Interval`, with a SQL qualifier and months, days or microseconds |
| Nanosecond timestamp | `TimestampNS`, `TimestampTZNS` |
| String, binary | `string`, `[]byte` |
| Array, map, struct | `[]any`, `MapValue`, `StructValue` |
| Variant | `Variant`, with `ParseVariant` for JSON input |
| NULL | `nil` |

Use `IsCode(err, code)` for SQL error categories such as `Conflict`,
`InvalidCast` and `LimitExceeded`. Syntax errors include a byte offset, line
and column. Context cancellation propagates through query execution and storage
operations.

## Resource limits

Start with `DefaultLimits()` and pass the result to `NewSessionWithLimits`.
Defaults include a 256 MiB estimated working-memory budget, a 1 MiB string
limit, 100 recursive iterations and 1,000,000 recursive rows. Result and scan
row limits can be set independently. A zero value disables an individual
limit. Working memory covers tracked engine operators and materialized results,
with storage and Arrow allocations managed separately.

Iceberg write batches count toward the working-memory budget. Mutations stream
each candidate file once, retaining its unchanged prefix until the first change.
`MERGE` sources and mutation prefixes can spill to temporary storage as the
budget fills. `MaxSpillBytes` defaults to 1 GiB per statement. Set it to zero
for an unlimited spill budget, set `SpillDirectory` to choose the temporary
directory, or set `DisableSpill` to require in-memory processing. Spill files
are removed when the statement closes. A single row must fit in the working
memory budget. `MaxScannedRows` counts rows delivered to the engine.

`NewReadOnlySession` enables query-only operation with bounded result and scan
rows. `NewReadOnlySessionWithLimits` accepts a custom limit configuration.
Catalog credentials and access rules remain under application control.

## Expansion areas

The engine runs embedded SQL in a single process. Further compatibility work
covers additional Spark built-ins, configurable time zones and collations,
global temporary views, view schema evolution modes, table replacement,
Iceberg v4 file values, and more DDL and maintenance
options. Distributed execution is outside the current engine scope.

## References

- [Spark 4 ANSI compliance](https://spark.apache.org/docs/4.0.1/sql-ref-ansi-compliance.html)
- [Spark 4 SQL functions](https://spark.apache.org/docs/4.0.1/sql-ref-functions-builtin.html)
- [Iceberg table specification](https://iceberg.apache.org/spec/)
- [Iceberg view specification](https://iceberg.apache.org/view-spec/)
- [Iceberg Spark DDL](https://iceberg.apache.org/docs/latest/spark-ddl/)
- [Iceberg Spark queries](https://iceberg.apache.org/docs/latest/spark-queries/)
- [Iceberg Spark procedures](https://iceberg.apache.org/docs/latest/spark-procedures/)
