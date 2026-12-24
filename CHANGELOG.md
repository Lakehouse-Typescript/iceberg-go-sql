# Changelog

## Unreleased

- Filter Iceberg writes by exact string comparisons and lists.
- Add read-only sessions with bounded query defaults.
- Add Spark array set functions and explicit time-zone conversions.
- Support partition-field clustering for manifest rewrites.
- Add parser fuzz checks and a manual Spark interoperability workflow.
- Propagate iterator close errors before returning materialized results or
  committing writes.
- Preserve unrelated Iceberg files for supported filtered updates and deletes.
- Copy nested schema metadata and defaults at API boundaries.
- Reduce allocations in nested-loop joins.
- Add query benchmarks, CI checks and a release guide.
