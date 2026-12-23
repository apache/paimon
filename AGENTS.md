# Apache Paimon

## Project Principles

- Do not propose or implement fixes for `FLOAT` or `DOUBLE` edge cases involving `NaN`,
  signed zero (`-0` and `+0`), or `±Infinity`.
- Distinguish ordinary append tables, primary-key tables with LSM merging, and Data Evolution
  append tables with column files aligned by row ID.
- In Data Evolution tables, versions of the same column within a file group are aligned by
  row ID. Do not add fallback logic to reconcile misaligned versions at read time.
- A vector column uses one distance metric for indexing, exact search, and reranking.
  Do not propose or implement support for mixing metrics within a vector search.
- Time travel options (`scan.snapshot-id`, `scan.tag-name`, `scan.watermark`, `scan.timestamp`,
  `scan.timestamp-millis`, and `scan.version`) are dynamic only. Reject them when writing a
  schema. Assume persisted schemas never contain these keys. Do not add compatibility checks
  for stored selectors on tables or branches.
- An in-memory `TableSchema` can carry dynamic options from a previous table copy.
  Preserve the selected snapshot when rebuilding a table or reading across branches.
  Operations that require the branch head must reject historical views.
- Assume a tag keeps pointing to the same snapshot throughout a read, including planning,
  retries and worker execution. Do not add checks, fallback paths or extra state to handle
  concurrent tag replacement or recreation. Keep explicit tag management operations supported.
- Operators must manually restart affected processes after a table rollback or a branch
  fast-forward. A commit after rollback can reuse a snapshot ID, and a fast-forward can
  replace a snapshot file at the same path. Do not propose or add extra cache invalidation,
  validation, or bypass logic solely to handle these cases.
- Keep shared code compatible with Java 8 and Scala 2.12.

## Code Navigation

- Find table options in `paimon-api` (`CoreOptions`) and validation in `paimon-core` (`SchemaValidation`).
- Start with `FileStoreTableFactory` in `paimon-core` to find the table implementation.
- Trace storage metadata and commits through `SnapshotManager`, `ManifestFile`, and `FileStoreCommitImpl`.
- See `docs/docs/concepts/` for storage concepts and specifications.

## Focused Maven Tests

- Run a Java test with `-Dtest=TestClass#methodName -DwildcardSuites=none`.
- Run a Spark ScalaTest suite with `-DwildcardSuites=fully.qualified.SuiteName -Dtest=none`.
