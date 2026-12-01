---
title: "Materialized Views"
---

<!--
Licensed to the Apache Software Foundation (ASF) under one
or more contributor license agreements.  See the NOTICE file
distributed with this work for additional information
regarding copyright ownership.  The ASF licenses this file
to you under the Apache License, Version 2.0 (the
"License"); you may not use this file except in compliance
with the License.  You may obtain a copy of the License at

  http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing,
software distributed under the License is distributed on an
"AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
KIND, either express or implied.  See the License for the
specific language governing permissions and limitations
under the License.
-->

# Materialized Views

A materialized view stores the results of a query in a Paimon table. Use it to persist
a frequently queried projection, such as values extracted from a VARIANT column.

Use Spark 4.1 with a [Paimon catalog](./catalogs) and the Paimon Spark SQL extensions.
The query can project or deduplicate columns and deterministic Spark built-in expressions from one
[Data Evolution table](../multimodal-table/data-evolution), join two Data Evolution tables
on equal keys, or aggregate one Data Evolution table with an optional `GROUP BY`. It can also
combine projections and filters from multiple Data Evolution tables with set operations
and expand rows with built-in generators. Each form supports an optional `WHERE` clause.
Use the current branch head of each source. Unqualified source names resolve in the view's
database. Qualify a source name when it is in another database or catalog.

## Create a materialized view

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] view_name
  [PARTITIONED BY (column_name [, ...])]
  AS query;
```

The statement creates a Data Evolution backing table with `type=materialized-table` and deletion
vectors, then populates it synchronously. The backing table is unpartitioned by default.
Columns in `PARTITIONED BY` must appear in the query output. Source and target partitioning are
independent.
The backing table inherits the catalog's file format. It supports Parquet, ROW, ORC,
and Avro. Paimon uses Parquet by default.
In Spark, the view exposes the columns of the `SELECT`.
Paimon stores the query in the backing table's `materialized-table.definition-query`
property. For an unpartitioned projection of one source with no `WHERE` or `DISTINCT`, the
backing files preserve source row IDs through their `firstRowId` and row count. Deletion vectors
hide positions of deleted source rows. Other query shapes and partitioned backing tables
allocate target row IDs.

```sql
CREATE TABLE paimon.default.events (
  id INT,
  payload VARIANT,
  enabled BOOLEAN
) TBLPROPERTIES (
  'row-tracking.enabled' = 'true',
  'data-evolution.enabled' = 'true',
  'deletion-vectors.enabled' = 'true'
);

INSERT INTO paimon.default.events VALUES
  (1, parse_json('{"pose":[10.5]}'), true),
  (2, parse_json('{"pose":[20.5]}'), true),
  (3, parse_json('{"pose":[30.5]}'), false);

CREATE MATERIALIZED VIEW paimon.default.pose_mv AS
SELECT id, try_variant_get(payload, '$.pose', 'array<float>') AS pose
FROM events
WHERE enabled;

SELECT * FROM paimon.default.pose_mv ORDER BY id;
```

## Refresh a materialized view

```sql
UPDATE paimon.default.events SET enabled = true WHERE id = 3;
DELETE FROM paimon.default.events WHERE id = 2;

REFRESH MATERIALIZED VIEW paimon.default.pose_mv;

SELECT * FROM paimon.default.pose_mv ORDER BY id;
```

For a single-source projection without `DISTINCT`, the refresh pins the latest source snapshot
and evaluates changes on the Spark driver. An unpartitioned view whose query omits `WHERE`
rebuilds affected target row-ID ranges. A filtered query or a partitioned view evaluates the
affected rows in the previous and current source snapshots, then applies the change in the
count of each projected result. Both paths handle
partial-column updates and deletion-vector changes. Paimon commits the refreshed data and source
progress in the same target snapshot. An unchanged source keeps the current target snapshot.
Paimon can rebuild the view when the source read schema changes, the required source history
is unavailable, or filtered changes exceed the in-memory budget.

Run refreshes for a given view one at a time and use the same SQL session settings, such as
the session time zone, for creation and refresh. Use `DROP TABLE` to remove the
materialization. Recreate the view to change its query definition.

## Combine projections with UNION ALL

```sql
CREATE MATERIALIZED VIEW paimon.default.all_events AS
SELECT id, payload FROM events WHERE enabled
UNION ALL
SELECT id, payload FROM archived_events WHERE enabled;

REFRESH MATERIALIZED VIEW paimon.default.all_events;
```

Both inputs are Data Evolution tables. Paimon evaluates the affected row-ID ranges in each
source at its previous and current snapshots. Spark applies the difference in result
multiplicity across the branches, so identical copies that move between sources can retain
their existing target rows. Paimon commits every source position with the refreshed data
in one snapshot. It can rebuild if history is unavailable, the read schema changes, or a
source name resolves to a different table.

## Distinct projections

```sql
CREATE MATERIALIZED VIEW paimon.default.enabled_event_ids AS
SELECT DISTINCT id FROM events WHERE enabled;

REFRESH MATERIALIZED VIEW paimon.default.enabled_event_ids;
```

For a distinct projection over one Data Evolution table, Spark evaluates projected tuples
in the changed row-ID ranges. Paimon inserts a tuple when its first occurrence appears and
removes it when its last occurrence disappears. Spark compares NULL values as equal for this
membership check. When a few changed tuples have physical keys, file statistics can prune the
search for surviving copies. Spark filters the surviving tuples by the candidate keys before
the shuffle. The target rows for unchanged tuples keep their row IDs.

Single-source distinct projections of boolean, integer, date, decimal, and timestamp values
can refresh incrementally. Other types on this path use full Spark evaluation. Compound
distinct queries can keep candidate tuples and survivor checks in distributed Spark plans.

## Set operations and row generators

Incremental plans can combine `UNION ALL`, `UNION DISTINCT`, `INTERSECT`, and `EXCEPT`,
including `ALL` variants for intersection and difference. Refresh applies Spark's tuple
equality and preserves the number of copies specified by each set operator.
For intersection and difference, refresh reevaluates the affected tuples in both inputs.
Tuples with types outside the incremental comparison path use a full refresh.
`UNPIVOT` and built-in generators such as `explode`, `inline`, and `variant_explode` can
also participate. A lateral built-in generator can expand each affected row independently.

## Join two Data Evolution tables

Supported join types are `INNER`, `LEFT OUTER`, `RIGHT OUTER`, `FULL OUTER`,
`LEFT SEMI`, and `LEFT ANTI`. Use one `=` predicate between physical columns of the
same type. Supported key types include integral types, booleans, dates, decimals, and
strings with binary collation. The SELECT can omit the join key, and the result can
contain duplicate rows.

With Data Evolution tables named `events` and `annotations`, create and refresh a view as follows.

```sql
CREATE MATERIALIZED VIEW paimon.default.annotated_events AS
SELECT e.id, a.label
FROM events AS e LEFT OUTER JOIN annotations AS a ON e.id = a.event_id
WHERE e.enabled;

REFRESH MATERIALIZED VIEW paimon.default.annotated_events;
```

Paimon reads join keys from affected row-ID ranges in the previous and current snapshots of
both sources and evaluates the old and new join results for those keys. For outer joins
and left anti joins, Paimon reads unmatched NULL-key rows within the affected row-ID ranges
of each input that contributes unmatched rows. A source without a snapshot is treated as empty.
After a saved empty position, the source's current live rows contribute affected keys when its
first snapshot becomes available.

Eligible single-source WHERE predicates prune inputs whose columns retain their values in
the join output. Paimon also prunes files by affected keys when file comparisons match Spark
semantics. Spark evaluates the exact WHERE on the join results, including null-extended rows.
Paimon applies the change in multiplicity of each projected row.
Both source positions are committed with the refreshed data in one target snapshot.
Paimon rebuilds the view when the source history or schema requires it, or when the
affected keys or projected changes exceed the incremental budget. The budget for collecting
projected changes also respects Spark's `spark.driver.maxResultSize` setting.

## Aggregate a Data Evolution table

Use `GROUP BY` with one physical column of an integral, boolean, date, decimal, or
`STRING` type with binary collation. Supported aggregate functions are `COUNT`, `SUM`, `AVG`,
`MIN`, `MAX`, and `COUNT(DISTINCT ...)`. The query can use `WHERE`, `HAVING`, and
aggregate `FILTER` clauses. It can also omit the grouping key from the SELECT list.

```sql
CREATE MATERIALIZED VIEW paimon.default.event_counts AS
SELECT enabled, COUNT(*) AS events, COUNT(DISTINCT id) AS event_ids
FROM events
GROUP BY enabled;

REFRESH MATERIALIZED VIEW paimon.default.event_counts;
```

Paimon reads affected grouping keys from changed row-ID ranges in the previous and current
source snapshots. Spark evaluates the aggregates over the complete groups for those keys,
including all rows that share a NULL key. Eligible key and WHERE predicates prune unrelated
source files. Paimon applies the change in multiplicity of each projected row and commits it
with the source position in the same target snapshot.

Refresh can rebuild the view when the required history is unavailable, the read schema changes,
or the affected keys or projected changes exceed the incremental budget. It also rebuilds when
the previous aggregate values cannot be reproduced exactly. Examples include floating-point
`SUM` and `AVG`, and sums whose accumulator can overflow given the source size and value type.

## Scalar aggregates

A scalar aggregate operates on all qualifying rows of one Data Evolution table. Use
`COUNT`, `COUNT(DISTINCT ...)`, `SUM`, `AVG`, `MIN`, or `MAX`. A query can combine these
aggregates and use `WHERE`, `HAVING`, and aggregate `FILTER` clauses.

```sql
CREATE MATERIALIZED VIEW paimon.default.event_totals AS
SELECT COUNT(*) AS events, SUM(id) AS id_sum, AVG(id) AS average_id
FROM events
WHERE enabled;

REFRESH MATERIALIZED VIEW paimon.default.event_totals;
```

Paimon saves the counts and exact sums needed to refresh `COUNT`, integer `SUM` and
`AVG`, and decimal `SUM`. Refresh subtracts the contributions in the previous snapshot
and adds the contributions in the current snapshot for the changed row-ID ranges.

For `MIN` and `MAX` over boolean, integer, date, or decimal values, Paimon saves the current
extremum. A change that removes the current extremum triggers a search for another row with the
same value or the next qualifying value. File statistics can prune files outside the search
bounds for physical columns. When equality cannot prune files, Spark can check for surviving
copies in the same scan that looks for replacement values.

For `COUNT(DISTINCT ...)`, Spark checks whether tuples found only before or only after a change
also occur among unchanged rows. The count follows the resulting membership changes. Tuples
with a NULL argument do not contribute to the count. A small set of fixed-width physical keys
can prune unrelated files. Other candidate key sets stay in Spark's distributed execution.
Replay supports column and literal DISTINCT arguments with ordinary comparisons or boolean
tests in aggregate filters. Queries with computed DISTINCT arguments or other filtered
expressions use full evaluation to preserve Spark's evaluation order.

Paimon commits the source position and aggregate state in the same target snapshot, including
when the projected value stays the same or `HAVING` hides the result.

Paimon rebuilds the scalar result if the read schema changes, the required history is
unavailable, or the accumulator cannot reproduce Spark's result exactly. Floating-point
`SUM` and `AVG` and decimal `AVG` use full evaluation to preserve Spark's arithmetic
and rounding behavior. A query also uses full evaluation if it contains `MIN` or `MAX`
over another input type.
