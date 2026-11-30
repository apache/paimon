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

A materialized view stores the results of a query in a Paimon table. Use it to keep a
frequently queried projection available in ROW files, such as values extracted from a
VARIANT column.

Use Spark 4.1 with a [Paimon catalog](./catalogs) and the Paimon Spark SQL extensions.
The query can select columns and deterministic Spark built-in expressions from one
[Data Evolution table](../multimodal-table/data-evolution), with an optional `WHERE` clause.
Use the source's current branch head. Unqualified source names resolve in the view's
database. Qualify the source name when it is in another database or catalog.

## Create a materialized view

```sql
CREATE MATERIALIZED VIEW [IF NOT EXISTS] view_name AS query;
```

The statement creates an unpartitioned ROW Data Evolution backing table with
`type=materialized-table` and deletion vectors, then populates it synchronously.
In Spark, the view exposes the columns of the `SELECT`.
Paimon stores the query in the backing table's `materialized-table.definition-query`
property. Without a `WHERE` clause, backing files preserve source row IDs through their
`firstRowId` and row count. Deletion vectors hide positions of deleted source rows.
With a `WHERE` clause, the backing table stores only rows that satisfy the filter and allocates
its own row IDs.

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

The refresh pins the latest source snapshot and evaluates changes on the Spark driver.
For queries without `WHERE`, it rebuilds affected target row-ID ranges. For filtered queries,
it evaluates the affected rows in the previous and current source snapshots, then applies
the change in the count of each projected result. Both paths handle partial-column updates
and deletion-vector changes. Paimon commits the refreshed data and source progress in the
same target snapshot. An unchanged source keeps the current target snapshot.
Paimon can rebuild the view when the source read schema changes, the required source history
is unavailable, or filtered changes exceed the in-memory budget.

Run refreshes for a given view one at a time and use the same SQL session settings, such as
the session time zone, for creation and refresh. Use `DROP TABLE` to remove the
materialization.
