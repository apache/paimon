---
title: "Merge Engine"
sidebar_position: 4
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

<a id="overview"></a>

# Merge Engines

A merge engine defines how records with the same primary key form one logical row. Set the
`merge-engine` table option when creating a table. The choice affects the meaning of updates,
null values, and retractions; it is separate from the [storage mode](../table-mode).

## Choose a Merge Engine

| Engine | Result for the same key | Typical input | Details |
| --- | --- | --- | --- |
| `deduplicate` (default) | Keep the latest row; a latest retract removes it | Complete replacement rows, such as CDC updates | [Deduplicate](#deduplicate) |
| `partial-update` | Update non-null fields; sequence groups can also explicitly set nulls | Updates to different columns of an entity | [Partial Update](./partial-update) |
| `sparse-update` | Replace supplied columns, including explicit nulls | Upserts with a column list | [Sparse Update](#sparse-update) |
| `aggregation` | Aggregate each value field using its configured function | Contributions such as sums or maxima | [Aggregation](./aggregation) |
| `first-row` | Keep the first row and ignore later rows for the key | Deduplicating events or logs | [First Row](./first-row) |

"Latest" follows Paimon's record ordering. Configure a
[sequence field](../sequence-rowkind#sequence-field) if arrival order does not represent the
business order. Partial updates from independent streams can use per-column
[sequence groups](./partial-update#sequence-group).

:::info Flink SQL input ordering

Set `table.exec.sink.upsert-materialize` to `NONE` in the Flink SQL TableConfig for these merge
pipelines. The sink materializer can reorder records before Paimon receives them. Use sequence
fields to express the required update order explicitly.

:::

## Deduplicate

`deduplicate` keeps the latest complete row. A null value in that row replaces an earlier non-null
value; use `partial-update` if null should mean "leave this field unchanged".

For example, two inputs `(1, 'open', 12.00)` and `(1, 'closed', 15.00)`, where the first column is
the key, produce `(1, 'closed', 15.00)`.

```sql
CREATE TABLE orders (
    order_id BIGINT,
    status STRING,
    amount DECIMAL(12, 2),
    PRIMARY KEY (order_id) NOT ENFORCED
) WITH (
    'merge-engine' = 'deduplicate'
);
```

If the latest record is `DELETE` or `UPDATE_BEFORE`, the logical row is removed. Set
`ignore-delete = true` only when the pipeline should discard these retract records.

## Sparse Update

Set `merge-engine = sparse-update` when creating a primary-key table to upsert selected
top-level columns. An omitted column keeps its stored value for an existing key. For a new key,
an omitted column receives its default or `NULL` if it is nullable and has no default. An explicit
`NULL` writes a null value to a nullable column, including columns with defaults.

Flink SQL 1.18 and later and Spark SQL 3.4 and later can supply the columns with an
`INSERT INTO` target column list. Spark also accepts by-name batch DataFrame appends.
Java batch and streaming writers provide the column list through `withWriteType`.
Include primary-key and routing columns in the write.
An upsert must provide any non-nullable column without a default. Flink validates its non-nullable
columns before Paimon receives the row, so supply those columns explicitly in Flink SQL.
Paimon's Flink CDC actions and point queries through Query Service reject sparse-update tables.
Spark V1 reserves `_bucket_` and `_row_kind_` for its internal write columns.

For a table `profiles(id, city, score)` with primary key `id` and default score `0`, the
following writes produce `(1, NULL, 25)` and `(2, 'Paris', 0)`.

```sql
INSERT INTO profiles (id, city, score) VALUES (1, 'London', 25);
INSERT INTO profiles (id, city) VALUES (1, CAST(NULL AS STRING)), (2, 'Paris');
```

The engine uses Paimon's internal record ordering. Updates to the same field with equal sequences
follow the merge order. The engine supports upserts through the write paths above. Record-level
expiration, sequence configuration, and row retractions are unsupported.
Incremental reads of change records require complete changelog files produced by
`changelog-producer = lookup` or `full-compaction`. Snapshot diff reads are unsupported.
Choose the lookup compaction mode before writing data to the table.

## Streaming Results

The merge engine defines stored table state; the
[changelog producer](../changelog-producer) defines what streaming readers receive. For example,
`input` forwards the original input records, which may be partial updates rather than complete
merged rows. Check the streaming requirements on each engine's page before building a downstream
aggregation or sink.
