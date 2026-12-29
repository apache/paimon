---
title: "Indexes and Row IDs"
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

# Indexes and Row IDs

Build or remove indexes and maintain row IDs. Read the table-specific requirements in
[Global Indexes](../../multimodal-table/global-index) and
[Data Evolution](../../multimodal-table/data-evolution) before choosing an operation.

For catalog selection and invocation syntax, see [Procedures](../procedures).

## rewrite_file_index

Rewrite the file index for the table.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `where` (`STRING`, optional): partition predicate. Omit for all partitions.

```sql
CALL sys.rewrite_file_index(table => "t");

CALL sys.rewrite_file_index(table => "t", where => "day = '2025-08-17'");
```

## create_global_index

Create global index files for a given column. The table must have `row-tracking.enabled=true`.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `index_column` (`STRING`, required): the name of the column to index.
- `index_type` (`STRING`, required): type of the index to build, e.g. 'btree', 'bitmap', or 'fm'.
- `partitions` (`STRING`, optional): partition filter to limit the partitions on which to build the index. The comma (",") represents "AND", the semicolon (";") represents "OR". Omit for all partitions.
- `options` (`STRING`, optional): additional dynamic options of the table. These override stored table properties and are overridden by explicit procedure arguments.
- `extra_fields` (`STRING`, optional) maps scalar columns to `bitmap` or `full-text` in a JSON object.
  It requires [centroid sharding](../../multimodal-table/global-index/centroid-vector#scalar-filters-in-centroid-shards)
  and one vector column in `index_column`. For both Bitmap and Full Text, each independent
  row-ID range must contain at least one non-null vector. The scalar values may all be null.

```sql
CALL sys.create_global_index(table => 'default.T', index_column => 'name', index_type => 'btree');

CALL sys.create_global_index(
  table => 'default.T',
  index_column => 'tag',
  index_type => 'bitmap',
  options => 'sorted-index.records-per-file=1000000'
);

CALL sys.create_global_index(table => 'default.T', index_column => 'content', index_type => 'fm');

CALL sys.create_global_index(
  table => 'default.T',
  index_column => 'name',
  index_type => 'btree',
  partitions => 'pt=p1;pt=p2'
);

CALL sys.create_global_index(
  table => 'default.T',
  index_column => 'content',
  index_type => 'full-text',
  options => 'full-text.tokenizer=ngram,full-text.ngram.min-gram=2,full-text.ngram.max-gram=2'
);

CALL sys.create_global_index(
  table => 'default.T',
  index_column => 'content',
  index_type => 'full-text',
  options => 'full-text.tokenizer=jieba'
);

CALL sys.create_global_index(
  table => 'default.T',
  index_column => 'content',
  index_type => 'full-text',
  options => 'full-text.tokenizer=simple,full-text.stem=true,full-text.remove-stop-words=true'
);
```

## compact_global_index

Merge small global index files for adjacent row-ID ranges in the same partition.
See [Compact Small Index Files](../../multimodal-table/global-index/manage-indexes#compact-small-index-files)
for supported index types and size limits.

**Arguments**

- `table` (`STRING`, required) identifies the target table.
- `index_column` (`STRING`, required) names the indexed column. For a composite BTree index, list the columns in key order, separated by commas.
- `index_type` (`STRING`, required) specifies the existing index type, such as `btree`, `bitmap`, or `fm`.
- `partitions` (`STRING`, optional) limits compaction to the specified partitions. Omit it for all partitions.
- `options` (`STRING`, optional) overrides table options for this call.

```sql
CALL sys.compact_global_index(
  table => 'default.T',
  index_column => 'name',
  index_type => 'btree',
  partitions => 'pt=p1'
);
```

## add_global_index_shards

Index newly arrived rows in partitions that already have a [Centroid Vector index](../../multimodal-table/global-index/centroid-vector).
Pass `table`, the vector `index_column`, and the existing `index_type`. Use optional `partitions`
and `options` with the same syntax as `create_global_index`.
At least one selected partition must already have the centroid index.

The procedure uses the existing routing model and builds vector shards and any configured scalar
index files for the uncovered rows. An adjacent batch extends the existing index's manifest range in
one commit, even if all the new vectors are null. A disconnected batch gets its own range and
router entry. With Bitmap or Full Text fields, the procedure rejects a new range containing
only null vectors. The procedure returns `true` when all rows in the selected indexed
partitions are already covered.

```sql
CALL sys.add_global_index_shards(
  table => 'db.model_embeddings',
  index_column => 'embedding',
  index_type => 'ivf-pq',
  partitions => 'dt="2026-11-17"'
);
```

## add_global_index_fields

Append scalar fields to existing [Centroid Vector indexes](../../multimodal-table/global-index/centroid-vector)
on a Data Evolution table. The procedure recovers vector positions from an existing Bitmap.
For ranges with only Full Text fields, it reads the vector column and uses the existing vector
router. It writes one index file per new field in each batch with vectors and reuses the
existing scalar index, router, and vector shard files.
Adding a Bitmap or Full Text field requires at least one non-null vector in every affected range
because each [scalar index file](../../multimodal-table/global-index/centroid-vector#scalar-index-files)
records its own index type.
The procedure returns `true` on success, including when all requested fields already have compatible indexes.
Rebuild the centroid index to change an existing field's data type or index type.

Pass the table identifier in `table`, the vector column in `index_column`, and the
existing vector index type in `index_type`. Set `extra_fields` to a JSON object
mapping existing scalar column names to `bitmap` or `full-text`. Use the optional `partitions`
argument to select partitions with the same syntax as `create_global_index`.
At least one selected range must have a centroid index with scalar fields.

For example, add Full Text on `content` to a centroid index that already has a Bitmap on `tenant_id`.

```sql
CALL sys.add_global_index_fields(
  table => 'db.model_embeddings',
  index_column => 'embedding',
  index_type => 'ivf-pq',
  extra_fields => '{"content":"full-text"}',
  partitions => 'dt="2026-11-17"'
);
```

## drop_global_index_fields

Remove scalar fields from existing [Centroid Vector indexes](../../multimodal-table/global-index/centroid-vector)
on a Data Evolution table. Each affected row-ID range must retain at least one scalar index field.
Rebuild the centroid index if the current table schema no longer contains a retained field.
The procedure commits the changes together and reuses the router, vector shard, and retained scalar index files.

Use the same arguments as `add_global_index_fields`. At least one selected range must have a
centroid index with scalar fields. The procedure returns `true` on success, including when the
requested fields are already absent from all selected ranges.

Queries that relied on a removed scalar index may fall back to filtering ANN candidates. This can reduce
recall and return fewer than `top_k` rows even when enough rows in the table match the filter.

```sql
CALL sys.drop_global_index_fields(
  table => 'db.model_embeddings',
  index_column => 'embedding',
  index_type => 'ivf-pq',
  extra_fields => '{"content":"full-text"}',
  partitions => 'dt="2026-11-17"'
);
```

## drop_global_index

Drop global index files for a given column.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `index_column` (`STRING`, required): the name of the indexed column.
- `index_type` (`STRING`, required): type of the index to drop, e.g. 'btree'.
- `partitions` (`STRING`, optional): partition filter to limit the partitions from which to drop the index. The comma (",") represents "AND", the semicolon (";") represents "OR". Omit for all partitions.
- `dry_run` (`BOOLEAN`, optional): when true, return the number of index files that would be dropped without committing any change. Default is false.

```sql
CALL sys.drop_global_index(
  table => 'default.T',
  index_column => 'name',
  index_type => 'btree',
  partitions => 'pt=p1'
);

-- Preview what would be dropped without deleting
CALL sys.drop_global_index(
  table => 'default.T',
  index_column => 'name',
  index_type => 'btree',
  dry_run => true
);
```

## reassign_row_id

Reassign row IDs for a data evolution table when partition row-id ranges overlap. The table must
have `row-tracking.enabled=true` and `data-evolution.enabled=true`.

**Arguments**

- `table` (`STRING`, required): the target table identifier.
- `partitions` (`STRING`, optional): partition filter to limit the partitions to reassign. The comma (",") represents "AND", the semicolon (";") represents "OR". Omit for all partitions.

```sql
CALL sys.reassign_row_id(table => 'default.T');

CALL sys.reassign_row_id(table => 'default.T', partitions => 'dt=2026-05-19');
```
