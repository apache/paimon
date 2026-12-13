---
title: "Runtime Configuration"
sidebar_position: 1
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

# Runtime Configuration

Use SQL hints for options that apply to one statement, session settings for a job or session,
and `ALTER TABLE ... SET` for persisted table options. See
[FlinkConnectorOptions](../maintenance/configurations#flinkconnectoroptions) for the full option reference.

## Checkpointing

Streaming writes need checkpointing to commit data. Configure it before submitting the write job:

```sql
SET 'execution.runtime-mode' = 'streaming';
SET 'execution.checkpointing.interval' = '10 s';
```

A query reads committed snapshots. If newly written records are not visible, check that the
writer has completed a checkpoint. Changing a SQL client setting affects subsequently submitted
jobs; it does not reconfigure an already running job.

## Use Flink Managed Memory

By default, each sink task manages its own heap memory for writer buffers. Enable managed
memory to let Flink allocate a share of the slot's managed memory to the Paimon writer.

| Option | Default | Meaning |
| --- | --- | --- |
| `sink.use-managed-memory-allocator` | `false` | Use Flink managed memory for the writer's merge tree buffers. For append-only tables, rows use it only when `write-buffer-for-append` is also `true`; otherwise it is declared but unused. |
| `sink.managed.writer-buffer-memory` | `256 MiB` | Weight used by Flink to allocate managed memory to the writer. The actual allocation depends on the slot's managed memory and the operators sharing it. |

The writer-buffer setting is a **weight**, not a fixed allocation of that many bytes.

```sql
INSERT INTO paimon_table /*+ OPTIONS(
    'sink.use-managed-memory-allocator' = 'true',
    'sink.managed.writer-buffer-memory' = '256 mb'
) */
SELECT * FROM source_table;
```

### Managed Memory for an Explicit Writer Resource Group

When setting `sink.writer-memory` to configure the writer slot sharing group's task heap,
use `sink.writer-managed-memory` to also request managed memory for that group. This optional
budget must be positive and requires `sink.writer-memory`; `sink.writer-cpu` retains its default
of one core unless explicitly configured.
See Flink's [fine-grained resource management](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/finegrained_resource/)
for the deployment requirements and limitations of explicit slot sharing group resources.

```sql
INSERT INTO paimon_table /*+ OPTIONS(
    'sink.writer-memory' = '512 mb',
    'sink.writer-managed-memory' = '1 gb',
    'sink.use-managed-memory-allocator' = 'true',
    'sink.managed.writer-buffer-memory' = '256 mb'
) */
SELECT * FROM source_table;
```

The managed budget is a resource request for each shared slot of the writer group, not a total
across all writer subtasks or a guaranteed allocation to the writer alone. Actual allocation
depends on Flink's resource management mode, available resources, and managed memory consumers.
The writer-buffer setting remains a weight: `256 mb` in this example does not cap the writer's
buffer at 256 MiB. Flink determines each writer subtask's share of the slot's managed memory.

Setting the budget does not enable the managed allocator. With the allocator disabled, writer
buffers still use heap memory. The existing downstream slot sharing and explicit committer
resource settings are unchanged. Leaving the new option unset preserves existing resource
configuration, including default-slot managed allocation.

### Task Off-Heap Memory for an Explicit Writer Resource Group

Use `sink.writer-offheap-memory` to request task off-heap memory for the writer slot sharing
group. This optional budget must be positive and requires `sink.writer-memory`; `sink.writer-cpu`
retains its default of one core unless explicitly configured. Memory units such as `kb`, `mb`,
and `gb` are supported, and values retain their byte precision.

```sql
INSERT INTO paimon_table /*+ OPTIONS(
    'sink.writer-memory' = '512 mb',
    'sink.writer-offheap-memory' = '128 mb',
    'sink.writer-managed-memory' = '64 mb'
) */
SELECT * FROM source_table;
```

Task off-heap memory and managed memory are separate resource budgets. The off-heap budget is
a request for each shared slot of the writer group, not a total across writer subtasks or a
guaranteed allocation to the writer alone. It does not switch writer buffers to off-heap memory
or enable the managed allocator. Allocation follows Flink's
[fine-grained resource management](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/finegrained_resource/)
requirements and available resources.

This option applies to ordinary sink writers and combined CDC multi-table writers. Existing
downstream slot sharing is preserved; a committer with its own explicit resource group does not
receive the writer's off-heap budget. Leaving the option unset preserves existing resource
configuration.

## Memory for an Explicit Committer Resource Group

Use `sink.committer-memory` to configure the committer slot sharing group's task heap, and
`sink.committer-cpu` to configure its CPU cores (one core by default). Add
`sink.committer-offheap-memory` and `sink.committer-managed-memory` to request task off-heap
and managed memory independently or together. Both optional budgets must be positive and
require `sink.committer-memory`. Units such as `kb`, `mb`, and `gb` retain their byte precision.

```sql
INSERT INTO paimon_table /*+ OPTIONS(
    'sink.committer-cpu' = '0.25',
    'sink.committer-memory' = '256 mb',
    'sink.committer-offheap-memory' = '64 mb',
    'sink.committer-managed-memory' = '128 mb'
) */
SELECT * FROM source_table;
```

These settings apply to ordinary global committers and combined CDC multi-table committers,
including database synchronization table options. An explicit committer resource group uses
its own budgets independently of the writer group. Leaving the new options unset preserves
existing resource configuration and downstream slot sharing.

Each budget is a resource request for a shared slot of the committer group, not a total across
committer subtasks or a guaranteed allocation to one operator. Allocation follows Flink's
[fine-grained resource management](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/finegrained_resource/)
requirements and available resources. Declaring a managed budget does not introduce an allocator
or managed memory consumer, or change the writer's allocator and allocation weight.

When `sink.coordinator-commit.enabled` is enabled, commits run in the writer's
`OperatorCoordinator` on the JobManager. That path has no global committer operator, so these
slot sharing group settings do not configure its resources.

## Setting dynamic options

Dynamic options tune a query or a subsequently submitted job without changing the options
stored in the catalog.

| Scope | Syntax | Effect |
| --- | --- | --- |
| One statement | `/*+ OPTIONS('key' = 'value') */` on the table | Applies to that table reference. |
| Session, all tables | `SET 'key' = 'value'` | Supplies a global dynamic option. |
| Session, selected tables | `SET 'paimon.catalog.database.table.key' = 'value'` | Overrides the corresponding global dynamic option for matching tables. |

In a table-scoped key, the catalog, database, or table component can be `*`. Avoid setting
conflicting values in overlapping table patterns. Reset session options after using them so
they do not affect later queries.

```sql
-- Global default for queries in this session.
SET 'scan.timestamp-millis' = '1697018249001';

-- Override it for one table.
SET 'paimon.mycatalog.default.T.scan.timestamp-millis' = '1697018249000';
SELECT * FROM mycatalog.default.T;

RESET 'paimon.mycatalog.default.T.scan.timestamp-millis';
RESET 'scan.timestamp-millis';

-- Match default.T in any catalog.
SET 'paimon.*.default.T.scan.timestamp-millis' = '1697018249000';
SELECT * FROM mycatalog.default.T;
RESET 'paimon.*.default.T.scan.timestamp-millis';
```

For symptom-based checks, start with [Troubleshooting](./troubleshooting).

### Hadoop read and write options

For a Paimon file store table backed by Hadoop FileIO, prefix a Hadoop key with
`hadoop.` to configure the Flink SQL source or sink. Paimon removes
the first `hadoop.` and preserves the case of the remaining key. For example,
`hadoop.dfs.replication` sets `dfs.replication` on HDFS.

Use an `OPTIONS` hint on each table reference to tune the source and sink independently.
In this example, the source uses a 60-second socket timeout. The sink uses a 120-second
timeout, including for reads that it performs during compaction.

```sql
SET 'table.dynamic-table-options.enabled' = 'true';

INSERT INTO orders /*+ OPTIONS(
    'hadoop.dfs.replication' = '2',
    'hadoop.dfs.client.block.write.retries' = '9',
    'hadoop.dfs.client.socket-timeout' = '120000'
) */
SELECT * FROM incoming_orders /*+ OPTIONS(
    'hadoop.dfs.client.socket-timeout' = '60000',
    'hadoop.dfs.client.max.block.acquire.failures' = '6'
) */;
```

To set a persistent default, use the same keys in the table's `WITH` clause.
For subsequent queries on one table in the current session, use a table-scoped setting.

```sql
SET 'paimon.mycatalog.default.orders.hadoop.dfs.replication' = '2';
INSERT INTO mycatalog.default.orders SELECT * FROM incoming_orders;
RESET 'paimon.mycatalog.default.orders.hadoop.dfs.replication';
```

For the same key, table-scoped session settings take precedence over global session
settings, followed by the table hint, table properties and the underlying
Hadoop configuration. Changes apply when planning a new job. They leave running
jobs and the replication of existing files unchanged.

The Hadoop client determines which keys it supports. With overrides, each Hadoop
FileIO instance reuses its own client for the same file system scheme and authority.
This isolates the settings from the shared Hadoop client. Keep credentials and security settings in the cluster configuration.
Paimon rejects sensitive keys, keys starting with `hadoop.security.` and keys
ending in `.impl` or `.class` after removing the prefix.

## Related Tuning

| Concern | Guide |
| --- | --- |
| Source parallelism and split planning | [SQL Query](./sql-query#read-parallelism) |
| Writer buffers, parallelism, and compaction | [Write Performance](../maintenance/write-performance) |
| Missing lookup matches or a large dimension table | [Lookup Joins](./sql-lookup) |
| Progress retention and restarting readers | [Consumer ID](./consumer-id) |
| Upgrading or restoring a writer | [Savepoint](./savepoint) |
