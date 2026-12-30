---
title: "Consumers and Query Service"
sidebar_position: 6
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

# Consumers and Query Service

Manage stored consumer progress and start a lookup query service.

See [Procedures](../procedures) for Flink version requirements, argument conventions, and catalog selection.

## reset_consumer

To reset or delete consumer. Arguments:

- `table`: the target table identifier. Cannot be empty.

- `consumer_id`: consumer to be reset or deleted.

- `next_snapshot_id` (Long): the new next snapshot id of the consumer.

**Syntax**

```sql
-- Use named argument
CALL [catalog.]sys.reset_consumer(
    `table` => 'identifier',
    consumer_id => 'consumerId',
    next_snapshot_id => nextSnapshotId
);

-- Use indexed argument
-- reset the new next snapshot id in the consumer
CALL [catalog.]sys.reset_consumer('identifier', 'consumerId', nextSnapshotId);

-- delete consumer
CALL [catalog.]sys.reset_consumer('identifier', 'consumerId');
```

**Example**

```sql
CALL sys.reset_consumer(
    `table` => 'default.T',
    consumer_id => 'myid',
    next_snapshot_id => cast(10 as bigint)
);
```

## clear_consumers

Delete stored progress for the consumer IDs selected by two regular expressions.
Stop the affected readers first. Deleting a consumer removes its protection against
[snapshot expiration](../consumer-id#clear-consumers).

- `table` identifies the target table.
- `including_consumers` matches the entire consumer ID. An omitted, empty or
  whitespace-only pattern includes every ID.
- `excluding_consumers` keeps matching IDs even when the inclusion pattern matches.
  An omitted, empty or whitespace-only pattern excludes nothing.

**Syntax**

```sql
-- Use named argument
CALL [catalog.]sys.clear_consumers(
    `table` => 'identifier',
    including_consumers => 'includingConsumers',
    excluding_consumers => 'excludingConsumers'
);

-- Use indexed argument
-- clear all consumers in the table
CALL [catalog.]sys.clear_consumers('identifier');

-- clear some consumers in the table (accept regular expression)
CALL [catalog.]sys.clear_consumers('identifier', 'includingConsumers');

-- exclude some consumers (accept regular expression)
CALL [catalog.]sys.clear_consumers('identifier', 'includingConsumers', 'excludingConsumers');
```

**Example**

Inspect the stored positions before clearing any progress. Suppose the table has
three consumers named `test_a`, `test_keep` and `prod`. The following filter removes
only `test_a`. The exclusion protects `test_keep` and `prod` does not match the
inclusion pattern.

```sql
SELECT consumer_id, next_snapshot_id FROM `default`.`T$consumers`;

-- Flink 1.19 and later
CALL sys.clear_consumers(
    `table` => 'default.T',
    including_consumers => 'test_.*',
    excluding_consumers => 'test_keep'
);

-- Equivalent positional call for Flink 1.18
CALL sys.clear_consumers('default.T', 'test_.*', 'test_keep');
```

Run the query again to verify which IDs remain. To change the next snapshot for
one consumer, use [`reset_consumer`](#reset_consumer) with `next_snapshot_id`.

## query_service

Start a query service for a table. Arguments:

- `table`: the target table identifier.

- `parallelism`: the query service parallelism.

**Syntax**

```sql
CALL [catalog.]sys.query_service(`table` => 'identifier', parallelism => parallelism);
```

**Example**

```sql
CALL sys.query_service(`table` => 'default.T', parallelism => 4);
```
