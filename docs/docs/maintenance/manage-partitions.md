---
title: "Manage Partitions"
sidebar_position: 12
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

# Manage Partitions
Paimon provides multiple ways to manage partitions, including expire historical partitions by different strategies or 
mark a partition done to notify the downstream application that the partition has finished writing.

For how partition expiration relates to snapshot retention and file cleanup, see
[Clean Up Stored Data](./#clean-up-stored-data).

## Expiring Partitions

You can set `partition.expiration-time` when creating a partitioned table. Paimon streaming sink will periodically check
the status of partitions and delete expired partitions according to time.

How to determine whether a partition has expired: you can set `partition.expiration-strategy` when creating a partitioned table,
this strategy determines how to extract the partition time and compare it with the current time to see if survival time
has exceeded the `partition.expiration-time`. Expiration strategy supported values are:

- `values-time` : The strategy compares the time extracted from the partition value with the current time,
this strategy as the default.
- `update-time` : The strategy compares the last update time of the partition with the current time. 
What is the scenario for this strategy:
   - Your partition value is non-date formatted.
   - You only want to keep data that has been updated in the last n days/months/years.
   - Data initialization imports a large amount of historical data.

:::info

__Note:__ After the partition expires, it is logically deleted and the latest snapshot cannot query its data. But the
files in the file system are not immediately physically deleted, it depends on when the corresponding snapshot expires.
See [Expire Snapshots](./manage-snapshots#expire-snapshots).

Also, even after the data files are physically deleted by snapshot expiration, the empty partition directories are
**not** removed by default. To clean up empty directories, set
`'snapshot.clean-empty-directories' = 'true'` on the table. Please note that on object stores (e.g. OSS, S3)
this may cause performance issues, which is why the option defaults to `false`.

:::

An example for single partition field:

`values-time` strategy.
```sql
CREATE TABLE t (...) PARTITIONED BY (dt) WITH (
    'partition.expiration-time' = '7 d',
    'partition.expiration-check-interval' = '1 d',
    'partition.timestamp-formatter' = 'yyyyMMdd'   -- this is required in `values-time` strategy.
);
-- Let's say now the date is 2024-07-09，so before the date of 2024-07-02 will expire.
insert into t values('pk', '2024-07-01');

-- An example for multiple partition fields
CREATE TABLE t (...) PARTITIONED BY (other_key, dt) WITH (
    'partition.expiration-time' = '7 d',
    'partition.expiration-check-interval' = '1 d',
    'partition.timestamp-formatter' = 'yyyyMMdd',
    'partition.timestamp-pattern' = '$dt'
);
```

For `DATE` partition columns, `values-time` uses the date value in `yyyy-MM-dd` format,
not its internal epoch-day integer. Use the default timestamp formatter or a formatter
that matches this representation, such as `yyyy-MM-dd` with the pattern `$dt`.
Expiration is based on the partition value, not the partition creation time.

`update-time` strategy.
```sql
CREATE TABLE t (...) PARTITIONED BY (dt) WITH (
    'partition.expiration-time' = '7 d',
    'partition.expiration-check-interval' = '1 d',
    'partition.expiration-strategy' = 'update-time'
);

-- The last update time of the partition is now, so it will not expire.
insert into t values('pk', '2024-01-01');
-- Support non-date formatted partition.
insert into t values('pk', 'par-1'); 

```

### Flink Partition Expiration Action

For the Flink `expire_partitions` action, `--expiration_time` and
`--timestamp_formatter` are required. If `--expire_strategy` or `--timestamp_pattern`
is omitted, the action inherits the corresponding table option, including overrides
provided through `--table_conf`. Explicit action arguments take precedence over
`--table_conf`, which takes precedence over persisted table options. Explicit empty
or whitespace-only arguments are not treated as omitted.

### Retaining the Latest Partition

Set `'partition.expiration-retain-latest' = 'true'` (default: `false`) to retain the latest
partition when all partitions have expired. It remains available until a newer partition
is committed, after which the previous partition can expire normally.

```sql
CREATE TABLE t (...) PARTITIONED BY (dt) WITH (
    'partition.expiration-time' = '7 d',
    'partition.timestamp-formatter' = 'yyyyMMdd',
    'partition.expiration-retain-latest' = 'true'
);
```

This option applies to normal tables. The latest partition is determined by the parsed
partition timestamp for `values-time`, or the last file creation time for `update-time`.

More options:

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 20%">Option</th>
      <th class="text-left" style="width: 5%">Default</th>
      <th class="text-left" style="width: 10%">Type</th>
      <th class="text-left" style="width: 60%">Description</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td><h5>partition.expiration-strategy</h5></td>
            <td style="word-wrap: break-word;">values-time</td>
            <td>String</td>
            <td>
                Specifies the expiration strategy for partition expiration. 
                Possible values:
                <li>values-time: The strategy compares the time extracted from the partition value with the current time.</li>
                <li>update-time: The strategy compares the last update time of the partition with the current time.</li>
            </td>
        </tr>
        <tr>
            <td><h5>partition.expiration-check-interval</h5></td>
            <td style="word-wrap: break-word;">1 h</td>
            <td>Duration</td>
            <td>The check interval of partition expiration.</td>
        </tr>
        <tr>
            <td><h5>partition.expiration-time</h5></td>
            <td style="word-wrap: break-word;">(none)</td>
            <td>Duration</td>
            <td>The expiration interval of a partition. A partition will be expired if it's lifetime is over this value. Partition time is extracted from the partition value.</td>
        </tr>
        <tr>
            <td><h5>partition.expiration-retain-latest</h5></td>
            <td style="word-wrap: break-word;">false</td>
            <td>Boolean</td>
            <td>Retain the latest partition when all partitions are expired. Applies to one partition across the whole table with the built-in expiration strategies on normal tables.</td>
        </tr>
        <tr>
            <td><h5>partition.timestamp-formatter</h5></td>
            <td style="word-wrap: break-word;">(none)</td>
            <td>String</td>
            <td>The formatter to format timestamp from string. It can be used with 'partition.timestamp-pattern' to create a formatter using the specified value.<ul><li>Default formatter is 'yyyy-MM-dd HH:mm:ss' and 'yyyy-MM-dd'.</li><li>Supports multiple partition fields like '$year-$month-$day $hour:00:00'.</li><li>The timestamp-formatter is compatible with Java's DateTimeFormatter.</li></ul></td>
        </tr>
        <tr>
            <td><h5>partition.timestamp-pattern</h5></td>
            <td style="word-wrap: break-word;">(none)</td>
            <td>String</td>
            <td>You can specify a pattern to get a timestamp from partitions. The formatter pattern is defined by 'partition.timestamp-formatter'.<ul><li>By default, read from the first field.</li><li>If the timestamp in the partition is a single field called 'dt', you can use '$dt'.</li><li>If it is spread across multiple fields for year, month, day, and hour, you can use '$year-$month-$day $hour:00:00'.</li><li>If the timestamp is in fields dt and hour, you can use '$dt $hour:00:00'.</li></ul></td>
        </tr>
        <tr>
            <td><h5>end-input.check-partition-expire</h5></td>
            <td style="word-wrap: break-word;">false</td>
            <td>Boolean</td>
            <td>Whether check partition expire after batch mode or bounded stream job finish.</td>
        </tr>
    </tbody>
</table>

## Partition Mark Done

You can use the option `'partition.mark-done-action'` to configure the action when a partition needs to be mark done.
- `success-file`: create a `_SUCCESS` file in the partition directory.
- `done-partition`: add 'xxx.done' partition to metastore.
- `mark-event`: mark partition event to metastore.
- `http-report`: report partition mark done to remote http server.
- `custom`: use policy class to create a mark-partition policy.
These actions can be configured at the same time: 'done-partition,success-file,mark-event,custom'.

Paimon partition mark done can be triggered both by streaming write and batch write.

### Streaming Mark Done

By default, Flink uses processing time to determine when a partition has been idle for
`partition.idle-time-to-done`. To use the input watermark instead, set
`'partition.mark-done-action.mode' = 'watermark'`.

In watermark mode, `partition.mark-done-action.watermark-trigger` controls when a pending partition is ready.

- `idle-time` (default) waits for the watermark to advance by more than `partition.idle-time-to-done`
  beyond the later of the partition end and the watermark at the last update to that partition.
- `partition-end` marks a partition done when the watermark is strictly greater than the partition end.
  This trigger requires `partition.time-interval` and ignores `partition.idle-time-to-done` if set.

For both triggers, Flink adds `partition.time-interval` to the local partition start, then converts
the result to an instant using `sink.watermark-time-zone` (default `UTC`).

For example, if your watermark strategy already accounts for late events, you can skip the extra idle
period for hourly partitions such as `dt=2025-03-01 10` with these table options.

```sql
'partition.mark-done-action' = 'success-file',
'partition.mark-done-action.mode' = 'watermark',
'partition.mark-done-action.watermark-trigger' = 'partition-end',
'partition.timestamp-formatter' = 'yyyy-MM-dd HH',
'partition.time-interval' = '1 h'
```

At a watermark of 11:00:00.000 UTC, the 10:00 partition remains pending. A commit to the same table
with a watermark of 11:00:00.001 UTC can create its `_SUCCESS` file even if the new files belong to
the 11:00 partition. Late records can still be written after the marker is created.

Both watermark triggers evaluate pending partitions when a commit supplies a watermark through file
commit messages for that table. Empty checkpoints do not trigger a check, even if they create a
snapshot. In multi-table CDC jobs, a table with no new files waits for its own next qualifying commit.

### Batch Mark Done

For batch mode, you can trigger partition mark done when end input by setting `'partition.end-input-to-done'='true'`,
and all partitions written in this batch will be marked done.
