---
title: "Metrics"
sidebar_position: 9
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

# Paimon Metrics

Paimon has built a metrics system to measure the behaviours of reading and writing, like how many manifest files it scanned in the last planning, how long it took in the last commit operation, how many files it deleted in the last compact operation.

In Paimon's metrics system, metrics are updated and reported at table granularity.

Table metrics include the `database` and `table` labels. The database name comes from the
table's catalog identifier, or from its location for tables opened directly by path. If
the database cannot be determined, `database` is `unknown`. Tables with the same name in
different databases have separate metrics.

There are three types of metrics provided in the Paimon metric system, `Gauge`, `Counter`, `Histogram`.
- `Gauge`: Provides a value of any type at a point in time.
- `Counter`: Used to count values by incrementing and decrementing.
- `Histogram`: Measure the statistical distribution of a set of values including the min, max, mean, standard deviation and percentile.

Paimon has supported built-in metrics to measure operations of **commits**, **scans**, **writes**, **compactions** and **lookups**, which can be bridged to any computing engine that supports, like Flink, Spark etc.

## Bridging To Flink

Paimon has implemented bridging metrics to Flink's metrics system, which can be reported by Flink, and the lifecycle of metric groups are managed by Flink.

Please join the `<scope>.<infix>.<metric_name>` to get the complete metric identifier when using Flink to access Paimon, `metric_name` can be got from [Metric List](./metrics#metrics-list).

For example, the identifier of metric `lastPartitionsWritten` for table `my_database.word_count` in Flink job named `insert_word_count` is:

`localhost.taskmanager.localhost:60340-775a20.insert_word_count.Global Committer : word_count.0.paimon.database.my_database.table.word_count.commit.lastPartitionsWritten`.

From Flink Web-UI, go to the committer operator's metrics, it's shown as:

`0.Global_Committer___word_count.paimon.database.my_database.table.word_count.commit.lastPartitionsWritten`.

With Flink's Prometheus reporter, the database and table names are exported as labels.
For example, a TaskManager commit metric is named
`flink_taskmanager_job_task_operator_paimon_database_table_commit_lastCommitDuration`
with labels including `database="my_database"` and `table="word_count"`.

:::info

1. Please refer to [System Scope](https://nightlies.apache.org/flink/flink-docs-master/docs/ops/metrics/#system-scope) to understand Flink `scope`
2. Scan metrics in the JobManager source enumerator and sink coordinator scopes require Flink >= 1.18.

:::

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 130pt"></th>
      <th class="text-left" style="width: 280pt">Scope</th>
      <th class="text-left" style="width: 250pt">Infix</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>Scan Metrics (Enumerator)</td>
            <td>&lt;host&gt;.jobmanager.&lt;job_name&gt;</td>
            <td>&lt;source_operator_name&gt;.coordinator.enumerator.paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.scan</td>
        </tr>
        <tr>
            <td>Scan Metrics (Monitor)</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;monitor_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.scan</td>
        </tr>
        <tr>
            <td>Scan Metrics (Sink Writer)</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;writer_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.restoreScan</td>
        </tr>
        <tr>
            <td>Scan Metrics (Sink Coordinator, Flink >= 1.18)</td>
            <td>&lt;host&gt;.jobmanager.&lt;job_name&gt;</td>
            <td>&lt;writer_operator_name&gt;.coordinator.paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.restoreScan</td>
        </tr>
        <tr>
            <td>Lookup Metrics</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;lookup_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.lookup</td>
        </tr>
        <tr>
            <td>Commit Metrics</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;committer_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.commit</td>
        </tr>
        <tr>
            <td>Write Metrics</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;writer_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.partition.&lt;partition_string&gt;.bucket.&lt;bucket_index&gt;.writer</td>
        </tr>
        <tr>
            <td>Write Buffer Metrics</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;writer_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.writerBuffer</td>
        </tr>
        <tr>
            <td>Blob Fetch Metrics</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;writer_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.blobFetch</td>
        </tr>
        <tr>
            <td>Compaction Metrics</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;writer_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>paimon.database.&lt;database_name&gt;.table.&lt;table_name&gt;.partition.&lt;partition_string&gt;.bucket.&lt;bucket_index&gt;.compaction</td>
        </tr>
        <tr>
            <td>Flink Source Metrics</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;source_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>-</td>
        </tr>
        <tr>
            <td>Flink Sink Metrics</td>
            <td>&lt;host&gt;.taskmanager.&lt;tm_id&gt;.&lt;job_name&gt;.&lt;committer_operator_name&gt;.&lt;subtask_index&gt;</td>
            <td>-</td>
        </tr>
    </tbody>
</table>

When dedicated split generation uses a `Monitor` operator, scan metrics are reported by that operator on
the TaskManager. This includes streaming queries with `consumer-id` and `consumer.mode = 'exactly-once'`
when `source.checkpoint-align.enabled` is disabled. The `last*` gauges describe the last completed scan
and start at zero after a restart, until the next scan completes.

Sink scan metrics use the `restoreScan` group to measure manifest scans used to initialize or recover
writers. Query scan metrics use the separate `scan` group and remain active when a writer sharing
the same metric registry is closed or replaced. With
`sink.writer-coordinator.enabled = false`, scans are reported by each writer subtask on the TaskManager.
With writer coordination enabled, writer subtasks initially delegate recovery to the coordinator, so use
the JobManager sink coordinator metrics for those scans on Flink >= 1.18. On Flink 1.16 and 1.17,
coordinated restore scans do not report scan metrics because the coordinator metrics API is unavailable.
The coordinator reports both manifest prefetch scans and scans for individual partition/bucket requests
in the same metric group, including prefetch during startup and metadata refresh.

If a live configuration refresh replaces the sink writer, the replacement uses local restore even when
writer coordination is enabled. For example, this happens when `sink.writer-refresh-detectors` includes
`external-paths` and `data-file.external-paths` changes. Subsequent restore scans for newly initialized
partitions or buckets are reported by the TaskManager sink writer metrics. Monitor both sink writer and
sink coordinator scopes when using live writer configuration refresh.

For sink scans, `lastScanDuration` and `scanDuration` measure metadata planning in milliseconds:
reading manifest lists and manifests, filtering entries, and merging file metadata. They exclude
index restoration, coordinator RPC waits, and data writes. Measurements update when a scan completes;
the `last*` gauges describe the latest scan, and `scanDuration` records the durations of recent scans.
When initialization skips data file metadata scanning, no scan duration sample is recorded.

### Upgrade Existing Metrics Consumers

Full Flink metric identifiers gain `.database.<database_name>` after `.paimon`.
Logical scopes change from `...paimon.table.<group>` to `...paimon.database.table.<group>`.

#### Update Flink Reporter Filters

Flink's [reporter filters](https://nightlies.apache.org/flink/flink-docs-release-1.20/docs/deployment/metric_reporters/)
match logical scope separately from metric name and type. In
`metrics.reporter.<name>.filter.includes` and `metrics.reporter.<name>.filter.excludes`,
replace `*.paimon.table.*` with `*.paimon.database.table.*`. Old includes can drop
metrics; old excludes can start allowing them. Accept both scopes during rollout:

```yaml
metrics.reporter.my_reporter.filter.includes: '*.paimon.table.*:*:*;*.paimon.database.table.*:*:*'
```

Use the configured reporter name and retain existing name/type restrictions and other
filter entries. Remove the old scope after all jobs are upgraded.

#### Preserve Prometheus Label Values

Flink 1.20.1's default Prometheus and PrometheusPushGateway label filtering maps
`test-db` and `test_db` to `test_db`. Same-named tables sharing an operator can overwrite
each other's metrics; closing one metric group can remove the other's series.
Before relabeling, set this for each affected reporter and restart the affected
JobManagers and TaskManagers:

```yaml
metrics.reporter.my_reporter.filterLabelValueCharacters: false
```

This preserves all reporter label values, including job, operator, and table labels.
Review queries expecting sanitized values and check the
[Prometheus label requirements](https://prometheus.io/docs/concepts/data_model/#metric-names-and-labels).

#### Preserve Prometheus Metric Names During an Upgrade

Prometheus metric names change from
`flink_..._paimon_table_...` to `flink_..._paimon_database_table_...`.
To preserve old names, add this
[metric relabeling](https://prometheus.io/docs/prometheus/latest/configuration/configuration/#metric_relabel_configs)
rule to existing `scrape_configs` jobs scraping Flink JobManagers, TaskManagers, or
the Pushgateway receiving Flink metrics:

```yaml
metric_relabel_configs:
  - source_labels: [__name__]
    regex: '(flink_.+_paimon)_database_table_(.+)'
    target_label: __name__
    replacement: '${1}_table_${2}'
    action: replace
```

Place it before rules filtering on old names; adapt the regex for customized scopes.
It retains `database` and supports old and upgraded jobs. Relabeling cannot recover
metrics dropped or merged inside Flink.

1. Apply the Flink reporter settings above, validate Prometheus configuration with
   `promtool check config prometheus.yml`, and [reload Prometheus](https://prometheus.io/docs/prometheus/latest/configuration/configuration/).
2. Upgrade connectors; verify expected metric names, distinct database labels, and
   successful scrapes.
3. Keep the rule until dashboards, recording rules, and alerts use the new names.

The added `database` label and changed label values create
[new time series](https://prometheus.io/docs/concepts/data_model/#metric-names-and-labels).
Review label-sensitive joins and rules: `rate()` needs fresh samples and alert `for`
timers may restart. Retain `database` to distinguish same-named tables.

#### Update Other Flink Reporters

InfluxDB measurement names, JMX domains, and OpenTelemetry metric names gain a
`database` scope component, with database values in tags, properties, or attributes.
Graphite paths and Slf4j identifiers gain `.database.<database_name>` after `.paimon`.
Update backend queries and exporter mappings; Prometheus relabeling only affects
Prometheus ingestion.

## Bridging To Spark

Spark publishes Paimon's table metrics through the `paimon` metrics source and JMX domain.
Metric names include both the database and table:

`<group>.database.<database_name>.table.<table_name>.<metric_name>`

For example, the commit metric `lastPartitionsWritten` for `my_database.word_count` is
`commit.database.my_database.table.word_count.lastPartitionsWritten`.

The database segment also changes existing JMX metric names. Update JMX consumers
or exporter mappings before upgrading Spark jobs; the Flink relabeling rule above
only matches Flink metric names.

## Choose Metrics for a Task

Use these groups to identify the operation to investigate. For tuning options, follow the related guide.

| Task | Metrics to inspect | Related guide |
| --- | --- | --- |
| Investigate slow commits | [Commit duration and attempts](#commit-metrics) | [Commit Memory](./write-performance#commit-memory) |
| Investigate writer memory pressure | [Write buffer usage](#write-buffer-metrics) | [Write Memory](./write-performance#write-memory) |
| Check whether compaction is keeping up | [Level 0 file counts and compaction activity](#compaction-metrics) | [Compaction](../primary-key-table/compaction) and [Dedicated Compaction](./dedicated-compaction) |
| Track Flink source latency or sink throughput | [Flink Connector Standard Metrics](#flink-connector-standard-metrics) | [Write Performance](./write-performance) |

## Metrics List

Below is lists of Paimon built-in metrics. They are summarized into types of scan metrics, commit metrics, write metrics, write buffer metrics, blob fetch metrics, compaction metrics and lookup metrics.

### Scan Metrics

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 225pt">Metrics Name</th>
      <th class="text-left" style="width: 70pt">Type</th>
      <th class="text-left" style="width: 300pt">Description</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>lastScanDuration</td>
            <td>Gauge</td>
            <td>The time it took to complete the last scan, in milliseconds.</td>
        </tr>
        <tr>
            <td>scanDuration</td>
            <td>Histogram</td>
            <td>Distributions of the time taken by the last few scans, in milliseconds.</td>
        </tr>
        <tr>
            <td>lastScannedSnapshotId</td>
            <td>Gauge</td>
            <td>The snapshot ID scanned in the last scan. 0 if no scan has occurred.</td>
        </tr>
        <tr>
            <td>lastScannedManifests</td>
            <td>Gauge</td>
            <td>Number of scanned manifest files in the last scan.</td>
        </tr>
        <tr>
            <td>lastScanSkippedTableFiles</td>
            <td>Gauge</td>
            <td>Total skipped table files in the last scan.</td>
        </tr>
        <tr>
            <td>lastScanResultedTableFiles</td>
            <td>Gauge</td>
            <td>Resulted table files in the last scan.</td>
        </tr>
    </tbody>
</table>

### Lookup Metrics

Lookup metrics are available for local partial lookup. They are reported at lookup invocation granularity. <code>partialLookupRemoteAccessCount</code> counts a lookup invocation once when at least one lookup file must be created from table storage because it is not available in the local cache. It counts lookup invocations, not individual OSS or table-storage I/O operations.

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 225pt">Metrics Name</th>
      <th class="text-left" style="width: 70pt">Type</th>
      <th class="text-left" style="width: 300pt">Description</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>partialLookupCount</td>
            <td>Counter</td>
            <td>Total number of partial lookup invocations.</td>
        </tr>
        <tr>
            <td>partialLookupRemoteAccessCount</td>
            <td>Counter</td>
            <td>Number of partial lookup invocations that created at least one lookup file from table storage because it was not available in the local cache. This is not an individual I/O count.</td>
        </tr>
    </tbody>
</table>

### Commit Metrics

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 225pt">Metrics Name</th>
      <th class="text-left" style="width: 70pt">Type</th>
      <th class="text-left" style="width: 300pt">Description</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>lastCommitDuration</td>
            <td>Gauge</td>
            <td>The time it took to complete the last commit.</td>
        </tr>
        <tr>
            <td>commitDuration</td>
            <td>Histogram</td>
            <td>Distributions of the time taken by the last few commits.</td>
        </tr>
        <tr>
            <td>lastCommitAttempts</td>
            <td>Gauge</td>
            <td>The number of attempts the last commit made.</td>
        </tr>
        <tr>
            <td>lastTableFilesAdded</td>
            <td>Gauge</td>
            <td>Number of added table files in the last commit, including newly created data files and compacted after.</td>
        </tr>
        <tr>
            <td>lastTableFilesDeleted</td>
            <td>Gauge</td>
            <td>Number of deleted table files in the last commit, which comes from compacted before.</td>
        </tr>
        <tr>
            <td>lastTableFilesAppended</td>
            <td>Gauge</td>
            <td>Number of appended table files in the last commit, which means the newly created data files.</td>
        </tr>
        <tr>
            <td>lastTableFilesCommitCompacted</td>
            <td>Gauge</td>
            <td>Number of compacted table files in the last commit, including compacted before and after.</td>
        </tr>
        <tr>
            <td>lastChangelogFilesAppended</td>
            <td>Gauge</td>
            <td>Number of appended changelog files in last commit.</td>
        </tr>
        <tr>
            <td>lastChangelogFileCommitCompacted</td>
            <td>Gauge</td>
            <td>Number of compacted changelog files in last commit.</td>
        </tr>
        <tr>
            <td>lastGeneratedSnapshots</td>
            <td>Gauge</td>
            <td>Number of snapshot files generated in the last commit, maybe 1 snapshot or 2 snapshots.</td>
        </tr>
        <tr>
            <td>lastDeltaRecordsAppended</td>
            <td>Gauge</td>
            <td>Delta records count in last commit with APPEND commit kind.</td>
        </tr>
        <tr>
            <td>lastChangelogRecordsAppended</td>
            <td>Gauge</td>
            <td>Changelog records count in last commit with APPEND commit kind.</td>
        </tr>
        <tr>
            <td>lastDeltaRecordsCommitCompacted</td>
            <td>Gauge</td>
            <td>Delta records count in last commit with COMPACT commit kind.</td>
        </tr>
        <tr>
            <td>lastChangelogRecordsCommitCompacted</td>
            <td>Gauge</td>
            <td>Changelog records count in last commit with COMPACT commit kind.</td>
        </tr>
        <tr>
            <td>lastPartitionsWritten</td>
            <td>Gauge</td>
            <td>Number of partitions written in the last commit.</td>
        </tr>
        <tr>
            <td>lastBucketsWritten</td>
            <td>Gauge</td>
            <td>Number of buckets written in the last commit.</td>
        </tr>
        <tr>
            <td>lastCompactionInputFileSize</td>
            <td>Gauge</td>
            <td>Total size of the input files for the last compaction.</td>
        </tr>
        <tr>
            <td>lastCompactionOutputFileSize</td>
            <td>Gauge</td>
            <td>Total size of the output files for the last compaction.</td>
        </tr>
        <tr>
            <td>lastCommittedSnapshotId</td>
            <td>Gauge</td>
            <td>The snapshot ID created by the last commit. -1 if no commit has occurred.</td>
        </tr>
        <tr>
            <td>lastCommittedSchemaId</td>
            <td>Gauge</td>
            <td>The schema ID recorded in the snapshot created by the last successful commit from this committer. -1 until this committer successfully commits a snapshot. Schema changes are reflected after the next successful snapshot commit.</td>
        </tr>
    </tbody>
</table>

### Write Buffer Metrics

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 225pt">Metrics Name</th>
      <th class="text-left" style="width: 70pt">Type</th>
      <th class="text-left" style="width: 300pt">Description</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>numWriters</td>
            <td>Gauge</td>
            <td>Number of writers in this parallelism.</td>
        </tr>
        <tr>
            <td>bufferPreemptCount</td>
            <td>Gauge</td>
            <td>The total number of memory preempted.</td>
        </tr>
        <tr>
            <td>usedWriteBufferSizeByte</td>
            <td>Gauge</td>
            <td>Current used write buffer size in byte.</td>
        </tr>
        <tr>
            <td>totalWriteBufferSizeByte</td>
            <td>Gauge</td>
            <td>The total write buffer size configured in byte.</td>
        </tr>
    </tbody>
</table>

### Blob Fetch Metrics

The existing fetch outcome counters are always registered when the Blob writer has a metric
registry. Setting `blob-transfer-metrics.enabled=true` adds the five counters listed at the end
of this table to the same `paimon.database.<database_name>.table.<table_name>.blobFetch` group. The option defaults to
`false` and does not change the existing fetch outcomes or successful-byte accounting.

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 225pt">Metrics Name</th>
      <th class="text-left" style="width: 70pt">Type</th>
      <th class="text-left" style="width: 300pt">Description</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>blobFetchTotal</td>
            <td>Counter</td>
            <td>Total number of blob fetch outcomes handled during write, including successful fetches, failures, and missing resources written as NULL.</td>
        </tr>
        <tr>
            <td>blobFetchSuccess</td>
            <td>Counter</td>
            <td>Total number of blob fetches that completed successfully.</td>
        </tr>
        <tr>
            <td>blobFetchSuccessBytes</td>
            <td>Counter</td>
            <td>Total bytes written by successful blob fetches.</td>
        </tr>
        <tr>
            <td>blobFetchNullWritten</td>
            <td>Counter</td>
            <td>Total number of NULL values written because a blob resource was missing or failed to fetch.</td>
        </tr>
        <tr>
            <td>blobFetchMissingFileNullWritten</td>
            <td>Counter</td>
            <td>Total number of NULL values written because <code>blob-write-null-on-missing-file</code> handled a missing blob resource.</td>
        </tr>
        <tr>
            <td>blobFetchFailureNullWritten</td>
            <td>Counter</td>
            <td>Total number of NULL values written because <code>blob-write-null-on-fetch-failure</code> handled a non-404 blob fetch failure.</td>
        </tr>
        <tr>
            <td>blobFetchFailure</td>
            <td>Counter</td>
            <td>Total number of blob fetch failures that were not written as NULL.</td>
        </tr>
        <tr>
            <td>blobFetchHttpNotFound</td>
            <td>Counter</td>
            <td>Total number of HTTP 404 blob fetch failures.</td>
        </tr>
        <tr>
            <td>blobFetchHttpClientError</td>
            <td>Counter</td>
            <td>Total number of non-404 HTTP 4xx blob fetch failures.</td>
        </tr>
        <tr>
            <td>blobFetchHttpServerError</td>
            <td>Counter</td>
            <td>Total number of HTTP 5xx blob fetch failures.</td>
        </tr>
        <tr>
            <td>blobFetchHttpOtherError</td>
            <td>Counter</td>
            <td>Total number of blob fetch failures with HTTP status codes outside 4xx and 5xx.</td>
        </tr>
        <tr>
            <td>blobFetchInvalidUri</td>
            <td>Counter</td>
            <td>Total number of blob fetch failures caused by invalid URIs.</td>
        </tr>
        <tr>
            <td>blobFetchOtherError</td>
            <td>Counter</td>
            <td>Total number of blob fetch failures that are not classified as HTTP status or invalid URI failures.</td>
        </tr>
        <tr>
            <td>blobFetchTransferTimedCount</td>
            <td>Counter</td>
            <td>Number of timed payload copy attempts, including empty payloads and failed copies.</td>
        </tr>
        <tr>
            <td>blobFetchTransferDurationNanos</td>
            <td>Counter</td>
            <td>Cumulative payload copy duration in nanoseconds.</td>
        </tr>
        <tr>
            <td>blobFetchFailedReadBytes</td>
            <td>Counter</td>
            <td>Payload bytes returned by successful read calls before a copy failed.</td>
        </tr>
        <tr>
            <td>blobFetchFailedWrittenBytes</td>
            <td>Counter</td>
            <td>Payload bytes passed to normally returning write calls before a copy failed.</td>
        </tr>
        <tr>
            <td>blobFetchHttp503</td>
            <td>Counter</td>
            <td>Terminal blob fetch failures classified as HTTP 503, including failures written as NULL. A subset of blobFetchHttpServerError.</td>
        </tr>
    </tbody>
</table>

Copy timing covers payload reads and writes, excluding source open, seek, and cleanup. NULL
values and failures before copying are not timed; an empty payload that reaches copying is
timed. Divide the duration-counter delta by the timed-count delta for the mean copy duration.

Failed-copy bytes exclude framing, checksums, and protocol overhead. A throwing write may have
unknown side effects: only preceding, normally returning writes contribute to
`blobFetchFailedWrittenBytes`. These bytes are not storage acknowledgments or committed data.
Successful payload bytes remain solely in `blobFetchSuccessBytes`. The failed-byte counters
cover failures inside the copy loop only. Later source-close, footer, or consumer-callback
failures do not reclassify a completed copy. Therefore, successful bytes and failed-copy bytes
are not an exhaustive traffic partition and must not be added together as total traffic.

`blobFetchHttp503` classifies the logical fetch's terminal error. It does not count every HTTP
response, hidden client retry, or redirect, and HTTP 503 alone does not prove rate limiting.

Compute counter rates only when the exporter preserves each producer's identity and resets.
The existing Spark adapter shares registry keys for same-table writers in one JVM; later
registrations may replace exported gauges. Such series do not establish concurrent-writer
totals or per-writer rates. This option does not change that adapter behavior.

### Compaction Metrics

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 225pt">Metrics Name</th>
      <th class="text-left" style="width: 70pt">Type</th>
      <th class="text-left" style="width: 300pt">Description</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>maxLevel0FileCount</td>
            <td>Gauge</td>
            <td>The maximum number of level 0 files currently handled by this task. This value will become larger if asynchronous compaction cannot be done in time.</td>
        </tr>
        <tr>
            <td>avgLevel0FileCount</td>
            <td>Gauge</td>
            <td>The average number of level 0 files currently handled by this task. This value will become larger if asynchronous compaction cannot be done in time.</td>
        </tr>
        <tr>
            <td>compactionThreadBusy</td>
            <td>Gauge</td>
            <td>The maximum business of compaction threads in this task. Currently, there is only one compaction thread in each parallelism, so value of business ranges from 0 (idle) to 100 (compaction running all the time).</td>
        </tr>
        <tr>
            <td>avgCompactionTime</td>
            <td>Gauge</td>
            <td>The average runtime of compaction threads, calculated based on recorded compaction time data in milliseconds. The value represents the average duration of compaction operations. Higher values indicate longer average compaction times, which may suggest the need for performance optimization.</td>
        </tr>
       <tr>
            <td>compactionCompletedCount</td>
            <td>Counter</td>
            <td>The total number of compactions that have completed.</td>
        </tr>
        <tr>
            <td>compactionQueuedCount</td>
            <td>Counter</td>
            <td>The total number of compactions that are queued/running.</td>
        </tr>
        <tr>
            <td>compactionTotalCount</td>
            <td>Counter</td>
            <td>The total number of compactions.</td>
        </tr>
        <tr>
            <td>maxCompactionInputSize</td>
            <td>Gauge</td>
            <td>The maximum input file size for this task's compaction.</td>
        </tr>
        <tr>
            <td>avgCompactionInputSize</td>
            <td>Gauge</td>
            <td>The average input file size for this task's compaction.</td>
        </tr>
        <tr>
            <td>maxCompactionOutputSize</td>
            <td>Gauge</td>
            <td>The maximum output file size for this task's compaction.</td>
        </tr>
        <tr>
            <td>avgCompactionOutputSize</td>
            <td>Gauge</td>
            <td>The average output file size for this task's compaction.</td>
        </tr>
        <tr>
            <td>maxTotalFileSize</td>
            <td>Gauge</td>
            <td>The maximum total file size of an active (currently being written) bucket.</td>
        </tr>
        <tr>
            <td>avgTotalFileSize</td>
            <td>Gauge</td>
            <td>The average total file size of all active (currently being written) buckets.</td>
        </tr>
        <tr>
            <td>maxTotalFileCount</td>
            <td>Gauge</td>
            <td>The maximum total file count of an active (currently being written) bucket.</td>
        </tr>
        <tr>
            <td>avgTotalFileCount</td>
            <td>Gauge</td>
            <td>The average total file count of all active (currently being written) buckets.</td>
        </tr>
        <tr>
            <td>minAvgFileSize</td>
            <td>Gauge</td>
            <td>The minimum average file size across all active buckets, computed as total file size divided by total file count per bucket. Directly indicates if any bucket has a small file problem. Only reported for primary-key tables.</td>
        </tr>
        <tr>
            <td>maxSortBufferUsedBytes</td>
            <td>Gauge</td>
            <td>The maximum sort buffer memory currently used across all active compaction buckets, in bytes. High values relative to <code>maxSortBufferTotalBytes</code> indicate memory pressure during compaction; consider lowering <code>sort-spill-threshold</code> or reducing <code>sort-spill-buffer-size</code>.</td>
        </tr>
        <tr>
            <td>avgSortBufferUsedBytes</td>
            <td>Gauge</td>
            <td>The average sort buffer memory used across all active compaction buckets, in bytes.</td>
        </tr>
        <tr>
            <td>maxSortBufferUtilisationPercent</td>
            <td>Gauge</td>
            <td>The maximum sort buffer utilisation percentage (0–100) across all active compaction buckets. A value consistently near 100 indicates the sort buffer pool is exhausted and spilling to disk is occurring or imminent.</td>
        </tr>
        <tr>
            <td>avgSortBufferUtilisationPercent</td>
            <td>Gauge</td>
            <td>The average sort buffer utilisation percentage across all active compaction buckets.</td>
        </tr>
    </tbody>
</table>

## Flink Connector Standard Metrics

When using Flink to read and write, Paimon has implemented some key standard Flink connector metrics to measure the source latency and output of sink, see [FLIP-33: Standardize Connector Metrics](https://cwiki.apache.org/confluence/display/FLINK/FLIP-33%3A+Standardize+Connector+Metrics). Flink source / sink metrics implemented are listed here.

### Source Metrics (Flink)

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 225pt">Metrics Name</th>
      <th class="text-left" style="width: 65pt">Level</th>
      <th class="text-left" style="width: 70pt">Type</th>
      <th class="text-left" style="width: 300pt">Description</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>currentEmitEventTimeLag</td>
            <td>Flink Source Operator</td>
            <td>Gauge</td>
            <td>Time difference between sending the record out of source and file creation.</td>
        </tr>
        <tr>
            <td>currentFetchEventTimeLag</td>
            <td>Flink Source Operator</td>
            <td>Gauge</td>
            <td>Time difference between reading the data file and file creation.</td>
        </tr>
        <tr>
            <td>sourceParallelismUpperBound</td>
            <td>Flink Source Enumerator</td>
            <td>Gauge</td>
            <td>Recommended upper bound of parallelism for auto-scaling systems. Note: This is a recommendation, not a hard limit.</td>
        </tr>
    </tbody>
</table>

:::info

When a query uses separate `Monitor` and `Reader` operators, the source reader metrics above are reported
by the downstream `Reader` operator. Scan metrics are reported by the `Monitor` operator.

:::

### Sink Metrics (Flink)

<table class="table table-bordered">
    <thead>
    <tr>
      <th class="text-left" style="width: 225pt">Metrics Name</th>
      <th class="text-left" style="width: 65pt">Level</th>
      <th class="text-left" style="width: 70pt">Type</th>
      <th class="text-left" style="width: 300pt">Description</th>
    </tr>
    </thead>
    <tbody>
        <tr>
            <td>numBytesOut</td>
            <td>Table</td>
            <td>Counter</td>
            <td>The total number of output bytes.</td>
        </tr>
        <tr>
            <td>numBytesOutPerSecond</td>
            <td>Table</td>
            <td>Meter</td>
            <td>The output bytes per second.</td>
        </tr>
        <tr>
            <td>numRecordsOut</td>
            <td>Table</td>
            <td>Counter</td>
            <td>The total number of output records.</td>
        </tr>
        <tr>
            <td>numRecordsOutPerSecond</td>
            <td>Table</td>
            <td>Meter</td>
            <td>The output records per second.</td>
        </tr>  
    </tbody>
</table>
