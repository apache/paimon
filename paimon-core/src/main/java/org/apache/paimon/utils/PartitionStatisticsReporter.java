/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */

package org.apache.paimon.utils;

import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.PartitionEntry;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.partition.PartitionStatistics;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.PartitionModification;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.ScanMode;
import org.apache.paimon.table.source.snapshot.SnapshotReader;
import org.apache.paimon.table.source.snapshot.SnapshotReaderImpl;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.Closeable;
import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.paimon.utils.PartitionPathUtils.extractPartitionSpecFromPath;

/** Action to report the table statistic from the latest snapshot to HMS. */
public class PartitionStatisticsReporter implements Closeable {

    private static final Logger LOG = LoggerFactory.getLogger(PartitionStatisticsReporter.class);

    private final PartitionModification partitionModification;
    private final FileStoreTable table;
    private final SnapshotReader snapshotReader;
    private final SnapshotManager snapshotManager;

    public PartitionStatisticsReporter(
            FileStoreTable table, PartitionModification partitionModification) {
        this.partitionModification =
                Preconditions.checkNotNull(
                        partitionModification, "the partition handler factory is null");
        this.table = table;
        this.snapshotReader = table.newSnapshotReader();
        this.snapshotManager = table.snapshotManager();
    }

    public void report(String partition, long modifyTimeMillis) throws Exception {
        report(Collections.singletonMap(partition, modifyTimeMillis));
    }

    /** Report the requested partitions from one snapshot, preserving their modification times. */
    public void report(Map<String, Long> partitions) throws Exception {
        if (partitions.isEmpty()) {
            return;
        }
        Snapshot snapshot = snapshotManager.latestSnapshot();
        if (snapshot == null) {
            return;
        }

        List<Map<String, String>> specs = new ArrayList<>();
        List<Long> times = new ArrayList<>();
        partitions.forEach(
                (path, time) -> {
                    specs.add(extractPartitionSpecFromPath(new Path(path)));
                    times.add(time);
                });
        SnapshotReader reader = snapshotReader.withMode(ScanMode.ALL).withSnapshot(snapshot);
        List<PartitionStatistics> statistics = new ArrayList<>(specs.size());
        if (reader instanceof SnapshotReaderImpl && !table.coreOptions().dataEvolutionEnabled()) {
            List<BinaryRow> rows =
                    PartitionPredicate.createBinaryPartitions(
                            specs,
                            table.schema().logicalPartitionType(),
                            table.coreOptions().partitionDefaultName());
            Map<BinaryRow, PartitionEntry> entries = new HashMap<>();
            for (PartitionEntry entry :
                    reader.withPartitionFilter(rows).dropStats().partitionEntries()) {
                entries.put(entry.partition(), entry);
            }
            // Empty partitions are absent from the scan but must clear their previous statistics.
            for (int i = 0; i < rows.size(); i++) {
                PartitionEntry entry = entries.get(rows.get(i));
                statistics.add(
                        new PartitionStatistics(
                                specs.get(i),
                                entry == null ? 0 : entry.recordCount(),
                                entry == null ? 0 : entry.fileSizeInBytes(),
                                entry == null ? 0 : entry.fileCount(),
                                times.get(i),
                                entry == null ? 0 : entry.totalBuckets()));
            }
        } else {
            // Preserve split semantics for aligned column files and custom readers.
            for (int i = 0; i < specs.size(); i++) {
                statistics.add(readSplitStatistics(reader, specs.get(i), times.get(i)));
            }
        }
        LOG.info("Reporting statistics for {} partitions.", statistics.size());
        partitionModification.alterPartitions(statistics);
    }

    private PartitionStatistics readSplitStatistics(
            SnapshotReader reader, Map<String, String> partitionSpec, long modifyTimeMillis) {
        List<DataSplit> splits = reader.withPartitionFilter(partitionSpec).read().dataSplits();
        long rowCount = 0;
        long totalSize = 0;
        long fileCount = 0;
        int totalBuckets = 0;
        for (DataSplit split : splits) {
            List<DataFileMeta> fileMetas = split.dataFiles();
            fileCount += fileMetas.size();
            for (DataFileMeta fileMeta : fileMetas) {
                rowCount += fileMeta.rowCount();
                totalSize += fileMeta.fileSize();
            }
            totalBuckets = Optional.ofNullable(split.totalBuckets()).orElse(0);
        }

        return new PartitionStatistics(
                partitionSpec, rowCount, totalSize, fileCount, modifyTimeMillis, totalBuckets);
    }

    @Override
    public void close() throws IOException {
        try {
            partitionModification.close();
        } catch (Exception e) {
            throw new RuntimeException(e);
        }
    }
}
