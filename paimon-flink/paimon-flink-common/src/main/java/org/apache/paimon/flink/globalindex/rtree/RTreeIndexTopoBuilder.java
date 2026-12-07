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

package org.apache.paimon.flink.globalindex.rtree;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.Snapshot;
import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.disk.IOManager;
import org.apache.paimon.flink.globalindex.SortedIndexTopoBuilder;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableTypeInfo;
import org.apache.paimon.flink.utils.BoundedOneInputOperator;
import org.apache.paimon.flink.utils.JavaTypeInfo;
import org.apache.paimon.flink.utils.StreamExecutionEnvironmentUtils;
import org.apache.paimon.globalindex.sorted.RTreeIndexBuildTask;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexScanner;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexWriter;
import org.apache.paimon.globalindex.sorted.SortedIndexOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.partition.PartitionPredicate;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.Range;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.runtime.streamrecord.StreamRecord;

import java.io.IOException;
import java.util.Collections;
import java.util.List;
import java.util.Map;
import java.util.Optional;

import static org.apache.paimon.globalindex.rtree.RTreeGlobalIndexerFactory.IDENTIFIER;
import static org.apache.paimon.utils.Preconditions.checkArgument;

/** Builds R-tree shards in Flink with local Hilbert sorting. */
public final class RTreeIndexTopoBuilder {

    private RTreeIndexTopoBuilder() {}

    public static void buildIndexAndExecute(
            StreamExecutionEnvironment env,
            FileStoreTable table,
            List<List<String>> definitions,
            PartitionPredicate partitionPredicate,
            Options userOptions)
            throws Exception {
        checkArgument(
                table.coreOptions().dataEvolutionEnabled(), "R-tree requires Data Evolution.");
        Snapshot snapshot = table.snapshotManager().latestSnapshot();
        if (snapshot == null || snapshot.nextRowId() == null || snapshot.nextRowId() <= 0) {
            return;
        }

        FileStoreTable commitTable =
                table.copy(
                        Collections.singletonMap(
                                CoreOptions.COMMIT_LAST_SAFE_SNAPSHOT.key(),
                                Long.toString(snapshot.id())));
        if (SortedIndexTopoBuilder.buildIndex(
                env,
                () ->
                        new SortedGlobalIndexScanner(table, IDENTIFIER, userOptions)
                                .withSnapshot(snapshot),
                commitTable,
                definitions,
                IDENTIFIER,
                partitionPredicate,
                userOptions)) {
            env.execute("Create " + IDENTIFIER + " global index for table: " + table.name());
        }
    }

    public static Optional<DataStream<Committable>> buildShards(
            StreamExecutionEnvironment env,
            FileStoreTable table,
            Map<BinaryRow, Map<Range, List<Split>>> partitionRangeSplits,
            ReadBuilder readBuilder,
            SortedGlobalIndexWriter indexWriter,
            long scanSnapshotId)
            throws IOException {
        int partitionFieldCount = table.partitionKeys().size();
        List<RTreeIndexBuildTask> shards =
                RTreeIndexBuildTask.plan(
                        partitionRangeSplits,
                        partitionFieldCount,
                        indexWriter.targetRecordsPerFile());
        if (shards.isEmpty()) {
            return Optional.empty();
        }

        int maxParallelism =
                indexWriter
                        .indexOptions()
                        .get(SortedIndexOptions.SORTED_INDEX_BUILD_MAX_PARALLELISM);
        return Optional.of(
                StreamExecutionEnvironmentUtils.fromData(
                                env, shards, new JavaTypeInfo<>(RTreeIndexBuildTask.class))
                        .name("R-tree Shard Source")
                        .setParallelism(1)
                        .rebalance()
                        .transform(
                                "Build R-tree Shard",
                                new CommittableTypeInfo(),
                                new BuildRTreeShardOperator(
                                        readBuilder,
                                        indexWriter,
                                        table.coreOptions(),
                                        partitionFieldCount,
                                        scanSnapshotId))
                        .setParallelism(Math.min(shards.size(), maxParallelism)));
    }

    private static final class BuildRTreeShardOperator
            extends BoundedOneInputOperator<RTreeIndexBuildTask, Committable> {
        private final ReadBuilder readBuilder;
        private final SortedGlobalIndexWriter indexWriter;
        private final CoreOptions coreOptions;
        private final int partitionFieldCount;
        private final long scanSnapshotId;

        private BuildRTreeShardOperator(
                ReadBuilder readBuilder,
                SortedGlobalIndexWriter indexWriter,
                CoreOptions coreOptions,
                int partitionFieldCount,
                long scanSnapshotId) {
            this.readBuilder = readBuilder;
            this.indexWriter = indexWriter;
            this.coreOptions = coreOptions;
            this.partitionFieldCount = partitionFieldCount;
            this.scanSnapshotId = scanSnapshotId;
        }

        @Override
        public void processElement(StreamRecord<RTreeIndexBuildTask> element) throws Exception {
            try (IOManager ioManager =
                    IOManager.create(
                            getContainingTask()
                                    .getEnvironment()
                                    .getIOManager()
                                    .getSpillingDirectoriesPaths())) {
                for (CommitMessage message :
                        element.getValue()
                                .build(
                                        readBuilder,
                                        indexWriter,
                                        coreOptions,
                                        ioManager,
                                        partitionFieldCount,
                                        scanSnapshotId)) {
                    output.collect(
                            new StreamRecord<>(
                                    new Committable(BatchWriteBuilder.COMMIT_IDENTIFIER, message)));
                }
            }
        }

        @Override
        public void endInput() {}
    }
}
