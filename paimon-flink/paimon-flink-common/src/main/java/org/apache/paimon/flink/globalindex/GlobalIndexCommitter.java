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

package org.apache.paimon.flink.globalindex;

import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.flink.sink.CommittableTypeInfo;
import org.apache.paimon.flink.sink.CommitterOperatorFactory;
import org.apache.paimon.flink.sink.NoopCommittableStateManager;
import org.apache.paimon.flink.sink.StoreCommitter;
import org.apache.paimon.flink.utils.StreamExecutionEnvironmentUtils;
import org.apache.paimon.globalindex.GlobalIndexCompaction;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.manifest.ManifestCommittable;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.sink.BatchWriteBuilder;
import org.apache.paimon.table.sink.CommitMessage;
import org.apache.paimon.table.sink.CommitMessageImpl;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;
import org.apache.flink.streaming.api.operators.OneInputStreamOperatorFactory;

import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Optional;

import static org.apache.paimon.io.CompactIncrement.emptyIncrement;
import static org.apache.paimon.io.DataIncrement.deleteIndexIncrement;

/** Commits additions and deletions from sorted and generic global index jobs together. */
final class GlobalIndexCommitter extends StoreCommitter {

    private final boolean compact;

    private GlobalIndexCommitter(FileStoreTable table, Context context, boolean compact) {
        super(table, table.newCommit(context.commitUser()), context);
        this.compact = compact;
    }

    @Override
    public ManifestCommittable combine(
            long checkpointId,
            long watermark,
            ManifestCommittable manifest,
            List<Committable> committables) {
        if (!compact) {
            return super.combine(checkpointId, watermark, manifest, committables);
        }
        for (Committable committable : committables) {
            manifest.addFileCommittable(
                    GlobalIndexCompaction.toCompactMessage(committable.commitMessage()));
        }
        return manifest;
    }

    static void attach(
            FileStoreTable table,
            DataStream<Committable> written,
            String commitUser,
            boolean compact) {
        OneInputStreamOperatorFactory<Committable, Committable> committerOperator =
                new CommitterOperatorFactory<>(
                        false,
                        true,
                        commitUser,
                        context -> new GlobalIndexCommitter(table, context, compact),
                        new NoopCommittableStateManager());

        written.transform("COMMIT OPERATOR", new CommittableTypeInfo(), committerOperator)
                .setParallelism(1)
                .setMaxParallelism(1);
    }

    static Optional<DataStream<Committable>> createDeleteStream(
            StreamExecutionEnvironment env, List<IndexManifestEntry> deletedIndexEntries) {
        if (deletedIndexEntries.isEmpty()) {
            return Optional.empty();
        }
        List<Committable> committables = new ArrayList<>();
        for (IndexManifestEntry entry : deletedIndexEntries) {
            CommitMessage message =
                    new CommitMessageImpl(
                            entry.partition(),
                            entry.bucket(),
                            null,
                            deleteIndexIncrement(Collections.singletonList(entry.indexFile())),
                            emptyIncrement());
            committables.add(new Committable(BatchWriteBuilder.COMMIT_IDENTIFIER, message));
        }
        return Optional.of(
                StreamExecutionEnvironmentUtils.fromData(
                                env, committables, new CommittableTypeInfo())
                        .name("Index Delete Source")
                        .setParallelism(1));
    }
}
