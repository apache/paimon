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

package org.apache.paimon.globalindex;

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.format.blob.BlobFileFormat;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.Range;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Collections;
import java.util.Comparator;
import java.util.List;
import java.util.Objects;
import java.util.PriorityQueue;

/** Bounded row-range splits for the single-normal-file descriptor scan layout. */
class BlobDescriptorSplitPlanner {

    // Bound repeated reads of the ordinary file for small groups.
    private static final int MIN_FILES_PER_SPLIT = 128;

    static List<Split> plan(List<Split> inputs, int parallelism) {
        return plan(inputs, parallelism, MIN_FILES_PER_SPLIT);
    }

    @VisibleForTesting
    static List<Split> plan(List<Split> inputs, int parallelism, int minFiles) {
        if (inputs.size() >= parallelism || inputs.isEmpty()) {
            return inputs;
        }

        Group[] groups = new Group[inputs.size()];
        PriorityQueue<Group> queue =
                new PriorityQueue<>(
                        Comparator.comparingInt(Group::filesPerReader)
                                .reversed()
                                .thenComparingInt(g -> g.index));
        int index = 0;
        for (Split input : inputs) {
            Group group = eligibleGroup(input, index, minFiles);
            if (group != null) {
                groups[index] = group;
                queue.add(group);
            }
            index++;
        }
        if (queue.isEmpty()) {
            return inputs;
        }

        // Give each idle reader to the group with the most files per reader.
        for (int i = inputs.size(); i < parallelism && !queue.isEmpty(); i++) {
            Group group = queue.remove();
            group.readers++;
            if (group.readers < group.blobs.size() / minFiles) {
                queue.add(group);
            }
        }

        List<Split> result = new ArrayList<>();
        index = 0;
        for (Split input : inputs) {
            Group group = groups[index++];
            if (group == null || group.readers == 1) {
                result.add(input);
            } else {
                group.splitInto(result);
            }
        }
        return result;
    }

    @Nullable
    private static Group eligibleGroup(Split input, int index, int minFiles) {
        if (!(input instanceof DataSplit)) {
            return null;
        }
        DataSplit split = (DataSplit) input;
        if (split.dataFiles().size() - 1 < 2L * minFiles
                || split.isStreaming()
                || split.deletionFiles().orElse(Collections.emptyList()).stream()
                        .anyMatch(Objects::nonNull)) {
            return null;
        }
        DataFileMeta normal = null;
        List<DataFileMeta> blobs = new ArrayList<>();
        for (DataFileMeta file : split.dataFiles()) {
            if (BlobFileFormat.isBlobFile(file.fileName())) {
                blobs.add(file);
            } else if (normal == null) {
                normal = file;
            } else {
                return null;
            }
        }
        if (normal == null) {
            return null;
        }
        Range normalRange = normal.nonNullRowIdRange();
        blobs.sort(Comparator.comparingLong(DataFileMeta::nonNullFirstRowId));
        for (int i = 0; i < blobs.size(); i++) {
            Range range = blobs.get(i).nonNullRowIdRange();
            if (range.from < normalRange.from
                    || range.to > normalRange.to
                    || (i > 0 && blobs.get(i - 1).nonNullRowIdRange().to >= range.from)) {
                return null;
            }
        }

        return new Group(index, split, normal, blobs);
    }

    private static class Group {
        private final int index;
        private final DataSplit split;
        private final DataFileMeta normal;
        private final List<DataFileMeta> blobs;
        private int readers = 1;

        private Group(int index, DataSplit split, DataFileMeta normal, List<DataFileMeta> blobs) {
            this.index = index;
            this.split = split;
            this.normal = normal;
            this.blobs = blobs;
        }

        private int filesPerReader() {
            return (blobs.size() - 1) / readers + 1;
        }

        private void splitInto(List<Split> result) {
            DataSplit.Builder builder =
                    DataSplit.builder()
                            .withSnapshot(split.snapshotId())
                            .withPartition(split.partition())
                            .withBucket(split.bucket())
                            .withBucketPath(split.bucketPath())
                            .withTotalBuckets(split.totalBuckets())
                            .rawConvertible(false);

            Range range = normal.nonNullRowIdRange();
            long from = range.from;
            int perReader = blobs.size() / readers;
            int remainder = blobs.size() % readers;
            int start = 0;
            for (int i = 0; i < readers; i++) {
                int end = start + perReader + (i < remainder ? 1 : 0);
                // Include gaps and trailing nulls exactly once.
                long to = end == blobs.size() ? range.to : blobs.get(end).nonNullFirstRowId() - 1;
                List<DataFileMeta> files = new ArrayList<>(end - start + 1);
                files.add(normal);
                files.addAll(blobs.subList(start, end));
                result.add(
                        new IndexedSplit(
                                builder.withDataFiles(files).build(),
                                Collections.singletonList(new Range(from, to)),
                                null));
                start = end;
                from = to + 1;
            }
        }
    }
}
