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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.flink.sink.Committable;
import org.apache.paimon.globalindex.sorted.SortedGlobalIndexWriter;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.table.source.ReadBuilder;
import org.apache.paimon.table.source.Split;
import org.apache.paimon.utils.Range;

import org.apache.flink.streaming.api.datastream.DataStream;
import org.apache.flink.streaming.api.environment.StreamExecutionEnvironment;

import java.io.IOException;
import java.util.List;
import java.util.Map;
import java.util.Optional;

/** Builds a type-specific Flink topology for planned sorted index ranges. */
public interface SortedIndexTopoSink {

    /** Validates the target table before planning or building the index. */
    void validateTable(FileStoreTable table);

    /** Builds the planned row-ID shards and returns committables for the shared committer. */
    Optional<DataStream<Committable>> sink(
            StreamExecutionEnvironment env,
            FileStoreTable table,
            Map<BinaryRow, Map<Range, List<Split>>> partitionShards,
            ReadBuilder readBuilder,
            SortedGlobalIndexWriter indexWriter,
            long scanSnapshotId)
            throws IOException;
}
