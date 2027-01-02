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

package org.apache.paimon.table.source;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.apache.paimon.io.DataFileTestUtils.newFile;
import static org.assertj.core.api.Assertions.assertThat;

/** Tests for {@link DataSplit}. */
class DataSplitTest {

    @Test
    void testIndexFilesFollowEachDataFile() {
        DataFileMeta local =
                newFile("a.parquet", 0, 1, 1, 1).copy(Collections.singletonList("a.parquet.index"));
        DataFileMeta unindexed = newFile("b.parquet", 0, 2, 2, 2);
        DataFileMeta external =
                newFile("c.parquet", 0, 3, 3, 3)
                        .newExternalPath("s3://data/part/bucket-0/c.parquet")
                        .copy(Collections.singletonList("c.parquet-1.index"));

        DataSplit split =
                DataSplit.builder()
                        .withPartition(BinaryRow.EMPTY_ROW)
                        .withBucket(0)
                        .withBucketPath("hdfs://warehouse/table/bucket-0")
                        .withDataFiles(Arrays.asList(local, unindexed, external))
                        .build();

        assertThat(split.indexFiles().get())
                .extracting(index -> index == null ? null : index.path())
                .containsExactly(
                        "hdfs://warehouse/table/bucket-0/a.parquet.index",
                        null,
                        "s3://data/part/bucket-0/c.parquet-1.index");
    }
}
