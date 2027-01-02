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

package org.apache.paimon.spark.procedure;

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.manifest.FileEntry.ReusableIdentifier;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.ManifestEntry;
import org.apache.paimon.manifest.ManifestEntrySerializer;
import org.apache.paimon.manifest.ProjectedManifestEntry;
import org.apache.paimon.stats.SimpleStats;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;

/** Exact identity tests for shuffled deletes, independent of file statistics or schema. */
class DistributedManifestMergerTest {
    @Test
    void preservesCompleteFileIdentity() throws Exception {
        ManifestEntry baseline =
                entry(0, 0, "f", Collections.singletonList("extra"), new byte[] {1}, null);
        assertThat(deleteIdentifier(baseline)).isEqualTo(deleteIdentifier(baseline));
        for (ManifestEntry changed :
                Arrays.asList(
                        entry(1, 0, "f", Collections.singletonList("extra"), new byte[] {1}, null),
                        entry(0, 1, "f", Collections.singletonList("extra"), new byte[] {1}, null),
                        entry(
                                0,
                                0,
                                "other",
                                Collections.singletonList("extra"),
                                new byte[] {1},
                                null),
                        entry(
                                0,
                                0,
                                "f",
                                Collections.singletonList("different"),
                                new byte[] {1},
                                null),
                        entry(0, 0, "f", Collections.singletonList("extra"), new byte[] {2}, null),
                        entry(
                                0,
                                0,
                                "f",
                                Collections.singletonList("extra"),
                                new byte[] {1},
                                "external"))) {
            assertThat(baseline.identifier()).isNotEqualTo(changed.identifier());
            assertThat(deleteIdentifier(baseline)).isNotEqualTo(deleteIdentifier(changed));
        }
    }

    private byte[] deleteIdentifier(ManifestEntry entry) throws Exception {
        ProjectedManifestEntry projected =
                ProjectedManifestEntry.fullProjection()
                        .createEntry()
                        .replace(new ManifestEntrySerializer().toRow(entry));
        return (byte[])
                DistributedManifestMerger.toShuffleRow(
                                projected, null, new ReusableIdentifier(), 0, 0)
                        .get(0);
    }

    private ManifestEntry entry(
            int partition,
            int bucket,
            String name,
            java.util.List<String> extras,
            byte[] index,
            String external) {
        BinaryRow row = new BinaryRow(1);
        org.apache.paimon.data.BinaryRowWriter writer =
                new org.apache.paimon.data.BinaryRowWriter(row);
        writer.writeInt(0, partition);
        writer.complete();
        DataFileMeta file =
                DataFileMeta.forAppend(
                        name,
                        1,
                        1,
                        SimpleStats.EMPTY_STATS,
                        0,
                        0,
                        0,
                        extras,
                        index,
                        null,
                        null,
                        external,
                        null,
                        null);
        return ManifestEntry.create(FileKind.DELETE, row, bucket, 2, file);
    }
}
