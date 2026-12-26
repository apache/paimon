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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.manifest.FileKind;
import org.apache.paimon.manifest.IndexManifestEntry;
import org.apache.paimon.options.Options;
import org.apache.paimon.table.FileStoreTable;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;
import java.util.List;

import static org.apache.paimon.globalindex.GlobalIndexCompaction.indexesToCompact;
import static org.assertj.core.api.Assertions.assertThat;
import static org.mockito.Mockito.mock;

/** Tests for {@link GlobalIndexCompaction}. */
class GlobalIndexCompactionTest {

    @Test
    void testOverlappingFilesStayTogether() {
        IndexManifestEntry left = index("left", 2, 3, null);
        IndexManifestEntry middle = index("middle", 3, 4, null);
        IndexManifestEntry right = index("right", 5, 6, null);
        IndexManifestEntry afterGap = index("after-gap", 8, 9, null);
        List<IndexManifestEntry> indexes = Arrays.asList(right, middle, left, afterGap);

        assertThat(indexesToCompact(indexes, Collections.emptyList(), 4, false)).isEmpty();
        assertThat(indexesToCompact(indexes, Collections.emptyList(), 5, true)).isEmpty();
        assertThat(indexesToCompact(indexes, Collections.emptyList(), 5, false))
                .containsExactlyInAnyOrder(left, middle, right);
    }

    @Test
    void testSkipVectorIndexes() {
        byte[] router = CentroidIndexMeta.router(new ResultEntry("router", 0, null), 2).meta();
        IndexManifestEntry centroid = index("router", 0, 1, router);
        IndexManifestEntry left = index("left", 2, 3, null);
        IndexManifestEntry right = index("right", 4, 5, null);
        assertThat(
                        GlobalIndexCompaction.genericIndexesToCompact(
                                mock(FileStoreTable.class),
                                "ivf-flat",
                                "vec",
                                new Options(),
                                Arrays.asList(centroid, left, right),
                                Collections.emptyList()))
                .isEmpty();
    }

    private static IndexManifestEntry index(String name, long from, long to, byte[] metadata) {
        GlobalIndexMeta meta = new GlobalIndexMeta(from, to, 0, null, metadata);
        return new IndexManifestEntry(
                FileKind.ADD,
                BinaryRow.EMPTY_ROW,
                0,
                new IndexFileMeta("test-index", name, 1, to - from + 1, meta, null));
    }
}
