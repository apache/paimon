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

import org.apache.paimon.fs.Path;
import org.apache.paimon.index.DataEvolutionIndexSourceMeta;
import org.apache.paimon.index.GlobalIndexMeta;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.predicate.TextMatch;

import org.apache.paimon.shade.guava30.com.google.common.io.BaseEncoding;

import org.junit.jupiter.api.Test;

import java.util.Arrays;
import java.util.Collections;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Tests the core-owned layout marker and opaque index metadata. */
class CentroidIndexMetaTest {
    private final Path path = new Path("file:///index");

    @Test
    void rangeFilesPreserveTheirMetadata() {
        for (byte[] payload :
                Arrays.asList(null, new byte[0], new byte[] {0, 2, -1}, new byte[] {'{', '}'})) {
            assertThat(CentroidIndexMeta.isWrapped(payload)).isFalse();
            assertThat(CentroidIndexMeta.decode(path, 100, 7, payload).metadata())
                    .isSameAs(payload);
        }
    }

    @Test
    void writesBatchGeometryInV1() {
        ResultEntry shard =
                CentroidIndexMeta.shard(new ResultEntry("shard", 7, new byte[] {42}), 4, 0, 8);
        assertThat(shard.meta())
                .containsExactly(
                        BaseEncoding.base16()
                                .lowerCase()
                                .decode(
                                        "5041494d43454e54" // PAIMCENT
                                                + "0153" // Version and shard role
                                                + "00000004" // Centroid ID
                                                + "0000000000000000" // Row-ID offset
                                                + "0000000000000008" // Batch length
                                                + "2a")); // Payload
    }

    @Test
    void routedFilesRoundTripOpaqueMetadataAndRoles() {
        for (byte[] payload : Arrays.asList(null, new byte[] {0, 2, -1})) {
            ResultEntry source = new ResultEntry("index", 7, payload);
            ResultEntry shard = CentroidIndexMeta.shard(source, 4, 3, 10);
            ResultEntry router = CentroidIndexMeta.router(source, 5);
            CentroidIndexFile decoded =
                    (CentroidIndexFile)
                            CentroidIndexMeta.decode(path, 100, shard.rowCount(), shard.meta());
            assertThat(decoded.routingModel()).isFalse();
            assertThat(decoded.centroid()).isEqualTo(4);
            assertThat(decoded.rowCount()).isEqualTo(7);
            assertThat(decoded.metadata()).isEqualTo(payload);
            assertThat(decoded.rowIdOffset()).isEqualTo(3);
            assertThat(decoded.rowRangeSize()).isEqualTo(10);
            CentroidIndexFile decodedRouter =
                    (CentroidIndexFile) CentroidIndexMeta.decode(path, 100, 0, router.meta());
            assertThat(decodedRouter.routingModel()).isTrue();
            assertThat(decodedRouter.nlist()).isEqualTo(5);
            assertThat(decodedRouter.rowIdOffset()).isZero();
            assertThat(decodedRouter.rowRangeSize()).isZero();
            assertThat(decodedRouter.metadata()).isEqualTo(payload);
        }
    }

    @Test
    void extendsCoverageWithoutChangingFileRelativeIdsOrBitmapEncoding() {
        ResultEntry original =
                CentroidIndexMeta.scalarIndex(
                        new ResultEntry("bitmap", 3, new byte[] {9}), 4, 0, 5);
        ResultEntry appended =
                CentroidIndexMeta.scalarIndex(
                        new ResultEntry("new-bitmap", 4, new byte[] {8}), 4, 5, 6);
        byte[] source = new DataEvolutionIndexSourceMeta(1, 2).serialize();
        IndexFileMeta originalFile =
                new IndexFileMeta(
                        "ivf-flat",
                        "bitmap",
                        100,
                        3,
                        new GlobalIndexMeta(10, 14, 1, new int[] {4}, original.meta(), source),
                        null);
        IndexFileMeta extended = CentroidIndexMeta.extendRange(originalFile, 20);
        IndexFileMeta extendedAgain = CentroidIndexMeta.extendRange(extended, 23);
        assertThat(extendedAgain.fileName()).isEqualTo(originalFile.fileName());
        assertThat(extendedAgain.globalIndexMeta().rowRangeStart()).isEqualTo(10);
        assertThat(extendedAgain.globalIndexMeta().rowRangeEnd()).isEqualTo(23);
        assertThat(DataEvolutionIndexSourceMeta.fromIndexFile(extendedAgain).sourceSchemaId())
                .isEqualTo(2);
        assertThat(DataEvolutionIndexSourceMeta.fromIndexFile(extendedAgain).scanSnapshotId())
                .isEqualTo(1);
        CentroidIndexFile oldBitmap =
                (CentroidIndexFile)
                        CentroidIndexMeta.decode(
                                path, 100, 3, extendedAgain.globalIndexMeta().indexMeta());
        CentroidIndexFile newBitmap =
                (CentroidIndexFile) CentroidIndexMeta.decode(path, 100, 4, appended.meta());
        assertThat(extendedAgain.globalIndexMeta().indexMeta()).containsExactly(original.meta());
        assertThat(oldBitmap.rowIdOffset()).isZero();
        assertThat(oldBitmap.rowRangeSize()).isEqualTo(5);
        assertThat(oldBitmap.metadata()).containsExactly(9);
        assertThat(newBitmap.fieldId()).isEqualTo(4);
        assertThat(newBitmap.rowIdOffset()).isEqualTo(5);
        assertThat(newBitmap.rowRangeSize()).isEqualTo(6);
        assertThat(newBitmap.metadata()).containsExactly(8);
    }

    @Test
    void rejectsInvalidWrappedMetadata() {
        byte[] meta =
                CentroidIndexMeta.shard(new ResultEntry("f", 1, new byte[] {42}), 3, 0, 1).meta();
        assertThatThrownBy(() -> CentroidIndexMeta.decode(path, 10, 1, Arrays.copyOf(meta, 18)))
                .hasMessageContaining("Truncated");
        meta[8] = 2;
        assertThatThrownBy(() -> CentroidIndexMeta.decode(path, 10, 1, meta))
                .hasMessageContaining("version");
        meta[8] = 1;
        meta[9] = 2;
        assertThatThrownBy(() -> CentroidIndexMeta.decode(path, 10, 1, meta))
                .hasMessageContaining("role");
    }

    @Test
    void bitmapRoleAndExtraFieldsDescribeTheIndex() {
        ResultEntry bitmap =
                CentroidIndexMeta.scalarIndex(
                        new ResultEntry("bitmap", 3, new byte[] {9}), 4, 0, 5);
        CentroidIndexFile decoded =
                (CentroidIndexFile)
                        CentroidIndexMeta.decode(path, 100, bitmap.rowCount(), bitmap.meta());
        assertThat(decoded.scalarIndex()).isTrue();
        assertThat(decoded.routingModel()).isFalse();
        assertThat(decoded.fieldId()).isEqualTo(4);
        assertThatThrownBy(decoded::centroid).hasMessageContaining("Expected a centroid shard");
        assertThat(decoded.metadata()).containsExactly(9);
        assertThat(bitmap.meta()[8]).isEqualTo((byte) 1);

        ResultEntry emptyRouter = CentroidIndexMeta.router(new ResultEntry("router", 0, null), 0);
        GlobalIndexMeta meta = new GlobalIndexMeta(0, 9, 1, new int[] {2}, emptyRouter.meta());
        assertThat(CentroidIndexMeta.hasScalarFields(meta)).isTrue();
        assertThat(
                        CentroidIndexMeta.hasScalarFields(
                                new GlobalIndexMeta(0, 9, 1, null, emptyRouter.meta())))
                .isFalse();
        assertThat(CentroidIndexMeta.matchesIndexFields(meta, Collections.singletonList(1)))
                .isTrue();
        assertThat(CentroidIndexMeta.matchesIndexFields(meta, Collections.singletonList(2)))
                .isFalse();
        GlobalIndexMeta composite = new GlobalIndexMeta(0, 9, 1, new int[] {2}, null);
        assertThat(CentroidIndexMeta.matchesIndexFields(composite, Collections.singletonList(1)))
                .isFalse();
    }

    @Test
    void emptyRangeKeepsFieldRolesOnlyUntilTheFirstScalarFiles() {
        byte[] metric = new byte[] {'l', '2'};
        byte[] router = CentroidIndexMeta.router(new ResultEntry("router", 0, metric), 2).meta();
        int[] fields = new int[] {3, 7};
        assertThat(CentroidIndexMeta.withEmptyRangeTypes(router, fields, Collections.emptyMap()))
                .isSameAs(router);
        byte[] empty =
                CentroidIndexMeta.withEmptyRangeTypes(
                        router, fields, Collections.singletonMap(7, TextMatch.INDEX_TYPE));
        assertThat(empty).hasSize(router.length + 3).endsWith((byte) 0, (byte) 'B', (byte) 'T');
        assertThat(CentroidIndexMeta.decode(path, 40, 0, empty).metadata()).containsExactly(metric);
        IndexFileMeta file =
                new IndexFileMeta(
                        "ivf-flat",
                        "router",
                        40,
                        0,
                        new GlobalIndexMeta(1, 9, 1, fields, empty),
                        null);
        assertThat(CentroidIndexMeta.extraFieldIndexTypes(Collections.singletonList(file)))
                .containsExactlyEntriesOf(Collections.singletonMap(7, TextMatch.INDEX_TYPE));
        assertThat(CentroidIndexMeta.withEmptyRangeTypes(empty, fields, Collections.emptyMap()))
                .containsExactly(router);
        empty[empty.length - 1] = 'X';
        assertThatThrownBy(
                        () ->
                                CentroidIndexMeta.extraFieldIndexTypes(
                                        Collections.singletonList(file)))
                .hasMessageContaining("Invalid centroid scalar type");
    }

    @Test
    void fullTextUsesItsOwnRoleInV1() {
        ResultEntry index =
                CentroidIndexMeta.fullTextIndex(
                        new ResultEntry("text", 2, new byte[] {'{', '}'}), 7, 3, 4);
        assertThat(index.meta()[8]).isEqualTo((byte) 1);
        assertThat(index.meta()[9]).isEqualTo((byte) 'T');
        CentroidIndexFile decoded =
                (CentroidIndexFile) CentroidIndexMeta.decode(path, 100, 2, index.meta());
        assertThat(decoded.scalarIndex()).isTrue();
        assertThat(decoded.scalarIndexType()).isEqualTo(TextMatch.INDEX_TYPE);
        assertThat(decoded.fieldId()).isEqualTo(7);
        assertThat(decoded.rowIdOffset()).isEqualTo(3);
        assertThat(decoded.rowRangeSize()).isEqualTo(4);
        assertThat(decoded.metadata()).containsExactly((byte) '{', (byte) '}');
    }
}
