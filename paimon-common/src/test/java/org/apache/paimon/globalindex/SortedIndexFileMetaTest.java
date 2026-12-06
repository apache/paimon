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

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.btree.BTreeGlobalIndexer;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.memory.MemorySliceOutput;
import org.apache.paimon.options.Options;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.VarCharType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.util.Collections;
import java.util.List;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link SortedIndexFileMeta}. */
class SortedIndexFileMetaTest {

    @TempDir private java.nio.file.Path tempPath;

    @Test
    void testChildCoverageExtension() {
        byte[] first = {1};
        byte[] last = {9};
        SortedIndexFileMeta legacy = new SortedIndexFileMeta(first, last, false, null);
        assertThat(roundTrip(legacy).indexedChildFieldIds()).isNull();
        SortedIndexFileMeta extended =
                new SortedIndexFileMeta(first, last, false, new int[] {10, 12});
        assertThat(roundTrip(extended).indexedChildFieldIds()).containsExactly(10, 12);
        assertThat(java.util.Arrays.copyOf(extended.serialize(), legacy.serialize().length))
                .isEqualTo(legacy.serialize());
        int[] copy = extended.indexedChildFieldIds();
        copy[0] = 99;
        assertThat(extended.indexedChildFieldIds()).containsExactly(10, 12);
    }

    @Test
    void testTruncatedChildCoverageHeader() {
        byte[] base =
                new SortedIndexFileMeta(new byte[] {1}, new byte[] {9}, false, null).serialize();
        byte[] extended =
                new SortedIndexFileMeta(new byte[] {1}, new byte[] {9}, false, new int[] {10})
                        .serialize();
        for (int remaining = 1; remaining < 8; remaining++) {
            byte[] truncated = java.util.Arrays.copyOf(extended, base.length + remaining);
            assertThatThrownBy(() -> SortedIndexFileMeta.deserialize(truncated))
                    .isInstanceOf(IllegalArgumentException.class)
                    .hasMessageContaining("Truncated multivalue child metadata header");
        }
    }

    @Test
    void testBinaryKeyOrdering() {
        KeySerializer serializer = KeySerializer.create(org.apache.paimon.types.DataTypes.BYTES());
        byte[] key = {0, (byte) 255, 1};
        assertThat(
                        (byte[])
                                serializer.deserialize(
                                        org.apache.paimon.memory.MemorySlice.wrap(
                                                serializer.serialize(key))))
                .isEqualTo(key);
        assertThat(
                        serializer
                                .createComparator()
                                .compare(
                                        serializer.serialize(new byte[] {127}),
                                        serializer.serialize(new byte[] {(byte) 128})))
                .isNegative();
    }

    @Test
    void testEmptyFirstKey() {
        byte[] lastKey = new byte[] {1, 2, 3};

        SortedIndexFileMeta meta =
                roundTrip(new SortedIndexFileMeta(new byte[0], lastKey, false, null));

        assertThat(meta.getFirstKey()).isEmpty();
        assertThat(meta.getLastKey()).containsExactly(lastKey);
        assertThat(meta.hasNulls()).isFalse();
        assertThat(meta.onlyNulls()).isFalse();
    }

    @Test
    void testEmptyFirstAndLastKeyWithNulls() {
        SortedIndexFileMeta meta =
                roundTrip(new SortedIndexFileMeta(new byte[0], new byte[0], true, null));

        assertThat(meta.getFirstKey()).isEmpty();
        assertThat(meta.getLastKey()).isEmpty();
        assertThat(meta.hasNulls()).isTrue();
        assertThat(meta.onlyNulls()).isFalse();
    }

    @Test
    void testOnlyNulls() {
        SortedIndexFileMeta meta = roundTrip(new SortedIndexFileMeta(null, null, true, null));

        assertThat(meta.getFirstKey()).isNull();
        assertThat(meta.getLastKey()).isNull();
        assertThat(meta.hasNulls()).isTrue();
        assertThat(meta.onlyNulls()).isTrue();
    }

    @Test
    void testWriterEmptyStringKeyWithNulls() throws Exception {
        List<ResultEntry> results =
                writeVarCharIndex(
                        null, BinaryString.fromString(""), BinaryString.fromString("abc"));

        SortedIndexFileMeta meta = SortedIndexFileMeta.deserialize(results.get(0).meta());

        assertThat(meta.getFirstKey()).isEmpty();
        assertThat(meta.getLastKey()).containsExactly(BinaryString.fromString("abc").toBytes());
        assertThat(meta.hasNulls()).isTrue();
        assertThat(meta.onlyNulls()).isFalse();
    }

    @Test
    void testLegacyAmbiguousNullBounds() {
        SortedIndexFileMeta meta =
                SortedIndexFileMeta.deserialize(legacyMetaBytes(new byte[0], new byte[0], true));

        assertThat(meta.getFirstKey()).isNull();
        assertThat(meta.getLastKey()).isNull();
        assertThat(meta.hasNulls()).isTrue();
        assertThat(meta.onlyNulls()).isFalse();
        assertThat(meta.hasAmbiguousNullBounds()).isTrue();
        assertThat(meta.serialize())
                .containsExactly(legacyMetaBytes(new byte[0], new byte[0], true));
        assertThat(roundTrip(meta).hasAmbiguousNullBounds()).isTrue();
    }

    @Test
    void testLegacyEmptyFirstKey() {
        byte[] lastKey = new byte[] {1, 2, 3};

        SortedIndexFileMeta meta =
                SortedIndexFileMeta.deserialize(legacyMetaBytes(new byte[0], lastKey, false));

        assertThat(meta.getFirstKey()).isEmpty();
        assertThat(meta.getLastKey()).containsExactly(lastKey);
        assertThat(meta.hasNulls()).isFalse();
        assertThat(meta.onlyNulls()).isFalse();
    }

    @Test
    void testLegacyEmptyFirstAndLastKeyWithoutNulls() {
        SortedIndexFileMeta meta =
                SortedIndexFileMeta.deserialize(legacyMetaBytes(new byte[0], new byte[0], false));

        assertThat(meta.getFirstKey()).isEmpty();
        assertThat(meta.getLastKey()).isEmpty();
        assertThat(meta.hasNulls()).isFalse();
        assertThat(meta.onlyNulls()).isFalse();
    }

    private SortedIndexFileMeta roundTrip(SortedIndexFileMeta meta) {
        return SortedIndexFileMeta.deserialize(meta.serialize());
    }

    private byte[] legacyMetaBytes(byte[] firstKey, byte[] lastKey, boolean hasNulls) {
        MemorySliceOutput output = new MemorySliceOutput(firstKey.length + lastKey.length + 9);
        output.writeInt(firstKey.length);
        output.writeBytes(firstKey);
        output.writeInt(lastKey.length);
        output.writeBytes(lastKey);
        output.writeByte(hasNulls ? 1 : 0);
        return output.toSlice().copyBytes();
    }

    private List<ResultEntry> writeVarCharIndex(Object... keys) throws IOException {
        FileIO fileIO = LocalFileIO.create();
        GlobalIndexFileWriter fileWriter =
                new GlobalIndexFileWriter() {
                    @Override
                    public String newFilePath(String prefix) {
                        return new Path(new Path(tempPath.toUri()), "test-btree-" + prefix)
                                .toString();
                    }

                    @Override
                    public PositionOutputStream newOutputStream(String filePath)
                            throws IOException {
                        return fileIO.newOutputStream(new Path(filePath), true);
                    }
                };
        GlobalIndexSingleColumnWriter indexWriter =
                new BTreeGlobalIndexer(
                                Collections.singletonList(
                                        new DataField(
                                                1,
                                                "testField",
                                                new VarCharType(VarCharType.MAX_LENGTH))),
                                new Options())
                        .createWriter(fileWriter);
        for (int index = 0; index < keys.length; index++) {
            indexWriter.write(keys[index], index);
        }
        List<ResultEntry> results = indexWriter.finish();
        assertThat(results).hasSize(1);
        return results;
    }
}
