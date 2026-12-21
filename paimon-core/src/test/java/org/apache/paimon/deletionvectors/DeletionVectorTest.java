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

package org.apache.paimon.deletionvectors;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.fs.Path;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.FileRecordReader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import javax.annotation.Nullable;

import java.io.ByteArrayInputStream;
import java.io.DataInputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.util.Arrays;
import java.util.HashSet;
import java.util.Random;
import java.util.concurrent.ThreadLocalRandom;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** Test for {@link DeletionVector}. */
public class DeletionVectorTest {

    @Test
    public void testApplyDeletionFileRecordIteratorUsesProvidedJudger() throws Exception {
        DeletionVector deletionVector = new BitmapDeletionVector();
        deletionVector.checkedDelete(12);
        deletionVector.checkedDelete(14);

        ApplyDeletionFileRecordIterator iterator =
                new ApplyDeletionFileRecordIterator(
                        new TestingFileRecordIterator(5),
                        position -> deletionVector.isDeleted(10 + position));

        assertThat(iterator.deletionVector().isDeleted(2)).isTrue();
        assertThat(iterator.deletionVector().isDeleted(4)).isTrue();
        assertThat(iterator.deletionVector().isDeleted(12)).isFalse();

        assertThat(iterator.next().getInt(0)).isEqualTo(0);
        assertThat(iterator.next().getInt(0)).isEqualTo(1);
        assertThat(iterator.next().getInt(0)).isEqualTo(3);
        assertThat(iterator.next()).isNull();
    }

    @Test
    public void testApplyDeletionFileRecordIteratorSkip() throws Exception {
        DeletionVector deletionVector = new BitmapDeletionVector();
        deletionVector.checkedDelete(1);
        deletionVector.checkedDelete(3);

        ApplyDeletionFileRecordIterator iterator =
                new ApplyDeletionFileRecordIterator(
                        new TestingFileRecordIterator(5), deletionVector::isDeleted);

        assertThat(iterator.skip()).isTrue();
        assertThat(iterator.returnedPosition()).isZero();
        assertThat(iterator.skip()).isTrue();
        assertThat(iterator.returnedPosition()).isEqualTo(2L);
        assertThat(iterator.next().getInt(0)).isEqualTo(4);
        assertThat(iterator.skip()).isFalse();
    }

    @Test
    public void testApplyDeletionVectorReaderUsesOffsetAwareJudger() throws Exception {
        DeletionVector deletionVector = new BitmapDeletionVector();
        deletionVector.checkedDelete(12);
        deletionVector.checkedDelete(14);

        ApplyDeletionVectorReader reader =
                new ApplyDeletionVectorReader(
                        new TestingFileRecordReader(new TestingFileRecordIterator(5)),
                        deletionVector,
                        10);

        assertThat(reader.deletionVector().isDeleted(2)).isTrue();
        assertThat(reader.deletionVector().isDeleted(4)).isTrue();
        assertThat(reader.deletionVector().isDeleted(12)).isFalse();

        FileRecordIterator<InternalRow> batch = reader.readBatch();
        assertThat(batch).isInstanceOf(ApplyDeletionFileRecordIterator.class);
        ApplyDeletionFileRecordIterator iterator = (ApplyDeletionFileRecordIterator) batch;
        assertThat(iterator.deletionVector()).isSameAs(reader.deletionVector());

        assertThat(iterator.next().getInt(0)).isEqualTo(0);
        assertThat(iterator.next().getInt(0)).isEqualTo(1);
        assertThat(iterator.next().getInt(0)).isEqualTo(3);
        assertThat(iterator.next()).isNull();
    }

    @Test
    public void testBitmapDeletionVector() {
        HashSet<Integer> toDelete = new HashSet<>();
        Random random = new Random();
        for (int i = 0; i < 10000; i++) {
            toDelete.add(random.nextInt());
        }
        HashSet<Integer> notDelete = new HashSet<>();
        for (int i = 0; i < 10000; i++) {
            if (!toDelete.contains(i)) {
                notDelete.add(i);
            }
        }

        DeletionVector deletionVector = new BitmapDeletionVector();
        assertThat(deletionVector.isEmpty()).isTrue();

        for (Integer i : toDelete) {
            assertThat(deletionVector.checkedDelete(i)).isTrue();
            assertThat(deletionVector.checkedDelete(i)).isFalse();
        }
        DeletionVector deserializedDeletionVector =
                DeletionVector.deserializeFromBytes(
                        DeletionVector.serializeToBytes(deletionVector));

        assertThat(deletionVector.isEmpty()).isFalse();
        assertThat(deserializedDeletionVector.isEmpty()).isFalse();
        for (Integer i : toDelete) {
            assertThat(deletionVector.isDeleted(i)).isTrue();
            assertThat(deserializedDeletionVector.isDeleted(i)).isTrue();
        }
        for (Integer i : notDelete) {
            assertThat(deletionVector.isDeleted(i)).isFalse();
            assertThat(deserializedDeletionVector.isDeleted(i)).isFalse();
        }
    }

    @Test
    public void testBitmap64DeletionVector() {
        HashSet<Long> toDelete = new HashSet<>();
        for (int i = 0; i < 10000; i++) {
            toDelete.add(ThreadLocalRandom.current().nextLong(Integer.MAX_VALUE * 2L));
        }
        toDelete.add(1L);
        HashSet<Long> notDelete = new HashSet<>();
        for (long i = 0; i < 10000; i++) {
            if (!toDelete.contains(i)) {
                notDelete.add(i);
            }
        }

        DeletionVector deletionVector = new Bitmap64DeletionVector();
        assertThat(deletionVector.isEmpty()).isTrue();

        for (Long i : toDelete) {
            assertThat(deletionVector.checkedDelete(i)).isTrue();
            assertThat(deletionVector.checkedDelete(i)).isFalse();
        }
        DeletionVector deserializedDeletionVector =
                DeletionVector.deserializeFromBytes(
                        DeletionVector.serializeToBytes(deletionVector));

        assertThat(deletionVector.isEmpty()).isFalse();
        assertThat(deserializedDeletionVector.isEmpty()).isFalse();
        for (Long i : toDelete) {
            assertThat(deletionVector.isDeleted(i)).isTrue();
            assertThat(deserializedDeletionVector.isDeleted(i)).isTrue();
        }
        for (Long i : notDelete) {
            assertThat(deletionVector.isDeleted(i)).isFalse();
            assertThat(deserializedDeletionVector.isDeleted(i)).isFalse();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRangeDeletionAcrossBitmapBoundary(boolean bitmap64) {
        DeletionVector vector =
                bitmap64 ? new Bitmap64DeletionVector() : new BitmapDeletionVector();
        long boundary = bitmap64 ? 1L << Integer.SIZE : 1L << Short.SIZE;
        vector.delete(boundary - 1);
        vector.delete(boundary);
        vector.delete(boundary + 2);

        assertThat(vector.isRangeDeleted(boundary - 1, boundary + 1)).isTrue();
        assertThat(vector.isRangeDeleted(boundary - 1, boundary + 3)).isFalse();
        assertThat(vector.isRangeDeleted(boundary + 2, boundary + 3)).isTrue();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRangeCardinalityAcrossBitmapBoundary(boolean bitmap64) {
        DeletionVector vector =
                bitmap64 ? new Bitmap64DeletionVector() : new BitmapDeletionVector();
        assertThat(vector.rangeCardinality(0L, 100L)).isZero();

        long boundary = bitmap64 ? 1L << Integer.SIZE : 1L << Short.SIZE;
        vector.delete(0L);
        vector.delete(boundary - 1L);
        vector.delete(boundary);
        vector.delete(boundary + 2L);
        vector.delete(boundary + 10L);

        assertThat(vector.rangeCardinality(0L, 0L)).isZero();
        assertThat(vector.rangeCardinality(10L, 5L)).isZero();
        assertThat(vector.rangeCardinality(0L, 1L)).isEqualTo(1L);
        assertThat(vector.rangeCardinality(boundary - 1L, boundary + 1L)).isEqualTo(2L);
        assertThat(vector.rangeCardinality(boundary - 1L, boundary + 3L)).isEqualTo(3L);
        assertThat(vector.rangeCardinality(boundary, boundary + 11L)).isEqualTo(3L);
        assertThat(vector.rangeCardinality(0L, boundary + 11L)).isEqualTo(5L);
        assertThat(vector.rangeCardinality(0L, Long.MAX_VALUE)).isEqualTo(5L);
        assertThat(vector.rangeCardinality(boundary + 11L, Long.MAX_VALUE)).isZero();
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRejectCorruptedChecksum(boolean bitmap64) {
        byte[] serialized = serializeDeletionVector(bitmap64);
        serialized[serialized.length - 1] ^= 1;

        assertThatThrownBy(
                        () ->
                                readDeletionVector(
                                        serialized, serializedLength(serialized, bitmap64)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Invalid deletion vector checksum");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRejectCorruptedPayload(boolean bitmap64) {
        byte[] serialized = serializeDeletionVector(bitmap64);
        serialized[
                        Bitmap64DeletionVector.LENGTH_SIZE_BYTES
                                + Bitmap64DeletionVector.MAGIC_NUMBER_SIZE_BYTES] ^=
                1;

        assertThatThrownBy(
                        () ->
                                readDeletionVector(
                                        serialized, serializedLength(serialized, bitmap64)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Invalid deletion vector checksum");
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    public void testRejectTruncatedChecksum(boolean bitmap64) {
        byte[] serialized = serializeDeletionVector(bitmap64);
        long length = serializedLength(serialized, bitmap64);
        byte[] truncated = Arrays.copyOf(serialized, serialized.length - 1);

        assertThatThrownBy(() -> readDeletionVector(truncated, length))
                .isInstanceOf(IOException.class);
    }

    @Test
    public void testRejectInvalidBitmapLength() {
        byte[] serialized = serializeDeletionVector(false);
        ByteBuffer.wrap(serialized).putInt(BitmapDeletionVector.MAGIC_NUMBER_SIZE_BYTES - 1);

        assertThatThrownBy(() -> readDeletionVector(serialized, null))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Invalid deletion vector bitmap length");
    }

    @Test
    public void testBitmapDeletionVectorTo64() {
        HashSet<Integer> toDelete = new HashSet<>();
        for (int i = 0; i < 10000; i++) {
            toDelete.add(ThreadLocalRandom.current().nextInt(Integer.MAX_VALUE));
        }
        HashSet<Integer> notDelete = new HashSet<>();
        for (int i = 0; i < 10000; i++) {
            if (!toDelete.contains(i)) {
                notDelete.add(i);
            }
        }

        BitmapDeletionVector deletionVector = new BitmapDeletionVector();
        assertThat(deletionVector.isEmpty()).isTrue();

        for (Integer i : toDelete) {
            assertThat(deletionVector.checkedDelete(i)).isTrue();
            assertThat(deletionVector.checkedDelete(i)).isFalse();
        }

        DeletionVector bitmap64DeletionVector =
                Bitmap64DeletionVector.fromBitmapDeletionVector(deletionVector);

        assertThat(bitmap64DeletionVector.isEmpty()).isFalse();

        for (Integer i : toDelete) {
            assertThat(deletionVector.isDeleted(i)).isTrue();
            assertThat(bitmap64DeletionVector.isDeleted(i)).isTrue();
        }
        for (Integer i : notDelete) {
            assertThat(deletionVector.isDeleted(i)).isFalse();
            assertThat(bitmap64DeletionVector.isDeleted(i)).isFalse();
        }
    }

    @Test
    public void testMergeBitmap32IntoBitmap64() throws IOException {
        BitmapDeletionVector empty32 = new BitmapDeletionVector();
        Bitmap64DeletionVector empty64 = new Bitmap64DeletionVector();
        empty64.merge(empty32);
        assertThat(empty64.isEmpty()).isTrue();
        assertThat(empty64).isEqualTo(new Bitmap64DeletionVector());
        assertThat(Bitmap64DeletionVector.fromBitmapDeletionVector(empty32))
                .isEqualTo(new Bitmap64DeletionVector());

        long highPos = (long) Integer.MAX_VALUE + 100L;
        Bitmap64DeletionVector target = new Bitmap64DeletionVector();
        target.delete(10L);
        target.delete(highPos);

        BitmapDeletionVector source = new BitmapDeletionVector();
        source.delete(5L);
        source.delete(10L);

        target.merge(source);
        assertThat(target.getCardinality()).isEqualTo(3L);
        assertThat(target.isDeleted(5L)).isTrue();
        assertThat(target.isDeleted(10L)).isTrue();
        assertThat(target.isDeleted(highPos)).isTrue();

        byte[] serialized = DeletionVector.serializeToBytes(target);
        DeletionVector deserialized =
                readDeletionVector(serialized, serializedLength(serialized, true));
        assertThat(deserialized).isInstanceOf(Bitmap64DeletionVector.class);
        assertThat(deserialized.isDeleted(5L)).isTrue();
        assertThat(deserialized.isDeleted(10L)).isTrue();
        assertThat(deserialized.isDeleted(highPos)).isTrue();
    }

    @Test
    public void testStaticMergeAcrossBitmapTypes() {
        long highPos = (long) Integer.MAX_VALUE + 42L;

        // (64, 32)
        Bitmap64DeletionVector dv64 = new Bitmap64DeletionVector();
        dv64.delete(highPos);
        BitmapDeletionVector dv32 = new BitmapDeletionVector();
        dv32.delete(7L);
        DeletionVector merged64First = DeletionVector.merge(dv64, dv32);
        assertThat(merged64First).isSameAs(dv64);
        assertThat(merged64First.isDeleted(7L)).isTrue();
        assertThat(merged64First.isDeleted(highPos)).isTrue();

        // (32, 64)
        BitmapDeletionVector first32 = new BitmapDeletionVector();
        first32.delete(3L);
        Bitmap64DeletionVector second64 = new Bitmap64DeletionVector();
        second64.delete(highPos);
        DeletionVector merged32First = DeletionVector.merge(first32, second64);
        assertThat(merged32First).isInstanceOf(Bitmap64DeletionVector.class);
        assertThat(merged32First.isDeleted(3L)).isTrue();
        assertThat(merged32First.isDeleted(highPos)).isTrue();

        // (32, 32)
        BitmapDeletionVector left32 = new BitmapDeletionVector();
        left32.delete(1L);
        BitmapDeletionVector right32 = new BitmapDeletionVector();
        right32.delete(2L);
        DeletionVector merged32 = DeletionVector.merge(left32, right32);
        assertThat(merged32).isInstanceOf(BitmapDeletionVector.class);
        assertThat(merged32.isDeleted(1L)).isTrue();
        assertThat(merged32.isDeleted(2L)).isTrue();

        // (64, 64)
        Bitmap64DeletionVector left64 = new Bitmap64DeletionVector();
        left64.delete(1L);
        Bitmap64DeletionVector right64 = new Bitmap64DeletionVector();
        right64.delete(highPos);
        DeletionVector merged64 = DeletionVector.merge(left64, right64);
        assertThat(merged64).isInstanceOf(Bitmap64DeletionVector.class);
        assertThat(merged64.isDeleted(1L)).isTrue();
        assertThat(merged64.isDeleted(highPos)).isTrue();
    }

    private static byte[] serializeDeletionVector(boolean bitmap64) {
        DeletionVector deletionVector =
                bitmap64 ? new Bitmap64DeletionVector() : new BitmapDeletionVector();
        deletionVector.delete(1);
        deletionVector.delete(10);
        return DeletionVector.serializeToBytes(deletionVector);
    }

    private static long serializedLength(byte[] serialized, boolean bitmap64) {
        return bitmap64 ? serialized.length : ByteBuffer.wrap(serialized).getInt();
    }

    private static DeletionVector readDeletionVector(byte[] serialized, @Nullable Long length)
            throws IOException {
        return DeletionVector.read(
                new DataInputStream(new ByteArrayInputStream(serialized)), length);
    }

    private static class TestingFileRecordIterator implements FileRecordIterator<InternalRow> {

        private final int rows;
        private int nextPosition;
        private int returnedPosition = -1;

        private TestingFileRecordIterator(int rows) {
            this.rows = rows;
        }

        @Override
        public long returnedPosition() {
            return returnedPosition;
        }

        @Override
        public Path filePath() {
            return new Path("/tmp/testing");
        }

        @Nullable
        @Override
        public InternalRow next() throws IOException {
            if (nextPosition >= rows) {
                return null;
            }
            returnedPosition = nextPosition++;
            return GenericRow.of(returnedPosition);
        }

        @Override
        public boolean skip() {
            if (nextPosition >= rows) {
                return false;
            }
            returnedPosition = nextPosition++;
            return true;
        }

        @Override
        public void releaseBatch() {}
    }

    private static class TestingFileRecordReader implements FileRecordReader<InternalRow> {

        private final FileRecordIterator<InternalRow> iterator;
        private boolean returned;

        private TestingFileRecordReader(FileRecordIterator<InternalRow> iterator) {
            this.iterator = iterator;
        }

        @Nullable
        @Override
        public FileRecordIterator<InternalRow> readBatch() {
            if (returned) {
                return null;
            }
            returned = true;
            return iterator;
        }

        @Override
        public void close() {}
    }
}
