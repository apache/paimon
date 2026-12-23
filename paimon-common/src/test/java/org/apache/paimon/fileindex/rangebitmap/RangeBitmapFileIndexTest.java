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

package org.apache.paimon.fileindex.rangebitmap;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.fileindex.FileIndexReader;
import org.apache.paimon.fileindex.FileIndexResult;
import org.apache.paimon.fileindex.FileIndexWriter;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.fs.ByteArraySeekableStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.SortValue;
import org.apache.paimon.predicate.TopN;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.RoaringBitmap32;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Comparator;
import java.util.HashSet;
import java.util.List;
import java.util.Objects;
import java.util.Random;
import java.util.Set;

import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_FIRST;
import static org.apache.paimon.predicate.SortValue.NullOrdering.NULLS_LAST;
import static org.apache.paimon.predicate.SortValue.SortDirection.ASCENDING;
import static org.apache.paimon.predicate.SortValue.SortDirection.DESCENDING;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** test for {@link RangeBitmapFileIndex}. */
public class RangeBitmapFileIndexTest {

    private static final int ROW_COUNT = 10000;
    private static final int BOUND = 1000000;

    @Test
    public void testChunkSizeBeyondIntRangeRejected() {
        VarCharType varCharType = new VarCharType();

        // the boundary is the whole guard: one byte past int range is rejected, int range itself
        // is accepted. "2g" and "4g" would both only re-test the same comparison
        Options justPastIntRange = new Options();
        justPastIntRange.setString(RangeBitmapFileIndex.CHUNK_SIZE, "2147483648 bytes");
        assertThatThrownBy(
                        () ->
                                new RangeBitmapFileIndex(varCharType, justPastIntRange)
                                        .createWriter())
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("chunk-size");

        Options atIntRange = new Options();
        atIntRange.setString(RangeBitmapFileIndex.CHUNK_SIZE, "2147483647 bytes");
        assertThat(new RangeBitmapFileIndex(varCharType, atIntRange).createWriter()).isNotNull();

        // a large but in-range chunk size still writes and serializes
        Options valid = new Options();
        valid.setString(RangeBitmapFileIndex.CHUNK_SIZE, "16mb");
        FileIndexWriter writer = new RangeBitmapFileIndex(varCharType, valid).createWriter();
        writer.write(BinaryString.fromString("a"));
        writer.write(BinaryString.fromString("b"));
        assertThat(writer.serializedBytes()).isNotEmpty();
    }

    @RepeatedTest(10)
    public void test() {
        String prefix = "hello-";
        VarCharType varCharType = new VarCharType();
        FieldRef fieldRef = new FieldRef(0, "", varCharType);

        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(varCharType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();

        Random random = new Random();
        List<Pair<Integer, BinaryString>> pairs = new ArrayList<>();
        for (int i = 0; i < ROW_COUNT; i++) {
            BinaryString value =
                    random.nextBoolean()
                            ? BinaryString.fromString(prefix + random.nextInt(BOUND))
                            : null;
            pairs.add(Pair.of(i, value));
            writer.writeRecord(value);
        }

        // build index
        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);

        // test eq
        for (int i = 0; i < 10; i++) {
            BinaryString predicate = BinaryString.fromString(prefix + random.nextInt(BOUND));
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (Objects.equals(value, predicate)) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, predicate)).get())
                    .isEqualTo(bitmap);
        }

        // test eq but value not exists
        for (int i = 0; i < 10; i++) {
            BinaryString predicate = BinaryString.fromString(prefix);
            assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, predicate)).get())
                    .isEqualTo(new RoaringBitmap32());
        }

        // test neq
        for (int i = 0; i < 10; i++) {
            BinaryString predicate = BinaryString.fromString(prefix + random.nextInt(BOUND));
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (value != null && !Objects.equals(value, predicate)) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(((BitmapIndexResult) reader.visitNotEqual(fieldRef, predicate)).get())
                    .isEqualTo(bitmap);
        }

        // test lt
        for (int i = 0; i < 10; i++) {
            BinaryString predicate = BinaryString.fromString(prefix + random.nextInt(BOUND));
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (value != null && value.compareTo(predicate) < 0) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(((BitmapIndexResult) reader.visitLessThan(fieldRef, predicate)).get())
                    .isEqualTo(bitmap);
        }

        // test lte
        for (int i = 0; i < 10; i++) {
            BinaryString predicate = BinaryString.fromString(prefix + random.nextInt(BOUND));
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (value != null && value.compareTo(predicate) <= 0) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(((BitmapIndexResult) reader.visitLessOrEqual(fieldRef, predicate)).get())
                    .isEqualTo(bitmap);
        }

        // test gt
        for (int i = 0; i < 10; i++) {
            BinaryString predicate = BinaryString.fromString(prefix + random.nextInt(BOUND));
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (value != null && value.compareTo(predicate) > 0) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(((BitmapIndexResult) reader.visitGreaterThan(fieldRef, predicate)).get())
                    .isEqualTo(bitmap);
        }

        // test gte
        for (int i = 0; i < 10; i++) {
            BinaryString predicate = BinaryString.fromString(prefix + random.nextInt(BOUND));
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (value != null && value.compareTo(predicate) >= 0) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(((BitmapIndexResult) reader.visitGreaterOrEqual(fieldRef, predicate)).get())
                    .isEqualTo(bitmap);
        }

        // test in
        for (int i = 0; i < 10; i++) {
            int size = random.nextInt(5) + 3;
            Set<Object> literals = new HashSet<>();
            for (int j = 0; j < size; j++) {
                literals.add(BinaryString.fromString(prefix + random.nextInt(BOUND)));
            }
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (value != null && literals.contains(value)) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(
                            ((BitmapIndexResult)
                                            reader.visitIn(fieldRef, new ArrayList<>(literals)))
                                    .get())
                    .isEqualTo(bitmap);
        }

        // test not in
        for (int i = 0; i < 10; i++) {
            int size = random.nextInt(5) + 3;
            Set<Object> literals = new HashSet<>();
            for (int j = 0; j < size; j++) {
                literals.add(BinaryString.fromString(prefix + random.nextInt(BOUND)));
            }
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (value != null && !literals.contains(value)) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(
                            ((BitmapIndexResult)
                                            reader.visitNotIn(fieldRef, new ArrayList<>(literals)))
                                    .get())
                    .isEqualTo(bitmap);
        }

        // test is null
        {
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (value == null) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(((BitmapIndexResult) reader.visitIsNull(fieldRef)).get()).isEqualTo(bitmap);
        }

        // test is not null
        {
            RoaringBitmap32 bitmap = new RoaringBitmap32();
            for (Pair<Integer, BinaryString> pair : pairs) {
                BinaryString value = pair.getValue();
                if (value != null) {
                    bitmap.add(pair.getKey());
                }
            }
            assertThat(((BitmapIndexResult) reader.visitIsNotNull(fieldRef)).get())
                    .isEqualTo(bitmap);
        }

        Comparator<Pair<Integer, BinaryString>> nullLastCompactor =
                (x, y) -> {
                    if (x.getValue() == null && y.getValue() == null) {
                        return x.getKey().compareTo(y.getKey());
                    }
                    if (x.getValue() == null) {
                        return 1;
                    }
                    if (y.getValue() == null) {
                        return -1;
                    }
                    int result = x.getValue().compareTo(y.getValue());
                    if (result == 0) {
                        return -x.getKey().compareTo(y.getKey());
                    }
                    return result;
                };
        Comparator<Pair<Integer, BinaryString>> nullFirstCompactor =
                (x, y) -> {
                    if (x.getValue() == null && y.getValue() == null) {
                        return x.getKey().compareTo(y.getKey());
                    }
                    if (x.getValue() == null) {
                        return -1;
                    }
                    if (y.getValue() == null) {
                        return 1;
                    }
                    int result = x.getValue().compareTo(y.getValue());
                    if (result == 0) {
                        return -x.getKey().compareTo(y.getKey());
                    }
                    return result;
                };

        for (int i = 0; i < 10; i++) {
            int k = random.nextInt(ROW_COUNT);
            RoaringBitmap32 foundSet = new RoaringBitmap32();
            for (int j = 0; j < random.nextInt(BOUND); j++) {
                foundSet.add(random.nextInt(ROW_COUNT));
            }
            RoaringBitmap32 expected = new RoaringBitmap32();

            // test NULL_LAST without found set
            TopN topN = new TopN(fieldRef, ASCENDING, NULLS_LAST, k);
            pairs.stream()
                    .sorted(nullLastCompactor)
                    .limit(k)
                    .map(Pair::getKey)
                    .forEach(expected::add);
            RoaringBitmap32 actual = ((BitmapIndexResult) reader.visitTopN(topN, null)).get();
            assertThat(actual).isEqualTo(expected);

            // test NULL_LAST with found set
            expected.clear();
            topN = new TopN(fieldRef, ASCENDING, NULLS_LAST, k);
            pairs.stream()
                    .filter(pair -> foundSet.contains(pair.getKey()))
                    .sorted(nullLastCompactor)
                    .limit(k)
                    .map(Pair::getKey)
                    .forEach(expected::add);
            actual =
                    ((BitmapIndexResult)
                                    reader.visitTopN(topN, new BitmapIndexResult(() -> foundSet)))
                            .get();
            assertThat(actual).isEqualTo(expected);

            // test NULL_FIRST without found set
            expected.clear();
            topN = new TopN(fieldRef, ASCENDING, NULLS_FIRST, k);
            pairs.stream()
                    .sorted(nullFirstCompactor)
                    .limit(k)
                    .map(Pair::getKey)
                    .forEach(expected::add);
            actual = ((BitmapIndexResult) reader.visitTopN(topN, null)).get();
            assertThat(actual).isEqualTo(expected);

            // test NULL_FIRST with found set
            expected.clear();
            topN = new TopN(fieldRef, ASCENDING, NULLS_FIRST, k);
            pairs.stream()
                    .filter(pair -> foundSet.contains(pair.getKey()))
                    .sorted(nullFirstCompactor)
                    .limit(k)
                    .map(Pair::getKey)
                    .forEach(expected::add);
            actual =
                    ((BitmapIndexResult)
                                    reader.visitTopN(topN, new BitmapIndexResult(() -> foundSet)))
                            .get();
            assertThat(actual).isEqualTo(expected);
        }
    }

    @Test
    public void testSimple() {
        IntType intType = new IntType();
        FieldRef fieldRef = new FieldRef(0, "", intType);
        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();
        writer.writeRecord(1);
        writer.writeRecord(3);
        writer.writeRecord(5);
        writer.writeRecord(7);
        writer.writeRecord(9);
        writer.writeRecord(null);
        writer.writeRecord(null);
        writer.writeRecord(10);

        // build index
        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);

        // test eq
        assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, 1)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0));
        assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, 2)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf());
        assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, 3)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(1));
        assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, 4)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf());
        assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, 5)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(2));

        // test gt
        assertThat(((BitmapIndexResult) reader.visitGreaterThan(fieldRef, 0)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0, 1, 2, 3, 4, 7));
        assertThat(((BitmapIndexResult) reader.visitGreaterThan(fieldRef, 1)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(1, 2, 3, 4, 7));
        assertThat(((BitmapIndexResult) reader.visitGreaterThan(fieldRef, 6)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(3, 4, 7));
        assertThat(((BitmapIndexResult) reader.visitGreaterThan(fieldRef, 9)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(7));

        // test gte
        assertThat(((BitmapIndexResult) reader.visitGreaterOrEqual(fieldRef, 0)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0, 1, 2, 3, 4, 7));
        assertThat(((BitmapIndexResult) reader.visitGreaterOrEqual(fieldRef, 1)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0, 1, 2, 3, 4, 7));
        assertThat(((BitmapIndexResult) reader.visitGreaterOrEqual(fieldRef, 6)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(3, 4, 7));
        assertThat(((BitmapIndexResult) reader.visitGreaterOrEqual(fieldRef, 9)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(4, 7));

        // test bottomK
        BitmapIndexResult result =
                new BitmapIndexResult(() -> RoaringBitmap32.bitmapOf(0, 3, 4, 5));
        TopN bottomNullFirst = new TopN(fieldRef, ASCENDING, NULLS_FIRST, 3);
        assertThat(((BitmapIndexResult) reader.visitTopN(bottomNullFirst, null)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0, 5, 6));
        assertThat(((BitmapIndexResult) reader.visitTopN(bottomNullFirst, result)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0, 3, 5));

        TopN bottomNullLast = new TopN(fieldRef, ASCENDING, NULLS_LAST, 3);
        assertThat(((BitmapIndexResult) reader.visitTopN(bottomNullLast, null)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0, 1, 2));
        assertThat(((BitmapIndexResult) reader.visitTopN(bottomNullLast, result)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0, 3, 4));

        // test topK
        TopN topNullFirst = new TopN(fieldRef, DESCENDING, NULLS_FIRST, 3);
        assertThat(((BitmapIndexResult) reader.visitTopN(topNullFirst, null)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(5, 6, 7));
        assertThat(((BitmapIndexResult) reader.visitTopN(topNullFirst, result)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(3, 4, 5));

        TopN topNullLast = new TopN(fieldRef, DESCENDING, NULLS_LAST, 3);
        assertThat(((BitmapIndexResult) reader.visitTopN(topNullLast, null)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(3, 4, 7));
        assertThat(((BitmapIndexResult) reader.visitTopN(topNullLast, result)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0, 3, 4));
    }

    @Test
    public void testOnlyNulls() {
        IntType intType = new IntType();
        FieldRef fieldRef = new FieldRef(0, "", intType);
        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();
        for (int i = 0; i < 5; i++) {
            writer.writeRecord(null);
        }

        // build index
        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);

        // test is null
        assertThat(((BitmapIndexResult) reader.visitIsNull(fieldRef)).get())
                .isEqualTo(RoaringBitmap32.bitmapOfRange(0, 5));
        // test is not null
        assertThat(((BitmapIndexResult) reader.visitIsNotNull(fieldRef)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf());

        // test EQ
        assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, 0)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf());
        // test GT
        assertThat(((BitmapIndexResult) reader.visitGreaterThan(fieldRef, 0)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf());

        TopN topN = new TopN(fieldRef, ASCENDING, NULLS_FIRST, 1);
        assertThat(((BitmapIndexResult) reader.visitTopN(topN, null)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0));
        FieldRef fieldRef2 = new FieldRef(1, "col2", intType);
        TopN multiKeyTopN =
                new TopN(
                        Arrays.asList(
                                new SortValue(fieldRef, ASCENDING, NULLS_FIRST),
                                new SortValue(fieldRef2, ASCENDING, NULLS_LAST)),
                        1);
        assertThat(((BitmapIndexResult) reader.visitTopN(multiKeyTopN, null)).get())
                .isEqualTo(RoaringBitmap32.bitmapOfRange(0, 5));
    }

    @Test
    public void testBuildEmpty() {
        IntType intType = new IntType();
        FieldRef fieldRef = new FieldRef(0, "", intType);
        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();

        // build index
        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);

        // test is null
        assertThat(((BitmapIndexResult) reader.visitIsNull(fieldRef)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf());
        // test is not null
        assertThat(((BitmapIndexResult) reader.visitIsNotNull(fieldRef)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf());

        // test EQ
        assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, 0)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf());
        // test GT
        assertThat(((BitmapIndexResult) reader.visitGreaterThan(fieldRef, 0)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf());
    }

    @Test
    public void testTopNWithMultipleColumns() {
        IntType intType = new IntType();
        FieldRef fieldRef1 = new FieldRef(0, "col1", intType);
        FieldRef fieldRef2 = new FieldRef(1, "col2", intType);

        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();

        writer.writeRecord(10);
        writer.writeRecord(20);
        writer.writeRecord(30);
        writer.writeRecord(5);
        writer.writeRecord(15);

        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);

        List<SortValue> orders =
                Arrays.asList(
                        new SortValue(fieldRef1, ASCENDING, NULLS_LAST),
                        new SortValue(fieldRef2, DESCENDING, NULLS_LAST));
        TopN topN = new TopN(orders, 3);

        RoaringBitmap32 foundSet = RoaringBitmap32.bitmapOf(0, 1, 2, 3, 4);
        FileIndexResult result = reader.visitTopN(topN, new BitmapIndexResult(() -> foundSet));

        assertThat(result).isInstanceOf(BitmapIndexResult.class);
        RoaringBitmap32 actual = ((BitmapIndexResult) result).get();
        assertThat(actual).isEqualTo(RoaringBitmap32.bitmapOf(3, 0, 4)); // values: 5, 10, 15
    }

    @Test
    public void testTopNWithMultipleColumnsKeepsNullTies() {
        IntType intType = new IntType();
        FieldRef fieldRef1 = new FieldRef(0, "col1", intType);
        FieldRef fieldRef2 = new FieldRef(1, "col2", intType);

        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();

        writer.writeRecord(null);
        writer.writeRecord(null);
        writer.writeRecord(null);
        writer.writeRecord(7);
        writer.writeRecord(8);

        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);
        RoaringBitmap32 foundSet = RoaringBitmap32.bitmapOf(0, 1, 2, 3, 4);

        // col2 decides among the tied nulls, so all of them must survive the index selection
        List<SortValue> multiple =
                Arrays.asList(
                        new SortValue(fieldRef1, ASCENDING, NULLS_FIRST),
                        new SortValue(fieldRef2, DESCENDING, NULLS_FIRST));
        FileIndexResult result =
                reader.visitTopN(new TopN(multiple, 2), new BitmapIndexResult(() -> foundSet));
        assertThat(((BitmapIndexResult) result).get()).isEqualTo(RoaringBitmap32.bitmapOf(0, 1, 2));

        // a single order is exact, so the null group is still trimmed to the limit
        List<SortValue> single = Arrays.asList(new SortValue(fieldRef1, ASCENDING, NULLS_FIRST));
        result = reader.visitTopN(new TopN(single, 2), new BitmapIndexResult(() -> foundSet));
        assertThat(((BitmapIndexResult) result).get()).isEqualTo(RoaringBitmap32.bitmapOf(0, 1));

        // nulls sort last, so they tie while filling up the remaining limit
        List<SortValue> multipleNullsLast =
                Arrays.asList(
                        new SortValue(fieldRef1, ASCENDING, NULLS_LAST),
                        new SortValue(fieldRef2, DESCENDING, NULLS_LAST));
        result =
                reader.visitTopN(
                        new TopN(multipleNullsLast, 3), new BitmapIndexResult(() -> foundSet));
        assertThat(((BitmapIndexResult) result).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0, 1, 2, 3, 4));

        List<SortValue> singleNullsLast =
                Arrays.asList(new SortValue(fieldRef1, ASCENDING, NULLS_LAST));
        result =
                reader.visitTopN(
                        new TopN(singleNullsLast, 3), new BitmapIndexResult(() -> foundSet));
        assertThat(((BitmapIndexResult) result).get()).isEqualTo(RoaringBitmap32.bitmapOf(0, 3, 4));
    }

    @Test
    public void testAllowDuplicatesAscBoundary() {
        IntType intType = new IntType();
        FieldRef fieldRef1 = new FieldRef(0, "col1", intType);
        FieldRef fieldRef2 = new FieldRef(1, "col2", intType);

        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();
        writer.writeRecord(1);
        writer.writeRecord(1);
        writer.writeRecord(1);
        writer.writeRecord(2);
        writer.writeRecord(3);

        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);

        List<SortValue> orders =
                Arrays.asList(
                        new SortValue(fieldRef1, ASCENDING, NULLS_LAST),
                        new SortValue(fieldRef2, ASCENDING, NULLS_LAST));
        TopN topN = new TopN(orders, 2);

        RoaringBitmap32 foundSet = RoaringBitmap32.bitmapOf(0, 1, 2, 3, 4);
        RoaringBitmap32 actual =
                ((BitmapIndexResult) reader.visitTopN(topN, new BitmapIndexResult(() -> foundSet)))
                        .get();
        assertThat(actual).isEqualTo(RoaringBitmap32.bitmapOf(0, 1, 2));
    }

    @Test
    public void testAllowDuplicatesDescBoundary() {
        IntType intType = new IntType();
        FieldRef fieldRef1 = new FieldRef(0, "col1", intType);
        FieldRef fieldRef2 = new FieldRef(1, "col2", intType);

        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();
        writer.writeRecord(5);
        writer.writeRecord(4);
        writer.writeRecord(4);
        writer.writeRecord(4);
        writer.writeRecord(3);

        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);

        List<SortValue> orders =
                Arrays.asList(
                        new SortValue(fieldRef1, DESCENDING, NULLS_LAST),
                        new SortValue(fieldRef2, ASCENDING, NULLS_LAST));
        TopN topN = new TopN(orders, 2);

        RoaringBitmap32 foundSet = RoaringBitmap32.bitmapOf(0, 1, 2, 3, 4);
        RoaringBitmap32 actual =
                ((BitmapIndexResult) reader.visitTopN(topN, new BitmapIndexResult(() -> foundSet)))
                        .get();
        assertThat(actual).isEqualTo(RoaringBitmap32.bitmapOf(0, 1, 2, 3));
    }

    @Test
    public void testAllNullTopNRespectsFoundSetLimitAndStrict() {
        IntType intType = new IntType();
        FieldRef fieldRef1 = new FieldRef(0, "col1", intType);
        FieldRef fieldRef2 = new FieldRef(1, "col2", intType);

        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();
        for (int i = 0; i < 10; i++) {
            writer.writeRecord(null);
        }

        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);

        RoaringBitmap32 foundSet = RoaringBitmap32.bitmapOf(2, 5, 8);
        RoaringBitmap32 emptyFoundSet = new RoaringBitmap32();

        for (SortValue.SortDirection direction :
                new SortValue.SortDirection[] {ASCENDING, DESCENDING}) {
            for (SortValue.NullOrdering nullOrdering :
                    new SortValue.NullOrdering[] {NULLS_FIRST, NULLS_LAST}) {
                TopN strictTop2 = new TopN(fieldRef1, direction, nullOrdering, 2);
                TopN nonStrictTop2 =
                        new TopN(
                                Arrays.asList(
                                        new SortValue(fieldRef1, direction, nullOrdering),
                                        new SortValue(fieldRef2, ASCENDING, NULLS_LAST)),
                                2);
                TopN top0 = new TopN(fieldRef1, direction, nullOrdering, 0);
                TopN top10 = new TopN(fieldRef1, direction, nullOrdering, 10);

                assertThat(((BitmapIndexResult) reader.visitTopN(strictTop2, null)).get())
                        .isEqualTo(RoaringBitmap32.bitmapOf(0, 1));
                assertThat(
                                ((BitmapIndexResult)
                                                reader.visitTopN(
                                                        strictTop2,
                                                        new BitmapIndexResult(() -> foundSet)))
                                        .get())
                        .isEqualTo(RoaringBitmap32.bitmapOf(2, 5));
                assertThat(
                                ((BitmapIndexResult)
                                                reader.visitTopN(
                                                        nonStrictTop2,
                                                        new BitmapIndexResult(() -> foundSet)))
                                        .get())
                        .isEqualTo(RoaringBitmap32.bitmapOf(2, 5, 8));
                assertThat(
                                ((BitmapIndexResult)
                                                reader.visitTopN(
                                                        strictTop2,
                                                        new BitmapIndexResult(() -> emptyFoundSet)))
                                        .get())
                        .isEqualTo(new RoaringBitmap32());
                assertThat(((BitmapIndexResult) reader.visitTopN(top0, null)).get())
                        .isEqualTo(new RoaringBitmap32());
                assertThat(
                                ((BitmapIndexResult)
                                                reader.visitTopN(
                                                        top10,
                                                        new BitmapIndexResult(() -> foundSet)))
                                        .get())
                        .isEqualTo(RoaringBitmap32.bitmapOf(2, 5, 8));

                assertThat(foundSet).isEqualTo(RoaringBitmap32.bitmapOf(2, 5, 8));
                assertThat(emptyFoundSet).isEqualTo(new RoaringBitmap32());

                TopN negative = new TopN(fieldRef1, direction, nullOrdering, -1);
                assertThatThrownBy(
                                () -> ((BitmapIndexResult) reader.visitTopN(negative, null)).get())
                        .isInstanceOf(IllegalArgumentException.class);
            }
        }
    }

    @Test
    public void testTopNZeroAndEmptyFoundSetSafetyWithNonNullValues() {
        IntType intType = new IntType();
        FieldRef fieldRef1 = new FieldRef(0, "col1", intType);
        FieldRef fieldRef2 = new FieldRef(1, "col2", intType);

        RangeBitmapFileIndex bitmapFileIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter writer = bitmapFileIndex.createWriter();
        writer.writeRecord(null);
        writer.writeRecord(1);
        writer.writeRecord(2);
        writer.writeRecord(null);

        byte[] bytes = writer.serializedBytes();
        ByteArraySeekableStream stream = new ByteArraySeekableStream(bytes);
        FileIndexReader reader = bitmapFileIndex.createReader(stream, 0, bytes.length);

        TopN nonStrictZeroNullsFirst =
                new TopN(
                        Arrays.asList(
                                new SortValue(fieldRef1, ASCENDING, NULLS_FIRST),
                                new SortValue(fieldRef2, ASCENDING, NULLS_LAST)),
                        0);
        assertThat(((BitmapIndexResult) reader.visitTopN(nonStrictZeroNullsFirst, null)).get())
                .isEqualTo(new RoaringBitmap32());

        TopN nonStrictNullsFirst =
                new TopN(
                        Arrays.asList(
                                new SortValue(fieldRef1, ASCENDING, NULLS_FIRST),
                                new SortValue(fieldRef2, ASCENDING, NULLS_LAST)),
                        2);
        RoaringBitmap32 emptyFoundSet = new RoaringBitmap32();
        RoaringBitmap32 actual =
                ((BitmapIndexResult)
                                reader.visitTopN(
                                        nonStrictNullsFirst,
                                        new BitmapIndexResult(() -> emptyFoundSet)))
                        .get();
        assertThat(actual).isEqualTo(new RoaringBitmap32());
        assertThat(actual).isNotSameAs(emptyFoundSet);
        actual.add(1);
        assertThat(emptyFoundSet).isEqualTo(new RoaringBitmap32());

        TopN negative = new TopN(fieldRef1, DESCENDING, NULLS_FIRST, -1);
        assertThatThrownBy(() -> ((BitmapIndexResult) reader.visitTopN(negative, null)).get())
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    public void testNullLiteralPredicates() {
        VarCharType strType = new VarCharType();
        FieldRef strField = new FieldRef(0, "s", strType);
        RangeBitmapFileIndex strIndex = new RangeBitmapFileIndex(strType, new Options());
        FileIndexWriter strWriter = strIndex.createWriter();
        BinaryString a = BinaryString.fromString("a");
        BinaryString b = BinaryString.fromString("b");
        strWriter.writeRecord(a);
        strWriter.writeRecord(null);
        strWriter.writeRecord(b);
        byte[] strBytes = strWriter.serializedBytes();
        FileIndexReader strReader =
                strIndex.createReader(new ByteArraySeekableStream(strBytes), 0, strBytes.length);
        assertNullLiteralsReturnEmpty(strReader, strField, a, b, RoaringBitmap32.bitmapOf(0));

        IntType intType = new IntType();
        FieldRef intField = new FieldRef(0, "i", intType);
        RangeBitmapFileIndex intIndex = new RangeBitmapFileIndex(intType, new Options());
        FileIndexWriter intWriter = intIndex.createWriter();
        intWriter.writeRecord(1);
        intWriter.writeRecord(null);
        intWriter.writeRecord(2);
        byte[] intBytes = intWriter.serializedBytes();
        FileIndexReader intReader =
                intIndex.createReader(new ByteArraySeekableStream(intBytes), 0, intBytes.length);
        assertNullLiteralsReturnEmpty(intReader, intField, 1, 2, RoaringBitmap32.bitmapOf(0));
    }

    private void assertNullLiteralsReturnEmpty(
            FileIndexReader reader,
            FieldRef fieldRef,
            Object first,
            Object second,
            RoaringBitmap32 expectedFirst) {
        RoaringBitmap32 empty = new RoaringBitmap32();
        assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, null)).get()).isEqualTo(empty);
        assertThat(((BitmapIndexResult) reader.visitNotEqual(fieldRef, null)).get())
                .isEqualTo(empty);
        assertThat(((BitmapIndexResult) reader.visitLessThan(fieldRef, null)).get())
                .isEqualTo(empty);
        assertThat(((BitmapIndexResult) reader.visitLessOrEqual(fieldRef, null)).get())
                .isEqualTo(empty);
        assertThat(((BitmapIndexResult) reader.visitGreaterThan(fieldRef, null)).get())
                .isEqualTo(empty);
        assertThat(((BitmapIndexResult) reader.visitGreaterOrEqual(fieldRef, null)).get())
                .isEqualTo(empty);
        assertThat(((BitmapIndexResult) reader.visitBetween(fieldRef, null, second)).get())
                .isEqualTo(empty);
        assertThat(((BitmapIndexResult) reader.visitBetween(fieldRef, first, null)).get())
                .isEqualTo(empty);
        assertThat(
                        ((BitmapIndexResult)
                                        reader.visitIn(fieldRef, Collections.singletonList(null)))
                                .get())
                .isEqualTo(empty);
        assertThat(((BitmapIndexResult) reader.visitIn(fieldRef, Arrays.asList(first, null))).get())
                .isEqualTo(expectedFirst);
        assertThat(
                        ((BitmapIndexResult)
                                        reader.visitNotIn(fieldRef, Arrays.asList(first, null)))
                                .get())
                .isEqualTo(empty);
    }
}
