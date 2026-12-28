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

package org.apache.paimon.fileindex.bitmapindex;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.fileindex.FileIndexReader;
import org.apache.paimon.fileindex.FileIndexResult;
import org.apache.paimon.fileindex.FileIndexWriter;
import org.apache.paimon.fileindex.bitmap.BitmapFileIndex;
import org.apache.paimon.fileindex.bitmap.BitmapFileIndexMetaV2;
import org.apache.paimon.fileindex.bitmap.BitmapIndexResult;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.IntType;
import org.apache.paimon.types.LocalZonedTimestampType;
import org.apache.paimon.types.TimestampType;
import org.apache.paimon.types.VarCharType;
import org.apache.paimon.utils.RoaringBitmap32;
import org.apache.paimon.utils.StringUtils;

import org.apache.commons.io.FileUtils;
import org.junit.Rule;
import org.junit.jupiter.api.Test;
import org.junit.rules.TemporaryFolder;

import java.io.File;
import java.util.Arrays;
import java.util.Collections;
import java.util.function.Consumer;

import static org.assertj.core.api.Assertions.assertThat;

/** test for {@link BitmapFileIndex}. */
public class BitmapFileIndexTest {

    @Rule public TemporaryFolder folder = new TemporaryFolder();

    @Test
    public void testFlip() {
        RoaringBitmap32 bitmap = RoaringBitmap32.bitmapOf(1, 3, 5);
        bitmap.flip(0, 6);
        assert bitmap.equals(RoaringBitmap32.bitmapOf(0, 2, 4));
    }

    @Test
    public void testComparator() {
        assert BitmapFileIndexMetaV2.getComparator(new VarCharType())
                        .compare(BinaryString.fromString("a"), BinaryString.fromString("b"))
                < 0;
        assert BitmapFileIndexMetaV2.getComparator(new VarCharType())
                        .compare(BinaryString.fromString("a"), BinaryString.fromString("a"))
                == 0;
        assert BitmapFileIndexMetaV2.getComparator(new VarCharType())
                        .compare(BinaryString.fromString("c"), BinaryString.fromString("b"))
                > 0;
        assert BitmapFileIndexMetaV2.getComparator(new IntType()).compare(1, 2) < 0;
        assert BitmapFileIndexMetaV2.getComparator(new IntType()).compare(2, 1) > 0;
    }

    @Test
    public void testMemorySize() {
        assert MemorySize.parse("16kb").getBytes() == 16 * 1024;
        assert MemorySize.parse("16KB").getBytes() == 16 * 1024;
        assert MemorySize.parse("16 kb").getBytes() == 16 * 1024;
        assert MemorySize.parse("16 KB").getBytes() == 16 * 1024;
        assert MemorySize.parse("16384").getBytes() == 16 * 1024;
    }

    @Test
    public void testCompoundIndexResult() {

        BitmapIndexResult bitmapIndexResult =
                new BitmapIndexResult(() -> RoaringBitmap32.bitmapOf(1, 3, 5));
        BitmapIndexResult bitmapEmptyResult = new BitmapIndexResult(RoaringBitmap32::bitmapOf);

        assert FileIndexResult.REMAIN.remain();
        assert !FileIndexResult.SKIP.remain();

        assert bitmapIndexResult.remain();
        assert !bitmapEmptyResult.remain();

        assert !bitmapIndexResult.and(FileIndexResult.SKIP).remain();
        assert bitmapIndexResult.and(FileIndexResult.REMAIN).remain();
        assert bitmapIndexResult.or(FileIndexResult.SKIP).remain();
        assert bitmapIndexResult.or(FileIndexResult.REMAIN).remain();

        assert !bitmapEmptyResult.and(FileIndexResult.SKIP).remain();
        assert !bitmapEmptyResult.and(FileIndexResult.REMAIN).remain();
        assert !bitmapEmptyResult.or(FileIndexResult.SKIP).remain();
        assert bitmapEmptyResult.or(FileIndexResult.REMAIN).remain();
    }

    @Test
    public void testV1() throws Exception {
        testIntType(BitmapFileIndex.VERSION_1);
        testStringType(BitmapFileIndex.VERSION_1);
        testBooleanType(BitmapFileIndex.VERSION_1);
        testHighCardinality(BitmapFileIndex.VERSION_1, 1000000, 100000, null);
        testStringTypeWithReusing(BitmapFileIndex.VERSION_1);
        testAllNull(BitmapFileIndex.VERSION_1);
    }

    @Test
    public void testV2() throws Exception {
        testIntType(BitmapFileIndex.VERSION_2);
        testStringType(BitmapFileIndex.VERSION_2);
        testBooleanType(BitmapFileIndex.VERSION_2);
        testHighCardinality(BitmapFileIndex.VERSION_2, 1000000, 100000, null);
        testStringTypeWithReusing(BitmapFileIndex.VERSION_2);
        testAllNull(BitmapFileIndex.VERSION_2);
    }

    private FileIndexReader createTestReaderOnWriter(
            int writerVersion,
            Integer indexBlockSize,
            DataType dataType,
            Consumer<FileIndexWriter> consumer)
            throws Exception {
        Options options = new Options();
        options.setInteger(BitmapFileIndex.VERSION, writerVersion);
        if (indexBlockSize != null) {
            options.setInteger(BitmapFileIndex.INDEX_BLOCK_SIZE, indexBlockSize);
        }
        BitmapFileIndex bitmapFileIndex = new BitmapFileIndex(dataType, options);
        FileIndexWriter writer;
        writer = bitmapFileIndex.createWriter();
        consumer.accept(writer);
        folder.create();
        File file = folder.newFile("f1");
        byte[] data = writer.serializedBytes();
        FileUtils.writeByteArrayToFile(file, data);
        LocalFileIO.LocalSeekableInputStream localSeekableInputStream =
                new LocalFileIO.LocalSeekableInputStream(file);
        return bitmapFileIndex.createReader(localSeekableInputStream, 0, 0);
    }

    @Test
    public void testV2EntryLargerThanBlockSize() throws Exception {
        FieldRef fieldRef = new FieldRef(0, "", DataTypes.STRING());
        // "big" serializes to more than the default 16kb index-block-size, so it cannot
        // share a block with any other key; the writer must still produce a readable
        // index instead of failing with "index fail". "a" and "b" pack into the first
        // block, so the ordinary size check is exercised too.
        BinaryString big = BinaryString.fromString(StringUtils.repeat("x", 20_000));
        BinaryString a = BinaryString.fromString("a");
        BinaryString b = BinaryString.fromString("b");
        Object[] dataColumn = {big, null, a, big, b};
        FileIndexReader reader =
                createTestReaderOnWriter(
                        BitmapFileIndex.VERSION_2,
                        16 * 1024,
                        DataTypes.STRING(),
                        writer -> {
                            for (Object o : dataColumn) {
                                writer.write(o);
                            }
                        });
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, big))
                .get()
                .equals(RoaringBitmap32.bitmapOf(0, 3));
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, a))
                .get()
                .equals(RoaringBitmap32.bitmapOf(2));
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, b))
                .get()
                .equals(RoaringBitmap32.bitmapOf(4));
        assert ((BitmapIndexResult) reader.visitIsNull(fieldRef))
                .get()
                .equals(RoaringBitmap32.bitmapOf(1));
    }

    @Test
    public void testSubMicrosecondTimestampIndexAnswersNoValuePredicate() throws Exception {
        // The value mapper stores micros, so these two rows share one bitmap key.
        Timestamp second = Timestamp.fromEpochMillis(1000, 0);
        Timestamp secondAndHalfMicro = Timestamp.fromEpochMillis(1000, 500);
        Object[] dataColumn = {second, secondAndHalfMicro, null};

        for (DataType nanos :
                new DataType[] {new TimestampType(9), new LocalZonedTimestampType(9)}) {
            FieldRef fieldRef = new FieldRef(0, "", nanos);
            FileIndexReader reader =
                    createTestReaderOnWriter(
                            BitmapFileIndex.VERSION_2,
                            null,
                            nanos,
                            writer -> {
                                for (Object o : dataColumn) {
                                    writer.write(o);
                                }
                            });

            // Answering these from the index would select row 1 for the = and drop it from the
            // <>, since the bitmap is the exact row set the scan reads.
            assertThat(reader.visitEqual(fieldRef, second)).isSameAs(FileIndexResult.REMAIN);
            assertThat(reader.visitNotEqual(fieldRef, second)).isSameAs(FileIndexResult.REMAIN);
            assertThat(reader.visitIn(fieldRef, Arrays.asList(second, secondAndHalfMicro)))
                    .isSameAs(FileIndexResult.REMAIN);
            assertThat(reader.visitNotIn(fieldRef, Arrays.asList(second)))
                    .isSameAs(FileIndexResult.REMAIN);

            // Null-ness does not depend on the truncated digits, so it still prunes.
            assertThat(((BitmapIndexResult) reader.visitIsNull(fieldRef)).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(2));
            assertThat(((BitmapIndexResult) reader.visitIsNotNull(fieldRef)).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(0, 1));
        }
    }

    @Test
    public void testMicrosecondTimestampIndexStillAnswersValuePredicates() throws Exception {
        // Precision 6 is exactly what the mapper stores, so nothing is given up there.
        Timestamp second = Timestamp.fromEpochMillis(1000, 0);
        Timestamp secondAndMicro = Timestamp.fromEpochMillis(1000, 1000);
        Object[] dataColumn = {second, secondAndMicro};

        TimestampType micros = new TimestampType(6);
        FieldRef fieldRef = new FieldRef(0, "", micros);
        FileIndexReader reader =
                createTestReaderOnWriter(
                        BitmapFileIndex.VERSION_2,
                        null,
                        micros,
                        writer -> {
                            for (Object o : dataColumn) {
                                writer.write(o);
                            }
                        });

        assertThat(((BitmapIndexResult) reader.visitEqual(fieldRef, second)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(0));
        assertThat(((BitmapIndexResult) reader.visitNotEqual(fieldRef, second)).get())
                .isEqualTo(RoaringBitmap32.bitmapOf(1));
    }

    @Test
    public void testSqlNullSemantics() throws Exception {
        for (int version : new int[] {BitmapFileIndex.VERSION_1, BitmapFileIndex.VERSION_2}) {
            FieldRef fieldRef = new FieldRef(0, "", DataTypes.STRING());
            BinaryString a = BinaryString.fromString("a");
            BinaryString b = BinaryString.fromString("b");
            BinaryString c = BinaryString.fromString("c");
            Object[] dataColumn = {a, null, b, null, a, c};
            FileIndexReader reader =
                    createTestReaderOnWriter(
                            version,
                            null,
                            DataTypes.STRING(),
                            writer -> {
                                for (Object o : dataColumn) {
                                    writer.write(o);
                                }
                            });

            assertThat(reader.visitEqual(fieldRef, null).remain()).isFalse();
            assertThat(reader.visitNotEqual(fieldRef, null).remain()).isFalse();
            assertThat(((BitmapIndexResult) reader.visitNotEqual(fieldRef, a)).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(2, 5));

            assertThat(reader.visitIn(fieldRef, Collections.singletonList(null)).remain())
                    .isFalse();
            assertThat(((BitmapIndexResult) reader.visitIn(fieldRef, Arrays.asList(a, null))).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(0, 4));
            assertThat(reader.visitNotIn(fieldRef, Arrays.asList(a, null)).remain()).isFalse();
            assertThat(((BitmapIndexResult) reader.visitNotIn(fieldRef, Arrays.asList(a, b))).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(5));
            assertThat(
                            ((BitmapIndexResult)
                                            reader.visitNotIn(fieldRef, Collections.emptyList()))
                                    .get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(0, 2, 4, 5));

            // Mutating a returned null bitmap must not corrupt the cached bitmap in Reader.
            RoaringBitmap32 nulls = ((BitmapIndexResult) reader.visitIsNull(fieldRef)).get();
            assertThat(nulls).isEqualTo(RoaringBitmap32.bitmapOf(1, 3));
            nulls.add(0);
            assertThat(((BitmapIndexResult) reader.visitIsNull(fieldRef)).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(1, 3));
            assertThat(((BitmapIndexResult) reader.visitIsNotNull(fieldRef)).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(0, 2, 4, 5));

            // All-null column: != and NOT IN must exclude every NULL row.
            FieldRef intField = new FieldRef(0, "", DataTypes.INT());
            FileIndexReader allNullReader =
                    createTestReaderOnWriter(
                            version,
                            null,
                            DataTypes.INT(),
                            writer -> {
                                writer.write(null);
                                writer.write(null);
                                writer.write(null);
                            });
            assertThat(allNullReader.visitNotEqual(intField, 1).remain()).isFalse();
            assertThat(allNullReader.visitNotIn(intField, Arrays.asList(1, 2)).remain()).isFalse();
            assertThat(allNullReader.visitNotIn(intField, Collections.emptyList()).remain())
                    .isFalse();
            assertThat(allNullReader.visitEqual(intField, null).remain()).isFalse();
            assertThat(((BitmapIndexResult) allNullReader.visitIsNull(intField)).get())
                    .isEqualTo(RoaringBitmap32.bitmapOf(0, 1, 2));
        }
    }

    private void testStringType(int version) throws Exception {
        FieldRef fieldRef = new FieldRef(0, "", DataTypes.STRING());
        BinaryString a = BinaryString.fromString("a");
        BinaryString b = BinaryString.fromString("b");
        Object[] dataColumn = {a, null, b, null, a};
        FileIndexReader reader =
                createTestReaderOnWriter(
                        version,
                        null,
                        DataTypes.STRING(),
                        writer -> {
                            for (Object o : dataColumn) {
                                writer.write(o);
                            }
                        });
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, a))
                .get()
                .equals(RoaringBitmap32.bitmapOf(0, 4));
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, b))
                .get()
                .equals(RoaringBitmap32.bitmapOf(2));
        assert ((BitmapIndexResult) reader.visitIsNull(fieldRef))
                .get()
                .equals(RoaringBitmap32.bitmapOf(1, 3));
        assert ((BitmapIndexResult) reader.visitIn(fieldRef, Arrays.asList(a, b)))
                .get()
                .equals(RoaringBitmap32.bitmapOf(0, 2, 4));
        assert !reader.visitEqual(fieldRef, BinaryString.fromString("c")).remain();
    }

    private void testIntType(int version) throws Exception {
        FieldRef fieldRef = new FieldRef(0, "", DataTypes.INT());
        Object[] dataColumn = {0, 1, null};
        FileIndexReader reader =
                createTestReaderOnWriter(
                        version,
                        null,
                        DataTypes.INT(),
                        writer -> {
                            for (Object o : dataColumn) {
                                writer.write(o);
                            }
                        });
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, 0))
                .get()
                .equals(RoaringBitmap32.bitmapOf(0));
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, 1))
                .get()
                .equals(RoaringBitmap32.bitmapOf(1));
        assert ((BitmapIndexResult) reader.visitIsNull(fieldRef))
                .get()
                .equals(RoaringBitmap32.bitmapOf(2));
        assert ((BitmapIndexResult) reader.visitIn(fieldRef, Arrays.asList(0, 1, 2)))
                .get()
                .equals(RoaringBitmap32.bitmapOf(0, 1));
        assert !reader.visitEqual(fieldRef, 2).remain();
    }

    private void testAllNull(int version) throws Exception {
        FieldRef fieldRef = new FieldRef(0, "", DataTypes.INT());
        Object[] dataColumn = {null, null, null};
        FileIndexReader reader =
                createTestReaderOnWriter(
                        version,
                        null,
                        DataTypes.INT(),
                        writer -> {
                            for (Object o : dataColumn) {
                                writer.write(o);
                            }
                        });
        assert ((BitmapIndexResult) reader.visitIsNull(fieldRef))
                .get()
                .equals(RoaringBitmap32.bitmapOf(0, 1, 2));
        assert !reader.visitIsNotNull(fieldRef).remain();
    }

    private void testBooleanType(int version) throws Exception {
        FieldRef fieldRef = new FieldRef(0, "", DataTypes.BOOLEAN());
        Object[] dataColumn = {Boolean.TRUE, Boolean.FALSE, Boolean.TRUE, Boolean.FALSE, null};
        FileIndexReader reader =
                createTestReaderOnWriter(
                        version,
                        null,
                        DataTypes.BOOLEAN(),
                        writer -> {
                            for (Object o : dataColumn) {
                                writer.write(o);
                            }
                        });
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, Boolean.TRUE))
                .get()
                .equals(RoaringBitmap32.bitmapOf(0, 2));
        assert ((BitmapIndexResult) reader.visitIsNull(fieldRef))
                .get()
                .equals(RoaringBitmap32.bitmapOf(4));
    }

    private void testHighCardinality(
            int version, int rowCount, int approxCardinality, Integer secondaryBlockSize)
            throws Exception {
        FieldRef fieldRef = new FieldRef(0, "", DataTypes.STRING());
        RoaringBitmap32 middleBm = new RoaringBitmap32();
        RoaringBitmap32 nullBm = new RoaringBitmap32();
        long time1 = System.currentTimeMillis();
        String prefix = "ssssssssss";
        FileIndexReader reader =
                createTestReaderOnWriter(
                        version,
                        secondaryBlockSize,
                        DataTypes.STRING(),
                        writer -> {
                            for (int i = 0; i < rowCount; i++) {

                                int sid = (int) (Math.random() * approxCardinality);
                                if (sid == approxCardinality / 2) {
                                    middleBm.add(i);
                                } else if (Math.random() < 0.01) {
                                    nullBm.add(i);
                                    writer.write(null);
                                    continue;
                                }
                                writer.write(BinaryString.fromString(prefix + sid));
                            }
                        });
        System.out.println("write time: " + (System.currentTimeMillis() - time1));
        long time2 = System.currentTimeMillis();
        FileIndexResult result =
                reader.visitEqual(
                        fieldRef, BinaryString.fromString(prefix + (approxCardinality / 2)));
        RoaringBitmap32 resultBm = ((BitmapIndexResult) result).get();
        System.out.println("read time: " + (System.currentTimeMillis() - time2));
        assert resultBm.equals(middleBm);
        long time3 = System.currentTimeMillis();
        FileIndexResult resultNull = reader.visitIsNull(fieldRef);
        RoaringBitmap32 resultNullBm = ((BitmapIndexResult) resultNull).get();
        System.out.println("read null bitmap time: " + (System.currentTimeMillis() - time3));
        assert resultNullBm.equals(nullBm);
    }

    private void testStringTypeWithReusing(int version) throws Exception {
        FieldRef fieldRef = new FieldRef(0, "", DataTypes.STRING());
        BinaryString a = BinaryString.fromString("a");
        BinaryString b = BinaryString.fromString("b");
        BinaryString c = BinaryString.fromString("a");
        FileIndexReader reader =
                createTestReaderOnWriter(
                        version,
                        null,
                        DataTypes.STRING(),
                        writer -> {
                            writer.writeRecord(a);
                            writer.writeRecord(null);
                            a.pointTo(b.getSegments(), b.getOffset(), b.getSizeInBytes());
                            writer.writeRecord(null);
                            writer.writeRecord(a);
                            writer.writeRecord(null);
                            a.pointTo(c.getSegments(), c.getOffset(), c.getSizeInBytes());
                            writer.writeRecord(null);
                        });
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, a))
                .get()
                .equals(RoaringBitmap32.bitmapOf(0));
        assert ((BitmapIndexResult) reader.visitEqual(fieldRef, b))
                .get()
                .equals(RoaringBitmap32.bitmapOf(3));
        assert ((BitmapIndexResult) reader.visitIsNull(fieldRef))
                .get()
                .equals(RoaringBitmap32.bitmapOf(1, 2, 4, 5));
        assert ((BitmapIndexResult) reader.visitIn(fieldRef, Arrays.asList(a, b)))
                .get()
                .equals(RoaringBitmap32.bitmapOf(0, 3));
        assert !reader.visitEqual(fieldRef, BinaryString.fromString("c")).remain();
    }
}
