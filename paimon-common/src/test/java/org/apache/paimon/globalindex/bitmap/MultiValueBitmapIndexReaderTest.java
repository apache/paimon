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

package org.apache.paimon.globalindex.bitmap;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.ConstantGlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexCache;
import org.apache.paimon.globalindex.GlobalIndexIOMeta;
import org.apache.paimon.globalindex.GlobalIndexKeyExtractor;
import org.apache.paimon.globalindex.GlobalIndexReader;
import org.apache.paimon.globalindex.GlobalIndexResult;
import org.apache.paimon.globalindex.GlobalIndexSingleColumnWriter;
import org.apache.paimon.globalindex.GlobalIndexer;
import org.apache.paimon.globalindex.GlobalIndexerFactoryUtils;
import org.apache.paimon.globalindex.KeySerializer;
import org.apache.paimon.globalindex.ResultEntry;
import org.apache.paimon.globalindex.SortedGlobalIndexer;
import org.apache.paimon.globalindex.SortedIndexFileMeta;
import org.apache.paimon.globalindex.io.GlobalIndexFileReader;
import org.apache.paimon.globalindex.io.GlobalIndexFileWriter;
import org.apache.paimon.memory.MemorySlice;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.ArrayContains;
import org.apache.paimon.predicate.ArrayContainsAll;
import org.apache.paimon.predicate.ArraysOverlap;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.LeafFunction;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.InstantiationUtil;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.math.BigDecimal;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Iterator;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.atomic.AtomicInteger;

import static org.apache.paimon.shade.guava30.com.google.common.util.concurrent.MoreExecutors.newDirectExecutorService;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;

/** Tests for the bitmap-backed multivalue global index. */
class MultiValueBitmapIndexReaderTest {

    private final DataType arrayType = DataTypes.ARRAY(DataTypes.STRING());
    private final DataField dataField = new DataField(1, "tags", arrayType);
    private final FieldRef fieldRef = new FieldRef(1, "tags", arrayType);

    private FileIO fileIO;
    private Path basePath;
    private GlobalIndexFileWriter fileWriter;
    private GlobalIndexFileReader fileReader;
    private GlobalIndexer globalIndexer;

    @TempDir java.nio.file.Path tempPath;

    @BeforeEach
    void setUp() {
        fileIO = LocalFileIO.create();
        basePath = new Path(tempPath.toUri());
        fileWriter =
                new GlobalIndexFileWriter() {
                    @Override
                    public String newFilePath(String prefix) {
                        return new Path(basePath, prefix + "-" + UUID.randomUUID() + ".index")
                                .toString();
                    }

                    @Override
                    public PositionOutputStream newOutputStream(String filePath)
                            throws IOException {
                        return fileIO.newOutputStream(new Path(filePath), true);
                    }
                };
        fileReader = meta -> fileIO.newInputStream(meta.filePath());
        globalIndexer = new MultiValueGlobalIndexer(dataField, new Options());
    }

    @Test
    void rowExtractorPreservesFieldPositionsAfterSerialization() throws Exception {
        RowType rowType =
                RowType.of(
                        new DataField(20, "unused", DataTypes.INT()),
                        new DataField(5, "id", DataTypes.INT()),
                        new DataField(42, "name", DataTypes.STRING()));
        GlobalIndexKeyExtractor extractor =
                new MultiValueGlobalIndexer(
                                new DataField(1, "tags", DataTypes.ARRAY(rowType)),
                                new Options(
                                        Collections.singletonMap(
                                                "fields.tags.index-options",
                                                "{\"fields\":\"name,id\"}")))
                        .keyExtractor();
        GenericArray values =
                new GenericArray(
                        new Object[] {
                            null,
                            GenericRow.of(99, 7, str("kitchen")),
                            GenericRow.of(88, null, str("room"))
                        });
        List<Object> expected =
                Arrays.asList(
                        MultiValueGlobalIndexer.fieldKey(
                                42, KeySerializer.create(DataTypes.STRING()), str("kitchen")),
                        MultiValueGlobalIndexer.fieldKey(
                                5, KeySerializer.create(DataTypes.INT()), 7),
                        MultiValueGlobalIndexer.fieldKey(
                                42, KeySerializer.create(DataTypes.STRING()), str("room")));
        GlobalIndexKeyExtractor coldCopy = InstantiationUtil.clone(extractor);
        for (GlobalIndexKeyExtractor candidate : Arrays.asList(extractor, coldCopy)) {
            for (int i = 0; i < 2; i++) {
                List<Object> keys = new ArrayList<>();
                candidate.extract(values, keys::add);
                assertThat(keys).hasSize(expected.size());
                for (int j = 0; j < keys.size(); j++) {
                    assertThat((byte[]) keys.get(j)).isEqualTo((byte[]) expected.get(j));
                }
            }
        }
        List<Object> restoredKeys = new ArrayList<>();
        InstantiationUtil.clone(extractor).extract(values, restoredKeys::add);
        assertThat(restoredKeys).hasSize(expected.size());
        for (int i = 0; i < restoredKeys.size(); i++) {
            assertThat((byte[]) restoredKeys.get(i)).isEqualTo((byte[]) expected.get(i));
        }
    }

    @Test
    void testRowFieldsRequireColumnIndexOptions() throws Exception {
        DataField field =
                new DataField(
                        1,
                        "tags",
                        DataTypes.ARRAY(
                                RowType.of(
                                        new DataField(10, "id", DataTypes.INT()),
                                        new DataField(11, "other", DataTypes.INT()))));
        List<DataField> indexFields = Collections.singletonList(field);
        Options options = new Options();
        options.setString("fields.tags.pk-multivalue.index.options", "{\"fields\":\"id\"}");
        assertThatThrownBy(() -> GlobalIndexer.create("multivalue", indexFields, options))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("fields.tags.index-options must select fields");

        options.setString("multivalue-index.fields", "id");
        options.setString("fields.tags.index-options", "{\"fields\":\"other\"}");
        SortedGlobalIndexer indexer =
                (SortedGlobalIndexer) GlobalIndexer.create("multivalue", indexFields, options);
        List<Object> keys = new ArrayList<>();
        indexer.keyExtractor()
                .extract(new GenericArray(new Object[] {GenericRow.of(7, 9)}), keys::add);
        assertThat(keys).hasSize(1);
        assertThat((byte[]) keys.get(0))
                .isEqualTo(
                        MultiValueGlobalIndexer.fieldKey(
                                11, KeySerializer.create(DataTypes.INT()), 9));
        assertThat(options.get("multivalue-index.fields")).isEqualTo("id");
    }

    @Test
    void testSelectedRowFieldsAreRecordedInMetadata() throws Exception {
        DataField field =
                new DataField(
                        1,
                        "tags",
                        DataTypes.ARRAY(
                                RowType.of(
                                        new DataField(10, "id", DataTypes.INT()),
                                        new DataField(11, "other", DataTypes.INT()),
                                        new DataField(
                                                12, "nested", DataTypes.ARRAY(DataTypes.INT())))));
        for (String invalid : new String[] {"", "missing", "id,id", "id,"}) {
            assertThatThrownBy(
                            () ->
                                    new MultiValueGlobalIndexer(
                                            field,
                                            new Options(
                                                    Collections.singletonMap(
                                                            "fields.tags.index-options",
                                                            "{\"fields\":\"" + invalid + "\"}"))))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        MultiValueGlobalIndexer indexer =
                new MultiValueGlobalIndexer(
                        field,
                        new Options(
                                Collections.singletonMap(
                                        "fields.tags.index-options", "{\"fields\":\"id\"}")));
        GlobalIndexKeyExtractor extractor = indexer.keyExtractor();
        assertThat(extractor.keyType()).isEqualTo(DataTypes.BYTES());
        List<Object> keys = new ArrayList<>();
        extractor.extract(
                new GenericArray(
                        new Object[] {
                            null,
                            GenericRow.of(1, 99, null),
                            GenericRow.of(2, 99, new GenericArray(new int[] {3}))
                        }),
                keys::add);
        assertThat(keys).hasSize(2);
        KeySerializer serializer = new MultiValueGlobalIndexer.BinarySerializer();
        keys.sort((a, b) -> serializer.createComparator().compare((byte[]) a, (byte[]) b));
        GlobalIndexSingleColumnWriter writer = indexer.createWriter(fileWriter);
        for (Object key : keys) {
            writer.write(key, 0);
        }
        ResultEntry entry = writer.finish(2).get(0);
        MultiValueIndexFileMeta meta = MultiValueIndexFileMeta.deserialize(entry.meta());
        assertThat(meta.indexedChildFieldIds()).containsExactly(10);
        assertThat(SortedIndexFileMeta.deserialize(meta.bounds()).firstKey())
                .isEqualTo((byte[]) keys.get(0));
        Path path = new Path(entry.filePath());
        GlobalIndexIOMeta file =
                new GlobalIndexIOMeta(path, fileIO.getFileSize(path), entry.meta());
        try (GlobalIndexReader reader =
                indexer.createReader(
                        fileReader,
                        Collections.singletonList(file),
                        2,
                        null,
                        newDirectExecutorService())) {
            FieldRef ref = new FieldRef(0, "tags", field.type());
            assertRows(
                    reader.visitArrayField(
                                    ref, 10, ArrayContains.INSTANCE, Collections.singletonList(1))
                            .join(),
                    0L);
            assertThat(
                            reader.visitArrayField(
                                            ref,
                                            11,
                                            ArrayContains.INSTANCE,
                                            Collections.singletonList(99))
                                    .join())
                    .isEmpty();
        }
        ResultEntry empty = indexer.createWriter(fileWriter).finish(2).get(0);
        assertThat(empty.rowCount()).isEqualTo(2);
        assertThat(MultiValueIndexFileMeta.deserialize(empty.meta()).indexedChildFieldIds())
                .containsExactly(10);
    }

    @Test
    void testBinaryChildKeys() throws Exception {
        KeySerializer serializer = new MultiValueGlobalIndexer.BinarySerializer();
        byte[][] keys = {{}, {1}, {1, 0}, {127}, {(byte) 128}, {(byte) 255}};
        for (int i = 0; i < keys.length; i++) {
            byte[] bytes = serializer.serialize(keys[i]);
            assertThat((byte[]) serializer.deserialize(MemorySlice.wrap(bytes))).isEqualTo(keys[i]);
            if (i > 0) {
                assertThat(serializer.createComparator().compare(keys[i - 1], keys[i]))
                        .isNegative();
            }
        }
        for (DataType type : Arrays.asList(DataTypes.BINARY(1), DataTypes.BYTES())) {
            assertThatThrownBy(() -> KeySerializer.create(type))
                    .isInstanceOf(UnsupportedOperationException.class);
        }
        DataField tags =
                new DataField(
                        1,
                        "tags",
                        DataTypes.ARRAY(
                                RowType.of(
                                        new DataField(8, "fixed", DataTypes.BINARY(1)),
                                        new DataField(3, "variable", DataTypes.BYTES()))));
        Options options = new Options();
        options.setString("fields.tags.index-options", "{\"fields\":\"fixed,variable\"}");
        MultiValueGlobalIndexer indexer = new MultiValueGlobalIndexer(tags, options);
        List<Object> extracted = new ArrayList<>();
        indexer.keyExtractor()
                .extract(
                        new GenericArray(new Object[] {GenericRow.of(keys[4], keys[0])}),
                        extracted::add);
        assertThat((byte[]) extracted.get(0)).containsExactly(0, 0, 0, 8, -128);
        assertThat((byte[]) extracted.get(1)).containsExactly(0, 0, 0, 3);
        ResultEntry entry = indexer.createWriter(fileWriter).finish(1).get(0);
        assertThat(MultiValueIndexFileMeta.deserialize(entry.meta()).indexedChildFieldIds())
                .containsExactly(3, 8);
    }

    @Test
    void testInvalidRowMetadata() {
        assertThatThrownBy(() -> MultiValueIndexFileMeta.deserialize(null))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("Truncated multivalue metadata");
        byte[] bounds = new SortedIndexFileMeta(null, null, false).serialize();
        byte[] data = new MultiValueIndexFileMeta(new int[] {10, 12}, bounds).serialize();
        assertThat(MultiValueIndexFileMeta.containsChild(data, 12)).isTrue();
        assertThat(MultiValueIndexFileMeta.containsChild(data, 11)).isFalse();
        for (int length = 0; length <= data.length - bounds.length; length++) {
            byte[] truncated = Arrays.copyOf(data, length);
            assertThatThrownBy(() -> MultiValueIndexFileMeta.containsChild(truncated, 10))
                    .isInstanceOf(IllegalArgumentException.class);
            assertThatThrownBy(() -> MultiValueIndexFileMeta.deserialize(truncated))
                    .isInstanceOf(IllegalArgumentException.class);
        }
        data[0]++;
        assertThatThrownBy(() -> MultiValueIndexFileMeta.deserialize(data))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testCatalogCacheReusesDictionaryAndBitmap() throws Exception {
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter) globalIndexer.createWriter(fileWriter);
        writer.write(str("A"), 0);
        writer.write(str("B"), 1);
        ResultEntry result = writer.finish(2).get(0);
        Path path = new Path(result.filePath());
        GlobalIndexIOMeta meta =
                new GlobalIndexIOMeta(path, fileIO.getFileSize(path), result.meta());
        GlobalIndexCache cache = new GlobalIndexCache(1 << 20, 1 << 20);
        for (int scan = 0; scan < 2; scan++) {
            try (GlobalIndexReader reader =
                    globalIndexer.createReader(
                            fileReader,
                            Collections.singletonList(meta),
                            2,
                            null,
                            newDirectExecutorService(),
                            cache)) {
                assertRows(reader.visitArrayContains(fieldRef, str("A")).join(), 0L);
            }
            fileReader =
                    ignored -> {
                        throw new AssertionError("Reopened cached index");
                    };
        }
    }

    @Test
    void testArrayContainsAndSafeFallback() throws Exception {
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter) globalIndexer.createWriter(fileWriter);
        writer.write(str("A"), 0);
        writer.write(str("A"), 0);
        writer.write(str("B"), 0);
        writer.write(str("B"), 3);
        writer.write(str("C"), 4);

        ResultEntry result = writer.finish(5).get(0);
        assertThat(result.rowCount()).isEqualTo(5);
        Path path = new Path(result.filePath());
        GlobalIndexIOMeta meta =
                new GlobalIndexIOMeta(path, fileIO.getFileSize(path), result.meta());
        assertThat(result.meta())
                .isEqualTo(SortedIndexFileMeta.deserialize(result.meta()).serialize());

        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        5,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitArrayContains(fieldRef, str("A")).join(), 0L);
            assertRows(reader.visitArrayContains(fieldRef, str("B")).join(), 0L, 3L);
            assertRows(reader.visitArrayContains(fieldRef, str("missing")).join());
            assertRows(reader.visitArrayContains(fieldRef, null).join());
            assertRows(
                    reader.visitArraysOverlap(
                                    fieldRef,
                                    Arrays.asList(str("missing"), null, str("B"), str("B")))
                            .join(),
                    0L,
                    3L);
            assertRows(
                    reader.visitArraysOverlap(fieldRef, Arrays.asList(str("missing"), null))
                            .join());
            assertRows(
                    reader.visitArrayContainsAll(
                                    fieldRef, Arrays.asList(str("A"), str("B"), str("A")))
                            .join(),
                    0L);
            assertRows(
                    reader.visitArrayContainsAll(fieldRef, Arrays.asList(str("A"), str("C")))
                            .join());
            assertRows(
                    reader.visitArrayContainsAll(fieldRef, Arrays.asList(str("A"), null)).join());
            assertThat(reader.visitArrayContainsAll(fieldRef, Collections.emptyList()).join())
                    .isEmpty();
            assertThat(reader.visitIsNull(fieldRef).join()).isEmpty();
            assertThat(reader.visitIsNotNull(fieldRef).join()).isEmpty();

            assertThat(reader.visitEqual(fieldRef, array("A")).join()).isEmpty();
            assertThat(reader.visitContains(fieldRef, str("A")).join()).isEmpty();
        }
    }

    @Test
    void testRowsWithoutIndexableElementsStillProduceAnIndex() throws Exception {
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter) globalIndexer.createWriter(fileWriter);

        ResultEntry result = writer.finish(3).get(0);
        assertThat(result.rowCount()).isEqualTo(3);
        Path path = new Path(result.filePath());
        GlobalIndexIOMeta meta =
                new GlobalIndexIOMeta(path, fileIO.getFileSize(path), result.meta());
        try (GlobalIndexReader reader =
                globalIndexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        3,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitArrayContains(fieldRef, str("A")).join());
        }
    }

    @Test
    void testNumericKeysUseLogicalOrder() throws Exception {
        DataType intArrayType = DataTypes.ARRAY(DataTypes.INT());
        DataField intField = new DataField(2, "numbers", intArrayType);
        FieldRef intFieldRef = new FieldRef(2, "numbers", intArrayType);
        GlobalIndexer intIndexer = new MultiValueGlobalIndexer(intField, new Options());
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter) intIndexer.createWriter(fileWriter);
        writer.write(-1, 0);
        writer.write(0, 0);
        writer.write(1, 1);

        ResultEntry result = writer.finish(2).get(0);
        Path path = new Path(result.filePath());
        GlobalIndexIOMeta meta =
                new GlobalIndexIOMeta(path, fileIO.getFileSize(path), result.meta());
        try (GlobalIndexReader reader =
                intIndexer.createReader(
                        fileReader,
                        Collections.singletonList(meta),
                        2,
                        null,
                        newDirectExecutorService())) {
            assertRows(reader.visitArrayContains(intFieldRef, -1).join(), 0L);
            assertRows(reader.visitArrayContains(intFieldRef, 0).join(), 0L);
            assertRows(reader.visitArrayContains(intFieldRef, 1).join(), 1L);
        }
    }

    @Test
    void testFactoryAndTypeValidation() throws Exception {
        assertThat(GlobalIndexerFactoryUtils.load(MultiValueGlobalIndexerFactory.IDENTIFIER))
                .isInstanceOf(MultiValueGlobalIndexerFactory.class);
        assertThat(globalIndexer).isInstanceOf(SortedGlobalIndexer.class);
        GlobalIndexKeyExtractor extractor = ((SortedGlobalIndexer) globalIndexer).keyExtractor();
        assertThat(extractor.keyType()).isEqualTo(DataTypes.STRING());
        List<Object> extracted = new ArrayList<>();
        extractor.extract(array("B", null, "A"), extracted::add);
        assertThat(extracted).containsExactly(str("B"), str("A"));
        assertThatThrownBy(
                        () ->
                                new MultiValueGlobalIndexer(
                                        new DataField(2, "scalar", DataTypes.INT()), new Options()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("ARRAY");
        assertThatThrownBy(
                        () ->
                                new MultiValueGlobalIndexer(
                                        new DataField(
                                                3,
                                                "nested",
                                                DataTypes.ARRAY(
                                                        RowType.of(
                                                                new DataField(
                                                                        4,
                                                                        "value",
                                                                        DataTypes.INT())))),
                                        new Options()))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("must select fields for ARRAY<ROW>");
    }

    @Test
    void testRejectsUnsortedNormalizedKeys() throws Exception {
        GlobalIndexSingleColumnWriter writer =
                (GlobalIndexSingleColumnWriter) globalIndexer.createWriter(fileWriter);
        writer.write(str("B"), 0);
        assertThatThrownBy(() -> writer.write(str("A"), 1))
                .isInstanceOf(IllegalArgumentException.class)
                .hasMessageContaining("monotonically increasing");
    }

    private static GenericArray array(String... values) {
        BinaryString[] strings = new BinaryString[values.length];
        for (int i = 0; i < values.length; i++) {
            strings[i] = values[i] == null ? null : str(values[i]);
        }
        return new GenericArray(strings);
    }

    private static BinaryString str(String value) {
        return BinaryString.fromString(value);
    }

    private static void assertRows(java.util.Optional<GlobalIndexResult> result, Long... expected) {
        assertThat(result).isPresent();
        Iterator<Long> iterator = result.get().results().iterator();
        List<Long> actual = new ArrayList<>();
        while (iterator.hasNext()) {
            actual.add(iterator.next());
        }
        assertThat(actual).containsExactlyInAnyOrder(expected);
    }

    @Test
    void testArrayFieldOverlapBatchesFilesAndDeduplicatesKeys() throws Exception {
        for (DataType type : new DataType[] {DataTypes.INT(), DataTypes.BYTES()}) {
            DataField field =
                    new DataField(
                            1,
                            "tags",
                            DataTypes.ARRAY(RowType.of(new DataField(10, "value", type))));
            MultiValueGlobalIndexer indexer =
                    new MultiValueGlobalIndexer(
                            field,
                            new Options(
                                    Collections.singletonMap(
                                            "fields.tags.index-options", "{\"fields\":\"value\"}")),
                            false);
            KeySerializer childSerializer = MultiValueGlobalIndexer.childSerializer(type);
            KeySerializer binarySerializer = new MultiValueGlobalIndexer.BinarySerializer();
            List<Object> keys = new ArrayList<>();
            for (int value = 0; value < 32; value++) {
                keys.add(
                        MultiValueGlobalIndexer.fieldKey(
                                10,
                                childSerializer,
                                type.equals(DataTypes.INT()) ? value : new byte[] {(byte) value}));
            }
            keys.sort(
                    (a, b) -> binarySerializer.createComparator().compare((byte[]) a, (byte[]) b));
            List<GlobalIndexIOMeta> files = new ArrayList<>();
            for (int file = 0; file < 3; file++) {
                GlobalIndexSingleColumnWriter writer = indexer.createWriter(fileWriter);
                for (Object key : keys) {
                    writer.write(key, file);
                }
                ResultEntry entry = writer.finish(3).get(0);
                Path path = new Path(entry.filePath());
                files.add(new GlobalIndexIOMeta(path, fileIO.getFileSize(path), entry.meta()));
            }
            AtomicInteger tasks = new AtomicInteger();
            ExecutorService executor = countingExecutor(tasks);
            FieldRef ref = new FieldRef(0, "tags", field.type());
            try (GlobalIndexReader reader =
                    indexer.createReader(fileReader, files, 3, null, executor)) {
                for (int repeats : new int[] {1, 64}) {
                    List<Object> literals = new ArrayList<>();
                    for (int repeat = 0; repeat < repeats; repeat++) {
                        for (int value = 0; value < 32; value++) {
                            literals.add(
                                    type.equals(DataTypes.INT())
                                            ? value
                                            : new byte[] {(byte) value});
                        }
                    }
                    tasks.set(0);
                    assertRows(
                            reader.visitArrayField(ref, 10, ArraysOverlap.INSTANCE, literals)
                                    .join(),
                            0L,
                            1L,
                            2L);
                    assertThat(tasks.get()).isEqualTo(files.size());
                    tasks.set(0);
                    assertRows(
                            reader.visitArrayField(ref, 10, ArrayContainsAll.INSTANCE, literals)
                                    .join(),
                            0L,
                            1L,
                            2L);
                    assertThat(tasks.get()).isEqualTo(files.size());
                    literals.add(null);
                    tasks.set(0);
                    assertRows(
                            reader.visitArrayField(ref, 10, ArraysOverlap.INSTANCE, literals)
                                    .join(),
                            0L,
                            1L,
                            2L);
                    assertThat(tasks.get()).isEqualTo(files.size());
                    tasks.set(0);
                    assertRows(
                            reader.visitArrayField(ref, 10, ArrayContainsAll.INSTANCE, literals)
                                    .join());
                    assertThat(tasks.get()).isZero();
                }
                tasks.set(0);
                assertRows(
                        reader.visitArrayField(
                                        ref,
                                        10,
                                        ArraysOverlap.INSTANCE,
                                        Collections.singletonList(null))
                                .join());
                assertThat(
                                reader.visitArrayField(
                                                ref,
                                                99,
                                                ArraysOverlap.INSTANCE,
                                                Collections.singletonList(1))
                                        .join())
                        .isEmpty();
                assertThat(tasks.get()).isZero();
            }
        }
    }

    @Test
    void testArrayFieldValidatesAllKeysBeforeReading() throws Exception {
        DataType type = DataTypes.DECIMAL(8, 2);
        DataField field =
                new DataField(
                        1, "tags", DataTypes.ARRAY(RowType.of(new DataField(10, "value", type))));
        MultiValueGlobalIndexer indexer =
                new MultiValueGlobalIndexer(
                        field,
                        new Options(
                                Collections.singletonMap(
                                        "fields.tags.index-options", "{\"fields\":\"value\"}")),
                        false);
        Decimal value = Decimal.fromBigDecimal(new BigDecimal("1.00"), 8, 2);
        GlobalIndexSingleColumnWriter writer = indexer.createWriter(fileWriter);
        writer.write(
                MultiValueGlobalIndexer.fieldKey(
                        10, MultiValueGlobalIndexer.childSerializer(type), value),
                0);
        ResultEntry entry = writer.finish(1).get(0);
        Path path = new Path(entry.filePath());
        GlobalIndexIOMeta file =
                new GlobalIndexIOMeta(path, fileIO.getFileSize(path), entry.meta());
        AtomicInteger tasks = new AtomicInteger();
        FieldRef ref = new FieldRef(0, "tags", field.type());
        try (GlobalIndexReader reader =
                indexer.createReader(
                        fileReader,
                        Collections.singletonList(file),
                        1,
                        null,
                        countingExecutor(tasks))) {
            for (LeafFunction function :
                    new LeafFunction[] {ArraysOverlap.INSTANCE, ArrayContainsAll.INSTANCE}) {
                tasks.set(0);
                assertRows(
                        reader.visitArrayField(
                                        ref,
                                        10,
                                        function,
                                        java.util.Arrays.asList(
                                                value,
                                                Decimal.fromBigDecimal(
                                                        new BigDecimal("1.0"), 8, 1)))
                                .join(),
                        0L);
                assertThat(tasks.get()).isEqualTo(1);
                tasks.set(0);
                assertThat(
                                reader.visitArrayField(
                                                ref,
                                                10,
                                                function,
                                                java.util.Arrays.asList(
                                                        value,
                                                        Decimal.fromBigDecimal(
                                                                new BigDecimal("1.001"), 8, 3)))
                                        .join())
                        .isEmpty();
                assertThat(tasks.get()).isZero();
            }
        }
    }

    private static ExecutorService countingExecutor(AtomicInteger tasks) {
        ExecutorService executor = mock(ExecutorService.class);
        doAnswer(
                        invocation -> {
                            tasks.incrementAndGet();
                            ((Runnable) invocation.getArgument(0)).run();
                            return null;
                        })
                .when(executor)
                .execute(any(Runnable.class));
        return executor;
    }

    @Test
    void testArrayFieldFallbackAndConstantCoverage() throws Exception {
        GlobalIndexReader unsupported =
                org.mockito.Mockito.mock(
                        GlobalIndexReader.class, org.mockito.Mockito.CALLS_REAL_METHODS);
        FieldRef field = new FieldRef(0, "tags", arrayType);
        assertThat(
                        unsupported
                                .visitArrayField(
                                        field,
                                        10,
                                        ArrayContains.INSTANCE,
                                        Collections.singletonList(1))
                                .get())
                .isEmpty();
        GlobalIndexResult result = GlobalIndexResult.createEmpty();
        assertThat(
                        new ConstantGlobalIndexReader(result)
                                .visitArrayField(
                                        field,
                                        10,
                                        ArrayContains.INSTANCE,
                                        Collections.singletonList(1))
                                .get())
                .containsSame(result);
        MultiValueGlobalIndexer indexer =
                new MultiValueGlobalIndexer(
                        new DataField(
                                1,
                                "tags",
                                DataTypes.ARRAY(
                                        RowType.of(new DataField(10, "value", DataTypes.INT())))),
                        new Options(
                                Collections.singletonMap(
                                        "fields.tags.index-options", "{\"fields\":\"value\"}")),
                        false);
        try (GlobalIndexReader reader =
                indexer.createReader(
                        fileReader, Collections.emptyList(), 0, null, newDirectExecutorService())) {
            assertThat(
                            reader.visitArrayField(
                                            field,
                                            99,
                                            ArrayContains.INSTANCE,
                                            Collections.singletonList(1))
                                    .get())
                    .isEmpty();
        }
    }
}
