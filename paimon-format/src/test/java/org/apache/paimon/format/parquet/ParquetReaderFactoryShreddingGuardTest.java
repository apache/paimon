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

package org.apache.paimon.format.parquet;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.data.shredding.MapSelectedKeysMetadataUtils;
import org.apache.paimon.data.variant.GenericVariant;
import org.apache.paimon.data.variant.VariantMetadataUtils;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatMetadataUtils;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.SupportsDirectWrite;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.parquet.hadoop.ParquetFileReader;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests for the constructor-time shredding pre-check guard in {@link ParquetReaderFactory}. */
public class ParquetReaderFactoryShreddingGuardTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testSkipsArrowMetadataForScalarRowArrayAndDecodesForMapAndSelectedKeys()
            throws Exception {
        FileIO fileIO = LocalFileIO.create();
        Options options = new Options();
        options.setString("fields.tags.map.storage-layout", "shared-shredding");
        options.setString("fields.tags.map.shared-shredding.max-columns", "2");

        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        RowType writeType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(1, "name", DataTypes.STRING()),
                        DataTypes.FIELD(
                                2,
                                "nested",
                                DataTypes.ROW(
                                        DataTypes.FIELD(10, "x", DataTypes.INT()),
                                        DataTypes.FIELD(11, "y", DataTypes.STRING()))),
                        DataTypes.FIELD(3, "arr", DataTypes.ARRAY(DataTypes.INT())),
                        DataTypes.FIELD(
                                4, "tags", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT())));

        Path file = new Path(tempDir.toUri().toString(), UUID.randomUUID() + ".parquet");
        writeRows(
                fileIO,
                file,
                format.createWriterFactory(writeType),
                GenericRow.of(
                        1,
                        BinaryString.fromString("alpha"),
                        GenericRow.of(100, BinaryString.fromString("nx")),
                        new GenericArray(new int[] {7, 8}),
                        stringMap("k1", 11L, "k2", 22L, "k3", 33L)),
                GenericRow.of(
                        2,
                        BinaryString.fromString("beta"),
                        GenericRow.of(200, BinaryString.fromString("ny")),
                        new GenericArray(new int[] {9}),
                        stringMap("k2", 44L)));

        // Sanity check: the written file carries ARROW:schema field metadata.
        Map<String, Map<String, String>> rawMetadata =
                format.readFieldMetadata(
                        new FormatReaderContext(
                                fileIO, file, fileIO.getFileSize(file), null, null));
        assertThat(rawMetadata).containsKey("tags");
        assertThat(rawMetadata.get("id"))
                .containsEntry(FormatMetadataUtils.PARQUET_FIELD_ID_KEY, "0");

        // 1. Projecting only scalar, ROW, and ARRAY columns bypasses readFieldMetadata completely.
        RowType nonShreddedProjection =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(1, "name", DataTypes.STRING()),
                        DataTypes.FIELD(
                                2,
                                "nested",
                                DataTypes.ROW(
                                        DataTypes.FIELD(10, "x", DataTypes.INT()),
                                        DataTypes.FIELD(11, "y", DataTypes.STRING()))),
                        DataTypes.FIELD(3, "arr", DataTypes.ARRAY(DataTypes.INT())));
        CountingParquetReaderFactory nonShreddedFactory =
                new CountingParquetReaderFactory(new Options(), nonShreddedProjection, 1024, null);
        assertThat(nonShreddedFactory.mayNeedMapShredding()).isFalse();
        assertThat(nonShreddedFactory.hasVariantFields()).isFalse();

        List<InternalRow> scalarRows =
                readRows(fileIO, file, nonShreddedFactory, nonShreddedProjection);
        assertThat(nonShreddedFactory.fieldMetadataReadCount()).isEqualTo(0);
        assertThat(scalarRows).hasSize(2);
        assertThat(scalarRows.get(0).getInt(0)).isEqualTo(1);
        assertThat(scalarRows.get(0).getString(1).toString()).isEqualTo("alpha");
        assertThat(scalarRows.get(0).getRow(2, 2).getInt(0)).isEqualTo(100);
        assertThat(scalarRows.get(0).getArray(3).getInt(1)).isEqualTo(8);

        // 2. Projecting a MAP column invokes readFieldMetadata and reconstructs the shared map.
        RowType mapProjection =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(
                                4, "tags", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT())));
        CountingParquetReaderFactory mapFactory =
                new CountingParquetReaderFactory(new Options(), mapProjection, 1024, null);
        assertThat(mapFactory.mayNeedMapShredding()).isTrue();
        assertThat(mapFactory.hasVariantFields()).isFalse();

        List<InternalRow> mapRows = readRows(fileIO, file, mapFactory, mapProjection);
        assertThat(mapFactory.fieldMetadataReadCount()).isEqualTo(1);
        assertThat(toJavaMap(mapRows.get(0).getMap(1)))
                .containsEntry("k1", 11L)
                .containsEntry("k2", 22L)
                .containsEntry("k3", 33L);
        assertThat(toJavaMap(mapRows.get(1).getMap(1))).containsEntry("k2", 44L);

        // 3. Projecting selected-key MAP invokes readFieldMetadata and reads selected keys.
        RowType selectedKeysType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "0", DataTypes.BIGINT()),
                        DataTypes.FIELD(1, "1", DataTypes.BIGINT()));
        DataField selectedTagsField =
                MapSelectedKeysMetadataUtils.withSelectedKeys(
                        DataTypes.FIELD(4, "tags", selectedKeysType),
                        selectedKeysType,
                        Arrays.asList("k1", "k3"));
        RowType selectedKeysProjection =
                DataTypes.ROW(DataTypes.FIELD(0, "id", DataTypes.INT()), selectedTagsField);
        CountingParquetReaderFactory selectedKeysFactory =
                new CountingParquetReaderFactory(new Options(), selectedKeysProjection, 1024, null);
        assertThat(selectedKeysFactory.mayNeedMapShredding()).isTrue();
        assertThat(selectedKeysFactory.hasVariantFields()).isFalse();

        List<InternalRow> selectedRows =
                readRows(fileIO, file, selectedKeysFactory, selectedKeysProjection);
        assertThat(selectedKeysFactory.fieldMetadataReadCount()).isEqualTo(1);
        assertThat(selectedRows.get(0).getRow(1, 2).getLong(0)).isEqualTo(11L);
        assertThat(selectedRows.get(0).getRow(1, 2).getLong(1)).isEqualTo(33L);
        assertThat(selectedRows.get(1).getRow(1, 2).isNullAt(0)).isTrue();
        assertThat(selectedRows.get(1).getRow(1, 2).isNullAt(1)).isTrue();
    }

    @Test
    public void testVariantAndNestedVariantShreddingWorksWithoutArrowMetadataDecode()
            throws Exception {
        FileIO fileIO = LocalFileIO.create();
        Options options = new Options();
        options.set(
                "parquet.variant.shreddingSchema",
                "{\"type\":\"ROW\",\"fields\":["
                        + "{\"name\":\"v\",\"type\":{\"type\":\"ROW\",\"fields\":[{\"name\":\"age\",\"type\":\"INT\"}]}},"
                        + "{\"name\":\"struct_v\",\"type\":{\"type\":\"ROW\",\"fields\":[{\"name\":\"inner\",\"type\":{\"type\":\"ROW\",\"fields\":[{\"name\":\"score\",\"type\":\"INT\"}]}}]}},"
                        + "{\"name\":\"arr_v\",\"type\":{\"type\":\"ARRAY\",\"element\":{\"type\":\"ROW\",\"fields\":[{\"name\":\"x\",\"type\":\"INT\"}]}}}"
                        + "]}");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        RowType writeType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.VARIANT()),
                        DataTypes.FIELD(
                                2,
                                "struct_v",
                                DataTypes.ROW(DataTypes.FIELD(10, "inner", DataTypes.VARIANT()))),
                        DataTypes.FIELD(3, "arr_v", DataTypes.ARRAY(DataTypes.VARIANT())),
                        DataTypes.FIELD(
                                4,
                                "map_v",
                                DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT())));

        Path file = new Path(tempDir.toUri().toString(), UUID.randomUUID() + ".parquet");
        writeRows(
                fileIO,
                file,
                format.createWriterFactory(writeType),
                GenericRow.of(
                        1,
                        GenericVariant.fromJson("{\"age\":35,\"city\":\"Paris\"}"),
                        GenericRow.of(GenericVariant.fromJson("{\"score\":99}")),
                        new GenericArray(new Object[] {GenericVariant.fromJson("{\"x\":7}")}),
                        new GenericMap(
                                Collections.singletonMap(
                                        BinaryString.fromString("m1"),
                                        GenericVariant.fromJson("{\"z\":123}")))));

        // Top-level VARIANT + typed VariantRowType projection + nested VARIANT in ROW and ARRAY
        // all activate VariantShreddingReadPlanFactory without reading ARROW:schema metadata.
        RowType variantRowType =
                VariantMetadataUtils.VariantRowTypeBuilder.builder()
                        .field(DataTypes.INT(), "$.age")
                        .build();
        RowType variantProjection =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", variantRowType),
                        DataTypes.FIELD(
                                2,
                                "struct_v",
                                DataTypes.ROW(DataTypes.FIELD(10, "inner", DataTypes.VARIANT()))),
                        DataTypes.FIELD(3, "arr_v", DataTypes.ARRAY(DataTypes.VARIANT())));
        CountingParquetReaderFactory variantFactory =
                new CountingParquetReaderFactory(new Options(), variantProjection, 1024, null);
        assertThat(variantFactory.mayNeedMapShredding()).isFalse();
        assertThat(variantFactory.hasVariantFields()).isTrue();

        List<InternalRow> rows = readRows(fileIO, file, variantFactory, variantProjection);
        assertThat(variantFactory.fieldMetadataReadCount()).isEqualTo(0);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getInt(0)).isEqualTo(1);
        assertThat(rows.get(0).getRow(1, 1).getInt(0)).isEqualTo(35);
        assertThat(rows.get(0).getRow(2, 1).getVariant(0).toJson()).isEqualTo("{\"score\":99}");
        assertThat(rows.get(0).getArray(3).getVariant(0).toJson()).isEqualTo("{\"x\":7}");

        // Nested VARIANT inside MAP sets both guards and still decodes correctly.
        RowType mapVariantProjection =
                DataTypes.ROW(
                        DataTypes.FIELD(
                                4,
                                "map_v",
                                DataTypes.MAP(DataTypes.STRING(), DataTypes.VARIANT())));
        CountingParquetReaderFactory mapVariantFactory =
                new CountingParquetReaderFactory(new Options(), mapVariantProjection, 1024, null);
        assertThat(mapVariantFactory.mayNeedMapShredding()).isTrue();
        assertThat(mapVariantFactory.hasVariantFields()).isTrue();

        List<InternalRow> mapVariantRows =
                readRows(fileIO, file, mapVariantFactory, mapVariantProjection);
        assertThat(mapVariantFactory.fieldMetadataReadCount()).isEqualTo(1);
        InternalMap m = mapVariantRows.get(0).getMap(0);
        assertThat(m.size()).isEqualTo(1);
        assertThat(m.keyArray().getString(0).toString()).isEqualTo("m1");
        assertThat(m.valueArray().getVariant(0).toJson()).isEqualTo("{\"z\":123}");
    }

    @Test
    public void testVariantProjectionSkipsNonEmptyArrowSchemaMetadata() throws Exception {
        FileIO fileIO = LocalFileIO.create();
        Options options = new Options();
        options.setString("fields.tags.map.storage-layout", "shared-shredding");
        options.setString("fields.tags.map.shared-shredding.max-columns", "2");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        RowType writeType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(1, "v", DataTypes.VARIANT()),
                        DataTypes.FIELD(
                                2, "tags", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT())));

        Path file = new Path(tempDir.toUri().toString(), UUID.randomUUID() + ".parquet");
        writeRows(
                fileIO,
                file,
                format.createWriterFactory(writeType),
                GenericRow.of(
                        1,
                        GenericVariant.fromJson("{\"age\":45,\"city\":\"Tokyo\"}"),
                        stringMap("k1", 10L, "k2", 20L, "k3", 30L)));

        // Explicitly confirm the Parquet footer carries non-empty ARROW:schema field metadata.
        Map<String, Map<String, String>> footerMetadata =
                format.readFieldMetadata(
                        new FormatReaderContext(
                                fileIO, file, fileIO.getFileSize(file), null, null));
        assertThat(footerMetadata).containsKeys("v", "tags");

        // Projecting only VARIANT (both full and typed VariantRowType) skips readFieldMetadata
        // while still decoding the Variant correctly.
        RowType variantRowType =
                VariantMetadataUtils.VariantRowTypeBuilder.builder()
                        .field(DataTypes.INT(), "$.age")
                        .build();
        RowType typedVariantProjection = DataTypes.ROW(DataTypes.FIELD(1, "v", variantRowType));
        CountingParquetReaderFactory typedFactory =
                new CountingParquetReaderFactory(new Options(), typedVariantProjection, 1024, null);
        assertThat(typedFactory.mayNeedMapShredding()).isFalse();
        assertThat(typedFactory.hasVariantFields()).isTrue();

        List<InternalRow> typedRows = readRows(fileIO, file, typedFactory, typedVariantProjection);
        assertThat(typedFactory.fieldMetadataReadCount()).isEqualTo(0);
        assertThat(typedRows).hasSize(1);
        assertThat(typedRows.get(0).getRow(0, 1).getInt(0)).isEqualTo(45);

        RowType fullVariantProjection = DataTypes.ROW(DataTypes.FIELD(1, "v", DataTypes.VARIANT()));
        CountingParquetReaderFactory fullFactory =
                new CountingParquetReaderFactory(new Options(), fullVariantProjection, 1024, null);
        List<InternalRow> fullRows = readRows(fileIO, file, fullFactory, fullVariantProjection);
        assertThat(fullFactory.fieldMetadataReadCount()).isEqualTo(0);
        assertThat(fullRows).hasSize(1);
        assertThat(fullRows.get(0).getVariant(0).toJson())
                .isEqualTo("{\"age\":45,\"city\":\"Tokyo\"}");
    }

    @Test
    public void
            testMissingMultisetVariantFieldAlongsideSharedShreddingMapDoesNotActivateVariantPlan()
                    throws Exception {
        FileIO fileIO = LocalFileIO.create();
        Options options = new Options();
        options.setString("fields.tags.map.storage-layout", "shared-shredding");
        options.setString("fields.tags.map.shared-shredding.max-columns", "2");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        RowType writeType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(
                                1, "tags", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT())));
        Path file = new Path(tempDir.toUri().toString(), UUID.randomUUID() + ".parquet");
        writeRows(
                fileIO,
                file,
                format.createWriterFactory(writeType),
                GenericRow.of(7, stringMap("a", 100L, "b", 200L, "c", 300L)));

        // Projecting an absent MULTISET whose element is a VariantRowType alongside a
        // shared-shredding MAP must NOT trigger VariantShreddingReadPlanFactory.
        RowType variantElemRow =
                VariantMetadataUtils.VariantRowTypeBuilder.builder()
                        .field(DataTypes.INT(), "$.x")
                        .build();
        RowType readType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(
                                1, "tags", DataTypes.MAP(DataTypes.STRING(), DataTypes.BIGINT())),
                        DataTypes.FIELD(2, "missing_ms", DataTypes.MULTISET(variantElemRow)));
        CountingParquetReaderFactory factory =
                new CountingParquetReaderFactory(new Options(), readType, 1024, null);
        assertThat(factory.mayNeedMapShredding()).isTrue();
        assertThat(factory.hasVariantFields()).isFalse();

        List<InternalRow> rows = readRows(fileIO, file, factory, readType);
        assertThat(factory.fieldMetadataReadCount()).isEqualTo(1);
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0).getInt(0)).isEqualTo(7);
        assertThat(toJavaMap(rows.get(0).getMap(1)))
                .containsEntry("a", 100L)
                .containsEntry("b", 200L)
                .containsEntry("c", 300L);
        assertThat(rows.get(0).isNullAt(2)).isTrue();
    }

    @Test
    public void testConstructorGuardFlagsForNestedMapAndMultisetTypes() {
        RowType nestedMapInRow =
                DataTypes.ROW(
                        DataTypes.FIELD(
                                0,
                                "r",
                                DataTypes.ROW(
                                        DataTypes.FIELD(
                                                1,
                                                "m",
                                                DataTypes.MAP(
                                                        DataTypes.STRING(), DataTypes.INT())))));
        ParquetReaderFactory nestedMapFactory =
                new ParquetReaderFactory(new Options(), nestedMapInRow, 1024, null);
        assertThat(nestedMapFactory.mayNeedMapShredding()).isTrue();
        assertThat(nestedMapFactory.hasVariantFields()).isFalse();

        RowType multisetVariant =
                DataTypes.ROW(DataTypes.FIELD(0, "ms", DataTypes.MULTISET(DataTypes.VARIANT())));
        ParquetReaderFactory multisetVariantFactory =
                new ParquetReaderFactory(new Options(), multisetVariant, 1024, null);
        assertThat(multisetVariantFactory.mayNeedMapShredding()).isFalse();
        assertThat(multisetVariantFactory.hasVariantFields()).isFalse();

        RowType multisetMap =
                DataTypes.ROW(
                        DataTypes.FIELD(
                                0,
                                "ms",
                                DataTypes.MULTISET(
                                        DataTypes.MAP(DataTypes.STRING(), DataTypes.INT()))));
        ParquetReaderFactory multisetMapFactory =
                new ParquetReaderFactory(new Options(), multisetMap, 1024, null);
        assertThat(multisetMapFactory.mayNeedMapShredding()).isTrue();
        assertThat(multisetMapFactory.hasVariantFields()).isFalse();
    }

    private static List<InternalRow> readRows(
            FileIO fileIO, Path file, ParquetReaderFactory factory, RowType readType)
            throws IOException {
        List<InternalRow> rows = new ArrayList<>();
        InternalRowSerializer serializer = new InternalRowSerializer(readType);
        try (RecordReader<InternalRow> reader =
                factory.createReader(
                        new FormatReaderContext(
                                fileIO, file, fileIO.getFileSize(file), null, null))) {
            reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        }
        return rows;
    }

    private static void writeRows(
            FileIO fileIO, Path file, FormatWriterFactory factory, InternalRow... rows)
            throws IOException {
        FormatWriter writer;
        PositionOutputStream out = null;
        if (factory instanceof SupportsDirectWrite) {
            writer = ((SupportsDirectWrite) factory).create(fileIO, file, "zstd");
        } else {
            out = fileIO.newOutputStream(file, false);
            writer = factory.create(out, "zstd");
        }
        for (InternalRow row : rows) {
            writer.addElement(row);
        }
        writer.close();
        if (out != null) {
            out.close();
        }
    }

    private static GenericMap stringMap(Object... keyValues) {
        Map<Object, Object> map = new LinkedHashMap<>();
        for (int i = 0; i < keyValues.length; i += 2) {
            map.put(BinaryString.fromString((String) keyValues[i]), keyValues[i + 1]);
        }
        return new GenericMap(map);
    }

    private static Map<String, Long> toJavaMap(InternalMap map) {
        Map<String, Long> result = new LinkedHashMap<>();
        for (int i = 0; i < map.size(); i++) {
            result.put(
                    map.keyArray().getString(i).toString(),
                    map.valueArray().isNullAt(i) ? null : map.valueArray().getLong(i));
        }
        return result;
    }

    private static class CountingParquetReaderFactory extends ParquetReaderFactory {

        private final AtomicInteger fieldMetadataReads = new AtomicInteger();

        private CountingParquetReaderFactory(
                Options conf,
                RowType readType,
                int batchSize,
                @Nullable List<Predicate> predicates) {
            super(conf, readType, batchSize, predicates);
        }

        @Override
        Map<String, Map<String, String>> readFieldMetadataForShredding(ParquetFileReader reader) {
            fieldMetadataReads.incrementAndGet();
            return super.readFieldMetadataForShredding(reader);
        }

        private int fieldMetadataReadCount() {
            return fieldMetadataReads.get();
        }
    }
}
