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
import org.apache.paimon.data.Decimal;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalMap;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatMetadataUtils;
import org.apache.paimon.format.FormatReadWriteTest;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.SimpleColStats;
import org.apache.paimon.format.SupportsFieldMetadata;
import org.apache.paimon.format.SupportsWriterMetadata;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.FieldRef;
import org.apache.paimon.predicate.FieldTransform;
import org.apache.paimon.predicate.NestedFieldTransform;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.Transform;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.Encoding;
import org.apache.parquet.column.values.bloomfilter.BloomFilter;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.CompressionCodecName;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.assertj.core.api.Assertions;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import java.io.IOException;
import java.math.BigDecimal;
import java.nio.charset.StandardCharsets;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.ThreadLocalRandom;
import java.util.stream.Collectors;
import java.util.stream.Stream;

/** A parquet {@link FormatReadWriteTest}. */
public class ParquetFormatReadWriteTest extends FormatReadWriteTest {

    protected ParquetFormatReadWriteTest() {
        super("parquet");
    }

    @Override
    protected FileFormat fileFormat() {
        return new ParquetFileFormat(
                new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
    }

    @Test
    public void testDottedColumnStatsWithNestedField() throws IOException {
        FileFormat format = fileFormat();
        RowType nested = DataTypes.ROW(DataTypes.FIELD(1, "b", DataTypes.INT()));
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "a", nested),
                        DataTypes.FIELD(2, "a.b", DataTypes.INT()));
        write(format.createWriterFactory(rowType), file, GenericRow.of(GenericRow.of(2), 1));

        SimpleColStats[] stats =
                format.createStatsExtractor(
                                rowType, SimpleColStatsCollector.createFullStatsFactories(2))
                        .get()
                        .extract(fileIO, file, fileIO.getFileSize(file));
        Assertions.assertThat(stats)
                .containsExactly(SimpleColStats.NONE, new SimpleColStats(1, 1, 0L));
    }

    @Test
    public void testArrayBlobDescriptors() throws Exception {
        testArrayBlobDescriptorRoundTrip();
    }

    @Test
    public void testReusedStringBuffers() throws Exception {
        testReusedStringBuffersRoundTrip();
    }

    @Test
    public void testGeospatialWkbRoundTrip() throws Exception {
        byte[] pointWkb =
                new byte[] {
                    1, 1, 0, 0, 0, 0, 0, 0, 0, 0, 0, (byte) 0xf0, 0x3f, 0, 0, 0, 0, 0, 0, 0, 0x40
                };
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "geom", DataTypes.GEOMETRY()),
                        DataTypes.FIELD(1, "geog", DataTypes.GEOGRAPHY()),
                        DataTypes.FIELD(2, "geometries", DataTypes.ARRAY(DataTypes.GEOMETRY())),
                        DataTypes.FIELD(
                                3,
                                "geospatial_map",
                                DataTypes.MAP(DataTypes.GEOMETRY(), DataTypes.GEOGRAPHY())),
                        DataTypes.FIELD(
                                4,
                                "nested",
                                DataTypes.ROW(
                                        DataTypes.FIELD(5, "nested_geom", DataTypes.GEOMETRY()))));
        Map<byte[], byte[]> map = new LinkedHashMap<>();
        map.put(pointWkb, pointWkb);

        write(
                fileFormat().createWriterFactory(rowType),
                file,
                GenericRow.of(
                        pointWkb,
                        pointWkb,
                        new GenericArray(new Object[] {pointWkb, null}),
                        GenericMap.fromBinaryKeyMap(map),
                        GenericRow.of(pointWkb)));

        try (RecordReader<InternalRow> reader =
                fileFormat()
                        .createReaderFactory(
                                () -> rowType, rowType, java.util.Collections.emptyList())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null))) {
            InternalRow row = new InternalRowSerializer(rowType).copy(reader.readBatch().next());
            Assertions.assertThat(row.getBinary(0)).isEqualTo(pointWkb);
            Assertions.assertThat(row.getBinary(1)).isEqualTo(pointWkb);
            InternalArray geometries = row.getArray(2);
            Assertions.assertThat(geometries.getBinary(0)).isEqualTo(pointWkb);
            Assertions.assertThat(geometries.isNullAt(1)).isTrue();
            InternalMap geospatialMap = row.getMap(3);
            Assertions.assertThat(geospatialMap.keyArray().getBinary(0)).isEqualTo(pointWkb);
            Assertions.assertThat(geospatialMap.valueArray().getBinary(0)).isEqualTo(pointWkb);
            Assertions.assertThat(row.getRow(4, 1).getBinary(0)).isEqualTo(pointWkb);
        }

        try (ParquetFileReader reader =
                ParquetUtil.getParquetReader(
                        fileIO, file, fileIO.getFileSize(file), new Options())) {
            Map<String, ColumnChunkMetaData> columns = new HashMap<>();
            for (ColumnChunkMetaData column : reader.getFooter().getBlocks().get(0).getColumns()) {
                columns.put(column.getPath().toDotString(), column);
            }
            Assertions.assertThat(columns)
                    .containsKeys(
                            "geom",
                            "geog",
                            "geometries.list.element",
                            "geospatial_map.key_value.key",
                            "geospatial_map.key_value.value",
                            "nested.nested_geom");
            for (ColumnChunkMetaData column : columns.values()) {
                Assertions.assertThat(column.getStatistics().hasNonNullValue())
                        .as(column.getPath().toDotString())
                        .isFalse();
                Assertions.assertThat(column.getStatistics().isNumNullsSet())
                        .as(column.getPath().toDotString())
                        .isTrue();
            }
            Assertions.assertThat(
                            columns.get("geometries.list.element").getStatistics().getNumNulls())
                    .isEqualTo(1);
            Assertions.assertThat(columns.get("geom").getGeospatialStatistics()).isNotNull();
            Assertions.assertThat(columns.get("geometries.list.element").getGeospatialStatistics())
                    .isNotNull();
            Assertions.assertThat(
                            columns.get("geospatial_map.key_value.key").getGeospatialStatistics())
                    .isNotNull();
            Assertions.assertThat(columns.get("nested.nested_geom").getGeospatialStatistics())
                    .isNotNull();
        }
    }

    @Test
    public void testWriteMetadata() throws Exception {
        ParquetFileFormat format =
                new ParquetFileFormat(
                        new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(1, "name", DataTypes.STRING()));

        PositionOutputStream out = fileIO.newOutputStream(file, false);
        FormatWriter writer = format.createWriterFactory(rowType).create(out, "zstd");
        Map<String, String> fieldMetadata = new HashMap<>();
        fieldMetadata.put("paimon.test.field-key", "field-value");
        fieldMetadata.put("paimon.test.field-version", "1");
        Map<String, Map<String, String>> fieldMetadataByName = new HashMap<>();
        fieldMetadataByName.put("name", fieldMetadata);
        byte[] arrowSchemaBytes =
                FormatMetadataUtils.buildArrowSchemaMetadata(
                        rowType, fieldMetadataByName, FormatMetadataUtils.PARQUET_FIELD_ID_KEY);
        Map<String, byte[]> metadata = new HashMap<>();
        metadata.put("paimon.test.key", "paimon-test-value".getBytes(StandardCharsets.UTF_8));
        metadata.put(FormatMetadataUtils.ARROW_SCHEMA_METADATA_KEY, arrowSchemaBytes);
        ((SupportsWriterMetadata) writer).addMetadata(metadata);
        writer.addElement(GenericRow.of(1, BinaryString.fromString("one")));
        writer.close();
        Assertions.assertThatThrownBy(() -> ((SupportsWriterMetadata) writer).addMetadata(metadata))
                .isInstanceOf(IllegalStateException.class);
        out.close();

        try (ParquetFileReader reader =
                ParquetUtil.getParquetReader(
                        fileIO, file, fileIO.getFileSize(file), new Options())) {
            Map<String, String> fileMetadata =
                    reader.getFooter().getFileMetaData().getKeyValueMetaData();
            Map<String, byte[]> decodedMetadata = FormatMetadataUtils.decodeMetadata(fileMetadata);
            Assertions.assertThat(
                            new String(
                                    decodedMetadata.get("paimon.test.key"), StandardCharsets.UTF_8))
                    .isEqualTo("paimon-test-value");
        }

        FormatReaderContext context =
                new FormatReaderContext(fileIO, file, fileIO.getFileSize(file), null, null);
        Map<String, Map<String, String>> readFieldMetadata =
                ((SupportsFieldMetadata) format).readFieldMetadata(context);
        Assertions.assertThat(readFieldMetadata).containsKey("id").containsKey("name");
        Assertions.assertThat(readFieldMetadata.get("id"))
                .containsEntry(FormatMetadataUtils.PARQUET_FIELD_ID_KEY, "0");
        Assertions.assertThat(readFieldMetadata.get("name")).containsAllEntriesOf(fieldMetadata);
        Assertions.assertThat(readFieldMetadata.get("name"))
                .containsEntry(FormatMetadataUtils.PARQUET_FIELD_ID_KEY, "1");
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    public void testEnableBloomFilter(boolean enabled) throws Exception {
        Options options = new Options();
        options.set("parquet.bloom.filter.enabled", String.valueOf(enabled));
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        RowType rowType = DataTypes.ROW(DataTypes.INT().notNull(), DataTypes.BIGINT());

        if (ThreadLocalRandom.current().nextBoolean()) {
            rowType = rowType.notNull();
        }

        PositionOutputStream out = fileIO.newOutputStream(file, false);
        FormatWriter writer = format.createWriterFactory(rowType).create(out, "zstd");
        writer.addElement(GenericRow.of(1, 1L));
        writer.addElement(GenericRow.of(2, 2L));
        writer.addElement(GenericRow.of(3, null));
        writer.close();
        out.close();

        try (ParquetFileReader reader =
                ParquetUtil.getParquetReader(
                        fileIO, file, fileIO.getFileSize(file), new Options())) {
            ParquetMetadata parquetMetadata = reader.getFooter();
            List<BlockMetaData> blockMetaDataList = parquetMetadata.getBlocks();
            for (BlockMetaData blockMetaData : blockMetaDataList) {
                List<ColumnChunkMetaData> columnChunkMetaDataList = blockMetaData.getColumns();
                for (ColumnChunkMetaData columnChunkMetaData : columnChunkMetaDataList) {
                    BloomFilter filter = reader.readBloomFilter(columnChunkMetaData);
                    Assertions.assertThat(enabled == (filter != null)).isTrue();
                }
            }
        }
    }

    @Test
    public void testColumnCompressionCodec() throws Exception {
        Options options = new Options();
        options.set("parquet.compression#name", "none");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));

        RowType rowType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(1, "name", DataTypes.STRING()));

        PositionOutputStream out = fileIO.newOutputStream(file, false);
        FormatWriter writer = format.createWriterFactory(rowType).create(out, "zstd");
        writer.addElement(GenericRow.of(1, BinaryString.fromString("one")));
        writer.addElement(GenericRow.of(2, BinaryString.fromString("two")));
        writer.addElement(GenericRow.of(3, BinaryString.fromString("three")));
        writer.close();
        out.close();

        try (ParquetFileReader reader =
                ParquetUtil.getParquetReader(
                        fileIO, file, fileIO.getFileSize(file), new Options())) {
            Map<String, CompressionCodecName> codecs = new HashMap<>();
            for (BlockMetaData blockMetaData : reader.getFooter().getBlocks()) {
                for (ColumnChunkMetaData columnChunkMetaData : blockMetaData.getColumns()) {
                    codecs.put(
                            columnChunkMetaData.getPath().toDotString(),
                            columnChunkMetaData.getCodec());
                }
            }

            Assertions.assertThat(codecs)
                    .containsEntry("id", CompressionCodecName.ZSTD)
                    .containsEntry("name", CompressionCodecName.UNCOMPRESSED);
        }
    }

    @Test
    public void testWriteByteStreamSplit() throws Exception {
        Options options = new Options();
        options.set("parquet.enable.dictionary", "false");
        options.set("parquet.enable.bytestreamsplit", "true");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "float_value", DataTypes.FLOAT()),
                        DataTypes.FIELD(1, "double_value", DataTypes.DOUBLE()));

        write(
                format.createWriterFactory(rowType),
                file,
                GenericRow.of(1.25f, 2.5d),
                GenericRow.of(3.75f, 5.0d));

        try (ParquetFileReader reader =
                ParquetUtil.getParquetReader(
                        fileIO, file, fileIO.getFileSize(file), new Options())) {
            for (ColumnChunkMetaData column : reader.getFooter().getBlocks().get(0).getColumns()) {
                Assertions.assertThat(column.getEncodings()).contains(Encoding.BYTE_STREAM_SPLIT);
            }
        }

        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(
                                () -> rowType, rowType, java.util.Collections.emptyList())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null))) {
            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            List<InternalRow> rows = new ArrayList<>();
            reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
            Assertions.assertThat(rows)
                    .containsExactly(GenericRow.of(1.25f, 2.5d), GenericRow.of(3.75f, 5.0d));
        }
    }

    // -----------------------------------------------------------------------------------------
    // end-to-end: a nested predicate must not silently drop rows
    // -----------------------------------------------------------------------------------------

    private RowType nestedPayloadType() {
        return RowType.of(
                new DataType[] {
                    DataTypes.BIGINT(),
                    RowType.of(
                            new DataType[] {
                                DataTypes.DECIMAL(10, 2),
                                DataTypes.TIMESTAMP(3),
                                DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3),
                                DataTypes.BIGINT()
                            },
                            new String[] {"amount", "ts", "ltz", "qty"})
                },
                new String[] {"pk", "payload"});
    }

    /**
     * Reads with {@code predicate} pushed down and returns the primary keys that survived. Parquet
     * filtering is row-group granular, so a matching row may come back alongside non-matching ones
     * — what must never happen is the matching row disappearing.
     */
    private List<Long> readPks(RowType rowType, Predicate predicate) throws IOException {
        List<Predicate> filters = new ArrayList<>();
        filters.add(predicate);
        List<Long> pks = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                fileFormat()
                        .createReaderFactory(() -> rowType, rowType, filters)
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null))) {
            RecordReader.RecordIterator<InternalRow> batch;
            while ((batch = reader.readBatch()) != null) {
                InternalRow row;
                while ((row = batch.next()) != null) {
                    pks.add(row.getLong(0));
                }
                batch.releaseBatch();
            }
        }
        return pks;
    }

    private void writeTwoPayloadRows(RowType rowType) throws IOException {
        Decimal match = Decimal.fromBigDecimal(new BigDecimal("12.34"), 10, 2);
        Decimal other = Decimal.fromBigDecimal(new BigDecimal("99.99"), 10, 2);
        org.apache.paimon.data.Timestamp early =
                org.apache.paimon.data.Timestamp.fromEpochMillis(1704067200000L);
        org.apache.paimon.data.Timestamp late =
                org.apache.paimon.data.Timestamp.fromEpochMillis(1704067200000L + 60_000L);
        write(
                fileFormat().createWriterFactory(rowType),
                file,
                GenericRow.of(1L, GenericRow.of(match, early, early, 7L)),
                GenericRow.of(2L, GenericRow.of(other, late, late, 8L)));
    }

    private NestedFieldTransform payloadLeaf(RowType rowType, String leaf) {
        RowType payload = (RowType) rowType.getTypeAt(1);
        return new NestedFieldTransform(
                new FieldRef(1, "payload", payload), Collections.singletonList(leaf));
    }

    /** Control: a nested BIGINT predicate already carried its full path and kept its row. */
    @Test
    public void testNestedBigIntPredicateKeepsMatchingRows() throws IOException {
        RowType rowType = nestedPayloadType();
        writeTwoPayloadRows(rowType);
        Predicate onQty = new PredicateBuilder(rowType).equal(payloadLeaf(rowType, "qty"), 7L);
        Assertions.assertThat(readPks(rowType, onQty))
                .as("control: the row whose payload.qty equals 7 must survive the filter")
                .contains(1L);
    }

    /**
     * {@link PredicateBuilder#in(Transform, List)} on an empty literal list now builds a valid
     * (always-false) leaf instead of throwing, but {@code FilterApi}'s set predicates refuse an
     * empty set outright, so {@link org.apache.parquet.filter2.predicate.ParquetFilters}'s {@code
     * visitIn} now declines the pushdown for an empty literal list instead of handing parquet-mr a
     * set it will reject. Declining pushdown means this reader layer returns every row unfiltered;
     * the always-false semantics of an empty IN are enforced by residual predicate evaluation
     * upstream, not by parquet-level pruning, so they are out of scope for this test - what matters
     * here is that opening the reader does not throw.
     */
    @Test
    public void testNestedInWithEmptyLiteralsDoesNotCrashTheReader() throws IOException {
        RowType rowType = nestedPayloadType();
        writeTwoPayloadRows(rowType);
        Predicate emptyIn =
                new PredicateBuilder(rowType).in(payloadLeaf(rowType, "qty"), new ArrayList<>());
        Assertions.assertThat(readPks(rowType, emptyIn))
                .as("pushdown is declined, so every row must come back unfiltered - not crash")
                .containsExactlyInAnyOrder(1L, 2L);
    }

    /** Same as {@link #testNestedInWithEmptyLiteralsDoesNotCrashTheReader()}, for NOT IN. */
    @Test
    public void testNestedNotInWithEmptyLiteralsDoesNotCrashTheReader() throws IOException {
        RowType rowType = nestedPayloadType();
        writeTwoPayloadRows(rowType);
        Predicate emptyNotIn =
                new PredicateBuilder(rowType).notIn(payloadLeaf(rowType, "qty"), new ArrayList<>());
        Assertions.assertThat(readPks(rowType, emptyNotIn))
                .as("NOT IN empty-set matches everything, and must not crash the read")
                .containsExactlyInAnyOrder(1L, 2L);
    }

    /**
     * Reading with a predicate on a nested DECIMAL must still return the matching row. The column
     * handed to parquet-mr used to carry only the leaf name, so parquet-mr saw a missing top-level
     * column, treated it as all-null and pruned the row group holding the match.
     */
    @Test
    public void testNestedDecimalPredicateKeepsMatchingRows() throws IOException {
        RowType rowType = nestedPayloadType();
        writeTwoPayloadRows(rowType);
        Decimal match = Decimal.fromBigDecimal(new BigDecimal("12.34"), 10, 2);
        Predicate onAmount =
                new PredicateBuilder(rowType).equal(payloadLeaf(rowType, "amount"), match);
        Assertions.assertThat(readPks(rowType, onAmount))
                .as("the row whose payload.amount equals the literal must survive the filter")
                .contains(1L);
    }

    /** Same as {@link #testNestedDecimalPredicateKeepsMatchingRows()} for LOCAL ZONED TIMESTAMP. */
    @Test
    public void testNestedLocalZonedTimestampPredicateKeepsMatchingRows() throws IOException {
        RowType rowType = nestedPayloadType();
        writeTwoPayloadRows(rowType);
        org.apache.paimon.data.Timestamp early =
                org.apache.paimon.data.Timestamp.fromEpochMillis(1704067200000L);
        Predicate onLtz = new PredicateBuilder(rowType).equal(payloadLeaf(rowType, "ltz"), early);
        Assertions.assertThat(readPks(rowType, onLtz))
                .as("the row whose payload.ltz equals the literal must survive the filter")
                .contains(1L);
    }

    /** Same as {@link #testNestedDecimalPredicateKeepsMatchingRows()} for TIMESTAMP. */
    @Test
    public void testNestedTimestampPredicateKeepsMatchingRows() throws IOException {
        RowType rowType = nestedPayloadType();
        writeTwoPayloadRows(rowType);
        org.apache.paimon.data.Timestamp early =
                org.apache.paimon.data.Timestamp.fromEpochMillis(1704067200000L);
        Predicate onTs = new PredicateBuilder(rowType).equal(payloadLeaf(rowType, "ts"), early);
        Assertions.assertThat(readPks(rowType, onTs))
                .as("the row whose payload.ts equals the literal must survive the filter")
                .contains(1L);
    }

    /**
     * A nested component whose own name contains a dot cannot be addressed by a dot-joined path.
     * Resolution fails, the filter is built against a path the file does not hold, and every row
     * group is pruned — so the matching row disappears.
     */
    @Test
    public void testNestedComponentContainingADotKeepsMatchingRows() throws IOException {
        RowType inner = RowType.of(new DataType[] {DataTypes.BIGINT()}, new String[] {"a.b"});
        RowType rowType =
                RowType.of(new DataType[] {DataTypes.BIGINT(), inner}, new String[] {"pk", "s"});

        write(
                fileFormat().createWriterFactory(rowType),
                file,
                GenericRow.of(1L, GenericRow.of(7L)),
                GenericRow.of(2L, GenericRow.of(8L)));

        Predicate onDotted =
                new PredicateBuilder(rowType)
                        .equal(
                                new NestedFieldTransform(
                                        new FieldRef(1, "s", inner),
                                        Collections.singletonList("a.b")),
                                7L);

        Assertions.assertThat(readPks(rowType, onDotted))
                .as("the row whose s.`a.b` equals 7 must survive the filter")
                .contains(1L);
    }

    /** The dot may sit in the top-level column's own name; the matching row must still survive. */
    @Test
    public void testTopLevelNameContainingADotKeepsMatchingRows() throws IOException {
        RowType inner = RowType.of(new DataType[] {DataTypes.BIGINT()}, new String[] {"city"});
        RowType rowType =
                RowType.of(new DataType[] {DataTypes.BIGINT(), inner}, new String[] {"pk", "a.b"});

        write(
                fileFormat().createWriterFactory(rowType),
                file,
                GenericRow.of(1L, GenericRow.of(7L)),
                GenericRow.of(2L, GenericRow.of(8L)));

        Predicate onNested =
                new PredicateBuilder(rowType)
                        .equal(
                                new NestedFieldTransform(
                                        new FieldRef(1, "a.b", inner),
                                        Collections.singletonList("city")),
                                7L);

        Assertions.assertThat(readPks(rowType, onNested))
                .as("the row whose `a.b`.city equals 7 must survive the filter")
                .contains(1L);
    }

    /**
     * A nested path that joins cleanly (no component contains a dot) can still collide with an
     * unrelated top-level column whose own literal name equals that joined path. The schema below
     * has both a top-level column named {@code "s.a"} (declared INT, so its physical column is
     * INT32) and a nested {@code s.a} (row {@code s} with BIGINT field {@code a}, physical INT64).
     * A predicate on the nested field is re-dispatched as {@code FieldRef("s.a")}, and {@link
     * org.apache.parquet.filter2.predicate.ParquetFilters}'s column lookup checks an exact
     * top-level name before walking the split components - so it resolves the predicate's physical
     * type against the unrelated top-level column instead of {@code s -> a}.
     *
     * <p>parquet-mr itself re-splits any dot-joined column name it is given, so the {@link
     * org.apache.parquet.filter2.predicate.FilterPredicate} still ends up addressing the real,
     * two-segment {@code s -> a} column chunk - but tagged with the wrong (top-level) column's
     * physical type. parquet-mr's {@code SchemaCompatibilityValidator} catches that mismatch at
     * read time and throws {@link IllegalArgumentException}, so today this does not silently drop
     * the row - it fails the read outright for a query that has nothing wrong with it.
     */
    @Test
    public void testNestedPathCollidingWithADottedTopLevelNameKeepsMatchingRows()
            throws IOException {
        RowType inner = RowType.of(new DataType[] {DataTypes.BIGINT()}, new String[] {"a"});
        RowType rowType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), DataTypes.INT(), inner},
                        new String[] {"pk", "s.a", "s"});

        write(
                fileFormat().createWriterFactory(rowType),
                file,
                // top-level `s.a` (INT32) = 999 (does not match), nested s.a (INT64) = 7 (matches)
                GenericRow.of(1L, 999, GenericRow.of(7L)));

        Predicate onNestedSA =
                new PredicateBuilder(rowType)
                        .equal(
                                new NestedFieldTransform(
                                        new FieldRef(2, "s", inner),
                                        Collections.singletonList("a")),
                                7L);

        Assertions.assertThat(readPks(rowType, onNestedSA))
                .as(
                        "the row whose nested s.a equals 7 must survive the filter, "
                                + "even though the unrelated top-level `s.a` column does not")
                .contains(1L);
    }

    /**
     * A declared top-level column whose name contains a dot (say {@code "s.a"}) can be entirely
     * absent from a file - a Format Table's metastore schema need not match what a given file
     * holds. The file below only has a nested {@code s -> a} (INT32); it holds no top-level {@code
     * "s.a"} at all. A predicate built against the declared schema names that missing column as an
     * ordinary (non-nested) {@code FieldRef("s.a")}, which {@code findFileColumn}'s fallback walk
     * still descends into the unrelated nested group instead of reporting the column missing. Since
     * a genuinely missing column always reads as null, {@code s.a IS NULL} must keep every row.
     */
    @Test
    public void testMissingDottedTopLevelFieldIsTreatedAsNullNotAsANestedPath() throws IOException {
        RowType innerActual = RowType.of(new DataType[] {DataTypes.INT()}, new String[] {"a"});
        RowType actualFileType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), innerActual}, new String[] {"pk", "s"});

        write(
                fileFormat().createWriterFactory(actualFileType),
                file,
                GenericRow.of(1L, GenericRow.of(7)),
                GenericRow.of(2L, GenericRow.of(8)));

        // the declared/read schema has a top-level "s.a" that the file above does not hold at all
        RowType declaredType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), DataTypes.BIGINT()},
                        new String[] {"pk", "s.a"});
        Predicate isNull = new PredicateBuilder(declaredType).isNull(1);

        Assertions.assertThat(readPks(declaredType, isNull))
                .as(
                        "every row must survive: the declared top-level `s.a` does not exist in the file")
                .containsExactlyInAnyOrder(1L, 2L);
    }

    /**
     * Companion to {@link #testMissingDottedTopLevelFieldIsTreatedAsNullNotAsANestedPath()}: when a
     * declared dotted top-level column is missing from the file AND there is no group at all under
     * its first component (so there is no ambiguity to guard against), the predicate must still be
     * pushed down and treat the column as null - the fix must not turn every dotted, missing column
     * into a rejected pushdown, only the ones that collide with a real nested column.
     */
    @Test
    public void testMissingDottedTopLevelFieldWithNoCollisionIsStillPushedDown()
            throws IOException {
        RowType actualFileType =
                RowType.of(new DataType[] {DataTypes.BIGINT()}, new String[] {"pk"});

        write(
                fileFormat().createWriterFactory(actualFileType),
                file,
                GenericRow.of(1L),
                GenericRow.of(2L));

        // the declared/read schema has a top-level "x.y" that the file above has no trace of at
        // all - no exact match, and no group "x" to even attempt a walk into
        RowType declaredType =
                RowType.of(
                        new DataType[] {DataTypes.BIGINT(), DataTypes.BIGINT()},
                        new String[] {"pk", "x.y"});
        Predicate isNull = new PredicateBuilder(declaredType).isNull(1);

        Assertions.assertThat(readPks(declaredType, isNull))
                .as("every row must survive: `x.y` is simply absent, with nothing to collide with")
                .containsExactlyInAnyOrder(1L, 2L);
    }

    @Test
    public void testIcebergTimestampMicros() throws Exception {
        Options options = new Options();
        options.set("metadata.iceberg.storage", "table-location");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        RowType rowType =
                RowType.builder()
                        .field("local_timestamp", DataTypes.TIMESTAMP(3))
                        .field("utc_timestamp", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))
                        .field("timestamps", DataTypes.ARRAY(DataTypes.TIMESTAMP(3)))
                        .build();
        // engines such as Spark can pass finer values to a TIMESTAMP(3) column
        Timestamp min = Timestamp.fromEpochMillis(-1691827200124L, 999_999);
        Timestamp max = Timestamp.fromEpochMillis(1691827200123L, 999_000);

        // repeated values, so that the columns are dictionary encoded
        write(
                format.createWriterFactory(rowType),
                file,
                GenericRow.of(min, min, new GenericArray(new Object[] {min})),
                GenericRow.of(max, max, new GenericArray(new Object[] {max})),
                GenericRow.of(min, min, new GenericArray(new Object[] {min})));

        // Iceberg requires MICROS for timestamp and timestamptz, nested ones included
        try (ParquetFileReader reader =
                ParquetUtil.getParquetReader(
                        fileIO, file, fileIO.getFileSize(file), new Options())) {
            List<ColumnDescriptor> columns =
                    reader.getFooter().getFileMetaData().getSchema().getColumns();
            boolean[] adjustedToUTC = {false, true, false};
            Assertions.assertThat(columns).hasSize(adjustedToUTC.length);
            for (int i = 0; i < columns.size(); i++) {
                Assertions.assertThat(columns.get(i).getPrimitiveType().getLogicalTypeAnnotation())
                        .isEqualTo(
                                LogicalTypeAnnotation.timestampType(
                                        adjustedToUTC[i], LogicalTypeAnnotation.TimeUnit.MICROS));
            }
            // the stored micros keep only the milliseconds that Paimon reads and publishes
            Assertions.assertThat(reader.getFooter().getBlocks().get(0).getColumns())
                    .allSatisfy(
                            column -> {
                                Assertions.assertThat(column.getEncodings())
                                        .anyMatch(e -> e.name().contains("DICTIONARY"));
                                Assertions.assertThat(column.getStatistics().genericGetMin())
                                        .isEqualTo(-1691827200124000L);
                                Assertions.assertThat(column.getStatistics().genericGetMax())
                                        .isEqualTo(1691827200123000L);
                            });
        }

        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        List<InternalRow> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, Collections.emptyList())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null))) {
            reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        }
        Assertions.assertThat(rows).hasSize(3);
        for (int field = 0; field < 2; field++) {
            Assertions.assertThat(rows.get(0).getTimestamp(field, 3))
                    .isEqualTo(Timestamp.fromEpochMillis(-1691827200124L));
            Assertions.assertThat(rows.get(1).getTimestamp(field, 3))
                    .isEqualTo(Timestamp.fromEpochMillis(1691827200123L));
        }
        Assertions.assertThat(rows.get(1).getArray(2).getTimestamp(0, 3))
                .isEqualTo(Timestamp.fromEpochMillis(1691827200123L));
    }

    @Test
    public void testMillisFieldOnMicrosFilePushdownKeepsMatchingRows() throws Exception {
        ParquetFileFormat format =
                new ParquetFileFormat(
                        new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
        // a MICROS file written with precision 6 can hold micros within a millisecond
        RowType microsType =
                RowType.builder()
                        .field("local_timestamp", DataTypes.TIMESTAMP(6))
                        .field("utc_timestamp", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6))
                        .build();
        RowType rowType =
                RowType.builder()
                        .field("local_timestamp", DataTypes.TIMESTAMP(3))
                        .field("utc_timestamp", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3))
                        .build();
        PredicateBuilder builder = new PredicateBuilder(rowType);
        for (long millis : new long[] {-1704067200123L, 0L, 1704067200123L}) {
            // the micros of both stored values are read as the millisecond itself
            for (int storedNanos : new int[] {0, 999_000}) {
                Timestamp stored = Timestamp.fromEpochMillis(millis, storedNanos);
                // a single row per file, so that a wrongly pruned row group loses the row
                fileIO.deleteQuietly(file);
                write(format.createWriterFactory(microsType), file, GenericRow.of(stored, stored));
                List<InternalRow> unfiltered = readRows(format, rowType, Collections.emptyList());
                Assertions.assertThat(unfiltered).hasSize(1);
                Assertions.assertThat(unfiltered.get(0).getTimestamp(0, 3))
                        .isEqualTo(Timestamp.fromEpochMillis(millis));

                for (int literalNanos : new int[] {0, 1, 456_000}) {
                    Timestamp literal = Timestamp.fromEpochMillis(millis, literalNanos);
                    for (int field = 0; field < 2; field++) {
                        for (Predicate predicate :
                                Arrays.asList(
                                        builder.lessThan(field, literal),
                                        builder.lessOrEqual(field, literal),
                                        builder.greaterThan(field, literal),
                                        builder.greaterOrEqual(field, literal),
                                        builder.equal(field, literal))) {
                            List<InternalRow> pushed =
                                    readRows(format, rowType, Collections.singletonList(predicate));
                            Assertions.assertThat(pushed.stream().filter(predicate::test))
                                    .as("%s on a file storing %s", predicate, stored)
                                    .hasSize(
                                            (int)
                                                    unfiltered.stream()
                                                            .filter(predicate::test)
                                                            .count());
                        }
                    }
                }
            }
        }
    }

    private List<InternalRow> readRows(
            ParquetFileFormat format, RowType rowType, List<Predicate> filters) throws IOException {
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        List<InternalRow> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, filters)
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null))) {
            reader.forEachRemaining(row -> rows.add(serializer.copy(row)));
        }
        return rows;
    }

    /**
     * A substring match prunes, by dictionary, the row groups holding no matching value, and keeps
     * whole the one that does: its non-matching rows come back too, left to the engine.
     */
    @Test
    public void testStringMatchPrunesRowGroupsByDictionary() throws Exception {
        Options options = new Options();
        // a tiny row-group size gives a row group per 100 rows
        options.set("parquet.block.size", "1");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        RowType rowType = RowType.builder().field("path", DataTypes.STRING()).build();
        String[][] groups = {
            {"/api/orders", "/api/users"}, {"/api/refund", "/api/orders"}, {"/health", null}
        };
        GenericRow[] written = new GenericRow[300];
        for (int i = 0; i < written.length; i++) {
            String value = groups[i / 100][i % 2];
            written[i] = GenericRow.of(value == null ? null : BinaryString.fromString(value));
        }
        write(format.createWriterFactory(rowType), file, written);

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Assertions.assertThat(readPaths(format, rowType, builder.contains(0, "refund")))
                .hasSize(100)
                .containsOnly("/api/refund", "/api/orders");
        Assertions.assertThat(readPaths(format, rowType, builder.endsWith(0, "alth")))
                .hasSize(100)
                .containsOnly("/health", null);
        Assertions.assertThat(
                        readPaths(
                                format,
                                rowType,
                                builder.like(0, BinaryString.fromString("/api/_s%"))))
                .hasSize(100)
                .contains("/api/users");
        Assertions.assertThat(readPaths(format, rowType, builder.contains(0, "pay"))).isEmpty();
    }

    /** A top-level name spelled with a dot is one column, never split into a nested path. */
    @Test
    public void testFilterOnDottedTopLevelName() throws Exception {
        ParquetFileFormat format =
                new ParquetFileFormat(
                        new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
        RowType rowType = RowType.builder().field("request.path", DataTypes.STRING()).build();
        GenericRow[] written = new GenericRow[100];
        for (int i = 0; i < written.length; i++) {
            written[i] = GenericRow.of(BinaryString.fromString("/api/refund"));
        }
        write(format.createWriterFactory(rowType), file, written);

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Assertions.assertThat(
                        readPaths(
                                format,
                                rowType,
                                builder.equal(0, BinaryString.fromString("/api/refund"))))
                .hasSize(100);
        Assertions.assertThat(
                        readPaths(
                                format,
                                rowType,
                                builder.contains(0, BinaryString.fromString("refund"))))
                .hasSize(100);
    }

    /** A literal holding malformed UTF-8 matches by its bytes, not by a String round trip. */
    @Test
    public void testStringMatchOnMalformedUtf8Literal() throws Exception {
        ParquetFileFormat format =
                new ParquetFileFormat(
                        new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
        RowType rowType = RowType.builder().field("path", DataTypes.STRING()).build();
        byte[] bytes = {'a', (byte) 0xFE};
        GenericRow[] written = new GenericRow[100];
        for (int i = 0; i < written.length; i++) {
            written[i] = GenericRow.of(BinaryString.fromBytes(bytes));
        }
        write(format.createWriterFactory(rowType), file, written);

        PredicateBuilder builder = new PredicateBuilder(rowType);
        BinaryString suffix = BinaryString.fromBytes(new byte[] {(byte) 0xFE});
        Assertions.assertThat(
                        readRows(
                                format,
                                rowType,
                                Collections.singletonList(builder.contains(0, suffix))))
                .hasSize(100);
        Assertions.assertThat(
                        readRows(
                                format,
                                rowType,
                                Collections.singletonList(builder.endsWith(0, suffix))))
                .hasSize(100);
    }

    /**
     * parquet-mr reads dictionaries by dot-joined path, so a dotted top-level column and a nested
     * field joining to the same string cannot be told apart and neither is filtered.
     */
    @Test
    public void testFilterOnDottedTopLevelNameSharedWithNestedField() throws Exception {
        ParquetFileFormat format =
                new ParquetFileFormat(
                        new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
        RowType rowType =
                RowType.builder()
                        .field("request.path", DataTypes.STRING())
                        .field(
                                "request",
                                DataTypes.ROW(DataTypes.FIELD(10, "path", DataTypes.STRING())))
                        .build();
        GenericRow[] written = new GenericRow[100];
        for (int i = 0; i < written.length; i++) {
            written[i] =
                    GenericRow.of(
                            BinaryString.fromString("/api/refund"),
                            GenericRow.of(BinaryString.fromString("/health")));
        }
        write(format.createWriterFactory(rowType), file, written);

        PredicateBuilder builder = new PredicateBuilder(rowType);
        Predicate[] matching = {
            builder.contains(0, BinaryString.fromString("refund")),
            builder.endsWith(0, BinaryString.fromString("refund")),
            builder.equal(0, BinaryString.fromString("/api/refund")),
            builder.in(
                    0,
                    Arrays.<Object>asList(
                            BinaryString.fromString("/api/refund"),
                            BinaryString.fromString("/api/orders")))
        };
        for (Predicate predicate : matching) {
            Assertions.assertThat(readRows(format, rowType, Collections.singletonList(predicate)))
                    .as(predicate.toString())
                    .hasSize(100);
        }
    }

    /**
     * A literal of malformed UTF-8 compares by its bytes in every predicate, and one holding U+FFFD
     * - what a String round trip leaves of such bytes - is not pushed down, whichever branch of an
     * OR it sits in.
     */
    @Test
    public void testMalformedUtf8LiteralBesideStringMatch() throws Exception {
        ParquetFileFormat format =
                new ParquetFileFormat(
                        new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
        RowType rowType = RowType.builder().field("path", DataTypes.STRING()).build();
        byte[] bytes = {'a', (byte) 0xFE};
        GenericRow[] written = new GenericRow[100];
        for (int i = 0; i < written.length; i++) {
            written[i] = GenericRow.of(BinaryString.fromBytes(bytes));
        }
        write(format.createWriterFactory(rowType), file, written);

        PredicateBuilder builder = new PredicateBuilder(rowType);
        BinaryString missing = BinaryString.fromString("xyz");
        for (BinaryString literal :
                new BinaryString[] {
                    BinaryString.fromBytes(bytes), BinaryString.fromString("a\uFFFD")
                }) {
            Predicate[] matching = {
                builder.equal(0, literal),
                builder.startsWith(0, literal),
                builder.greaterOrEqual(0, literal),
                PredicateBuilder.or(builder.contains(0, missing), builder.equal(0, literal)),
                PredicateBuilder.or(builder.endsWith(0, missing), builder.startsWith(0, literal)),
                PredicateBuilder.or(
                        builder.like(0, BinaryString.fromString("%xyz%")),
                        builder.in(0, Arrays.<Object>asList(literal, missing)))
            };
            for (Predicate predicate : matching) {
                Assertions.assertThat(
                                readRows(format, rowType, Collections.singletonList(predicate)))
                        .as(predicate.toString())
                        .hasSize(100);
            }
        }
    }

    /**
     * Pushdown may read more rows than a predicate matches, never fewer: each predicate is read
     * with pushdown and compared with the whole file filtered by the predicate itself. Columns,
     * stored values, literals and predicates are crossed instead of picked one by one, so a new
     * pushdown is covered by adding it to {@link #stringPredicates}.
     */
    @Test
    public void testStringPushdownKeepsMatchingRows() throws Exception {
        Options options = new Options();
        // a row group per 100 rows, so that a wrongly pruned one loses its rows
        options.set("parquet.block.size", "1");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        DataType string = DataTypes.STRING();
        DataType nested = DataTypes.ROW(DataTypes.FIELD(10, "b", string));
        // the filtered column first, alone or beside one that joins to the same dotted name
        DataType[][] types = {{string}, {string}, {nested}, {string, nested}, {nested, string}};
        String[][] names = {{"s"}, {"a.b"}, {"a"}, {"a.b", "a"}, {"a", "a.b"}};
        BinaryString malformed = BinaryString.fromBytes(new byte[] {'a', (byte) 0xFE});
        // each row group alternates two of these
        List<BinaryString> values =
                Stream.of("/api/orders", "/api/users", "/api/refund", "\u9000\u6b3e/x", "/health")
                        .map(BinaryString::fromString)
                        .collect(Collectors.toList());
        values.addAll(Arrays.asList(null, BinaryString.fromString("a\uFFFD"), malformed));
        List<BinaryString> literals =
                Stream.of("refund", "users", "nope", "\u9000\u6b3e", "", "a\uFFFD")
                        .map(BinaryString::fromString)
                        .collect(Collectors.toList());
        literals.add(malformed);

        boolean pruned = false;
        for (int shape = 0; shape < types.length; shape++) {
            RowType rowType = RowType.of(types[shape], names[shape]);
            GenericRow[] written = new GenericRow[values.size() * 50];
            for (int i = 0; i < written.length; i++) {
                written[i] = new GenericRow(rowType.getFieldCount());
                for (int field = 0; field < rowType.getFieldCount(); field++) {
                    BinaryString value =
                            field == 0
                                    ? values.get(i / 100 * 2 + i % 2)
                                    : BinaryString.fromString("/api/other");
                    written[i].setField(
                            field, types[shape][field] == nested ? GenericRow.of(value) : value);
                }
            }
            fileIO.deleteQuietly(file);
            write(format.createWriterFactory(rowType), file, written);
            List<InternalRow> unfiltered = readRows(format, rowType, Collections.emptyList());

            FieldRef ref = new FieldRef(0, names[shape][0], types[shape][0]);
            Transform column =
                    types[shape][0] == nested
                            ? new NestedFieldTransform(ref, Collections.singletonList("b"))
                            : new FieldTransform(ref);
            for (Predicate predicate :
                    stringPredicates(new PredicateBuilder(rowType), column, literals)) {
                List<InternalRow> pushed =
                        readRows(format, rowType, PredicateBuilder.splitAnd(predicate));
                Assertions.assertThat(pushed.stream().filter(predicate::test).count())
                        .as("%s on %s", predicate, rowType)
                        .isEqualTo(unfiltered.stream().filter(predicate::test).count());
                pruned |= pushed.size() < unfiltered.size();
            }
        }
        // otherwise nothing above was filtered at all
        Assertions.assertThat(pruned).isTrue();
    }

    private static List<Predicate> stringPredicates(
            PredicateBuilder builder, Transform column, List<BinaryString> literals) {
        List<Predicate> leaves = new ArrayList<>();
        leaves.add(builder.isNull(column));
        leaves.add(builder.isNotNull(column));
        for (BinaryString literal : literals) {
            // more than 20 literals: fewer become an OR of equals
            List<Object> many =
                    new ArrayList<>(Collections.nCopies(21, BinaryString.fromString("nope")));
            many.add(literal);
            leaves.add(builder.equal(column, literal));
            leaves.add(builder.notEqual(column, literal));
            leaves.add(builder.lessThan(column, literal));
            leaves.add(builder.greaterOrEqual(column, literal));
            leaves.add(builder.in(column, many));
            leaves.add(builder.notIn(column, many));
            leaves.add(builder.startsWith(column, literal));
            leaves.add(builder.endsWith(column, literal));
            leaves.add(builder.contains(column, literal));
        }
        for (String pattern : new String[] {"/api/_s%", "%a%s%", "a_"}) {
            leaves.add(builder.like(column, BinaryString.fromString(pattern)));
            leaves.add(builder.notLike(column, BinaryString.fromString(pattern)));
        }

        List<Predicate> predicates = new ArrayList<>(leaves);
        // each leaf beside a string match: what one side pushes down, the other has to allow
        for (Predicate match :
                new Predicate[] {
                    builder.contains(column, BinaryString.fromString("nope")),
                    builder.endsWith(column, BinaryString.fromString("users")),
                    builder.like(column, BinaryString.fromString("%a%s%"))
                }) {
            for (Predicate leaf : leaves) {
                predicates.add(PredicateBuilder.or(match, leaf));
                predicates.add(PredicateBuilder.and(match, leaf));
            }
        }
        return predicates;
    }

    private List<String> readPaths(ParquetFileFormat format, RowType rowType, Predicate predicate)
            throws IOException {
        List<String> paths = new ArrayList<>();
        for (InternalRow row : readRows(format, rowType, Collections.singletonList(predicate))) {
            paths.add(row.isNullAt(0) ? null : row.getString(0).toString());
        }
        return paths;
    }

    @Test
    public void testMillisFieldOnMicrosFileWithSubMillis() throws Exception {
        Options options = new Options();
        // a tiny row-group size gives a row group per 100 rows
        options.set("parquet.block.size", "1");
        options.set("parquet.enable.dictionary", "false");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        RowType microsType =
                RowType.builder().field("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(6)).build();
        RowType millisType =
                RowType.builder().field("ts", DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE(3)).build();
        long baseMillis = 1691827200000L;
        int rowCount = 1000;
        GenericRow[] written = new GenericRow[rowCount];
        for (int i = 0; i < rowCount; i++) {
            // every value is 456 microseconds past its millisecond
            written[i] = GenericRow.of(Timestamp.fromEpochMillis(baseMillis + i, 456_000));
        }
        write(format.createWriterFactory(microsType), file, written);

        // the first row of the third row group: its millisecond is below the group's micros
        long firstRowOfGroup;
        try (ParquetFileReader reader =
                ParquetUtil.getParquetReader(
                        fileIO, file, fileIO.getFileSize(file), new Options())) {
            List<BlockMetaData> blocks = reader.getFooter().getBlocks();
            Assertions.assertThat(blocks).hasSizeGreaterThan(2);
            firstRowOfGroup = blocks.get(0).getRowCount() + blocks.get(1).getRowCount();
        }
        Timestamp target = Timestamp.fromEpochMillis(baseMillis + firstRowOfGroup);

        List<Timestamp> values = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                format.createReaderFactory(
                                () -> millisType,
                                millisType,
                                Collections.singletonList(
                                        new PredicateBuilder(millisType).equal(0, target)))
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null))) {
            reader.forEachRemaining(row -> values.add(row.getTimestamp(0, 3)));
        }
        Assertions.assertThat(values).contains(target).hasSizeLessThan(rowCount);

        // statistics bound the millisecond values the field reads
        SimpleColStats[] stats =
                format.createStatsExtractor(
                                millisType,
                                new SimpleColStatsCollector.Factory[] {
                                    SimpleColStatsCollector.from("full")
                                })
                        .get()
                        .extract(fileIO, file, fileIO.getFileSize(file));
        Assertions.assertThat(stats[0].min()).isEqualTo(Timestamp.fromEpochMillis(baseMillis));
        Assertions.assertThat(stats[0].max())
                .isEqualTo(Timestamp.fromEpochMillis(baseMillis + rowCount - 1));
    }

    @Test
    public void testIcebergStorageOptionEnablesMicros() throws Exception {
        RowType rowType = RowType.builder().field("ts", DataTypes.TIMESTAMP(3)).build();
        Timestamp timestamp = Timestamp.fromEpochMillis(1691827200123L);
        String[][] cases = {
            {null, "MILLIS"},
            {"DISABLED", "MILLIS"},
            {"hive-catalog", "MICROS"}
        };
        for (String[] c : cases) {
            Options options = new Options();
            if (c[0] != null) {
                options.set("metadata.iceberg.storage", c[0]);
            }
            ParquetFileFormat format =
                    new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
            fileIO.deleteQuietly(file);
            write(format.createWriterFactory(rowType), file, GenericRow.of(timestamp));
            try (ParquetFileReader reader =
                    ParquetUtil.getParquetReader(
                            fileIO, file, fileIO.getFileSize(file), new Options())) {
                Assertions.assertThat(
                                reader.getFooter()
                                        .getFileMetaData()
                                        .getSchema()
                                        .getType("ts")
                                        .getLogicalTypeAnnotation())
                        .as("metadata.iceberg.storage=%s", c[0])
                        .isEqualTo(
                                LogicalTypeAnnotation.timestampType(
                                        false, LogicalTypeAnnotation.TimeUnit.valueOf(c[1])));
            }
        }
    }
}
