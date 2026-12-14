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

package org.apache.paimon.format.orc;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatMetadataUtils;
import org.apache.paimon.format.FormatReadWriteTest;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.OrcOptions;
import org.apache.paimon.format.SimpleColStats;
import org.apache.paimon.format.SupportsFieldMetadata;
import org.apache.paimon.format.SupportsWriterMetadata;
import org.apache.paimon.format.orc.filter.OrcSimpleStatsExtractor;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.hive.ql.exec.vector.TimestampColumnVector;
import org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch;
import org.apache.orc.OrcFile;
import org.apache.orc.Reader;
import org.apache.orc.TimestampColumnStatistics;
import org.apache.orc.TypeDescription;
import org.apache.orc.Writer;
import org.junit.jupiter.api.Test;

import java.io.File;
import java.io.IOException;
import java.lang.reflect.Method;
import java.net.URL;
import java.net.URLClassLoader;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.TimeZone;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

/** An orc {@link FormatReadWriteTest}. */
public class OrcFormatReadWriteTest extends FormatReadWriteTest {

    @Test
    public void testArrayBlobDescriptors() throws Exception {
        testArrayBlobDescriptorRoundTrip();
    }

    private final FileFormat legacyFormat =
            new OrcFileFormat(
                    new FileFormatFactory.FormatContext(
                            new Options(
                                    new HashMap<String, String>() {
                                        {
                                            put(
                                                    OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE.key(),
                                                    "true");
                                        }
                                    }),
                            1024,
                            1024));

    private final FileFormat newFormat =
            new OrcFileFormat(
                    new FileFormatFactory.FormatContext(
                            new Options(
                                    new HashMap<String, String>() {
                                        {
                                            put(
                                                    OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE.key(),
                                                    "false");
                                        }
                                    }),
                            1024,
                            1024));

    protected OrcFormatReadWriteTest() {
        super("orc");
    }

    @Test
    public void testWriteMetadata() throws IOException {
        RowType rowType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(1, "name", DataTypes.STRING()));

        PositionOutputStream out = fileIO.newOutputStream(file, false);
        FormatWriter writer = newFormat.createWriterFactory(rowType).create(out, "zstd");
        Map<String, String> fieldMetadata = new HashMap<>();
        fieldMetadata.put("paimon.test.field-key", "field-value");
        fieldMetadata.put("paimon.test.field-version", "1");
        Map<String, Map<String, String>> fieldMetadataByName = new HashMap<>();
        fieldMetadataByName.put("name", fieldMetadata);
        byte[] arrowSchemaBytes =
                FormatMetadataUtils.buildArrowSchemaMetadata(
                        rowType, fieldMetadataByName, OrcTypeUtil.PAIMON_ORC_FIELD_ID_KEY);
        Map<String, byte[]> metadata = new HashMap<>();
        metadata.put("paimon.test.key", "paimon-test-value".getBytes(StandardCharsets.UTF_8));
        metadata.put(FormatMetadataUtils.ARROW_SCHEMA_METADATA_KEY, arrowSchemaBytes);
        ((SupportsWriterMetadata) writer).addMetadata(metadata);
        writer.addElement(GenericRow.of(1, org.apache.paimon.data.BinaryString.fromString("one")));
        writer.close();
        assertThatThrownBy(() -> ((SupportsWriterMetadata) writer).addMetadata(metadata))
                .isInstanceOf(IllegalStateException.class);
        out.close();

        try (org.apache.orc.Reader reader =
                OrcReaderFactory.createReader(
                        new org.apache.hadoop.conf.Configuration(false), fileIO, file, null)) {
            ByteBuffer value = reader.getMetadataValue("paimon.test.key");
            Map<String, byte[]> decodedMetadata =
                    FormatMetadataUtils.decodeMetadata(
                            Collections.singletonMap(
                                    "paimon.test.key",
                                    StandardCharsets.UTF_8.decode(value.duplicate()).toString()));
            assertThat(new String(decodedMetadata.get("paimon.test.key"), StandardCharsets.UTF_8))
                    .isEqualTo("paimon-test-value");
        }

        FormatReaderContext context =
                new FormatReaderContext(fileIO, file, fileIO.getFileSize(file), null, null);
        Map<String, Map<String, String>> readFieldMetadata =
                ((SupportsFieldMetadata) newFormat).readFieldMetadata(context);
        assertThat(readFieldMetadata).containsOnlyKeys("id", "name");
        assertThat(readFieldMetadata.get("id"))
                .containsEntry(OrcTypeUtil.PAIMON_ORC_FIELD_ID_KEY, "0");
        assertThat(readFieldMetadata.get("name")).containsAllEntriesOf(fieldMetadata);
        assertThat(readFieldMetadata.get("name"))
                .containsEntry(OrcTypeUtil.PAIMON_ORC_FIELD_ID_KEY, "1");
    }

    @Test
    public void testTimestampLTZWithLegacyWriteAndRead() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE());
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        PositionOutputStream out = fileIO.newOutputStream(file, false);
        FormatWriter writer = legacyFormat.createWriterFactory(rowType).create(out, "zstd");
        Timestamp localTimestamp =
                Timestamp.fromLocalDateTime(
                        LocalDateTime.parse(
                                "2024-12-12 10:10:10",
                                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        GenericRow record = GenericRow.of(localTimestamp);
        writer.addElement(record);
        writer.close();
        out.close();

        RecordReader<InternalRow> reader =
                legacyFormat
                        .createReaderFactory(rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null));
        List<InternalRow> result = new ArrayList<>();
        reader.forEachRemaining(row -> result.add(serializer.copy(row)));

        assertThat(result).containsExactly(GenericRow.of(localTimestamp));
    }

    @Test
    public void testTimestampLTZWithNewWriteAndRead() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE());
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        PositionOutputStream out = fileIO.newOutputStream(file, false);
        FormatWriter writer = newFormat.createWriterFactory(rowType).create(out, "zstd");
        Timestamp localTimestamp =
                Timestamp.fromLocalDateTime(
                        LocalDateTime.parse(
                                "2024-12-12 10:10:10",
                                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        GenericRow record = GenericRow.of(localTimestamp);
        writer.addElement(record);
        writer.close();
        out.close();

        RecordReader<InternalRow> reader =
                newFormat
                        .createReaderFactory(rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null));
        List<InternalRow> result = new ArrayList<>();
        reader.forEachRemaining(row -> result.add(serializer.copy(row)));

        assertThat(result).containsExactly(GenericRow.of(localTimestamp));
    }

    /**
     * {@link org.apache.paimon.predicate.PredicateBuilder#in(int, List)} on an empty literal list
     * is a legitimate always-false leaf, but Hive's {@code SearchArgument.Builder.in(...)} rejects
     * a zero-length call outright ({@code IllegalArgumentException("Can't create in expression with
     * no arguments")}). Opening a reader with such a predicate must not crash; the always-false (or
     * always-true, for NOT IN) semantics are enforced by residual evaluation upstream, not by
     * ORC-level pruning.
     */
    @Test
    public void testEmptyInAndNotInPredicatesDoNotCrashTheReader() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.FIELD(0, "id", DataTypes.BIGINT()));
        write(
                fileFormat().createWriterFactory(rowType),
                file,
                GenericRow.of(1L),
                GenericRow.of(2L));

        org.apache.paimon.predicate.Predicate emptyIn =
                new org.apache.paimon.predicate.PredicateBuilder(rowType)
                        .in(0, Collections.emptyList());
        org.apache.paimon.predicate.Predicate emptyNotIn =
                new org.apache.paimon.predicate.PredicateBuilder(rowType)
                        .notIn(0, Collections.emptyList());

        for (org.apache.paimon.predicate.Predicate predicate : Arrays.asList(emptyIn, emptyNotIn)) {
            List<org.apache.paimon.predicate.Predicate> filters = new ArrayList<>();
            filters.add(predicate);
            try (RecordReader<InternalRow> reader =
                    fileFormat()
                            .createReaderFactory(rowType, rowType, filters)
                            .createReader(
                                    new FormatReaderContext(
                                            fileIO, file, fileIO.getFileSize(file), null, null))) {
                int count = 0;
                RecordReader.RecordIterator<InternalRow> batch;
                while ((batch = reader.readBatch()) != null) {
                    while (batch.next() != null) {
                        count++;
                    }
                    batch.releaseBatch();
                }
                assertThat(count).as(predicate.toString()).isEqualTo(2);
            }
        }
    }

    @Test
    public void testTimestampLTZWithNewWriteAndLegacyRead() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE());
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        PositionOutputStream out = fileIO.newOutputStream(file, false);
        FormatWriter writer = newFormat.createWriterFactory(rowType).create(out, "zstd");
        Timestamp localTimestamp =
                Timestamp.fromLocalDateTime(
                        LocalDateTime.parse(
                                "2024-12-12 10:10:10",
                                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        GenericRow record = GenericRow.of(localTimestamp);
        writer.addElement(record);
        writer.close();
        out.close();

        RecordReader<InternalRow> reader =
                legacyFormat
                        .createReaderFactory(rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null));
        List<InternalRow> result = new ArrayList<>();
        reader.forEachRemaining(row -> result.add(serializer.copy(row)));
        Timestamp shiftedTimestamp =
                Timestamp.fromEpochMillis(
                        localTimestamp.getMillisecond()
                                + TimeZone.getDefault().getOffset(localTimestamp.getMillisecond()),
                        localTimestamp.getNanoOfMillisecond());

        assertThat(result).containsExactly(GenericRow.of(shiftedTimestamp));
    }

    @Test
    public void testTimestampLTZWithLegacyWriteAndNewRead() throws IOException {
        RowType rowType = DataTypes.ROW(DataTypes.TIMESTAMP_WITH_LOCAL_TIME_ZONE());
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        PositionOutputStream out = fileIO.newOutputStream(file, false);
        FormatWriter writer = legacyFormat.createWriterFactory(rowType).create(out, "zstd");
        Timestamp localTimestamp =
                Timestamp.fromLocalDateTime(
                        LocalDateTime.parse(
                                "2024-12-12 10:10:10",
                                DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss")));
        GenericRow record = GenericRow.of(localTimestamp);
        writer.addElement(record);
        writer.close();
        out.close();

        RecordReader<InternalRow> reader =
                newFormat
                        .createReaderFactory(rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null));
        List<InternalRow> result = new ArrayList<>();
        reader.forEachRemaining(row -> result.add(serializer.copy(row)));
        Timestamp shiftedTimestamp =
                Timestamp.fromEpochMillis(
                        localTimestamp.getMillisecond()
                                - TimeZone.getDefault().getOffset(localTimestamp.getMillisecond()),
                        localTimestamp.getNanoOfMillisecond());

        assertThat(result).containsExactly(GenericRow.of(shiftedTimestamp));
    }

    /**
     * TIMESTAMP without time zone is a wall clock. A value inside a DST gap of the JVM zone, and
     * any value before the Gregorian cutover, must come back unchanged when the file is written and
     * read under different default zones.
     */
    @Test
    public void testTimestampWithoutZoneRoundTripIgnoresDefaultZoneAndCutover() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            List<Timestamp> values = wallClockTimestamps();
            TimeZone newYork = TimeZone.getTimeZone("America/New_York");
            TimeZone lisbon = TimeZone.getTimeZone("Europe/Lisbon");

            TimeZone.setDefault(newYork);
            writeTimestamps(file, values);
            assertTimestamps(file, values);
            assertTimestampStats(file, values);
            assertGapValueSurvivesEqualityFilter(file);

            TimeZone.setDefault(lisbon);
            assertTimestamps(file, values);
            assertTimestampStats(file, values);

            Path lisbonFile = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(lisbonFile, values);
            assertTimestamps(lisbonFile, values);
            assertTimestampStats(lisbonFile, values);
            assertGapValueSurvivesEqualityFilter(lisbonFile);

            TimeZone.setDefault(newYork);
            assertTimestamps(lisbonFile, values);
            assertTimestampStats(lisbonFile, values);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    /**
     * Files written before this change stored {@code java.sql.Timestamp.valueOf} in the JVM zone. A
     * normal wall clock still reads back. A DST-gap value was already stored an hour later, and a
     * pre-1582 value was already stored on the hybrid calendar; those bytes stay as they were.
     */
    @Test
    public void testHistoricalLocalTimestampEncodingStillReads() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
            TypeDescription schema =
                    TypeDescription.createStruct()
                            .addField("f0", TypeDescription.createTimestamp());
            Writer writer =
                    OrcFile.createWriter(
                            new org.apache.hadoop.fs.Path(file.toUri()),
                            OrcFile.writerOptions(new Configuration(false)).setSchema(schema));
            VectorizedRowBatch batch = schema.createRowBatch();
            TimestampColumnVector column = (TimestampColumnVector) batch.cols[0];
            LocalDateTime[] written = {
                LocalDateTime.of(2024, 6, 15, 12, 34, 56, 789_000_000),
                LocalDateTime.of(2020, 3, 8, 2, 30, 0, 123_456_000),
                LocalDateTime.of(1, 1, 1, 0, 0)
            };
            for (LocalDateTime value : written) {
                column.set(batch.size, java.sql.Timestamp.valueOf(value));
                batch.size++;
            }
            writer.addRowBatch(batch);
            writer.close();

            RowType rowType = timestampRowType();
            InternalRowSerializer serializer = new InternalRowSerializer(rowType);
            RecordReader<InternalRow> reader =
                    fileFormat()
                            .createReaderFactory(rowType, rowType, new ArrayList<>())
                            .createReader(
                                    new FormatReaderContext(
                                            fileIO, file, fileIO.getFileSize(file), null, null));
            List<Timestamp> actual = new ArrayList<>();
            reader.forEachRemaining(row -> actual.add(serializer.copy(row).getTimestamp(0, 6)));
            reader.close();
            assertThat(actual)
                    .containsExactly(
                            Timestamp.fromLocalDateTime(written[0]),
                            Timestamp.fromLocalDateTime(
                                    LocalDateTime.of(2020, 3, 8, 3, 30, 0, 123_456_000)),
                            Timestamp.fromLocalDateTime(LocalDateTime.of(0, 12, 30, 0, 0)));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    /**
     * ORC 1.9.8 divides vector milliseconds by 1000 toward zero, so a fractional timestamp in the
     * last second before the epoch was stored as the following second. Readback and equality
     * pruning must keep the original value on both sides of the epoch.
     */
    @Test
    public void testEpochMillisecondNeighborsInSameFile() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            Timestamp minusOne = Timestamp.fromEpochMillis(-1, 999_999);
            Timestamp plus999 = Timestamp.fromEpochMillis(999, 0);
            List<Timestamp> values = Arrays.asList(minusOne, plus999);
            Path path = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(path, values);
            assertTimestamps(path, values);
            assertTimestampStats(path, values);
            assertEqualityKeeps(path, minusOne);
            assertEqualityKeeps(path, plus999);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testLegacyStockTimestampEncodingAroundEpoch() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            Timestamp plus999 = Timestamp.fromEpochMillis(999L, 0);
            Path plusPath = new Path(parent, UUID.randomUUID() + ".orc");
            writeStockEncodedTimestamps(plusPath, Collections.singletonList(plus999));
            assertTimestamps(plusPath, Collections.singletonList(plus999));

            assertStockOrcTimestampReadback(999L, 999_000_000, Timestamp.fromEpochMillis(999L, 0));
            assertStockOrcTimestampReadback(
                    999L, 999_999_000, Timestamp.fromEpochMillis(999L, 999_000));
            assertStockOrcTimestampReadback(
                    999L, 999_999_999, Timestamp.fromEpochMillis(999L, 999_999));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testTimestampAroundEpochRoundTripAndEqualityPruning() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            List<Timestamp> values = epochBoundaryTimestamps();
            Timestamp before = values.get(0);
            Timestamp after = values.get(values.size() - 1);
            for (String zoneId : new String[] {"America/New_York", "Asia/Shanghai"}) {
                TimeZone.setDefault(TimeZone.getTimeZone(zoneId));
                Path path = new Path(parent, UUID.randomUUID() + ".orc");
                writeTimestamps(path, values);
                assertTimestamps(path, values);
                assertTimestampStats(path, values);
                assertEqualityKeeps(path, before);
                assertEqualityKeeps(path, after);

                Path onlyBefore = new Path(parent, UUID.randomUUID() + ".orc");
                writeTimestamps(onlyBefore, Collections.singletonList(before));
                assertEqualityKeeps(onlyBefore, before);
                assertEqualityDrops(onlyBefore, after);

                Path onlyAfter = new Path(parent, UUID.randomUUID() + ".orc");
                writeTimestamps(onlyAfter, Collections.singletonList(after));
                assertEqualityKeeps(onlyAfter, after);
                assertEqualityDrops(onlyAfter, before);
            }
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testNegativeFractionalTimestampPushdownSuppressed() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            Timestamp value =
                    Timestamp.fromLocalDateTime(
                            LocalDateTime.of(1969, 12, 31, 23, 59, 58, 999_000_000));
            Path path = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(path, Collections.singletonList(value));
            assertPredicateKeepsRow(
                    path, new PredicateBuilder(timestampRowType()).greaterThan(0, value));
            assertPredicateKeepsRow(
                    path,
                    new PredicateBuilder(timestampRowType())
                            .notEqual(
                                    0,
                                    Timestamp.fromLocalDateTime(
                                            LocalDateTime.of(
                                                    1969, 12, 31, 23, 59, 57, 999_000_000))));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testIntegralSecondBoundaryTimestampGreaterThanPushdown() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            Timestamp value = Timestamp.fromEpochMillis(-1500L, 0);
            Path path = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(path, Collections.singletonList(value));
            assertPredicateKeepsRow(
                    path,
                    new PredicateBuilder(timestampRowType())
                            .greaterThan(0, Timestamp.fromEpochMillis(-2000L)));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testNegativeEpochMixedFractionalTimestampStats() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            List<Timestamp> values =
                    Arrays.asList(
                            Timestamp.fromEpochMillis(-2000L),
                            Timestamp.fromEpochMillis(-1999L),
                            Timestamp.fromEpochMillis(-1500L));
            Path path = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(path, values);
            assertTimestampStatsOmitted(path);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testShiftedNegativeEpochTwoValueTimestampStatsOmitted() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            List<Timestamp> values =
                    Arrays.asList(
                            Timestamp.fromEpochMillis(-1999L), Timestamp.fromEpochMillis(-1500L));
            Path path = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(path, values);
            assertTimestampStatsOmitted(path);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testShiftedNegativePositiveOnlyTimestampStatsExact() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            List<Timestamp> values =
                    Arrays.asList(
                            Timestamp.fromEpochMillis(5_000L), Timestamp.fromEpochMillis(6_000L));
            Path path = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(path, values);
            assertTimestampStats(path, values);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testPositiveRangeLiteralPushdownWithMixedEpochValues() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            List<Timestamp> values =
                    Arrays.asList(
                            Timestamp.fromEpochMillis(-1500L),
                            Timestamp.fromEpochMillis(600L),
                            Timestamp.fromEpochMillis(800L));
            Path path = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(path, values);
            PredicateBuilder builder = new PredicateBuilder(timestampRowType());
            assertPredicateRowCount(
                    path, builder.lessThan(0, Timestamp.fromEpochMillis(1000L)), 3);
            assertPredicateRowCount(
                    path, builder.greaterThan(0, Timestamp.fromEpochMillis(500L)), 2);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    @Test
    public void testProlepticTimestampSubSecondStatsOrder() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            List<Timestamp> values =
                    Arrays.asList(
                            Timestamp.fromLocalDateTime(
                                    LocalDateTime.of(1969, 12, 31, 23, 59, 58, 0)),
                            Timestamp.fromLocalDateTime(
                                    LocalDateTime.of(1969, 12, 31, 23, 59, 58, 1_000_000)));
            Path path = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(path, values);
            assertTimestampStats(path, values);
        } finally {
            TimeZone.setDefault(original);
        }
    }

    private void assertPredicateKeepsRow(Path path, Predicate predicate) throws IOException {
        assertPredicateRowCount(path, predicate, 1);
    }

    private void assertPredicateRowCount(Path path, Predicate predicate, int expected)
            throws IOException {
        RowType rowType = timestampRowType();
        List<Predicate> filters = new ArrayList<>();
        filters.add(predicate);
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        RecordReader<InternalRow> reader =
                fileFormat()
                        .createReaderFactory(rowType, rowType, filters)
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, path, fileIO.getFileSize(path), null, null));
        List<InternalRow> result = new ArrayList<>();
        reader.forEachRemaining(row -> result.add(serializer.copy(row)));
        reader.close();
        assertThat(result).hasSize(expected);
    }

    @Test
    public void testStockOrcReadsNegativeFractionalBeforeEpoch() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("UTC"));
            Timestamp beforeSecond =
                    Timestamp.fromLocalDateTime(
                            LocalDateTime.of(1969, 12, 31, 23, 59, 58, 999_999_000));
            Path beforePath = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(beforePath, Collections.singletonList(beforeSecond));
            List<Long> stockMillis = readTimestampColumnWithStockOrc(beforePath);
            assertThat(stockMillis)
                    .containsExactly(OrcTimestampUtil.toWriteSqlTimestamp(beforeSecond).getTime());
            assertTimestamps(beforePath, Collections.singletonList(beforeSecond));

            // Shifted-negative files keep stock ORC millis; Paimon restores the wall clock on read.
            Timestamp minusOne = Timestamp.fromEpochMillis(-1, 999_999);
            Path minusOnePath = new Path(parent, UUID.randomUUID() + ".orc");
            writeTimestamps(minusOnePath, Collections.singletonList(minusOne));
            long stockMinusOneMillis = OrcTimestampUtil.toWriteSqlTimestamp(minusOne).getTime();
            assertThat(readTimestampColumnWithStockOrc(minusOnePath))
                    .containsExactly(stockMinusOneMillis);
            assertTimestamps(minusOnePath, Collections.singletonList(minusOne));
        } finally {
            TimeZone.setDefault(original);
        }
    }

    /**
     * The file stores proleptic millis, so the footer must say the writer used the proleptic
     * Gregorian calendar. A stock ORC reader asked to convert to that calendar then returns the
     * original values instead of shifting them again.
     */
    @Test
    public void testStockOrcReadsProlepticWallClock() throws Exception {
        TimeZone original = TimeZone.getDefault();
        try {
            TimeZone.setDefault(TimeZone.getTimeZone("America/New_York"));
            RowType rowType = DataTypes.ROW(DataTypes.TIMESTAMP(6), DataTypes.DATE());
            LocalDateTime[] timestamps = {
                LocalDateTime.of(1, 1, 1, 0, 0),
                LocalDateTime.of(1582, 10, 4, 0, 0),
                LocalDateTime.of(1582, 10, 15, 0, 0),
                LocalDateTime.of(2024, 6, 15, 12, 34, 56, 789_000_000)
            };
            Path path = new Path(parent, UUID.randomUUID() + ".orc");
            PositionOutputStream out = fileIO.newOutputStream(path, false);
            FormatWriter writer = fileFormat().createWriterFactory(rowType).create(out, "zstd");
            for (LocalDateTime timestamp : timestamps) {
                writer.addElement(
                        GenericRow.of(
                                Timestamp.fromLocalDateTime(timestamp),
                                (int) timestamp.toLocalDate().toEpochDay()));
            }
            writer.close();
            out.close();

            // This module vendors pieces of org.apache.orc, so load the orc-core jar in its own
            // class loader and read with that reader, not Paimon's RecordReaderImpl.
            List<long[]> stockRows = readWithStockOrc(path);
            for (int i = 0; i < timestamps.length; i++) {
                assertThat(stockRows.get(i)[0])
                        .isEqualTo(Timestamp.fromLocalDateTime(timestamps[i]).getMillisecond());
                assertThat(stockRows.get(i)[1]).isEqualTo(timestamps[i].toLocalDate().toEpochDay());
            }
        } finally {
            TimeZone.setDefault(original);
        }
    }

    private static List<Long> readTimestampColumnWithStockOrc(Path path) throws Exception {
        List<URL> urls = new ArrayList<>();
        for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
            if (entry.contains("paimon-format" + File.separator + "target")) {
                continue;
            }
            urls.add(new File(entry).toURI().toURL());
        }
        ClassLoader parent = ClassLoader.getSystemClassLoader().getParent();
        URLClassLoader loader = new URLClassLoader(urls.toArray(new URL[0]), parent);
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(loader);
        try {
            Class<?> orcFile = loader.loadClass("org.apache.orc.OrcFile");
            Class<?> configuration = loader.loadClass("org.apache.hadoop.conf.Configuration");
            Object conf = configuration.getConstructor(boolean.class).newInstance(false);
            Class<?> readerOptions = loader.loadClass("org.apache.orc.OrcFile$ReaderOptions");
            Object options = orcFile.getMethod("readerOptions", configuration).invoke(null, conf);
            options =
                    readerOptions.getMethod("useUTCTimestamp", boolean.class).invoke(options, true);
            options =
                    readerOptions
                            .getMethod("convertToProlepticGregorian", boolean.class)
                            .invoke(options, true);
            Class<?> hadoopPath = loader.loadClass("org.apache.hadoop.fs.Path");
            Object hPath =
                    hadoopPath.getConstructor(String.class).newInstance(path.toUri().toString());
            Object reader =
                    orcFile.getMethod("createReader", hadoopPath, readerOptions)
                            .invoke(null, hPath, options);
            Class<?> rowOptions = loader.loadClass("org.apache.orc.Reader$Options");
            Object rows =
                    reader.getClass()
                            .getMethod("rows", rowOptions)
                            .invoke(reader, rowOptions.getConstructor().newInstance());
            Object schema = reader.getClass().getMethod("getSchema").invoke(reader);
            Object batch = schema.getClass().getMethod("createRowBatch").invoke(schema);
            Method nextBatch = null;
            for (Method method : rows.getClass().getMethods()) {
                if ("nextBatch".equals(method.getName()) && method.getParameterCount() == 1) {
                    nextBatch = method;
                    break;
                }
            }
            List<Long> result = new ArrayList<>();
            while ((Boolean) nextBatch.invoke(rows, batch)) {
                int size = batch.getClass().getField("size").getInt(batch);
                Object[] columns = (Object[]) batch.getClass().getField("cols").get(batch);
                for (int i = 0; i < size; i++) {
                    Object scratch =
                            columns[0]
                                    .getClass()
                                    .getMethod("asScratchTimestamp", int.class)
                                    .invoke(columns[0], i);
                    long millis = (Long) scratch.getClass().getMethod("getTime").invoke(scratch);
                    result.add(millis);
                }
            }
            rows.getClass().getMethod("close").invoke(rows);
            reader.getClass().getMethod("close").invoke(reader);
            return result;
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    /** Each row is {timestamp getTime(), epoch day}. The footer must be proleptic. */
    private static List<long[]> readWithStockOrc(Path path) throws Exception {
        List<URL> urls = new ArrayList<>();
        for (String entry : System.getProperty("java.class.path").split(File.pathSeparator)) {
            if (entry.contains("paimon-format" + File.separator + "target")) {
                continue;
            }
            urls.add(new File(entry).toURI().toURL());
        }
        ClassLoader parent = ClassLoader.getSystemClassLoader().getParent();
        // Leave the loader open. Hadoop registers a shutdown hook from these classes, and
        // closing the loader makes that hook fail with NoClassDefFoundError.
        URLClassLoader loader = new URLClassLoader(urls.toArray(new URL[0]), parent);
        // Hadoop loads its group mapping through the context loader. Keep that on this
        // loader so the mapping class and its interface are the same copy.
        ClassLoader previous = Thread.currentThread().getContextClassLoader();
        Thread.currentThread().setContextClassLoader(loader);
        try {
            Class<?> orcFile = loader.loadClass("org.apache.orc.OrcFile");
            Class<?> configuration = loader.loadClass("org.apache.hadoop.conf.Configuration");
            Object conf = configuration.getConstructor(boolean.class).newInstance(false);
            Class<?> readerOptions = loader.loadClass("org.apache.orc.OrcFile$ReaderOptions");
            Object options = orcFile.getMethod("readerOptions", configuration).invoke(null, conf);
            options =
                    readerOptions.getMethod("useUTCTimestamp", boolean.class).invoke(options, true);
            options =
                    readerOptions
                            .getMethod("convertToProlepticGregorian", boolean.class)
                            .invoke(options, true);
            Class<?> hadoopPath = loader.loadClass("org.apache.hadoop.fs.Path");
            Object hPath =
                    hadoopPath.getConstructor(String.class).newInstance(path.toUri().toString());
            Object reader =
                    orcFile.getMethod("createReader", hadoopPath, readerOptions)
                            .invoke(null, hPath, options);
            assertThat(reader.getClass().getMethod("writerUsedProlepticGregorian").invoke(reader))
                    .isEqualTo(true);
            Class<?> rowOptions = loader.loadClass("org.apache.orc.Reader$Options");
            Object rows =
                    reader.getClass()
                            .getMethod("rows", rowOptions)
                            .invoke(reader, rowOptions.getConstructor().newInstance());
            Object schema = reader.getClass().getMethod("getSchema").invoke(reader);
            Object batch = schema.getClass().getMethod("createRowBatch").invoke(schema);
            Method nextBatch = null;
            for (Method method : rows.getClass().getMethods()) {
                if ("nextBatch".equals(method.getName()) && method.getParameterCount() == 1) {
                    nextBatch = method;
                    break;
                }
            }
            List<long[]> result = new ArrayList<>();
            while ((Boolean) nextBatch.invoke(rows, batch)) {
                int size = batch.getClass().getField("size").getInt(batch);
                Object[] columns = (Object[]) batch.getClass().getField("cols").get(batch);
                for (int i = 0; i < size; i++) {
                    Object scratch =
                            columns[0]
                                    .getClass()
                                    .getMethod("asScratchTimestamp", int.class)
                                    .invoke(columns[0], i);
                    long millis = (Long) scratch.getClass().getMethod("getTime").invoke(scratch);
                    long[] days = (long[]) columns[1].getClass().getField("vector").get(columns[1]);
                    result.add(new long[] {millis, days[i]});
                }
            }
            rows.getClass().getMethod("close").invoke(rows);
            reader.getClass().getMethod("close").invoke(reader);
            return result;
        } finally {
            Thread.currentThread().setContextClassLoader(previous);
        }
    }

    private static List<Timestamp> epochBoundaryTimestamps() {
        return Arrays.asList(
                Timestamp.fromLocalDateTime(LocalDateTime.of(1969, 12, 31, 23, 59, 59)),
                Timestamp.fromLocalDateTime(
                        LocalDateTime.of(1969, 12, 31, 23, 59, 58, 500_000_000)),
                Timestamp.fromEpochMillis(-1, 999_999),
                Timestamp.fromEpochMillis(999, 0),
                Timestamp.fromLocalDateTime(LocalDateTime.of(1970, 1, 1, 0, 0)),
                Timestamp.fromLocalDateTime(LocalDateTime.of(1970, 1, 1, 0, 0, 0, 1_000)));
    }

    /**
     * Files written before shifted-negative encoding stored stock {@link
     * OrcTimestampUtil#toSqlTimestamp} values and omit {@link
     * OrcTimestampUtil#SHIFTED_NEGATIVE_TIMESTAMP_WRITE_KEY}.
     */
    private void writeStockEncodedTimestamps(Path path, List<Timestamp> values) throws IOException {
        TypeDescription schema =
                TypeDescription.createStruct().addField("f0", TypeDescription.createTimestamp());
        org.apache.hadoop.fs.Path hadoopPath =
                new org.apache.hadoop.fs.Path(path.toUri().toString());
        Writer writer =
                OrcFile.createWriter(
                        hadoopPath,
                        OrcFile.writerOptions(new Configuration(false))
                                .setSchema(schema)
                                .useUTCTimestamp(true)
                                .setProlepticGregorian(true));
        VectorizedRowBatch batch = schema.createRowBatch();
        TimestampColumnVector column = (TimestampColumnVector) batch.cols[0];
        for (Timestamp value : values) {
            column.set(batch.size, OrcTimestampUtil.toSqlTimestamp(value));
            column.setIsUTC(true);
            column.setUsingProlepticCalendar(true);
            batch.size++;
        }
        writer.addRowBatch(batch);
        writer.close();
    }

    private static List<Timestamp> wallClockTimestamps() {
        return Arrays.asList(
                Timestamp.fromLocalDateTime(LocalDateTime.of(2024, 6, 15, 12, 34, 56, 789_000_000)),
                // 2020-03-08 02:30 does not exist in America/New_York (spring forward).
                Timestamp.fromLocalDateTime(LocalDateTime.of(2020, 3, 8, 2, 30, 0, 123_456_000)),
                // 2020-03-29 01:30 does not exist in Europe/Lisbon (spring forward).
                Timestamp.fromLocalDateTime(LocalDateTime.of(2020, 3, 29, 1, 30)),
                Timestamp.fromLocalDateTime(LocalDateTime.of(1, 1, 1, 0, 0)),
                Timestamp.fromLocalDateTime(LocalDateTime.of(1582, 10, 4, 0, 0)),
                Timestamp.fromLocalDateTime(LocalDateTime.of(1582, 10, 10, 0, 0, 0, 123_000)),
                Timestamp.fromLocalDateTime(LocalDateTime.of(1582, 10, 15, 0, 0)),
                null);
    }

    private void writeTimestamps(Path path, List<Timestamp> values) throws IOException {
        RowType rowType = timestampRowType();
        PositionOutputStream out = fileIO.newOutputStream(path, false);
        FormatWriter writer = fileFormat().createWriterFactory(rowType).create(out, "zstd");
        for (Timestamp value : values) {
            writer.addElement(GenericRow.of(value));
        }
        writer.close();
        out.close();
    }

    private void assertTimestamps(Path path, List<Timestamp> values) throws IOException {
        RowType rowType = timestampRowType();
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        RecordReader<InternalRow> reader =
                fileFormat()
                        .createReaderFactory(rowType, rowType, new ArrayList<>())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, path, fileIO.getFileSize(path), null, null));
        List<InternalRow> result = new ArrayList<>();
        reader.forEachRemaining(row -> result.add(serializer.copy(row)));
        reader.close();

        List<GenericRow> expected = new ArrayList<>();
        for (Timestamp value : values) {
            expected.add(GenericRow.of(value));
        }
        assertThat(result).containsExactlyElementsOf(expected);
    }

    private void assertTimestampStatsOmitted(Path path) throws IOException {
        RowType rowType = timestampRowType();
        OrcSimpleStatsExtractor extractor =
                new OrcSimpleStatsExtractor(
                        rowType, SimpleColStatsCollector.createFullStatsFactories(1), false);
        SimpleColStats stats = extractor.extract(fileIO, path, fileIO.getFileSize(path))[0];
        assertThat(stats.min()).isNull();
        assertThat(stats.max()).isNull();
        assertThat(stats.nullCount()).isEqualTo(0L);
    }

    private void assertTimestampStats(Path path, List<Timestamp> values) throws IOException {
        RowType rowType = timestampRowType();
        OrcSimpleStatsExtractor extractor =
                new OrcSimpleStatsExtractor(
                        rowType, SimpleColStatsCollector.createFullStatsFactories(1), false);
        SimpleColStats stats = extractor.extract(fileIO, path, fileIO.getFileSize(path))[0];
        if (shiftedNegativeEpochTimestampBoundsOmitted(path)) {
            assertThat(stats.min()).isNull();
            assertThat(stats.max()).isNull();
        } else {
            Timestamp min = null;
            Timestamp max = null;
            for (Timestamp value : values) {
                if (value == null) {
                    continue;
                }
                if (min == null || value.compareTo(min) < 0) {
                    min = value;
                }
                if (max == null || value.compareTo(max) > 0) {
                    max = value;
                }
            }
            assertThat(stats.min()).isEqualTo(min);
            assertThat(stats.max()).isEqualTo(max);
        }
        long nulls = 0;
        for (Timestamp value : values) {
            if (value == null) {
                nulls++;
            }
        }
        assertThat(stats.nullCount()).isEqualTo(nulls);
    }

    private boolean shiftedNegativeEpochTimestampBoundsOmitted(Path path) throws IOException {
        try (Reader reader =
                OrcReaderFactory.createReader(new Configuration(false), fileIO, path, null)) {
            if (!OrcTimestampUtil.isShiftedNegativeTimestampWrite(reader)) {
                return false;
            }
            TimestampColumnStatistics timestampStats =
                    (TimestampColumnStatistics)
                            reader.getStatistics()[reader.getSchema().findSubtype("f0").getId()];
            return timestampStats.getMinimumUTC().getTime() < 1000L;
        }
    }

    private void assertStockOrcTimestampReadback(long orcMillis, int orcNanos, Timestamp expected)
            throws Exception {
        Path path = new Path(parent, UUID.randomUUID() + ".orc");
        writeStockRawOrcTimestamp(path, orcMillis, orcNanos);
        assertTimestamps(path, Collections.singletonList(expected));
    }

    private void writeStockRawOrcTimestamp(Path path, long orcMillis, int orcNanos)
            throws IOException {
        TypeDescription schema =
                TypeDescription.createStruct().addField("f0", TypeDescription.createTimestamp());
        org.apache.hadoop.fs.Path hadoopPath =
                new org.apache.hadoop.fs.Path(path.toUri().toString());
        Writer writer =
                OrcFile.createWriter(
                        hadoopPath,
                        OrcFile.writerOptions(new Configuration(false))
                                .setSchema(schema)
                                .useUTCTimestamp(true)
                                .setProlepticGregorian(true));
        VectorizedRowBatch batch = schema.createRowBatch();
        TimestampColumnVector column = (TimestampColumnVector) batch.cols[0];
        java.sql.Timestamp sql = new java.sql.Timestamp(orcMillis);
        sql.setNanos(orcNanos);
        column.set(0, sql);
        column.setIsUTC(true);
        column.setUsingProlepticCalendar(true);
        batch.size = 1;
        writer.addRowBatch(batch);
        writer.close();
    }

    private void assertEqualityKeeps(Path path, Timestamp value) throws IOException {
        assertThat(readEquality(path, value)).contains(GenericRow.of(value));
    }

    private void assertEqualityDrops(Path path, Timestamp value) throws IOException {
        assertThat(readEquality(path, value)).isEmpty();
    }

    private List<InternalRow> readEquality(Path path, Timestamp value) throws IOException {
        RowType rowType = timestampRowType();
        Predicate predicate = new PredicateBuilder(rowType).equal(0, value);
        List<Predicate> filters = new ArrayList<>();
        filters.add(predicate);
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        RecordReader<InternalRow> reader =
                fileFormat()
                        .createReaderFactory(rowType, rowType, filters)
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, path, fileIO.getFileSize(path), null, null));
        List<InternalRow> result = new ArrayList<>();
        reader.forEachRemaining(row -> result.add(serializer.copy(row)));
        reader.close();
        return result;
    }

    private void assertGapValueSurvivesEqualityFilter(Path path) throws IOException {
        RowType rowType = timestampRowType();
        Timestamp gap =
                Timestamp.fromLocalDateTime(LocalDateTime.of(2020, 3, 8, 2, 30, 0, 123_456_000));
        Path gapFile = new Path(parent, UUID.randomUUID() + "-gap.orc");
        writeTimestamps(gapFile, Collections.singletonList(gap));
        Predicate predicate = new PredicateBuilder(rowType).equal(0, gap);
        List<Predicate> filters = new ArrayList<>();
        filters.add(predicate);
        InternalRowSerializer serializer = new InternalRowSerializer(rowType);
        RecordReader<InternalRow> reader =
                fileFormat()
                        .createReaderFactory(rowType, rowType, filters)
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, gapFile, fileIO.getFileSize(gapFile), null, null));
        List<InternalRow> result = new ArrayList<>();
        reader.forEachRemaining(row -> result.add(serializer.copy(row)));
        reader.close();
        assertThat(result).containsExactly(GenericRow.of(gap));

        // The multi-value file must still yield the gap row when the same predicate is pushed
        // down. A wrong min/max or bloom entry drops the stripe.
        RecordReader<InternalRow> fileReader =
                fileFormat()
                        .createReaderFactory(rowType, rowType, filters)
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, path, fileIO.getFileSize(path), null, null));
        List<InternalRow> filtered = new ArrayList<>();
        fileReader.forEachRemaining(row -> filtered.add(serializer.copy(row)));
        fileReader.close();
        assertThat(filtered).contains(GenericRow.of(gap));
    }

    private static RowType timestampRowType() {
        return DataTypes.ROW(DataTypes.TIMESTAMP(6));
    }

    @Override
    protected FileFormat fileFormat() {
        return new OrcFileFormat(
                new FileFormatFactory.FormatContext(
                        new Options(
                                new HashMap<String, String>() {
                                    {
                                        put(
                                                OrcOptions.ORC_TIMESTAMP_LTZ_LEGACY_TYPE.key(),
                                                "false");
                                    }
                                }),
                        1024,
                        1024));
    }
}
