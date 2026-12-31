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

package org.apache.paimon.format.parquet.writer;

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.Timestamp;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.parquet.ParquetFileFormat;
import org.apache.paimon.format.parquet.ParquetUtil;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.hadoop.conf.Configuration;
import org.apache.parquet.column.ColumnDescriptor;
import org.apache.parquet.column.ParquetProperties;
import org.apache.parquet.column.page.DataPage;
import org.apache.parquet.column.page.DataPageV1;
import org.apache.parquet.column.page.PageReadStore;
import org.apache.parquet.column.page.PageReader;
import org.apache.parquet.example.data.Group;
import org.apache.parquet.example.data.simple.SimpleGroupFactory;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetWriter;
import org.apache.parquet.hadoop.example.ExampleParquetWriter;
import org.apache.parquet.hadoop.util.HadoopOutputFile;
import org.apache.parquet.io.api.Binary;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.MessageTypeParser;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.time.LocalDateTime;
import java.time.ZoneOffset;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.Random;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

/**
 * Tests for the INT96 encoding of pre-epoch timestamps in {@link ParquetRowDataWriter}.
 *
 * <p>TIMESTAMP columns with precision &gt; 6 are written as INT96 (julian day + nanos of day). The
 * de-facto INT96 specification (Impala/Hive) requires nanosOfDay to be in [0, 86_400_000_000_000).
 * With truncation-towards-zero division and remainder, pre-epoch timestamps with a time-of-day
 * component produce a negative nanosOfDay and a julian day one day too late. Paimon's own INT96
 * reader always uses the compensating UTC branch ({@code int96ToTimestamp(true, ...)}), so
 * Paimon-to-Paimon reads round-trip and the bug is invisible from inside Paimon; but the on-disk
 * cell is not a valid INT96 timestamp for external engines.
 */
public class ParquetInt96PreEpochTest {

    private static final long MILLIS_IN_DAY = 86_400_000L;
    private static final long NANOS_PER_MILLISECOND = 1_000_000L;
    private static final long NANOS_IN_DAY = 86_400_000_000_000L;
    private static final int JULIAN_EPOCH_OFFSET_DAYS = 2_440_588;

    @TempDir java.nio.file.Path tempDir;

    /**
     * Boundary values exercising pre-epoch, epoch and post-epoch, with full nanosecond precision.
     */
    private static Timestamp[] boundaryValues() {
        return new Timestamp[] {
            Timestamp.fromLocalDateTime(LocalDateTime.of(1960, 5, 6, 12, 34, 56, 123456789)),
            Timestamp.fromLocalDateTime(LocalDateTime.of(1969, 12, 30, 23, 59, 59, 500000000)),
            Timestamp.fromLocalDateTime(LocalDateTime.of(1969, 12, 31, 23, 59, 59, 999999999)),
            Timestamp.fromLocalDateTime(LocalDateTime.of(1900, 1, 1, 0, 0, 0)),
            Timestamp.fromLocalDateTime(LocalDateTime.of(1970, 1, 1, 0, 0, 0)),
            Timestamp.fromLocalDateTime(LocalDateTime.of(2024, 1, 1, 0, 0, 0, 1)),
            Timestamp.fromLocalDateTime(LocalDateTime.of(9999, 12, 31, 23, 59, 59, 999999999))
        };
    }

    /**
     * The raw INT96 cell must keep nanosOfDay in [0, 86400e9) and reconstruct the original instant.
     * This is the check that fails before the fix (negative nanosOfDay) and passes after.
     */
    @Test
    public void testInt96NanosOfDayInRange() throws Exception {
        Timestamp[] values = boundaryValues();
        Path file = write(9, values);
        List<long[]> cells = readRawInt96(file);
        assertThat(cells).hasSize(values.length);
        for (int i = 0; i < values.length; i++) {
            long nanosOfDay = cells.get(i)[0];
            int julianDay = (int) cells.get(i)[1];
            assertThat(nanosOfDay)
                    .as("nanosOfDay of %s must be in [0, 86400e9)", values[i])
                    .isBetween(0L, NANOS_IN_DAY - 1);
            assertThat(reconstructMillis(julianDay, nanosOfDay))
                    .isEqualTo(values[i].getMillisecond());
            assertThat((int) (nanosOfDay % NANOS_PER_MILLISECOND))
                    .isEqualTo(values[i].getNanoOfMillisecond());
        }
    }

    /**
     * Pre-epoch values round-trip through Paimon's real reader for every INT96 precision (7/8/9).
     */
    @Test
    public void testRoundTripThroughPaimonReaderAcrossPrecisions() throws Exception {
        for (int precision : new int[] {7, 8, 9}) {
            Timestamp[] values = truncated(boundaryValues(), precision);
            Path file = write(precision, values);
            List<Timestamp> read = readViaPaimon(precision, file);
            assertThat(read).as("precision %s", precision).containsExactly(values);
        }
    }

    /**
     * Backward compatibility through the real reader: a file written in the legacy form (negative
     * nanosOfDay, julian day one too late) by old versions must still read back to the correct
     * instant, and so must the standard form written after the fix. The reader is unchanged by the
     * fix; this pins that both on-disk forms are accepted.
     */
    @Test
    public void testReaderAcceptsLegacyAndStandardInt96() throws Exception {
        Timestamp value =
                Timestamp.fromLocalDateTime(LocalDateTime.of(1960, 5, 6, 12, 34, 56, 123456789));
        long mills = value.getMillisecond();
        int nanoOfMilli = value.getNanoOfMillisecond();

        // Standard form (after fix): floor division / floor modulus.
        int standardJulian = (int) (Math.floorDiv(mills, MILLIS_IN_DAY) + JULIAN_EPOCH_OFFSET_DAYS);
        long standardNanos =
                Math.floorMod(mills, MILLIS_IN_DAY) * NANOS_PER_MILLISECOND + nanoOfMilli;

        // Legacy form (before fix): truncation towards zero.
        int legacyJulian = (int) ((mills / MILLIS_IN_DAY) + JULIAN_EPOCH_OFFSET_DAYS);
        long legacyNanos = (mills % MILLIS_IN_DAY) * NANOS_PER_MILLISECOND + nanoOfMilli;
        assertThat(legacyNanos).isNegative();
        assertThat(legacyJulian).isEqualTo(standardJulian + 1);

        assertThat(readViaPaimon(9, writeRawInt96(standardNanos, standardJulian)))
                .containsExactly(value);
        assertThat(readViaPaimon(9, writeRawInt96(legacyNanos, legacyJulian)))
                .containsExactly(value);
    }

    /**
     * Seeded randomized campaign: many timestamps spanning year 1..9999 must all keep nanosOfDay in
     * range and reconstruct exactly. Before the fix, any pre-epoch value with a time-of-day
     * component violates the range; after the fix all pass.
     */
    @Test
    public void testRandomizedInt96RangeCampaign() throws Exception {
        Random random = new Random(20261229L);
        long minSecond = LocalDateTime.of(1, 1, 1, 0, 0).toEpochSecond(ZoneOffset.UTC);
        long maxSecond = LocalDateTime.of(9999, 12, 31, 23, 59, 59).toEpochSecond(ZoneOffset.UTC);
        int n = 2000;
        Timestamp[] values = new Timestamp[n];
        for (int i = 0; i < n; i++) {
            long second = minSecond + (long) (random.nextDouble() * (maxSecond - minSecond));
            int nano = random.nextInt(1_000_000_000);
            values[i] =
                    Timestamp.fromLocalDateTime(
                            LocalDateTime.ofEpochSecond(second, nano, ZoneOffset.UTC));
        }

        Path file = write(9, values);
        List<long[]> cells = readRawInt96(file);
        assertThat(cells).hasSize(n);
        for (int i = 0; i < n; i++) {
            long nanosOfDay = cells.get(i)[0];
            int julianDay = (int) cells.get(i)[1];
            assertThat(nanosOfDay)
                    .as("nanosOfDay of %s must be in [0, 86400e9)", values[i])
                    .isBetween(0L, NANOS_IN_DAY - 1);
            assertThat(reconstructMillis(julianDay, nanosOfDay))
                    .isEqualTo(values[i].getMillisecond());
            assertThat((int) (nanosOfDay % NANOS_PER_MILLISECOND))
                    .isEqualTo(values[i].getNanoOfMillisecond());
        }
    }

    // ------------------------------------------------------------------------
    // Helpers
    // ------------------------------------------------------------------------

    private static long reconstructMillis(int julianDay, long nanosOfDay) {
        return (julianDay - JULIAN_EPOCH_OFFSET_DAYS) * MILLIS_IN_DAY
                + nanosOfDay / NANOS_PER_MILLISECOND;
    }

    private static Timestamp[] truncated(Timestamp[] values, int precision) {
        int drop = 9 - precision;
        long factor = (long) Math.pow(10, drop);
        Timestamp[] out = new Timestamp[values.length];
        for (int i = 0; i < values.length; i++) {
            long nano = values[i].toLocalDateTime().getNano();
            LocalDateTime ldt =
                    values[i].toLocalDateTime().withNano((int) (nano / factor * factor));
            out[i] = Timestamp.fromLocalDateTime(ldt);
        }
        return out;
    }

    private Path write(int precision, Timestamp[] values) throws Exception {
        // A required column keeps data pages free of definition levels; disabling dictionary
        // encoding
        // and compression makes the page bytes exactly the concatenated raw 12-byte INT96 values.
        RowType rowType =
                DataTypes.ROW(DataTypes.FIELD(0, "ts", DataTypes.TIMESTAMP(precision).notNull()));
        Options options = new Options();
        options.set("parquet.enable.dictionary", "false");
        ParquetFileFormat format =
                new ParquetFileFormat(new FileFormatFactory.FormatContext(options, 1024, 1024));
        FileIO fileIO = LocalFileIO.create();
        Path file = new Path(new Path(tempDir.toUri()), UUID.randomUUID() + ".parquet");
        try (PositionOutputStream out = fileIO.newOutputStream(file, false)) {
            FormatWriter writer = format.createWriterFactory(rowType).create(out, "uncompressed");
            for (Timestamp value : values) {
                writer.addElement(GenericRow.of(value));
            }
            writer.close();
        }
        return file;
    }

    private List<long[]> readRawInt96(Path file) throws Exception {
        FileIO fileIO = LocalFileIO.create();
        List<long[]> cells = new ArrayList<>();
        try (ParquetFileReader reader =
                ParquetUtil.getParquetReader(
                        fileIO, file, fileIO.getFileSize(file), new Options())) {
            ColumnDescriptor column =
                    reader.getFooter().getFileMetaData().getSchema().getColumns().get(0);
            PageReadStore pages;
            while ((pages = reader.readNextRowGroup()) != null) {
                PageReader pageReader = pages.getPageReader(column);
                DataPage page;
                while ((page = pageReader.readPage()) != null) {
                    ByteBuffer buffer =
                            ((DataPageV1) page)
                                    .getBytes()
                                    .toByteBuffer()
                                    .order(ByteOrder.LITTLE_ENDIAN);
                    for (int i = 0; i < page.getValueCount(); i++) {
                        cells.add(new long[] {buffer.getLong(), buffer.getInt()});
                    }
                }
            }
        }
        return cells;
    }

    private List<Timestamp> readViaPaimon(int precision, Path file) throws Exception {
        RowType rowType =
                DataTypes.ROW(DataTypes.FIELD(0, "ts", DataTypes.TIMESTAMP(precision).notNull()));
        ParquetFileFormat format =
                new ParquetFileFormat(
                        new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
        FileIO fileIO = LocalFileIO.create();
        List<Timestamp> result = new ArrayList<>();
        try (RecordReader<org.apache.paimon.data.InternalRow> reader =
                format.createReaderFactory(() -> rowType, rowType, Collections.emptyList())
                        .createReader(
                                new FormatReaderContext(
                                        fileIO, file, fileIO.getFileSize(file), null, null))) {
            reader.forEachRemaining(row -> result.add(row.getTimestamp(0, precision)));
        }
        return result;
    }

    /**
     * Writes a single-row parquet file whose INT96 cell holds the given raw (nanosOfDay,
     * julianDay), bypassing Paimon's writer so we can emit the legacy encoding. Read back via
     * Paimon's real reader.
     */
    private Path writeRawInt96(long nanosOfDay, int julianDay) throws Exception {
        MessageType schema =
                MessageTypeParser.parseMessageType("message Record { required int96 ts; }");
        ByteBuffer buf = ByteBuffer.allocate(12).order(ByteOrder.LITTLE_ENDIAN);
        buf.putLong(nanosOfDay);
        buf.putInt(julianDay);
        buf.flip();
        Binary cell = Binary.fromConstantByteBuffer(buf);

        Path file = new Path(new Path(tempDir.toUri()), UUID.randomUUID() + ".parquet");
        Configuration conf = new Configuration();
        try (ParquetWriter<Group> writer =
                ExampleParquetWriter.builder(
                                HadoopOutputFile.fromPath(
                                        new org.apache.hadoop.fs.Path(file.toString()), conf))
                        .withType(schema)
                        .withConf(conf)
                        .withDictionaryEncoding(false)
                        .withWriterVersion(ParquetProperties.WriterVersion.PARQUET_1_0)
                        .build()) {
            Group group = new SimpleGroupFactory(schema).newGroup();
            group.add("ts", cell);
            writer.write(group);
        }
        return file;
    }
}
