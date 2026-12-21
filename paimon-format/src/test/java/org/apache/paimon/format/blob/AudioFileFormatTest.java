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

package org.apache.paimon.format.blob;

import org.apache.paimon.data.AudioFrameDescriptor;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobPlaceholder;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileAwareFormatWriter;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.fs.ByteArraySeekableStream;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.reader.FileRecordIterator;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.RoaringBitmap32;
import org.apache.paimon.utils.UriReader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.zip.CRC32;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;

class AudioFileFormatTest {
    @TempDir java.nio.file.Path temp;
    private final FileIO io = LocalFileIO.create();
    private final RowType type = RowType.of(DataTypes.BLOB());
    private final AudioFileFormat format = new AudioFileFormat(1024, Long.MAX_VALUE);

    @Test
    void goldenPackPreservesSampleRangesAndSelection() throws Exception {
        Path pack = new Path(temp.resolve("data.audio").toUri());
        try (PositionOutputStream out = io.newOutputStream(pack, false)) {
            FormatWriter writer = format.createWriterFactory(type).create(out, null);
            ((FileAwareFormatWriter) writer).setFile(pack);
            Object[] rows = {
                frame("a.wav", "abc", 2, 1, 0),
                frame("a.wav", "abc", 3, 1, 0),
                null,
                BlobPlaceholder.INSTANCE,
                frame("b.flac", "WXYZ", 480, 960, 1),
                frame("b.flac", "WXYZ", 960, 960, 1),
                frame("a.wav", "abc", 100, 4, 0)
            };
            for (Object row : rows) {
                writer.addElement(GenericRow.of(row));
            }
            writer.close();
            writer.close();
        }
        String hex =
                new String(
                                org.apache.paimon.utils.IOUtils.readFully(
                                        getClass().getResourceAsStream("audio-v1.hex"), true),
                                StandardCharsets.UTF_8)
                        .replaceAll("(?m)^#.*$", "")
                        .replaceAll("\\s", "");
        byte[] expected = new byte[hex.length() / 2];
        for (int i = 0; i < expected.length; i++) {
            expected[i] = (byte) Integer.parseInt(hex.substring(i * 2, i * 2 + 2), 16);
        }
        assertThat(Files.readAllBytes(temp.resolve("data.audio"))).isEqualTo(expected);
        try (SeekableInputStream in = io.newInputStream(pack)) {
            AudioFileMeta meta = new AudioFileMeta(in, expected.length, null);
            assertThat(meta.rowCount()).isEqualTo(7);
            assertThat(meta.physicalAudioNumber()).isEqualTo(2);
            assertThat(meta.spanNumber()).isEqualTo(5);
            assertThat(meta.isNull(2)).isTrue();
            assertThat(meta.isPlaceHolder(3)).isTrue();
            assertThat(meta.frame(5, pack.toString()).startSample()).isEqualTo(960);
            assertThat(meta.frame(5, pack.toString()).streamIndex()).isEqualTo(1);
        }
        RoaringBitmap32 selection = new RoaringBitmap32();
        selection.add(1);
        selection.add(5);
        selection.add(6);
        try (FileRecordReader<InternalRow> reader =
                format.createReaderFactory(type, type, null)
                        .createReader(
                                new FormatReaderContext(
                                        io, pack, expected.length, selection, null))) {
            FileRecordIterator<InternalRow> rows = reader.readBatch();
            InternalRow row = rows.next();
            assertThat(rows.returnedPosition()).isEqualTo(1);
            assertThat(((AudioFrameDescriptor) row.getBlob(0).toDescriptor()).startSample())
                    .isEqualTo(3);
            assertThat(row.getBlob(0).toData()).isEqualTo("abc".getBytes(StandardCharsets.UTF_8));
            assertThat(rows.skip()).isTrue();
            assertThat(rows.returnedPosition()).isEqualTo(5);
            assertThat(((AudioFrameDescriptor) rows.next().getBlob(0).toDescriptor()).sampleCount())
                    .isEqualTo(4);
            assertThat(rows.next()).isNull();
        }
        byte[] corrupt = expected.clone();
        corrupt[7] ^= 1;
        Files.write(temp.resolve("data.audio"), corrupt);
        assertThatThrownBy(
                        () -> {
                            try (SeekableInputStream in = io.newInputStream(pack)) {
                                new AudioFileMeta(in, corrupt.length, null);
                            }
                        })
                .isInstanceOf(IOException.class)
                .hasMessageContaining("checksum");
    }

    @Test
    void oneMillionSampleRowsKeepOnePayloadAndOneSpan() throws Exception {
        Path pack = new Path(temp.resolve("million.audio").toUri());
        Blob first = frame("long.wav", "encoded", 0, 1, 0);
        String uri = first.toDescriptor().uri();
        UriReader source = UriReader.fromFile(io);
        try (PositionOutputStream out = io.newOutputStream(pack, false)) {
            FormatWriter writer = format.createWriterFactory(type).create(out, null);
            ((FileAwareFormatWriter) writer).setFile(pack);
            for (int i = 0; i < 1_000_000; i++) {
                writer.addElement(
                        GenericRow.of(
                                Blob.fromDescriptor(
                                        source, new AudioFrameDescriptor(uri, 0, 7, i))));
            }
            writer.close();
        }
        assertThat(io.getFileSize(pack)).isLessThan(80);
        try (SeekableInputStream in = io.newInputStream(pack)) {
            AudioFileMeta meta = new AudioFileMeta(in, io.getFileSize(pack), null);
            assertThat(meta.rowCount()).isEqualTo(1_000_000);
            assertThat(meta.physicalAudioNumber()).isOne();
            assertThat(meta.spanNumber()).isOne();
            assertThat(meta.frame(999_999, pack.toString()).startSample()).isEqualTo(999_999);
        }
    }

    @Test
    void irregularWindowsCountTowardsTargetSize() throws Exception {
        Path pack = new Path(temp.resolve("windows.audio").toUri());
        Blob first = frame("source.wav", "a", 0, 1, 0);
        Blob second = frame("source.wav", "a", 1L << 40, 2, 1);
        int target = 1024;
        AudioFileFormat small = new AudioFileFormat(1024, target);
        int rows = 0;
        try (PositionOutputStream out = io.newOutputStream(pack, false)) {
            AudioFormatWriter writer =
                    (AudioFormatWriter) small.createWriterFactory(type).create(out, null);
            writer.setFile(pack);
            while (rows < target && !writer.reachTargetSize(true, target / 2)) {
                writer.addElement(GenericRow.of(rows++ % 2 == 0 ? first : second));
            }
            assertThat(rows).isBetween(2, target - 1);
            // Compaction and shared payloads can defer the ordinary file size target.
            assertThat(writer.reachTargetSize(true, Long.MAX_VALUE)).isFalse();
            while (rows < target && !writer.reachTargetSize(true, Long.MAX_VALUE)) {
                writer.addElement(GenericRow.of(rows++ % 2 == 0 ? first : second));
            }
            assertThat(rows).isLessThan(target);
            assertThat(out.getPos()).isOne();
            writer.close();
        }
        try (SeekableInputStream in = io.newInputStream(pack)) {
            AudioFileMeta meta = new AudioFileMeta(in, io.getFileSize(pack), null);
            assertThat(meta.rowCount()).isEqualTo(rows);
            assertThat(meta.physicalAudioNumber()).isOne();
        }
    }

    @Test
    void sameRangeFromDifferentReadersSharesPayload() throws Exception {
        byte[] source = {1, 2};
        UriReader a = ignored -> new ByteArraySeekableStream(source);
        UriReader b = ignored -> new ByteArraySeekableStream(source);
        Path pack = new Path(temp.resolve("identity.audio").toUri());
        try (PositionOutputStream out = io.newOutputStream(pack, false)) {
            FormatWriter writer = format.createWriterFactory(type).create(out, null);
            ((FileAwareFormatWriter) writer).setFile(pack);
            writer.addElement(
                    GenericRow.of(
                            Blob.fromDescriptor(a, new AudioFrameDescriptor("same", 0, 1, 0))));
            writer.addElement(
                    GenericRow.of(
                            Blob.fromDescriptor(b, new AudioFrameDescriptor("same", 0, 1, 1))));
            writer.addElement(
                    GenericRow.of(
                            Blob.fromDescriptor(b, new AudioFrameDescriptor("same", 1, 1, 0))));
            writer.close();
        }
        byte[] bytes = Files.readAllBytes(temp.resolve("identity.audio"));
        assertThat(bytes[0]).isEqualTo((byte) 1);
        assertThat(bytes[1]).isEqualTo((byte) 2);
        try (SeekableInputStream in = io.newInputStream(pack)) {
            assertThat(new AudioFileMeta(in, bytes.length, null).physicalAudioNumber())
                    .isEqualTo(2);
        }
    }

    @Test
    void skipsOnlyDeclaredAudioExtensions() throws IOException {
        // Two rows, stride 2, stream 1. The opaque blocks need not be valid index arrays.
        byte[] pack = extendedPack(0x80000004, new byte[] {1, -1, 2, 3, 4});
        AudioFileMeta meta =
                new AudioFileMeta(new ByteArraySeekableStream(pack), pack.length, null);
        assertThat(meta.frame(1, "pack").startSample()).isEqualTo(2);
        assertThat(meta.frame(1, "pack").streamIndex()).isEqualTo(1);

        for (byte[] block : new byte[][] {{}, {-128}, {-128, 0}, {2, 1}, {0, 1}}) {
            byte[] invalid = extendedPack(4, block);
            assertThatThrownBy(
                            () ->
                                    new AudioFileMeta(
                                            new ByteArraySeekableStream(invalid),
                                            invalid.length,
                                            null))
                    .isInstanceOf(IOException.class);
        }
    }

    private static byte[] extendedPack(int flags, byte[] blocks) {
        byte[] arrays = {1, 2, 1, 4, 1, 0, 1, 0, 1, 8, 1, 4, 1, 2};
        int size = Integer.BYTES + arrays.length + blocks.length;
        ByteBuffer pack =
                ByteBuffer.allocate(1 + size + AudioFormatWriter.FILE_FOOTER_LENGTH)
                        .order(ByteOrder.LITTLE_ENDIAN);
        pack.put((byte) 'x').putInt(flags | 3).put(arrays).put(blocks);
        CRC32 crc = new CRC32();
        crc.update(pack.array(), 1, size);
        pack.putInt(size).putInt((int) crc.getValue());
        pack.putInt(AudioFormatWriter.MAGIC_NUMBER).put(AudioFormatWriter.VERSION);
        return pack.array();
    }

    @Test
    void rejectsOverflowingSampleIndexWithValidChecksum() throws Exception {
        Path pack = new Path(temp.resolve("invalid.audio").toUri());
        // A 65-bit varint must not wrap to sample zero.
        byte[] invalid = new byte[10];
        java.util.Arrays.fill(invalid, (byte) 0x80);
        invalid[9] = 2;
        byte[][] indexes = {{2}, {2}, {0}, invalid, {2}};
        CRC32 checksum = new CRC32();
        try (PositionOutputStream out = io.newOutputStream(pack, false)) {
            out.write('x');
            byte[] flags = new byte[4];
            out.write(flags);
            checksum.update(flags);
            for (byte[] index : indexes) {
                out.write(index.length);
                checksum.update(index.length);
                out.write(index);
                checksum.update(index);
            }
            out.write(
                    org.apache.paimon.utils.StreamUtils.intToLittleEndian((int) out.getPos() - 1));
            out.write(
                    org.apache.paimon.utils.StreamUtils.intToLittleEndian(
                            (int) checksum.getValue()));
            out.write(
                    org.apache.paimon.utils.StreamUtils.intToLittleEndian(
                            AudioFormatWriter.MAGIC_NUMBER));
            out.write(AudioFormatWriter.VERSION);
        }
        assertThatThrownBy(
                        () ->
                                format.createReaderFactory(type, type, null)
                                        .createReader(
                                                new FormatReaderContext(
                                                        io,
                                                        pack,
                                                        io.getFileSize(pack),
                                                        null,
                                                        null)))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("invalid index encoding");
    }

    private Blob frame(String name, String payload, long start, long count, int stream)
            throws IOException {
        java.nio.file.Path path = temp.resolve(name);
        Files.write(path, payload.getBytes(StandardCharsets.UTF_8));
        return Blob.fromDescriptor(
                UriReader.fromFile(io),
                new AudioFrameDescriptor(
                        new Path(path.toUri()).toString(),
                        0,
                        Files.size(path),
                        start,
                        count,
                        stream));
    }
}
