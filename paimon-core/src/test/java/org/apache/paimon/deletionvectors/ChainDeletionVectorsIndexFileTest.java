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

import org.apache.paimon.data.BinaryRow;
import org.apache.paimon.data.BinaryRowWriter;
import org.apache.paimon.deletionvectors.ChainDvDependencyFingerprint.PartitionDependency;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.fs.SeekableInputStreamWrapper;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.index.IndexFileMeta;
import org.apache.paimon.index.IndexPathFactory;
import org.apache.paimon.io.DataFileMeta;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.schema.Schema;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.source.DataSplit;
import org.apache.paimon.table.source.DeletionFile;
import org.apache.paimon.types.DataTypes;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.io.RandomAccessFile;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.UUID;
import java.util.stream.Collectors;

import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.CHAIN_DELETION_VECTORS_INDEX;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.MAGIC_NUMBER;
import static org.apache.paimon.deletionvectors.ChainDeletionVectorsIndexFile.TAIL_LENGTH;
import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Tests the chain DV wire format and physical read ranges. */
class ChainDeletionVectorsIndexFileTest {
    @TempDir java.nio.file.Path tempDir;
    private final CountingFileIO io = new CountingFileIO();

    @Test
    void testWireSizeBoundaries() throws IOException {
        int max = 64 * 1024 * 1024;
        ChainDeletionVectorsIndexFile.checkFooterSize(max);
        ChainDeletionVectorsIndexFile.checkEntrySize(max - 8);
        assertThatThrownBy(() -> ChainDeletionVectorsIndexFile.checkFooterSize(max + 1))
                .isInstanceOf(IOException.class);
        assertThatThrownBy(() -> ChainDeletionVectorsIndexFile.checkEntrySize(max - 7))
                .isInstanceOf(IOException.class);
    }

    @Test
    void testFrontCodedDirectoryExpansionRejectedBeforeDecoding() throws Exception {
        java.io.ByteArrayOutputStream buffer = new java.io.ByteArrayOutputStream();
        java.io.DataOutputStream out = new java.io.DataOutputStream(buffer);
        out.writeInt(1);
        out.writeInt(4);
        out.writeInt(0);
        out.writeInt(33);
        for (int i = 0; i < 33; i++) {
            out.writeInt(i);
            out.writeInt(0);
            out.writeInt(i == 0 ? 0 : 1024 * 1024);
            out.writeInt(i == 0 ? 1024 * 1024 : 0);
            if (i == 0) {
                out.write(new byte[1024 * 1024]);
            }
            out.writeLong(3);
            out.writeInt(1);
            out.writeLong(0);
            out.writeBoolean(false);
        }
        assertThatThrownBy(
                        () ->
                                ChainDvFooterCodec.decode(
                                        buffer.toByteArray(), (byte) 1, (byte) 1, (byte) 0))
                .isInstanceOf(IOException.class)
                .hasMessageContaining("expanded directory");
    }

    @Test
    void testDigestBindsNativeDeletionFilesToBuckets() {
        DataFileMeta file = file("same", 10, 1);
        DataSplit first = split(0, file);
        DataSplit second = split(1, file);
        DeletionFile deletion = new DeletionFile("dv", 1, 23, 1L);
        DataSplit firstDeleted =
                splitBuilder(0, file)
                        .withDataDeletionFiles(Collections.singletonList(deletion))
                        .build();
        DataSplit secondDeleted =
                splitBuilder(1, file)
                        .withDataDeletionFiles(Collections.singletonList(deletion))
                        .build();
        assertThat(digest(first)).isNotEqualTo(digest(second));
        assertThat(digest(firstDeleted, second))
                .isEqualTo(digest(second, firstDeleted))
                .isNotEqualTo(digest(first, secondDeleted));
    }

    @Test
    void testDigestBindsMergeOptionsAndSequenceType() {
        TableSchema schema = schema();
        List<DataSplit> splits = Collections.singletonList(split(0, file("data", 10, 2)));
        String digest = ChainDvDependencyFingerprint.digestSplits(splits, schema);
        Map<String, String> changes = new HashMap<>();
        changes.put("ignore-delete", "true");
        changes.put("sequence.field.sort-order", "descending");
        changes.put("sequence.field", "id");
        for (Map.Entry<String, String> change : changes.entrySet()) {
            Map<String, String> options = new HashMap<>(schema.options());
            options.put(change.getKey(), change.getValue());
            assertThat(ChainDvDependencyFingerprint.digestSplits(splits, schema.copy(options)))
                    .isNotEqualTo(digest);
        }
        TableSchema widened =
                TableSchema.create(
                        2,
                        Schema.newBuilder()
                                .column("id", DataTypes.INT())
                                .column("seq", DataTypes.BIGINT())
                                .primaryKey("id")
                                .option("sequence.field", "seq")
                                .build());
        assertThat(ChainDvDependencyFingerprint.digestSplits(splits, widened)).isNotEqualTo(digest);
    }

    @Test
    void testInvalidInputDoesNotLeavePartialIndex() throws IOException {
        ChainDeletionVectorsIndexFile index = index();
        ChainDvFileKey key = new ChainDvFileKey(0, binaryRow(1), "file");
        assertThatThrownBy(
                        () ->
                                index.write(
                                        Collections.emptyMap(),
                                        Collections.singleton(key),
                                        fingerprint()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThatThrownBy(
                        () ->
                                index.write(
                                        Collections.singletonMap(key, new Bitmap64DeletionVector()),
                                        fingerprint()))
                .isInstanceOf(IllegalArgumentException.class);
        assertThat(io.listStatus(new Path(tempDir.toUri()))).isEmpty();
    }

    private static TableSchema schema() {
        return TableSchema.create(
                1,
                Schema.newBuilder()
                        .column("id", DataTypes.INT())
                        .column("seq", DataTypes.INT())
                        .primaryKey("id")
                        .option("sequence.field", "seq")
                        .build());
    }

    private static DataSplit split(int bucket, DataFileMeta... files) {
        return splitBuilder(bucket, files).build();
    }

    private static DataSplit.Builder splitBuilder(int bucket, DataFileMeta... files) {
        return DataSplit.builder()
                .withPartition(binaryRow(1))
                .withBucket(bucket)
                .withBucketPath("bucket-" + bucket)
                .withDataFiles(Arrays.asList(files));
    }

    private static String digest(DataSplit... splits) {
        return ChainDvDependencyFingerprint.digestSplits(Arrays.asList(splits), schema());
    }

    @Test
    void testExternalPathAndNativeBitmapRecord() throws IOException {
        ChainDeletionVectorsIndexFile writer =
                index(Files.createDirectory(tempDir.resolve("external")), true);
        ChainDvFileKey key = new ChainDvFileKey(0, binaryRow(1), "data");
        DeletionVector vector = vector(2, 5);
        IndexFileMeta meta = writer.write(Collections.singletonMap(key, vector), fingerprint());
        assertThat(meta.externalPath()).isNotNull();
        // A reader with a different default directory must honor the persisted path.
        ChainDeletionVectorsIndexFile reader = index();
        ChainDvDirectoryEntry entry = reader.readFooter(meta).entry(key).get();
        DeletionFile file =
                new DeletionFile(
                        meta.externalPath(), entry.offset(), entry.length(), entry.cardinality());
        assertThat(DeletionVector.read(io, file)).isEqualTo(vector);
        assertThat(
                        reader.readDeletionVectors(
                                meta, Collections.singleton(key), MemorySize.ofBytes(0)))
                .containsOnlyKeys(key)
                .containsEntry(key, vector);
    }

    @Test
    void testEmptySourcePartitionRoundTrip() {
        ChainDeletionVectorsIndexFile index = index();
        ChainDvFileKey key = new ChainDvFileKey(0, BinaryRow.EMPTY_ROW, "empty-partition");
        IndexFileMeta meta = index.write(Collections.singletonMap(key, vector(7)), fingerprint());
        assertThat(index.readFooter(meta).entries().get(0).key()).isEqualTo(key);
        assertThat(index.readAllDeletionVectors(meta).get(key).isDeleted(7)).isTrue();
    }

    @Test
    void testCanonicalDependenciesAndDuplicates() {
        List<PartitionDependency> dependencies =
                Arrays.asList(
                        new PartitionDependency(binaryRow(255), 1, 0, "empty"),
                        new PartitionDependency(BinaryRow.EMPTY_ROW, 2, 0, "empty"),
                        new PartitionDependency(binaryRow(256), 3, 1, "files"),
                        new PartitionDependency(binaryRow(1), 4, 1, "other"));
        List<PartitionDependency> expected = new ArrayList<>(dependencies);
        // ChainDvFileKey defines the unsigned serialized-partition byte ordering.
        expected.sort(
                (a, b) ->
                        new ChainDvFileKey(0, a.partition(), "")
                                .compareTo(new ChainDvFileKey(0, b.partition(), "")));
        ChainDvDependencyFingerprint fingerprint =
                new ChainDvDependencyFingerprint(null, 1, 2, dependencies);
        assertThat(fingerprint.dependencies()).containsExactlyElementsOf(expected);
        ChainDeletionVectorsIndexFile index = index();
        assertThat(
                        index.readFooter(index.write(Collections.emptyMap(), fingerprint))
                                .dependencyFingerprint())
                .isEqualTo(fingerprint);
        assertThatThrownBy(
                        () ->
                                new ChainDvDependencyFingerprint(
                                        null,
                                        1,
                                        2,
                                        Arrays.asList(
                                                dependencies.get(0),
                                                dependencies.get(1),
                                                new PartitionDependency(
                                                        binaryRow(255), 99, 9, "different"))))
                .isInstanceOf(IllegalArgumentException.class);
    }

    @Test
    void testFooterStoresFullyDeletedOnlyInDirectoryFlag() throws Exception {
        ChainDvFileKey key = new ChainDvFileKey(0, BinaryRow.EMPTY_ROW, "file");
        ChainDvFooter partial =
                new ChainDvFooter(
                        (byte) 1,
                        (byte) 1,
                        (byte) 0,
                        Collections.singletonList(new ChainDvDirectoryEntry(key, 3, 10, 1, false)),
                        fingerprint());
        ChainDvFooter full =
                new ChainDvFooter(
                        (byte) 1,
                        (byte) 1,
                        (byte) 0,
                        Collections.singletonList(new ChainDvDirectoryEntry(key, 3, 10, 1, true)),
                        fingerprint());
        byte[] partialBytes = ChainDvFooterCodec.encode(partial);
        byte[] fullBytes = ChainDvFooterCodec.encode(full);
        assertThat(fullBytes).hasSameSizeAs(partialBytes);
        int differences = 0;
        for (int i = 0; i < fullBytes.length; i++) {
            if (fullBytes[i] != partialBytes[i]) {
                assertThat(partialBytes[i]).isZero();
                assertThat(fullBytes[i]).isEqualTo((byte) 1);
                differences++;
            }
        }
        assertThat(differences).isEqualTo(1);
        ChainDvFooter decoded = ChainDvFooterCodec.decode(fullBytes, (byte) 1, (byte) 1, (byte) 0);
        assertThat(decoded.fullyDeletedFiles()).containsExactly(key);
        assertThat(decoded.isFullyDeleted(key)).isTrue();
        assertThat(
                        ChainDvFooterCodec.decode(partialBytes, (byte) 1, (byte) 1, (byte) 0)
                                .fullyDeletedFiles())
                .isEmpty();
    }

    @Test
    void testFingerprintMatchesContent() {
        PartitionDependency dependency = new PartitionDependency(binaryRow(2), 10, 1, "files");
        ChainDvDependencyFingerprint fingerprint =
                new ChainDvDependencyFingerprint(
                        binaryRow(1), 11, 12, Collections.singletonList(dependency));
        PartitionDependency later = new PartitionDependency(binaryRow(2), 20, 1, "files");
        ChainDvDependencyFingerprint sameContent =
                new ChainDvDependencyFingerprint(
                        binaryRow(1), 21, 22, Collections.singletonList(later));
        assertThat(fingerprint.matchesContent(sameContent)).isTrue();
        assertThat(dependency.matchesContent(later)).isTrue();
        assertThat(fingerprint).isNotEqualTo(sameContent);
        assertThat(dependency).isNotEqualTo(later);
        assertThat(fingerprint)
                .isEqualTo(
                        new ChainDvDependencyFingerprint(
                                binaryRow(1), 11, 12, Collections.singletonList(dependency)));
        assertThat(fingerprint.hashCode())
                .isEqualTo(
                        new ChainDvDependencyFingerprint(
                                        binaryRow(1), 11, 12, Collections.singletonList(dependency))
                                .hashCode());
        assertThat(
                        fingerprint.matchesContent(
                                new ChainDvDependencyFingerprint(
                                        binaryRow(3),
                                        11,
                                        12,
                                        Collections.singletonList(dependency))))
                .isFalse();
        for (PartitionDependency changed :
                Arrays.asList(
                        new PartitionDependency(binaryRow(3), 10, 1, "files"),
                        new PartitionDependency(binaryRow(2), 10, 2, "files"),
                        new PartitionDependency(binaryRow(2), 10, 1, "changed"))) {
            assertThat(dependency.matchesContent(changed)).isFalse();
            assertThat(
                            fingerprint.matchesContent(
                                    new ChainDvDependencyFingerprint(
                                            binaryRow(1),
                                            11,
                                            12,
                                            Collections.singletonList(changed))))
                    .isFalse();
        }
        assertThat(
                        fingerprint.matchesContent(
                                new ChainDvDependencyFingerprint(
                                        binaryRow(1), 11, 12, Collections.emptyList())))
                .isFalse();
        assertThat(
                        new ChainDvDependencyFingerprint(null, 1, 2, Collections.emptyList())
                                .matchesContent(
                                        new ChainDvDependencyFingerprint(
                                                null, 3, 4, Collections.emptyList())))
                .isTrue();
    }

    @Test
    void testFourSegmentRoundTrip() throws Exception {
        ChainDeletionVectorsIndexFile index = index();
        Map<ChainDvFileKey, DeletionVector> vectors = new HashMap<>();
        for (int bucket = 0; bucket < 2; bucket++) {
            for (int partition = 0; partition < 2; partition++) {
                for (int file = 0; file < 3; file++) {
                    vectors.put(
                            new ChainDvFileKey(
                                    bucket,
                                    binaryRow(partition),
                                    "data-very-long-common-prefix-文件-" + file),
                            vector(file, file + 100));
                }
            }
        }
        ChainDvFileKey full = vectors.keySet().iterator().next();
        IndexFileMeta meta = index.write(vectors, Collections.singleton(full), fingerprint());
        assertThat(meta.indexType()).isEqualTo(CHAIN_DELETION_VECTORS_INDEX);
        assertThat(meta.dvRanges()).isNull();
        assertThat(meta.rowCount()).isEqualTo(vectors.size());
        byte[] bytes = Files.readAllBytes(tempDir.resolve(meta.fileName()));
        assertThat(meta.fileSize()).isEqualTo(bytes.length);
        assertThat(Arrays.copyOf(bytes, 3)).containsExactly((byte) 1, (byte) 1, (byte) 0);
        ByteBuffer tail = ByteBuffer.wrap(bytes, bytes.length - TAIL_LENGTH, TAIL_LENGTH);
        long footerOffset = tail.getLong();
        int footerLength = tail.getInt();
        tail.getInt();
        assertThat(tail.getLong()).isEqualTo(MAGIC_NUMBER);
        assertThat(footerOffset + footerLength + TAIL_LENGTH).isEqualTo(bytes.length);
        // Front coding writes the long common prefix only once across this directory.
        String footerBytes =
                new String(bytes, (int) footerOffset, footerLength, StandardCharsets.ISO_8859_1);
        assertThat(footerBytes.indexOf("data-very-long-common-prefix-"))
                .isEqualTo(footerBytes.lastIndexOf("data-very-long-common-prefix-"));
        ChainDvFooter footer = index.readFooter(meta);
        assertThat(footer.dependencyFingerprint()).isEqualTo(fingerprint());
        assertThat(footer.fullyDeletedFiles()).containsExactly(full);
        assertThat(footer.entry(full).get().fullyDeleted()).isTrue();
        List<ChainDvFileKey> keys =
                footer.entries().stream()
                        .map(ChainDvDirectoryEntry::key)
                        .collect(Collectors.toList());
        assertThat(keys).isSorted();
        Map<ChainDvFileKey, DeletionVector> restored = index.readAllDeletionVectors(meta);
        assertThat(restored.keySet()).isEqualTo(vectors.keySet());
        for (ChainDvFileKey key : vectors.keySet()) {
            assertThat(restored.get(key)).isEqualTo(vectors.get(key));
        }
    }

    @Test
    void testEmptyPayloadAndEmptyDependencies() {
        ChainDeletionVectorsIndexFile index = index();
        IndexFileMeta meta = index.write(Collections.emptyMap(), fingerprint());
        ChainDvFooter footer = index.readFooter(meta);
        assertThat(meta.rowCount()).isZero();
        assertThat(footer.entries()).isEmpty();
        assertThat(footer.fullyDeletedFiles()).isEmpty();
        assertThat(footer.dependencyFingerprint()).isEqualTo(fingerprint());
        assertThat(footer.dependencyFingerprint().dependencies().get(0).fileCount()).isZero();
        assertThat(index.readAllDeletionVectors(meta)).isEmpty();
        ChainDvDependencyFingerprint noBase =
                new ChainDvDependencyFingerprint(null, -1, 12, Collections.emptyList());
        assertThat(
                        index.readFooter(index.write(Collections.emptyMap(), noBase))
                                .dependencyFingerprint())
                .isEqualTo(noBase);
    }

    @Test
    void testFooterDoesNotReadPayload() {
        ChainDeletionVectorsIndexFile index = index();
        IndexFileMeta meta = index.write(threeVectors(), fingerprint());
        ChainDvFooter footer = index.readFooter(meta);
        long payloadEnd = footer.entries().get(2).endOffset();
        assertThat(io.reads)
                .allSatisfy(range -> assertThat(range[0] >= payloadEnd || range[1] <= 3).isTrue());
        assertThat(io.bytesRead).isEqualTo(meta.fileSize() - (payloadEnd - 3));
    }

    @Test
    void testCoalescingBudgetSplitsSparseRange() throws Exception {
        ChainDeletionVectorsIndexFile index = index();
        IndexFileMeta meta = index.write(threeVectors(), fingerprint());
        ChainDvFooter footer = index.createReader(meta).readFooter();
        ChainDvDirectoryEntry first = footer.entries().get(0);
        ChainDvDirectoryEntry last = footer.entries().get(2);
        long offset = first.offset() + ChainDeletionVectorIndexFileReader.MAX_COALESCED_READ_BYTES;
        ChainDvDirectoryEntry moved =
                new ChainDvDirectoryEntry(
                        last.key(), offset, last.length(), last.cardinality(), false);
        java.nio.file.Path path = tempDir.resolve(meta.fileName());
        try (RandomAccessFile file = new RandomAccessFile(path.toFile(), "rw")) {
            byte[] record = new byte[last.length() + 8];
            file.seek(last.offset());
            file.readFully(record);
            file.seek(offset);
            file.write(record);
            file.setLength(moved.endOffset() + 24);
        }
        ChainDvFooter sparse =
                new ChainDvFooter(
                        footer.version(),
                        footer.serializerId(),
                        footer.compressionId(),
                        Arrays.asList(first, moved),
                        footer.dependencyFingerprint());
        io.reset();
        ChainDeletionVectorIndexFileReader reader =
                new ChainDeletionVectorIndexFileReader(
                        io, new Path(path.toUri()), java.nio.file.Files.size(path));
        assertThat(
                        reader.readDeletionVectors(
                                sparse,
                                Arrays.asList(first.key(), last.key()),
                                MemorySize.MAX_VALUE))
                .hasSize(2);
        assertThat(io.seeks).isEqualTo(2);
        assertThat(io.bytesRead).isEqualTo(first.length() + last.length() + 16L);
    }

    @Test
    void testRangeCoalescingBoundaryAndMissingTargets() throws Exception {
        ChainDeletionVectorsIndexFile index = index();
        IndexFileMeta meta = index.write(threeVectors(), fingerprint());
        ChainDeletionVectorIndexFileReader reader = index.createReader(meta);
        ChainDvFooter footer = reader.readFooter();
        ChainDvDirectoryEntry first = footer.entries().get(0);
        ChainDvDirectoryEntry last = footer.entries().get(2);
        long gap = last.offset() - first.endOffset();
        List<ChainDvFileKey> targets =
                Arrays.asList(
                        last.key(),
                        first.key(),
                        first.key(),
                        new ChainDvFileKey(9, BinaryRow.EMPTY_ROW, "missing"));
        io.reset();
        Map<ChainDvFileKey, DeletionVector> read =
                reader.readDeletionVectors(footer, targets, MemorySize.ofBytes(gap));
        assertThat(read.keySet()).containsExactly(first.key(), last.key());
        assertThat(read.get(first.key()).isDeleted(1)).isTrue();
        assertThat(io.seeks).isEqualTo(1);
        assertThat(io.reads).hasSize(1);
        assertThat(io.bytesRead).isEqualTo(last.endOffset() - first.offset());
        io.reset();
        reader.readDeletionVectors(footer, targets, MemorySize.ofBytes(gap - 1));
        assertThat(io.seeks).isEqualTo(2);
        assertThat(io.reads).hasSize(2);
        assertThat(io.bytesRead).isEqualTo(first.length() + last.length() + 16L);
        io.reset();
        assertThat(
                        reader.readDeletionVectors(
                                footer, Collections.emptyList(), MemorySize.ofBytes(0)))
                .isEmpty();
        assertThat(io.reads).isEmpty();
        // Also exercise the overload which discovers its own footer.
        assertThat(reader.readDeletionVectors(targets, MemorySize.ofBytes(0))).hasSize(2);
    }

    @Test
    void testPayloadCorruption() throws Exception {
        for (int relativeOffset : new int[] {0, 8}) {
            ChainDeletionVectorsIndexFile index = index();
            IndexFileMeta meta = index.write(threeVectors(), fingerprint());
            ChainDvFooter footer = index.readFooter(meta);
            ChainDvDirectoryEntry entry = footer.entries().get(0);
            flip(meta, entry.offset() + relativeOffset);
            // Footer-only planning still works in the presence of corrupt payloads.
            assertThat(index.readFooter(meta).entries()).hasSize(3);
            assertThatThrownBy(
                            () ->
                                    index.createReader(meta)
                                            .readDeletionVectors(
                                                    footer,
                                                    Collections.singleton(entry.key()),
                                                    MemorySize.ofBytes(0)))
                    .isInstanceOf(IOException.class)
                    .hasMessageContaining(relativeOffset == 0 ? "payload" : "checksum");
        }
    }

    @Test
    void testFooterAndHeaderCorruption() throws Exception {
        for (int location : new int[] {0, 1, 2, 3, 4}) {
            ChainDeletionVectorsIndexFile index = index();
            IndexFileMeta meta = index.write(threeVectors(), fingerprint());
            ChainDvFooter footer = index.readFooter(meta);
            long offset =
                    location < 3
                            ? location
                            : location == 3
                                    ? footer.entries().get(2).endOffset()
                                    : meta.fileSize() - 1;
            if (location == 0) {
                try (RandomAccessFile file =
                        new RandomAccessFile(tempDir.resolve(meta.fileName()).toFile(), "rw")) {
                    file.write(4);
                }
            } else {
                flip(meta, offset);
            }
            assertThatThrownBy(() -> index.createReader(meta).readFooter())
                    .isInstanceOf(IOException.class);
        }
        ChainDeletionVectorIndexFileReader truncated =
                new ChainDeletionVectorIndexFileReader(
                        io, new Path(tempDir.resolve("absent").toUri()), 2);
        assertThatThrownBy(truncated::readFooter)
                .isInstanceOf(IOException.class)
                .hasMessageContaining("Truncated");
    }

    @Test
    void testDigestAndDefensiveCopies() {
        DataFileMeta a = file("a", 10, 20);
        DataFileMeta b = file("b", 30, 40);
        String digest = digest(split(0, a, b));
        assertThat(digest)
                .hasSize(64)
                .isEqualTo(digest(split(0, b), split(0, a)))
                .isNotEqualTo(digest(split(0, a, file("b", 31, 40))))
                .isNotEqualTo(digest(split(0, a, file("b", 30, 41))));
        when(a.embeddedIndex()).thenReturn(new byte[] {1, 2});
        assertThat(digest).isNotEqualTo(digest(split(0, a, b)));
        BinaryRow partition = binaryRow(1);
        ChainDvFileKey key = new ChainDvFileKey(0, partition, "f");
        ChainDvFileKey equal = new ChainDvFileKey(0, binaryRow(1), "f");
        partition.setInt(0, 9);
        key.sourcePartition().setInt(0, 8);
        assertThat(key).isEqualTo(equal);
        assertThat(key.hashCode()).isEqualTo(equal.hashCode());
        assertThat(key.compareTo(equal)).isZero();
        assertThat(key.compareTo(new ChainDvFileKey(1, binaryRow(0), "a"))).isNegative();
    }

    private static BinaryRow binaryRow(int value) {
        BinaryRow row = new BinaryRow(1);
        BinaryRowWriter writer = new BinaryRowWriter(row);
        writer.writeInt(0, value);
        writer.complete();
        return row;
    }

    private DataFileMeta file(String name, long size, long rows) {
        DataFileMeta file = mock(DataFileMeta.class);
        when(file.fileName()).thenReturn(name);
        when(file.fileSize()).thenReturn(size);
        when(file.rowCount()).thenReturn(rows);
        return file;
    }

    private Map<ChainDvFileKey, DeletionVector> threeVectors() {
        Map<ChainDvFileKey, DeletionVector> result = new HashMap<>();
        for (int i = 0; i < 3; i++) {
            result.put(new ChainDvFileKey(0, binaryRow(1), "data-" + i), vector(i + 1));
        }
        return result;
    }

    private static BitmapDeletionVector vector(long... positions) {
        BitmapDeletionVector vector = new BitmapDeletionVector();
        for (long position : positions) {
            vector.delete(position);
        }
        return vector;
    }

    private ChainDvDependencyFingerprint fingerprint() {
        return new ChainDvDependencyFingerprint(
                binaryRow(1),
                11,
                22,
                Arrays.asList(
                        new PartitionDependency(binaryRow(1), 11, 0, digest()),
                        new PartitionDependency(binaryRow(2), 21, 2, "active-files-digest")));
    }

    private void flip(IndexFileMeta meta, long offset) throws IOException {
        try (RandomAccessFile file =
                new RandomAccessFile(tempDir.resolve(meta.fileName()).toFile(), "rw")) {
            file.seek(offset);
            int value = file.read();
            file.seek(offset);
            file.write(value ^ 1);
        }
    }

    private ChainDeletionVectorsIndexFile index() {
        return index(tempDir, false);
    }

    private ChainDeletionVectorsIndexFile index(java.nio.file.Path directory, boolean external) {
        return new ChainDeletionVectorsIndexFile(
                io,
                new IndexPathFactory() {
                    @Override
                    public Path newPath() {
                        return newPathFromName(UUID.randomUUID().toString());
                    }

                    @Override
                    public boolean isExternalPath() {
                        return external;
                    }

                    @Override
                    public Path toPath(String fileName, String externalPath) {
                        return externalPath == null
                                ? newPathFromName(fileName)
                                : new Path(externalPath);
                    }

                    @Override
                    public Path newPathFromName(String fileName) {
                        return new Path(directory.resolve(fileName).toUri());
                    }
                });
    }

    private static class CountingFileIO extends LocalFileIO {
        private final List<long[]> reads = new ArrayList<>();
        private long bytesRead;
        private int seeks;

        void reset() {
            reads.clear();
            bytesRead = 0;
            seeks = 0;
        }

        @Override
        public SeekableInputStream newInputStream(Path path) throws IOException {
            return new SeekableInputStreamWrapper(super.newInputStream(path)) {
                @Override
                public void seek(long position) throws IOException {
                    seeks++;
                    super.seek(position);
                }

                @Override
                public int read() throws IOException {
                    long start = getPos();
                    int value = super.read();
                    if (value >= 0) {
                        reads.add(new long[] {start, start + 1});
                        bytesRead++;
                    }
                    return value;
                }

                @Override
                public int read(byte[] bytes, int offset, int length) throws IOException {
                    long start = getPos();
                    int count = super.read(bytes, offset, length);
                    if (count > 0) {
                        reads.add(new long[] {start, start + count});
                        bytesRead += count;
                    }
                    return count;
                }
            };
        }
    }
}
