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

package org.apache.paimon.table.source;

import org.apache.paimon.CoreOptions;
import org.apache.paimon.catalog.CatalogContext;
import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.AudioFrameDescriptor;
import org.apache.paimon.data.Blob;
import org.apache.paimon.data.BlobView;
import org.apache.paimon.data.BlobViewStruct;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericMap;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.VideoFrameDescriptor;
import org.apache.paimon.fs.ByteArraySeekableStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.globalindex.IndexedSplit;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.EmptyRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.schema.TableSchema;
import org.apache.paimon.table.FileStoreTable;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.Range;
import org.apache.paimon.utils.UriReader;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import java.io.IOException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collections;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Tests for {@link DataEvolutionTableRead}. */
class DataEvolutionTableReadTest {

    private final RowDiffSplit.RowComparison comparison = new RowDiffSplit.RowComparison();

    @Test
    void testRowDiffReadsVideoPayloadsOncePerPair() {
        AtomicInteger opens = new AtomicInteger();
        UriReader reader =
                uri -> {
                    opens.incrementAndGet();
                    return new ByteArraySeekableStream(
                            new byte[] {(byte) ("changed".equals(uri) ? 1 : 0)});
                };
        RowType type = DataTypes.ROW(DataTypes.BLOB(), DataTypes.BIGINT());
        for (String uri : new String[] {"copy", "changed"}) {
            for (int i = 0; i < 32; i++) {
                GenericRow left = frame(reader, "original", i);
                assertThat(comparison.equalValues(left, frame(reader, uri, i), type))
                        .isEqualTo("copy".equals(uri));
                assertThat(comparison.equalValues(left, frame(reader, uri, i + 1), type)).isFalse();
            }
            assertThat(opens.getAndSet(0)).isEqualTo(2);
        }
    }

    private static GenericRow frame(UriReader reader, String uri, int index) {
        return GenericRow.of(
                Blob.fromDescriptor(reader, new VideoFrameDescriptor(uri, 0, 1, index)), 0L);
    }

    @Test
    void testRowDiffSharesPayloadsPerColumn() {
        AtomicInteger opens = new AtomicInteger();
        UriReader reader =
                uri -> {
                    opens.incrementAndGet();
                    return new ByteArraySeekableStream(new byte[] {1});
                };
        RowType type = DataTypes.ROW(DataTypes.BLOB(), DataTypes.BLOB(), DataTypes.BIGINT());
        for (int i = 0; i < 32; i++) {
            GenericRow left = mediaRow(reader, "original", i);
            GenericRow right = mediaRow(reader, "copy", i);
            assertThat(comparison.equalValues(left, right, type)).isTrue();
        }
        assertThat(opens.get()).isEqualTo(4);
    }

    private static GenericRow mediaRow(UriReader reader, String uri, int index) {
        return GenericRow.of(
                Blob.fromDescriptor(reader, new AudioFrameDescriptor(uri + ".audio", 0, 1, index)),
                Blob.fromDescriptor(reader, new VideoFrameDescriptor(uri + ".video", 0, 1, index)),
                0L);
    }

    @Test
    void testRowDiffComparesResolvedVideoViews() {
        BlobViewStruct reference = new BlobViewStruct(Identifier.create("db", "source"), 1, 0L);
        BlobView first = new BlobView(reference);
        BlobView second = new BlobView(reference);
        UriReader reader = UriReader.fromFile(LocalFileIO.create());
        first.resolve(reader, new VideoFrameDescriptor("missing", 0, 3, 0));
        second.resolve(reader, new VideoFrameDescriptor("missing", 0, 3, 1));
        RowType type = DataTypes.ROW(DataTypes.BLOB(), DataTypes.BIGINT());
        GenericRow a = GenericRow.of(first, 0L);
        GenericRow b = GenericRow.of(second, 0L);
        assertThat(comparison.equalValues(a, b, type)).isFalse();
        second.resolve(reader, new VideoFrameDescriptor("missing", 0, 4, 0));
        assertThat(comparison.equalValues(a, b, type)).isFalse();
        second.resolve(reader, first.toDescriptor());
        assertThat(comparison.equalValues(a, b, type)).isTrue();
    }

    @Test
    void testRowDiffSkipsDifferentLengthBlobReads() {
        Blob shortBlob = Blob.fromFile(LocalFileIO.create(), "missing", 0, 1);
        Blob longBlob = Blob.fromFile(LocalFileIO.create(), "missing", 0, 2);
        assertThat(
                        comparison.equalValues(
                                GenericRow.of(shortBlob, 0L),
                                GenericRow.of(longBlob, 0L),
                                DataTypes.ROW(DataTypes.BLOB(), DataTypes.BIGINT())))
                .isFalse();
    }

    @Test
    void testRowDiffComparesNestedBlobReferences(@TempDir Path dir) throws IOException {
        byte[] data = new byte[8193];
        Blob first = Blob.fromLocal(Files.write(dir.resolve("first"), data).toString());
        Blob copy = Blob.fromLocal(Files.write(dir.resolve("copy"), data).toString());
        data[8192] = 1;
        Blob changed = Blob.fromLocal(Files.write(dir.resolve("changed"), data).toString());
        RowType type =
                DataTypes.ROW(
                        DataTypes.ARRAY(DataTypes.BLOB()),
                        DataTypes.MAP(DataTypes.INT(), DataTypes.BLOB()),
                        DataTypes.BIGINT());
        GenericRow row = blobRow(first, first);
        assertThat(first).isNotEqualTo(copy);
        assertThat(comparison.equalValues(row, blobRow(copy, copy), type)).isTrue();
        assertThat(comparison.equalValues(row, blobRow(changed, copy), type)).isFalse();
        assertThat(comparison.equalValues(row, blobRow(copy, changed), type)).isFalse();
    }

    private static GenericRow blobRow(Blob element, Blob value) {
        return GenericRow.of(
                new GenericArray(new Object[] {element, null}),
                new GenericMap(Collections.singletonMap(1, value)),
                0L);
    }

    @Test
    void testDiffSharesReadBatchSizer() throws IOException {
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.schema()).thenReturn(mock(TableSchema.class));
        when(table.rowType()).thenReturn(RowType.of(DataTypes.INT()));
        when(table.coreOptions()).thenReturn(new CoreOptions(new Options()));
        InnerTableRead left = mock(InnerTableRead.class);
        InnerTableRead right = mock(InnerTableRead.class);
        when(table.newRead()).thenReturn(left, right);
        when(left.withReadType(any())).thenReturn(left);
        when(right.withReadType(any())).thenReturn(right);
        when(left.createReader(anyList())).thenReturn(new EmptyRecordReader<>());
        when(right.createReader(anyList())).thenReturn(new EmptyRecordReader<>());
        IndexedSplit split =
                new IndexedSplit(
                        mock(DataSplit.class), Collections.singletonList(new Range(0, 0)), null);
        RowDiffSplit diff =
                new RowDiffSplit(
                        split,
                        Collections.singletonList(split),
                        0,
                        new int[] {0},
                        Collections.emptySet());
        ReadBatchSizer sizer = new ReadBatchSizer();
        sizer.setBatchSize(1);
        diff.refine(table, null, sizer);
        verify(left).withReadBatchSizer(sizer);
        verify(right).withReadBatchSizer(sizer);
    }

    @Test
    void testReadBatchSizerPropagatesToBlobPrescan() throws IOException {
        Options options = new Options();
        options.set(CoreOptions.BLOB_VIEW_FIELD, "blob");
        TableSchema schema = mock(TableSchema.class);
        when(schema.logicalRowType())
                .thenReturn(RowType.builder().field("blob", DataTypes.BLOB()).build());
        InnerTableRead prescanRead = mock(InnerTableRead.class);
        when(prescanRead.createReader(any(Split.class)))
                .thenThrow(new IOException("expected prescan stop"));
        FileStoreTable table = mock(FileStoreTable.class);
        when(table.schema()).thenReturn(schema);
        when(table.coreOptions()).thenReturn(new CoreOptions(options));
        DataEvolutionTableRead read =
                new DataEvolutionTableRead(
                        Collections.emptyList(),
                        table,
                        CatalogContext.create(new Options()),
                        () -> prescanRead);
        ReadBatchSizer sizer = new ReadBatchSizer();
        read.withReadBatchSizer(sizer);

        assertThatThrownBy(() -> read.createReader(mock(Split.class)))
                .isInstanceOf(IOException.class)
                .hasMessage("expected prescan stop");
        verify(prescanRead).withReadBatchSizer(sizer);
    }
}
