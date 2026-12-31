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

package org.apache.paimon.format.lance;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.BinaryVector;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.serializer.InternalRowSerializer;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.SupportsDirectWrite;
import org.apache.paimon.format.lance.jni.LanceReader;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import com.lancedb.lance.file.LanceFileReader;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.ipc.ArrowReader;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.mockito.ArgumentCaptor;
import org.mockito.MockedStatic;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Collections;
import java.util.List;
import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;
import static org.assertj.core.api.Assertions.assertThatThrownBy;
import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyInt;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.mockStatic;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Test read write for lance file format. */
public class LanceReaderWriterTest {

    @Test
    void testSchemaFailureClosesFileAndAllocator() throws Exception {
        LanceFileReader file = mock(LanceFileReader.class);
        IllegalStateException failure = new IllegalStateException("schema unavailable");
        when(file.schema()).thenThrow(failure);
        IOException closeFailure = new IOException("file close failed");
        doThrow(closeFailure).when(file).close();
        ArgumentCaptor<BufferAllocator> allocator = ArgumentCaptor.forClass(BufferAllocator.class);
        try (MockedStatic<LanceFileReader> files = mockStatic(LanceFileReader.class)) {
            files.when(() -> LanceFileReader.open(any(), any(), allocator.capture()))
                    .thenReturn(file);
            assertThatThrownBy(
                            () ->
                                    new LanceReader(
                                            "test.lance",
                                            RowType.of(DataTypes.INT()),
                                            null,
                                            16,
                                            Collections.emptyMap()))
                    .isSameAs(failure);
            verify(file).close();
            assertThat(failure.getSuppressed()).containsExactly(closeFailure);
            assertThatThrownBy(allocator.getValue()::assertOpen)
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testCloseContinuesAfterArrowFailure() throws Exception {
        LanceFileReader file = mock(LanceFileReader.class);
        ArrowReader batches = mock(ArrowReader.class);
        RowType type = RowType.of(DataTypes.INT());
        Field field = Field.nullable(type.getFieldNames().get(0), new ArrowType.Int(32, true));
        when(file.schema()).thenReturn(new Schema(Collections.singletonList(field)));
        when(file.readAll(any(), isNull(), anyInt())).thenReturn(batches);
        IOException failure = new IOException("batch close failed");
        IOException closeFailure = new IOException("file close failed");
        doThrow(failure).when(batches).close();
        doThrow(closeFailure).when(file).close();
        ArgumentCaptor<BufferAllocator> allocator = ArgumentCaptor.forClass(BufferAllocator.class);
        try (MockedStatic<LanceFileReader> files = mockStatic(LanceFileReader.class)) {
            files.when(() -> LanceFileReader.open(any(), any(), allocator.capture()))
                    .thenReturn(file);
            LanceReader reader =
                    new LanceReader("test.lance", type, null, 16, Collections.emptyMap());
            assertThatThrownBy(reader::close).isSameAs(failure);
            assertThat(failure.getSuppressed()).containsExactly(closeFailure);
            assertThatThrownBy(allocator.getValue()::assertOpen)
                    .isInstanceOf(IllegalStateException.class);
            reader.close();
            verify(file).close();
            verify(batches).close();
        }
    }

    @Test
    void testReadAllFailureClosesFileAndAllocator() throws Exception {
        LanceFileReader file = mock(LanceFileReader.class);
        RowType type = RowType.of(DataTypes.INT());
        Field field = Field.nullable(type.getFieldNames().get(0), new ArrowType.Int(32, true));
        when(file.schema()).thenReturn(new Schema(Collections.singletonList(field)));
        IOException failure = new IOException("stream initialization failed");
        when(file.readAll(any(), isNull(), anyInt())).thenThrow(failure);
        ArgumentCaptor<BufferAllocator> allocator = ArgumentCaptor.forClass(BufferAllocator.class);
        try (MockedStatic<LanceFileReader> files = mockStatic(LanceFileReader.class)) {
            files.when(() -> LanceFileReader.open(any(), any(), allocator.capture()))
                    .thenReturn(file);
            assertThatThrownBy(
                            () ->
                                    new LanceReader(
                                            "test.lance", type, null, 16, Collections.emptyMap()))
                    .isInstanceOf(RuntimeException.class)
                    .hasMessage("Failed to open Lance file: test.lance")
                    .hasCause(failure);
            verify(file).close();
            assertThatThrownBy(allocator.getValue()::assertOpen)
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    void testOpenFailureClosesAllocator() throws Exception {
        IOException failure = new IOException("file open failed");
        ArgumentCaptor<BufferAllocator> allocator = ArgumentCaptor.forClass(BufferAllocator.class);
        try (MockedStatic<LanceFileReader> files = mockStatic(LanceFileReader.class)) {
            files.when(() -> LanceFileReader.open(any(), any(), allocator.capture()))
                    .thenThrow(failure);
            assertThatThrownBy(
                            () ->
                                    new LanceReader(
                                            "test.lance",
                                            RowType.of(DataTypes.INT()),
                                            null,
                                            16,
                                            Collections.emptyMap()))
                    .hasCause(failure);
            assertThatThrownBy(allocator.getValue()::assertOpen)
                    .isInstanceOf(IllegalStateException.class);
        }
    }

    @Test
    public void testWriteAndRead(@TempDir java.nio.file.Path tempDir) throws Exception {
        RowType rowType = RowType.of(DataTypes.INT(), DataTypes.STRING());
        Options options = new Options();
        LanceFileFormat format =
                new LanceFileFormatFactory()
                        .create(new FileFormatFactory.FormatContext(options, 1024, 1024));

        FileIO fileIO = new LocalFileIO();
        Path testFile = new Path(tempDir.resolve("test_data_" + UUID.randomUUID()).toString());

        // Write data
        List<InternalRow> expectedRows = new ArrayList<>();
        try (FormatWriter writer =
                ((SupportsDirectWrite) format.createWriterFactory(rowType))
                        .create(fileIO, testFile, "")) {
            expectedRows.add(GenericRow.of(1, BinaryString.fromString("hello")));
            writer.addElement(expectedRows.get(0));
            expectedRows.add(GenericRow.of(2, BinaryString.fromString("world")));
            writer.addElement(expectedRows.get(1));
        }

        InternalRowSerializer internalRowSerializer = new InternalRowSerializer(rowType);
        // Read data and check
        FormatReaderFactory readerFactory =
                format.createReaderFactory(() -> rowType, rowType, null);
        try (RecordReader<InternalRow> reader =
                        readerFactory.createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null));
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            assertNotNull(reader);

            List<InternalRow> actualRows = new ArrayList<>();
            while (iterator.hasNext()) {
                actualRows.add(internalRowSerializer.copy(iterator.next()));
            }

            assertEquals(expectedRows.size(), actualRows.size());
            for (int i = 0; i < expectedRows.size(); i++) {
                assertEquals(expectedRows.get(i).getInt(0), actualRows.get(i).getInt(0));
                assertEquals(expectedRows.get(i).getString(1), actualRows.get(i).getString(1));
            }
        }
    }

    @Test
    public void testWriteAndReadVector(@TempDir java.nio.file.Path tempDir) throws Exception {
        RowType rowType = RowType.of(DataTypes.INT(), DataTypes.VECTOR(3, DataTypes.FLOAT()));
        Options options = new Options();
        LanceFileFormat format =
                new LanceFileFormatFactory()
                        .create(new FileFormatFactory.FormatContext(options, 1024, 1024));

        FileIO fileIO = new LocalFileIO();
        Path testFile = new Path(tempDir.resolve("test_vector_" + UUID.randomUUID()).toString());

        float[] values1 = new float[] {1.0f, 2.0f, 3.0f};
        float[] values2 = new float[] {4.0f, 5.0f, 6.0f};

        // Write data
        List<InternalRow> expectedRows = new ArrayList<>();
        try (FormatWriter writer =
                ((SupportsDirectWrite) format.createWriterFactory(rowType))
                        .create(fileIO, testFile, "")) {
            expectedRows.add(GenericRow.of(1, BinaryVector.fromPrimitiveArray(values1)));
            writer.addElement(expectedRows.get(0));
            expectedRows.add(GenericRow.of(2, BinaryVector.fromPrimitiveArray(values2)));
            writer.addElement(expectedRows.get(1));
        }

        InternalRowSerializer internalRowSerializer = new InternalRowSerializer(rowType);
        // Read data and check
        FormatReaderFactory readerFactory =
                format.createReaderFactory(() -> rowType, rowType, null);
        try (RecordReader<InternalRow> reader =
                        readerFactory.createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null));
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            assertNotNull(reader);

            List<InternalRow> actualRows = new ArrayList<>();
            while (iterator.hasNext()) {
                actualRows.add(internalRowSerializer.copy(iterator.next()));
            }

            assertEquals(expectedRows.size(), actualRows.size());
            assertEquals(expectedRows.get(0).getInt(0), actualRows.get(0).getInt(0));
            assertArrayEquals(values1, actualRows.get(0).getVector(1).toFloatArray(), 0.0f);
            assertEquals(expectedRows.get(1).getInt(0), actualRows.get(1).getInt(0));
            assertArrayEquals(values2, actualRows.get(1).getVector(1).toFloatArray(), 0.0f);
        }
    }

    @Test
    public void testWriteAndReadArraysWithoutElements(@TempDir java.nio.file.Path tempDir)
            throws Exception {
        RowType rowType =
                RowType.of(
                        DataTypes.ARRAY(DataTypes.STRING()),
                        DataTypes.ARRAY(DataTypes.ARRAY(DataTypes.INT())));
        LanceFileFormat format =
                new LanceFileFormatFactory()
                        .create(new FileFormatFactory.FormatContext(new Options(), 1024, 1024));

        FileIO fileIO = new LocalFileIO();
        Path testFile = new Path(tempDir.resolve("test_array_" + UUID.randomUUID()).toString());

        List<InternalRow> expectedRows = new ArrayList<>();
        expectedRows.add(
                GenericRow.of(new GenericArray(new Object[0]), new GenericArray(new Object[0])));
        expectedRows.add(GenericRow.of(null, null));
        try (FormatWriter writer =
                ((SupportsDirectWrite) format.createWriterFactory(rowType))
                        .create(fileIO, testFile, "")) {
            for (InternalRow row : expectedRows) {
                writer.addElement(row);
            }
        }

        InternalRowSerializer internalRowSerializer = new InternalRowSerializer(rowType);
        FormatReaderFactory readerFactory =
                format.createReaderFactory(() -> rowType, rowType, null);
        try (RecordReader<InternalRow> reader =
                        readerFactory.createReader(
                                new FormatReaderContext(
                                        fileIO,
                                        testFile,
                                        fileIO.getFileSize(testFile),
                                        null,
                                        null));
                RecordReaderIterator<InternalRow> iterator = new RecordReaderIterator<>(reader)) {
            List<InternalRow> actualRows = new ArrayList<>();
            while (iterator.hasNext()) {
                actualRows.add(internalRowSerializer.copy(iterator.next()));
            }

            assertEquals(expectedRows.size(), actualRows.size());
            assertEquals(0, actualRows.get(0).getArray(0).size());
            assertEquals(0, actualRows.get(0).getArray(1).size());
            assertThat(actualRows.get(1).isNullAt(0)).isTrue();
            assertThat(actualRows.get(1).isNullAt(1)).isTrue();
        }
    }
}
