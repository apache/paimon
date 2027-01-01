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

package org.apache.paimon.format.vortex;

import org.apache.paimon.data.BinaryString;
import org.apache.paimon.data.GenericArray;
import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalArray;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileFormatFactory;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.SupportsDirectWrite;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.Options;
import org.apache.paimon.reader.RecordReaderIterator;
import org.apache.paimon.table.SpecialFields;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import static org.assertj.core.api.Assertions.assertThat;

/** Tests nested projection when row-tracking columns are absent from the file. */
class VortexNestedProjectionTest {

    @Test
    void testNestedProjectionWithVirtualRowId(@TempDir java.nio.file.Path tempDir)
            throws Exception {
        DataField a = new DataField(1, "a", DataTypes.INT());
        DataField b = new DataField(2, "b", DataTypes.INT());
        RowType fileType = RowType.of(new DataField(0, "payload", RowType.of(a, b)));
        RowType readType =
                RowType.of(new DataField(0, "payload", RowType.of(b)), SpecialFields.ROW_ID);
        VortexFileFormat format =
                new VortexFileFormat(
                        new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
        FileIO fileIO = LocalFileIO.create();
        Path file = new Path(new Path(tempDir.toUri()), "nested.vortex");
        try (FormatWriter writer =
                ((SupportsDirectWrite) format.createWriterFactory(fileType))
                        .create(fileIO, file, "")) {
            writer.addElement(GenericRow.of(GenericRow.of(11, 22)));
        }

        try (RecordReaderIterator<InternalRow> rows =
                new RecordReaderIterator<>(
                        format.createReaderFactory(() -> fileType, readType, null)
                                .createReader(
                                        new FormatReaderContext(
                                                fileIO,
                                                file,
                                                fileIO.getFileSize(file),
                                                null,
                                                null)))) {
            InternalRow row = rows.next();
            assertThat(row.getRow(0, 1).getInt(0)).isEqualTo(22);
            assertThat(row.isNullAt(1)).isTrue();
            assertThat(rows.hasNext()).isFalse();
        }
    }

    @Test
    void testDeepNestedAndArrayStructProjectionWithVirtualRowTracking(
            @TempDir java.nio.file.Path tempDir) throws Exception {
        DataField innerX = new DataField(3, "x", DataTypes.STRING());
        DataField innerY = new DataField(4, "y", DataTypes.INT());
        DataField a = new DataField(1, "a", DataTypes.INT());
        DataField inner = new DataField(2, "inner", RowType.of(innerX, innerY));
        DataField itemK = new DataField(6, "k", DataTypes.STRING());
        DataField itemV = new DataField(7, "v", DataTypes.INT());

        RowType fileType =
                RowType.of(
                        new DataField(8, "label", DataTypes.STRING()),
                        new DataField(0, "payload", RowType.of(a, inner)),
                        new DataField(5, "items", DataTypes.ARRAY(RowType.of(itemK, itemV))));
        // Simulate table-level dataSchemaRowType that declares row-tracking fields even though the
        // physical Vortex file does not store them.
        RowType tableDataSchema = SpecialFields.rowTypeWithRowTracking(fileType, true, true);
        RowType readType =
                RowType.of(
                        new DataField(
                                0,
                                "payload",
                                RowType.of(new DataField(2, "inner", RowType.of(innerY)))),
                        new DataField(5, "items", DataTypes.ARRAY(RowType.of(itemV))),
                        SpecialFields.ROW_ID,
                        SpecialFields.SEQUENCE_NUMBER);

        VortexFileFormat format =
                new VortexFileFormat(
                        new FileFormatFactory.FormatContext(new Options(), 1024, 1024));
        FileIO fileIO = LocalFileIO.create();
        Path file = new Path(new Path(tempDir.toUri()), "deep-nested.vortex");
        try (FormatWriter writer =
                ((SupportsDirectWrite) format.createWriterFactory(fileType))
                        .create(fileIO, file, "")) {
            writer.addElement(
                    GenericRow.of(
                            BinaryString.fromString("row-with-view-string"),
                            GenericRow.of(
                                    11, GenericRow.of(BinaryString.fromString("skip-me"), 99)),
                            new GenericArray(
                                    new Object[] {
                                        GenericRow.of(BinaryString.fromString("k1"), 101),
                                        GenericRow.of(BinaryString.fromString("k2"), 202)
                                    })));
        }

        try (RecordReaderIterator<InternalRow> rows =
                new RecordReaderIterator<>(
                        format.createReaderFactory(() -> tableDataSchema, readType, null)
                                .createReader(
                                        new FormatReaderContext(
                                                fileIO,
                                                file,
                                                fileIO.getFileSize(file),
                                                null,
                                                null)))) {
            InternalRow row = rows.next();
            assertThat(row.getRow(0, 1).getRow(0, 1).getInt(0)).isEqualTo(99);
            InternalArray items = row.getArray(1);
            assertThat(items.size()).isEqualTo(2);
            assertThat(items.getRow(0, 1).getInt(0)).isEqualTo(101);
            assertThat(items.getRow(1, 1).getInt(0)).isEqualTo(202);
            assertThat(row.isNullAt(2)).isTrue();
            assertThat(row.isNullAt(3)).isTrue();
            assertThat(rows.hasNext()).isFalse();
        }
    }
}
