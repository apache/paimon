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

import org.apache.paimon.data.GenericRow;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatFactory.FormatContext;
import org.apache.paimon.format.FormatReaderContext;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.avro.AvroFileFormat;
import org.apache.paimon.format.blob.BlobFileFormat;
import org.apache.paimon.format.blob.VideoFileFormat;
import org.apache.paimon.format.json.JsonFileFormat;
import org.apache.paimon.format.orc.OrcFileFormat;
import org.apache.paimon.format.parquet.writer.RowDataParquetBuilder;
import org.apache.paimon.format.text.TextFileFormat;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.local.LocalFileIO;
import org.apache.paimon.options.ConfigOption;
import org.apache.paimon.options.ConfigOptions;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.reader.RecordReader;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataTypes;
import org.apache.paimon.types.RowType;

import org.apache.parquet.format.CompressionCodec;
import org.apache.parquet.hadoop.ParquetOutputFormat;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import javax.annotation.Nullable;

import java.util.ArrayList;
import java.util.Arrays;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

import static org.assertj.core.api.Assertions.assertThat;

/** Test for {@link ParquetFileFormatFactory}. */
public class ParquetFileFormatTest {

    @TempDir java.nio.file.Path tempDir;

    @Test
    public void testConfiguration() {
        ConfigOption<String> parquetKey =
                ConfigOptions.key("parquet.mykey").stringType().noDefaultValue();
        ConfigOption<String> otherKey = ConfigOptions.key("other").stringType().noDefaultValue();

        Options options = new Options();
        options.set(parquetKey, "hello");
        options.set(otherKey, "test");
        FormatContext context =
                new FormatContext(options, 1024, 1024, MemorySize.VALUE_128_MB, 2, null);

        Options actual = new ParquetFileFormat(context).getOptions();
        assertThat(actual.get(parquetKey)).isEqualTo("hello");
        assertThat(actual.contains(otherKey)).isFalse();
        assertThat(actual.get("parquet.compression.codec.zstd.level")).isEqualTo("2");
    }

    @Test
    public void testFileCompressionHigherPreference() {
        Options conf = new Options();
        String lz4 = CompressionCodec.LZ4.name();
        conf.setString(ParquetOutputFormat.COMPRESSION, lz4);
        RowDataParquetBuilder builder =
                new RowDataParquetBuilder(
                        new RowType(new ArrayList<>()),
                        new ParquetFileFormat(new FormatContext(conf, 1024, 1024)).getOptions());
        assertThat(builder.getCompression(null)).isEqualTo(lz4);
        assertThat(builder.getCompression("SNAPPY")).isEqualTo(lz4);
    }

    @Test
    public void testSupportedDataFields() {
        ParquetFileFormat parquet =
                new ParquetFileFormatFactory().create(new FormatContext(new Options(), 1024, 1024));

        int index = 0;
        List<DataField> dataFields = new ArrayList<DataField>();
        dataFields.add(new DataField(index++, "boolean_type", DataTypes.BOOLEAN()));
        dataFields.add(new DataField(index++, "tinyint_type", DataTypes.TINYINT()));
        dataFields.add(new DataField(index++, "smallint_type", DataTypes.SMALLINT()));
        dataFields.add(new DataField(index++, "int_type", DataTypes.INT()));
        dataFields.add(new DataField(index++, "bigint_type", DataTypes.BIGINT()));
        dataFields.add(new DataField(index++, "float_type", DataTypes.FLOAT()));
        dataFields.add(new DataField(index++, "double_type", DataTypes.DOUBLE()));
        dataFields.add(new DataField(index++, "char_type", DataTypes.CHAR(10)));
        dataFields.add(new DataField(index++, "varchar_type", DataTypes.VARCHAR(20)));
        dataFields.add(new DataField(index++, "binary_type", DataTypes.BINARY(20)));
        dataFields.add(new DataField(index++, "varbinary_type", DataTypes.VARBINARY(20)));
        dataFields.add(new DataField(index++, "timestamp_type", DataTypes.TIMESTAMP(3)));
        dataFields.add(new DataField(index++, "date_type", DataTypes.DATE()));
        dataFields.add(new DataField(index++, "decimal_type", DataTypes.DECIMAL(10, 3)));
        parquet.validateDataFields(new RowType(dataFields));
    }

    @Test
    public void testLazyDataSchemaSkipsSupplierForBuiltInsAndPreservesSubclassDispatch()
            throws Exception {
        FormatContext context = new FormatContext(new Options(), 1024, 1024);
        RowType scalarProjected = DataTypes.ROW(DataTypes.FIELD(0, "a", DataTypes.STRING()));
        RowType blobProjected = DataTypes.ROW(DataTypes.FIELD(0, "b", DataTypes.BLOB()));
        Supplier<RowType> throwingSupplier =
                () -> {
                    throw new AssertionError("dataSchemaRowType must not be materialized");
                };

        // Exact built-in instances skip the dataSchemaRowType supplier completely.
        assertThat(
                        new ParquetFileFormat(context)
                                .createReaderFactoryWithLazyDataSchema(
                                        throwingSupplier, scalarProjected, null))
                .isNotNull();
        assertThat(
                        new OrcFileFormat(context)
                                .createReaderFactoryWithLazyDataSchema(
                                        throwingSupplier, scalarProjected, null))
                .isNotNull();
        assertThat(
                        new AvroFileFormat(context)
                                .createReaderFactoryWithLazyDataSchema(
                                        throwingSupplier, scalarProjected, null))
                .isNotNull();
        assertThat(
                        new JsonFileFormat(context)
                                .createReaderFactoryWithLazyDataSchema(
                                        throwingSupplier, scalarProjected, null))
                .isNotNull();
        assertThat(
                        new TextFileFormat(context)
                                .createReaderFactoryWithLazyDataSchema(
                                        throwingSupplier, scalarProjected, null))
                .isNotNull();
        assertThat(
                        new BlobFileFormat(false, 1024)
                                .createReaderFactoryWithLazyDataSchema(
                                        throwingSupplier, blobProjected, null))
                .isNotNull();
        assertThat(
                        new VideoFileFormat(1024)
                                .createReaderFactoryWithLazyDataSchema(
                                        throwingSupplier, blobProjected, null))
                .isNotNull();

        // Subclasses overriding only createReaderFactory(RowType, RowType, List) retain virtual
        // dispatch and receive the materialized dataSchemaRowType for all 7 built-in formats.
        AtomicInteger subclassCalls = new AtomicInteger();
        AtomicInteger supplierCalls = new AtomicInteger();
        Supplier<RowType> countingSupplier =
                () -> {
                    supplierCalls.incrementAndGet();
                    return scalarProjected;
                };
        Supplier<RowType> blobSupplier =
                () -> {
                    supplierCalls.incrementAndGet();
                    return blobProjected;
                };

        List<FileFormat> scalarSubclasses =
                Arrays.asList(
                        new ParquetFileFormat(context) {
                            @Override
                            public FormatReaderFactory createReaderFactory(
                                    RowType dataSchemaRowType,
                                    RowType projectedRowType,
                                    @Nullable List<Predicate> filters) {
                                subclassCalls.incrementAndGet();
                                assertThat(dataSchemaRowType).isSameAs(scalarProjected);
                                return super.createReaderFactory(
                                        dataSchemaRowType, projectedRowType, filters);
                            }
                        },
                        new OrcFileFormat(context) {
                            @Override
                            public FormatReaderFactory createReaderFactory(
                                    RowType dataSchemaRowType,
                                    RowType projectedRowType,
                                    @Nullable List<Predicate> filters) {
                                subclassCalls.incrementAndGet();
                                assertThat(dataSchemaRowType).isSameAs(scalarProjected);
                                return super.createReaderFactory(
                                        dataSchemaRowType, projectedRowType, filters);
                            }
                        },
                        new AvroFileFormat(context) {
                            @Override
                            public FormatReaderFactory createReaderFactory(
                                    RowType dataSchemaRowType,
                                    RowType projectedRowType,
                                    @Nullable List<Predicate> filters) {
                                subclassCalls.incrementAndGet();
                                assertThat(dataSchemaRowType).isSameAs(scalarProjected);
                                return super.createReaderFactory(
                                        dataSchemaRowType, projectedRowType, filters);
                            }
                        },
                        new JsonFileFormat(context) {
                            @Override
                            public FormatReaderFactory createReaderFactory(
                                    RowType dataSchemaRowType,
                                    RowType projectedRowType,
                                    @Nullable List<Predicate> filters) {
                                subclassCalls.incrementAndGet();
                                assertThat(dataSchemaRowType).isSameAs(scalarProjected);
                                return super.createReaderFactory(
                                        dataSchemaRowType, projectedRowType, filters);
                            }
                        },
                        new TextFileFormat(context) {
                            @Override
                            public FormatReaderFactory createReaderFactory(
                                    RowType dataSchemaRowType,
                                    RowType projectedRowType,
                                    @Nullable List<Predicate> filters) {
                                subclassCalls.incrementAndGet();
                                assertThat(dataSchemaRowType).isSameAs(scalarProjected);
                                return super.createReaderFactory(
                                        dataSchemaRowType, projectedRowType, filters);
                            }
                        });
        for (FileFormat subclass : scalarSubclasses) {
            subclass.createReaderFactoryWithLazyDataSchema(countingSupplier, scalarProjected, null);
        }

        List<FileFormat> blobSubclasses =
                Arrays.asList(
                        new BlobFileFormat(false, 1024) {
                            @Override
                            public FormatReaderFactory createReaderFactory(
                                    RowType dataSchemaRowType,
                                    RowType projectedRowType,
                                    @Nullable List<Predicate> filters) {
                                subclassCalls.incrementAndGet();
                                assertThat(dataSchemaRowType).isSameAs(blobProjected);
                                return super.createReaderFactory(
                                        dataSchemaRowType, projectedRowType, filters);
                            }
                        },
                        new VideoFileFormat(1024) {
                            @Override
                            public FormatReaderFactory createReaderFactory(
                                    RowType dataSchemaRowType,
                                    RowType projectedRowType,
                                    @Nullable List<Predicate> filters) {
                                subclassCalls.incrementAndGet();
                                assertThat(dataSchemaRowType).isSameAs(blobProjected);
                                return super.createReaderFactory(
                                        dataSchemaRowType, projectedRowType, filters);
                            }
                        });
        for (FileFormat subclass : blobSubclasses) {
            subclass.createReaderFactoryWithLazyDataSchema(blobSupplier, blobProjected, null);
        }
        assertThat(subclassCalls.get()).isEqualTo(7);
        assertThat(supplierCalls.get()).isEqualTo(7);

        // End-to-end regression: a ParquetFileFormat subclass using dataSchemaRowType to map a
        // logical column name ("amount") to its physical Parquet column name ("stored_2") must
        // keep returning the physical value (42) rather than NULL.
        RowType physicalType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(2, "stored_2", DataTypes.INT()));
        RowType logicalType =
                DataTypes.ROW(
                        DataTypes.FIELD(0, "id", DataTypes.INT()),
                        DataTypes.FIELD(2, "amount", DataTypes.INT()));
        FileIO fileIO = LocalFileIO.create();
        Path file = new Path(tempDir.toUri().toString(), UUID.randomUUID() + ".parquet");
        ParquetFileFormat writerFormat = new ParquetFileFormat(context);
        try (PositionOutputStream out = fileIO.newOutputStream(file, false)) {
            FormatWriter writer =
                    writerFormat.createWriterFactory(physicalType).create(out, "zstd");
            writer.addElement(GenericRow.of(1, 42));
            writer.close();
        }

        AtomicInteger mappingOverrideCalls = new AtomicInteger();
        ParquetFileFormat remappingSubclass =
                new ParquetFileFormat(context) {
                    @Override
                    public FormatReaderFactory createReaderFactory(
                            RowType dataSchemaRowType,
                            RowType projectedRowType,
                            @Nullable List<Predicate> filters) {
                        mappingOverrideCalls.incrementAndGet();
                        List<DataField> remapped = new ArrayList<>();
                        for (DataField field : projectedRowType.getFields()) {
                            int id = dataSchemaRowType.getField(field.name()).id();
                            remapped.add(
                                    "amount".equals(field.name())
                                            ? field.newName("stored_" + id)
                                            : field);
                        }
                        return super.createReaderFactory(
                                dataSchemaRowType, new RowType(remapped), filters);
                    }
                };
        FormatReaderFactory readerFactory =
                remappingSubclass.createReaderFactoryWithLazyDataSchema(
                        () -> logicalType, logicalType, null);
        assertThat(mappingOverrideCalls.get()).isEqualTo(1);
        List<int[]> rows = new ArrayList<>();
        try (RecordReader<InternalRow> reader =
                readerFactory.createReader(
                        new FormatReaderContext(
                                fileIO, file, fileIO.getFileSize(file), null, null))) {
            reader.forEachRemaining(
                    row ->
                            rows.add(
                                    new int[] {
                                        row.getInt(0), row.isNullAt(1) ? -1 : row.getInt(1)
                                    }));
        }
        assertThat(rows).hasSize(1);
        assertThat(rows.get(0)).containsExactly(1, 42);
    }
}
