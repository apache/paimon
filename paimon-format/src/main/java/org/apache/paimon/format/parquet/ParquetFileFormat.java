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

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FileFormatFactory.FormatContext;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.SimpleStatsExtractor;
import org.apache.paimon.format.SupportsFieldMetadata;
import org.apache.paimon.format.parquet.writer.RowDataParquetBuilder;
import org.apache.paimon.format.shredding.ShreddingWritePlanFactory;
import org.apache.paimon.format.shredding.ShreddingWritePlanType;
import org.apache.paimon.format.shredding.ShreddingWritePlanWriterFactories;
import org.apache.paimon.format.shredding.ShreddingWritePlanWriterFactory;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.types.RowType;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.ParquetOutputFormat;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.Collections;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.function.Supplier;

import static org.apache.paimon.format.parquet.ParquetFileFormatFactory.IDENTIFIER;

/** Parquet {@link FileFormat}. */
public class ParquetFileFormat extends FileFormat implements SupportsFieldMetadata {

    private static final Set<ShreddingWritePlanType> SUPPORTED_SHREDDING_WRITE_PLANS =
            Collections.unmodifiableSet(
                    EnumSet.of(
                            ShreddingWritePlanType.VARIANT,
                            ShreddingWritePlanType.MAP_SHARED_SHREDDING));

    /**
     * IcebergOptions#METADATA_ICEBERG_STORAGE, which paimon-format cannot depend on. Values other
     * than the storage types are rejected by schema validation, so anything but "disabled" means
     * that Iceberg metadata is published.
     */
    private static final String ICEBERG_STORAGE = "metadata.iceberg.storage";

    private static final String ICEBERG_STORAGE_DISABLED = "disabled";

    private final FormatContext formatContext;
    private final Options options;
    private final int readBatchSize;
    private final boolean timestampMillisAsMicros;

    public ParquetFileFormat(FormatContext formatContext) {
        super(IDENTIFIER);

        this.formatContext = formatContext;
        this.options = getParquetConfiguration(formatContext);
        this.readBatchSize = formatContext.readBatchSize();
        this.timestampMillisAsMicros =
                !ICEBERG_STORAGE_DISABLED.equalsIgnoreCase(
                        formatContext
                                .options()
                                .getString(ICEBERG_STORAGE, ICEBERG_STORAGE_DISABLED));
    }

    @VisibleForTesting
    Options getOptions() {
        return options;
    }

    @Override
    public FormatReaderFactory createReaderFactory(
            RowType dataSchemaRowType,
            RowType projectedRowType,
            @Nullable List<Predicate> filters) {
        return new ParquetReaderFactory(options, projectedRowType, readBatchSize, filters);
    }

    @Override
    public FormatReaderFactory createReaderFactoryWithLazyDataSchema(
            Supplier<RowType> dataSchemaRowType,
            RowType projectedRowType,
            @Nullable List<Predicate> filters) {
        if (getClass() != ParquetFileFormat.class) {
            return super.createReaderFactoryWithLazyDataSchema(
                    dataSchemaRowType, projectedRowType, filters);
        }
        return new ParquetReaderFactory(options, projectedRowType, readBatchSize, filters);
    }

    @Override
    public Map<String, Map<String, String>> readFieldMetadata(FormatReaderFactory.Context context)
            throws IOException {
        ParquetReadOptions readOptions =
                ParquetUtil.getParquetReadOptionsBuilder(options)
                        .withRange(0, context.fileSize())
                        .build();
        ParquetFileReader reader =
                new ParquetFileReader(
                        ParquetInputFile.fromPath(
                                context.fileIO(), context.filePath(), context.fileSize()),
                        readOptions,
                        context.selection());
        try {
            return ParquetReaderFactory.readFieldMetadata(reader);
        } finally {
            reader.close();
        }
    }

    @Override
    public FormatWriterFactory createWriterFactory(RowType type) {
        FormatWriterFactory rawFactory =
                new ParquetWriterFactory(
                        new RowDataParquetBuilder(type, options, timestampMillisAsMicros));
        ShreddingWritePlanFactory writePlanFactory =
                ShreddingWritePlanWriterFactories.createWritePlanFactory(
                        type, formatContext.options(), SUPPORTED_SHREDDING_WRITE_PLANS, IDENTIFIER);
        return writePlanFactory == null
                ? rawFactory
                : new ShreddingWritePlanWriterFactory(rawFactory, writePlanFactory);
    }

    @Override
    public void validateDataFields(RowType rowType) {
        ParquetSchemaConverter.convertToParquetMessageType(rowType, timestampMillisAsMicros);
    }

    @Override
    public Optional<SimpleStatsExtractor> createStatsExtractor(
            RowType type, SimpleColStatsCollector.Factory[] statsCollectors) {
        return Optional.of(new ParquetSimpleStatsExtractor(options, type, statsCollectors));
    }

    private Options getParquetConfiguration(FormatContext context) {
        Options parquetOptions = getIdentifierPrefixOptions(context.options());

        if (!parquetOptions.containsKey("parquet.compression.codec.zstd.level")) {
            parquetOptions.set(
                    "parquet.compression.codec.zstd.level", String.valueOf(context.zstdLevel()));
        }

        MemorySize blockSize = context.blockSize();
        if (blockSize != null) {
            parquetOptions.set(
                    ParquetOutputFormat.BLOCK_SIZE, String.valueOf(blockSize.getBytes()));
        }

        // case-sensitive is not a parquet.* key, so it is dropped by getIdentifierPrefixOptions;
        // carry the resolved value onto the reader options bus for ParquetReaderFactory to read.
        parquetOptions.set(CatalogOptions.CASE_SENSITIVE, context.caseSensitive());

        return parquetOptions;
    }
}
