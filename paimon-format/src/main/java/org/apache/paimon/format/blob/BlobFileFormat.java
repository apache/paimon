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

import org.apache.paimon.catalog.Identifier;
import org.apache.paimon.data.BlobConsumer;
import org.apache.paimon.data.BlobFetchMetricReporter;
import org.apache.paimon.format.EmptyStatsExtractor;
import org.apache.paimon.format.FileFormat;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.SimpleStatsExtractor;
import org.apache.paimon.fs.FileIO;
import org.apache.paimon.fs.LazySeekableInputStream;
import org.apache.paimon.fs.Path;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.fs.SeekableInputStream;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.statistics.SimpleColStatsCollector;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.RowType;
import org.apache.paimon.utils.IOUtils;
import org.apache.paimon.utils.Preconditions;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.List;
import java.util.Optional;
import java.util.function.Supplier;

import static org.apache.paimon.utils.Preconditions.checkArgument;

/** {@link FileFormat} for blob file. */
public class BlobFileFormat extends FileFormat {

    private final boolean blobAsDescriptor;
    private final int copyBufferSize;
    private boolean writeNullOnMissingFile;
    private boolean writeNullOnFetchFailure;
    private BlobFetchMetricReporter blobFetchMetricReporter = BlobFetchMetricReporter.NOOP;

    @Nullable public BlobConsumer writeConsumer;

    public BlobFileFormat(boolean blobAsDescriptor, int copyBufferSize) {
        super(BlobFileFormatFactory.IDENTIFIER);
        this.blobAsDescriptor = blobAsDescriptor;
        this.copyBufferSize = copyBufferSize;
    }

    public static boolean isBlobFile(String fileName) {
        return fileName.endsWith("." + BlobFileFormatFactory.IDENTIFIER)
                || fileName.endsWith("." + VideoFileFormatFactory.IDENTIFIER);
    }

    public static FormatReaderFactory withAccessLog(
            FormatReaderFactory factory, Identifier sourceTable, long firstRowId) {
        if (!(factory instanceof BlobFormatReaderFactory)) {
            return factory;
        }
        BlobFormatReaderFactory blobFactory = (BlobFormatReaderFactory) factory;
        return context -> {
            BlobFormatReader reader = blobFactory.createReader(context);
            reader.setAccessLog(sourceTable, blobFactory.blobField.id(), firstRowId);
            return reader;
        };
    }

    public void setWriteNullOnMissingFile(boolean writeNullOnMissingFile) {
        this.writeNullOnMissingFile = writeNullOnMissingFile;
    }

    public void setWriteNullOnFetchFailure(boolean writeNullOnFetchFailure) {
        this.writeNullOnFetchFailure = writeNullOnFetchFailure;
    }

    public void setWriteConsumer(@Nullable BlobConsumer writeConsumer) {
        this.writeConsumer = writeConsumer;
    }

    public void setBlobFetchMetricReporter(BlobFetchMetricReporter blobFetchMetricReporter) {
        this.blobFetchMetricReporter = blobFetchMetricReporter;
    }

    @Override
    public FormatReaderFactory createReaderFactory(
            RowType dataSchemaRowType,
            RowType projectedRowType,
            @Nullable List<Predicate> filters) {
        return new BlobFormatReaderFactory(blobAsDescriptor, projectedRowType);
    }

    @Override
    public FormatReaderFactory createReaderFactoryWithLazyDataSchema(
            Supplier<RowType> dataSchemaRowType,
            RowType projectedRowType,
            @Nullable List<Predicate> filters) {
        if (getClass() != BlobFileFormat.class) {
            return super.createReaderFactoryWithLazyDataSchema(
                    dataSchemaRowType, projectedRowType, filters);
        }
        return new BlobFormatReaderFactory(blobAsDescriptor, projectedRowType);
    }

    @Override
    public FormatWriterFactory createWriterFactory(RowType type) {
        return new BlobFormatWriterFactory(type);
    }

    @Override
    public void validateDataFields(RowType rowType) {
        checkArgument(rowType.getFieldCount() == 1, "BlobFileFormat only support one field.");
        checkArgument(
                BlobElementSerializerFactory.supports(rowType.getTypeAt(0)),
                "BlobFileFormat only supports BLOB, ARRAY<BLOB>, or supported MAP<X, BLOB> types.");
    }

    @Override
    public Optional<SimpleStatsExtractor> createStatsExtractor(
            RowType type, SimpleColStatsCollector.Factory[] statsCollectors) {
        // return a empty stats extractor to avoid stats calculation
        return Optional.of(new EmptyStatsExtractor());
    }

    private class BlobFormatWriterFactory implements FormatWriterFactory {

        private final RowType type;

        private BlobFormatWriterFactory(RowType type) {
            checkArgument(type.getFieldCount() == 1, "BlobFormatWriter only support one field.");
            this.type = type;
        }

        @Override
        public FormatWriter create(PositionOutputStream out, String compression) {
            return new BlobFormatWriter(
                    out,
                    writeConsumer,
                    type,
                    writeNullOnMissingFile,
                    writeNullOnFetchFailure,
                    blobFetchMetricReporter,
                    copyBufferSize);
        }
    }

    private static class BlobFormatReaderFactory implements FormatReaderFactory {

        private final boolean blobAsDescriptor;
        private final int fieldCount;
        private final int blobIndex;
        private final DataField blobField;

        public BlobFormatReaderFactory(boolean blobAsDescriptor, RowType projectedRowType) {
            this.blobAsDescriptor = blobAsDescriptor;
            this.fieldCount = projectedRowType.getFieldCount();
            this.blobIndex = findBlobFieldIndex(projectedRowType);
            Preconditions.checkState(
                    this.blobIndex >= 0,
                    "Read type of a blob format does not contain any blob field.");
            this.blobField = projectedRowType.getFields().get(this.blobIndex);
        }

        @Override
        public BlobFormatReader createReader(Context context) throws IOException {
            FileIO fileIO = context.fileIO();
            Path filePath = context.filePath();
            FileReadCache cache = context.metadataCache();
            SeekableInputStream in =
                    cache == null
                            ? fileIO.newInputStream(filePath)
                            : new LazySeekableInputStream(() -> fileIO.newInputStream(filePath));
            BlobFileMeta fileMeta;
            try {
                BlobFileMeta.Index index =
                        cache == null
                                ? BlobFileMeta.readIndex(in, context.fileSize())
                                : cache.getOrLoad(
                                        new FileReadCache.Key<>(
                                                filePath,
                                                context.fileSize(),
                                                BlobFileMeta.Index.class),
                                        () -> BlobFileMeta.readIndex(in, context.fileSize()),
                                        BlobFileMeta.Index::retainedSizeInBytes);
                fileMeta = new BlobFileMeta(index, context.selection());
            } catch (Exception e) {
                IOUtils.closeQuietly(in);
                throw e;
            }

            return new BlobFormatReader(
                    fileIO,
                    filePath,
                    fileMeta,
                    in,
                    fieldCount,
                    blobIndex,
                    blobField.type(),
                    blobAsDescriptor);
        }

        private static int findBlobFieldIndex(RowType rowType) {
            for (int i = 0; i < rowType.getFieldCount(); i++) {
                if (BlobElementSerializerFactory.supports(rowType.getTypeAt(i))) {
                    return i;
                }
            }
            return -1;
        }
    }
}
