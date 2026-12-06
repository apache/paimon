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

import org.apache.paimon.annotation.VisibleForTesting;
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.shredding.ShreddingWritePlan;
import org.apache.paimon.format.FormatMetadataUtils;
import org.apache.paimon.format.FormatWriter;
import org.apache.paimon.format.FormatWriterFactory;
import org.apache.paimon.format.SupportsWriterMetadata;
import org.apache.paimon.format.orc.writer.OrcBulkWriter;
import org.apache.paimon.format.orc.writer.RowDataVectorizer;
import org.apache.paimon.format.orc.writer.Vectorizer;
import org.apache.paimon.format.shredding.SupportsShreddingWritePlan;
import org.apache.paimon.fs.PositionOutputStream;
import org.apache.paimon.options.MemorySize;
import org.apache.paimon.types.RowType;

import org.apache.hadoop.conf.Configuration;
import org.apache.hadoop.fs.FSDataOutputStream;
import org.apache.hadoop.fs.Path;
import org.apache.orc.CompressionKind;
import org.apache.orc.OrcConf;
import org.apache.orc.OrcFile;
import org.apache.orc.impl.PhysicalFsWriter;
import org.apache.orc.impl.WriterImpl;
import org.apache.orc.impl.writer.WriterEncryptionVariant;

import java.io.IOException;
import java.util.HashMap;
import java.util.Locale;
import java.util.Map;
import java.util.Properties;
import java.util.UUID;

import static org.apache.paimon.utils.Preconditions.checkNotNull;

/**
 * A factory that creates an ORC {@link FormatWriter}. The factory takes a user supplied {@link
 * Vectorizer} implementation to convert the element into an {@link
 * org.apache.hadoop.hive.ql.exec.vector.VectorizedRowBatch}.
 */
public class OrcWriterFactory implements FormatWriterFactory, SupportsShreddingWritePlan {

    private static final String COMPRESS_ATTRIBUTE = OrcConf.COMPRESS.getAttribute();

    private final Vectorizer<InternalRow> vectorizer;
    private final Properties writerProperties;
    private final Map<String, String> confMap;
    private final boolean legacyTimestampLtzType;
    private final int writeBatchSize;
    private final MemorySize writeBatchMemory;

    /**
     * Creates a new OrcBulkWriterFactory using the provided Vectorizer implementation.
     *
     * @param vectorizer The vectorizer implementation to convert input record to a
     *     VectorizerRowBatch.
     */
    @VisibleForTesting
    OrcWriterFactory(Vectorizer<InternalRow> vectorizer) {
        this(vectorizer, new Properties(), new Configuration(false), 1024, MemorySize.ZERO, false);
    }

    public OrcWriterFactory(
            Vectorizer<InternalRow> vectorizer,
            Properties writerProperties,
            Configuration configuration,
            int writeBatchSize,
            MemorySize writeBatchMemory,
            boolean legacyTimestampLtzType) {
        this.vectorizer = checkNotNull(vectorizer);
        this.writerProperties = upperCaseCompression(checkNotNull(writerProperties));
        this.confMap = new HashMap<>();
        this.legacyTimestampLtzType = legacyTimestampLtzType;

        // Todo: Replace the Map based approach with a better approach
        for (Map.Entry<String, String> entry : configuration) {
            confMap.put(entry.getKey(), entry.getValue());
        }
        String compress = confMap.get(COMPRESS_ATTRIBUTE);
        if (compress != null) {
            confMap.put(COMPRESS_ATTRIBUTE, compress.toUpperCase(Locale.ROOT));
        }
        this.writeBatchSize = writeBatchSize;
        this.writeBatchMemory = writeBatchMemory;
    }

    /**
     * ORC resolves the compression kind through a locale sensitive {@code toUpperCase}, which turns
     * the 'i' of zlib into 'İ' under a Turkish or Azeri default locale and then matches no {@link
     * CompressionKind}. Upper case the option once here instead.
     */
    private static Properties upperCaseCompression(Properties properties) {
        String compress = properties.getProperty(COMPRESS_ATTRIBUTE);
        if (compress == null) {
            return properties;
        }
        Properties normalized = new Properties();
        for (String name : properties.stringPropertyNames()) {
            normalized.setProperty(name, properties.getProperty(name));
        }
        normalized.setProperty(COMPRESS_ATTRIBUTE, compress.toUpperCase(Locale.ROOT));
        return normalized;
    }

    @Override
    public FormatWriter create(PositionOutputStream out, String compression) throws IOException {
        OrcFile.WriterOptions opts = getWriterOptions();
        if (!writerProperties.containsKey(COMPRESS_ATTRIBUTE)) {
            opts.compress(CompressionKind.valueOf(compression.toUpperCase(Locale.ROOT)));
        }

        opts.physicalWriter(
                new PhysicalFsWriter(
                        new FSDataOutputStream(out, null) {
                            @Override
                            public void close() throws IOException {
                                // do nothing
                            }
                        },
                        opts,
                        new WriterEncryptionVariant[0]));

        // The path of the Writer is not used to indicate the destination file
        // in this case since we have used a dedicated physical writer to write
        // to the give output stream directly. However, the path would be used as
        // the key of writer in the ORC memory manager, thus we need to make it unique.
        Path unusedPath = new Path(UUID.randomUUID().toString());
        return new OrcBulkWriter(
                vectorizer,
                new WriterImpl(null, unusedPath, opts),
                out,
                writeBatchSize,
                writeBatchMemory);
    }

    @Override
    public FormatWriter createWithShreddingWritePlan(
            PositionOutputStream out, String compression, ShreddingWritePlan writePlan)
            throws IOException {
        RowType refinedType = (RowType) OrcFileFormat.refineDataType(writePlan.physicalRowType());
        Vectorizer<InternalRow> physicalVectorizer =
                new RowDataVectorizer(
                        OrcTypeUtil.convertToOrcSchema(refinedType),
                        refinedType.getFields(),
                        legacyTimestampLtzType);
        return new OrcWriterFactory(
                        physicalVectorizer,
                        writerProperties,
                        configuration(),
                        writeBatchSize,
                        writeBatchMemory,
                        legacyTimestampLtzType)
                .create(out, compression);
    }

    @Override
    public void commitShreddingMetadata(
            FormatWriter writer, ShreddingWritePlan writePlan, String compression) {
        Map<String, Map<String, String>> fieldMetadata = writePlan.fieldMetadata(compression);
        if (fieldMetadata.isEmpty()) {
            return;
        }

        Map<String, byte[]> metadata = new HashMap<>();
        metadata.put(
                FormatMetadataUtils.ARROW_SCHEMA_METADATA_KEY,
                FormatMetadataUtils.buildArrowSchemaMetadata(
                        writePlan.physicalRowType(),
                        fieldMetadata,
                        OrcTypeUtil.PAIMON_ORC_FIELD_ID_KEY));
        ((SupportsWriterMetadata) writer).addMetadata(metadata);
    }

    @VisibleForTesting
    protected OrcFile.WriterOptions getWriterOptions() {
        // create() writes per-file state into the returned options, so it cannot be cached.
        OrcFile.WriterOptions writerOptions =
                OrcFile.writerOptions(writerProperties, configuration());
        writerOptions.setSchema(this.vectorizer.getSchema());
        // TIMESTAMP without time zone is a proleptic wall clock (see OrcTimestampUtil). Writing
        // the stripe in UTC keeps that value stable across JVM default zones. TIMESTAMP_LTZ is an
        // ORC instant and already uses UTC, so this does not change its encoding. The footer must
        // name the proleptic calendar as well: the millis are already proleptic, and a hybrid
        // footer makes a stock ORC reader convert them again.
        writerOptions.useUTCTimestamp(true);
        writerOptions.setProlepticGregorian(true);
        return writerOptions;
    }

    private Configuration configuration() {
        Configuration conf = new ThreadLocalClassLoaderConfiguration();
        for (Map.Entry<String, String> entry : confMap.entrySet()) {
            conf.set(entry.getKey(), entry.getValue());
        }
        return conf;
    }
}
