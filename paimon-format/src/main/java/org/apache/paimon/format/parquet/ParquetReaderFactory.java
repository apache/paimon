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
import org.apache.paimon.data.InternalRow;
import org.apache.paimon.data.columnar.VectorizedColumnBatch;
import org.apache.paimon.data.columnar.writable.WritableColumnVector;
import org.apache.paimon.data.shredding.MapSelectedKeysMetadataUtils;
import org.apache.paimon.data.shredding.MapSharedShreddingReadPlanFactory;
import org.apache.paimon.data.shredding.ShreddingReadPlan;
import org.apache.paimon.format.FormatMetadataUtils;
import org.apache.paimon.format.FormatReaderFactory;
import org.apache.paimon.format.parquet.ParquetListLayoutResolver.LayoutContext;
import org.apache.paimon.format.parquet.reader.VectorizedParquetRecordReader;
import org.apache.paimon.format.parquet.type.ParquetField;
import org.apache.paimon.format.shredding.ShreddingFormatReader;
import org.apache.paimon.format.shredding.ShreddingReadPlanFactories;
import org.apache.paimon.format.shredding.ShreddingReadPlanFactory;
import org.apache.paimon.fs.LazySeekableInputStream;
import org.apache.paimon.io.cache.FileReadCache;
import org.apache.paimon.options.CatalogOptions;
import org.apache.paimon.options.Options;
import org.apache.paimon.predicate.CompoundPredicate;
import org.apache.paimon.predicate.LeafPredicate;
import org.apache.paimon.predicate.NestedFieldTransform;
import org.apache.paimon.predicate.Predicate;
import org.apache.paimon.predicate.PredicateBuilder;
import org.apache.paimon.predicate.PredicateVisitor;
import org.apache.paimon.reader.FileRecordReader;
import org.apache.paimon.reader.ReadBatchSizer;
import org.apache.paimon.types.ArrayType;
import org.apache.paimon.types.DataField;
import org.apache.paimon.types.DataType;
import org.apache.paimon.types.MapType;
import org.apache.paimon.types.MultisetType;
import org.apache.paimon.types.RowType;
import org.apache.paimon.types.VectorType;
import org.apache.paimon.utils.Pair;
import org.apache.paimon.utils.Preconditions;
import org.apache.paimon.utils.Range;

import org.apache.parquet.ParquetReadOptions;
import org.apache.parquet.column.statistics.BinaryStatistics;
import org.apache.parquet.column.statistics.Statistics;
import org.apache.parquet.filter2.compat.FilterCompat;
import org.apache.parquet.filter2.predicate.ParquetFilters;
import org.apache.parquet.hadoop.ParquetFileReader;
import org.apache.parquet.hadoop.metadata.BlockMetaData;
import org.apache.parquet.hadoop.metadata.ColumnChunkMetaData;
import org.apache.parquet.hadoop.metadata.FileMetaData.EncryptionType;
import org.apache.parquet.hadoop.metadata.ParquetMetadata;
import org.apache.parquet.io.ColumnIOFactory;
import org.apache.parquet.io.MessageColumnIO;
import org.apache.parquet.schema.ConversionPatterns;
import org.apache.parquet.schema.GroupType;
import org.apache.parquet.schema.LogicalTypeAnnotation;
import org.apache.parquet.schema.MessageType;
import org.apache.parquet.schema.PrimitiveType;
import org.apache.parquet.schema.Type;
import org.apache.parquet.schema.Types;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import javax.annotation.Nullable;

import java.io.IOException;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Set;
import java.util.TreeSet;
import java.util.concurrent.ConcurrentHashMap;
import java.util.function.IntFunction;

import static org.apache.paimon.data.columnar.ColumnVectorUtils.createParquetWritableColumnVector;
import static org.apache.paimon.format.parquet.ParquetListLayoutResolver.isLegacyNestedList;
import static org.apache.paimon.format.parquet.ParquetListLayoutResolver.isList;
import static org.apache.paimon.format.parquet.ParquetListLayoutResolver.isThreeLevelList;
import static org.apache.paimon.format.parquet.ParquetListLayoutResolver.resolveElementType;
import static org.apache.paimon.format.parquet.ParquetSchemaConverter.PAIMON_SCHEMA;
import static org.apache.paimon.format.parquet.ParquetSchemaConverter.parquetMapKeyValueType;
import static org.apache.paimon.format.parquet.reader.ParquetReaderUtil.buildFieldsList;

/**
 * Parquet {@link FormatReaderFactory} that reads data from the file to {@link
 * VectorizedColumnBatch} in vectorized mode.
 */
public class ParquetReaderFactory implements FormatReaderFactory {

    private static final Logger LOG = LoggerFactory.getLogger(ParquetReaderFactory.class);
    private final Options conf;
    private final RowType readType;
    private final DataField[] readFields;
    private final int batchSize;
    private final boolean caseSensitive;
    private final boolean mayNeedMapShredding;
    private final boolean hasVariantFields;
    private final ShreddingReadPlan identityReadPlan;
    private final List<ShreddingReadPlanFactory> shreddingReadPlanFactories;
    @Nullable private final List<Predicate> predicates;

    /**
     * Cache: fileSchema -> requestedSchema.
     *
     * <p>Within one factory instance the readType is fixed, so the result of {@code
     * clipParquetSchema(fileSchema)} is deterministic for a given {@code fileSchema}. Most
     * Paimon-written files sharing the same schema version will have identical file schemas, so the
     * cache will almost always have at most one entry. Keying by the actual {@code fileSchema}
     * (rather than assuming all files have the same schema) keeps correctness for edge cases such
     * as externally-migrated Parquet files whose on-disk schema may vary.
     */
    private final Map<MessageType, RequestedSchema> requestedSchemaCache =
            new ConcurrentHashMap<>();

    public ParquetReaderFactory(
            Options conf, RowType readType, int batchSize, @Nullable List<Predicate> predicates) {
        this.conf = conf;
        this.readType = readType;
        this.readFields = readFields(readType);
        this.batchSize = batchSize;
        this.caseSensitive = conf.getOptional(CatalogOptions.CASE_SENSITIVE).orElse(true);
        this.mayNeedMapShredding = mayNeedMapShredding(readType);
        this.hasVariantFields = VariantShreddingReadPlanFactory.containsVariantFields(readType);
        this.identityReadPlan = ShreddingReadPlanFactories.identity(readType);
        this.shreddingReadPlanFactories =
                createShreddingReadPlanFactories(
                        readType, caseSensitive, mayNeedMapShredding, hasVariantFields);
        this.predicates = predicates == null ? null : new ArrayList<>();
        if (predicates != null) {
            Set<String> projectedFields =
                    caseSensitive ? new HashSet<>() : new TreeSet<>(String.CASE_INSENSITIVE_ORDER);
            projectedFields.addAll(readType.getFieldNames());
            for (Predicate predicate : predicates) {
                // Parquet treats unprojected filter columns as null. Keep only conjuncts
                // covered by the projection; an OR with an unprojected field must be dropped.
                for (Predicate conjunct : PredicateBuilder.splitAnd(predicate)) {
                    if (projectedFields.containsAll(PredicateVisitor.collectFieldNames(conjunct))
                            && nestedPathsProjected(conjunct)) {
                        this.predicates.add(conjunct);
                    }
                }
            }
        }
    }

    /**
     * Parquet also reads an unrequested nested column as all-null, so a nested field filter is only
     * safe when its whole path survives the (possibly pruned) read type.
     */
    private boolean nestedPathsProjected(Predicate predicate) {
        if (predicate instanceof CompoundPredicate) {
            for (Predicate child : ((CompoundPredicate) predicate).children()) {
                if (!nestedPathsProjected(child)) {
                    return false;
                }
            }
            return true;
        }
        if (!(predicate instanceof LeafPredicate)
                || !(((LeafPredicate) predicate).transform() instanceof NestedFieldTransform)) {
            return true;
        }
        NestedFieldTransform nested =
                (NestedFieldTransform) ((LeafPredicate) predicate).transform();
        DataType current = findProjectedField(readType, nested.fieldRef().name());
        for (String component : nested.path()) {
            current =
                    current instanceof RowType
                            ? findProjectedField((RowType) current, component)
                            : null;
        }
        return current != null;
    }

    @Nullable
    private DataType findProjectedField(RowType rowType, String name) {
        for (DataField field : rowType.getFields()) {
            if (caseSensitive ? field.name().equals(name) : field.name().equalsIgnoreCase(name)) {
                return field.type();
            }
        }
        return null;
    }

    @VisibleForTesting
    Map<MessageType, RequestedSchema> requestedSchemaCache() {
        return requestedSchemaCache;
    }

    @VisibleForTesting
    boolean mayNeedMapShredding() {
        return mayNeedMapShredding;
    }

    @VisibleForTesting
    boolean hasVariantFields() {
        return hasVariantFields;
    }

    @Nullable
    @Override
    public List<Range> candidateRowRanges(FormatReaderFactory.Context context) throws IOException {
        if (predicates == null || predicates.isEmpty()) {
            return null;
        }

        ParquetInputFile inputFile =
                ParquetInputFile.fromPath(context.fileIO(), context.filePath(), context.fileSize());
        ParquetReadOptions.Builder readOptionsBuilder =
                ParquetUtil.getParquetReadOptionsBuilder(conf).withRange(0, context.fileSize());
        ParquetInputStream inputStream = openStream(context, inputFile);
        ParquetFileReader reader = null;
        try {
            ParquetMetadata footer =
                    readFooter(context, inputFile, readOptionsBuilder.build(), inputStream);
            MessageType fileSchema = footer.getFileMetaData().getSchema();
            FilterCompat.Filter filter =
                    ParquetFilters.convert(predicates, fileSchema, caseSensitive);
            if (!FilterCompat.isFilteringRequired(filter)) {
                return null;
            }
            ParquetReadOptions readOptions = readOptionsBuilder.withRecordFilter(filter).build();
            reader = new ParquetFileReader(inputFile, footer, readOptions, inputStream, null);
            RequestedSchema requestedSchema = getOrCreateRequestedSchema(fileSchema);
            requestedSchema.warnAboutMissingFields(fileSchema, context.fallbackFields());
            // only the filtered columns, the column index store reads the indexes of all of them
            reader.setRequestedSchema(requestedSchema.messageType);
            return reader.candidateRowRanges();
        } finally {
            // the reader owns the stream once it is created
            if (reader != null) {
                reader.close();
            } else {
                inputStream.close();
            }
        }
    }

    private static ParquetInputStream openStream(Context context, ParquetInputFile file)
            throws IOException {
        return context.metadataCache() == null
                ? file.newStream()
                : new ParquetInputStream(
                        new LazySeekableInputStream(
                                () -> context.fileIO().newInputStream(context.filePath())));
    }

    private static ParquetMetadata readFooter(
            FormatReaderFactory.Context context,
            ParquetInputFile inputFile,
            ParquetReadOptions options,
            ParquetInputStream inputStream)
            throws IOException {
        FileReadCache cache = context.metadataCache();
        if (cache == null || options.getDecryptionProperties() != null) {
            return ParquetFileReader.readFooter(inputFile, options, inputStream);
        }
        // Footer statistics depend on string ordering. The projection, row selection and
        // per-column page indexes belong to each reader and never enter the shared footer.
        int policy =
                (options.useSignedStringMinMax() ? 1 : 0)
                        | (options.useColumnIndexFilter() ? 2 : 0);
        return cache.getOrLoad(
                new FileReadCache.Key<>(
                        context.filePath(),
                        context.fileSize(),
                        ParquetMetadata.class,
                        0,
                        context.fileSize(),
                        policy),
                () -> ParquetFileReader.readFooter(inputFile, options, inputStream),
                ParquetReaderFactory::footerSize);
    }

    private static long footerSize(ParquetMetadata footer) {
        // A plaintext footer can contain encrypted column metadata. Skip caching it so weighing
        // the footer never needs keys for columns outside the projection.
        if (footer.getFileMetaData().getEncryptionType() != EncryptionType.UNENCRYPTED) {
            return -1;
        }

        // Estimate the decoded schema, row groups, column chunks and user metadata.
        long size = 256L + 256L * footer.getFileMetaData().getSchema().getColumns().size();
        for (BlockMetaData block : footer.getBlocks()) {
            size += 128L + 512L * block.getColumns().size();
            for (ColumnChunkMetaData column : block.getColumns()) {
                Statistics<?> stats = column.getStatistics();
                if (stats instanceof BinaryStatistics && stats.hasNonNullValue()) {
                    BinaryStatistics binary = (BinaryStatistics) stats;
                    size +=
                            (long) binary.genericGetMin().length()
                                    + binary.genericGetMax().length();
                }
            }
        }
        for (Map.Entry<String, String> entry :
                footer.getFileMetaData().getKeyValueMetaData().entrySet()) {
            size += 96L + 2L * entry.getKey().length();
            if (entry.getValue() != null) {
                size += 2L * entry.getValue().length();
            }
        }
        // Charge a minimum of 8 KiB per footer, as in the Rust reader.
        return Math.max(8L << 10, size);
    }

    @Override
    public FileRecordReader<InternalRow> createReader(FormatReaderFactory.Context context)
            throws IOException {
        ParquetInputFile inputFile =
                ParquetInputFile.fromPath(context.fileIO(), context.filePath(), context.fileSize());
        ParquetReadOptions.Builder readOptionsBuilder =
                ParquetUtil.getParquetReadOptionsBuilder(conf).withRange(0, context.fileSize());
        ParquetInputStream inputStream = openStream(context, inputFile);
        MessageType fileSchema;
        ParquetFileReader reader;
        try {
            ParquetMetadata footer =
                    readFooter(context, inputFile, readOptionsBuilder.build(), inputStream);
            fileSchema = footer.getFileMetaData().getSchema();
            FilterCompat.Filter filter =
                    ParquetFilters.convert(predicates, fileSchema, caseSensitive);
            ParquetReadOptions readOptions = readOptionsBuilder.withRecordFilter(filter).build();
            reader =
                    new ParquetFileReader(
                            inputFile, footer, readOptions, inputStream, context.selection());
        } catch (Throwable t) {
            try {
                inputStream.close();
            } catch (Throwable closeFailure) {
                t.addSuppressed(closeFailure);
            }
            throw t;
        }

        // The reader owns the open stream from here, so close it if the setup below fails.
        try {
            ShreddingReadPlan readPlan = createShreddingReadPlan(reader, fileSchema);
            DataField[] physicalReadFields =
                    readPlan.isIdentity() ? readFields : readFields(readPlan.physicalRowType());
            RequestedSchema requestedSchema =
                    readPlan.isIdentity()
                            ? getOrCreateRequestedSchema(fileSchema)
                            : createRequestedSchema(fileSchema, physicalReadFields);

            requestedSchema.warnAboutMissingFields(fileSchema, context.fallbackFields());

            if (LOG.isDebugEnabled()) {
                LOG.debug(
                        "Create reader of the parquet file {}, the fileSchema is {}, the requestedSchema is {}.",
                        context.filePath(),
                        fileSchema,
                        requestedSchema.messageType);
            }

            int configuredBatchSize = computeBatchSize(reader, requestedSchema.messageType);
            Preconditions.checkArgument(
                    configuredBatchSize > 0,
                    "Parquet read batch size should be positive: %s",
                    configuredBatchSize);
            ReadBatchSizer readBatchSizer = context.readBatchSizer();
            int initialBatchSize =
                    readBatchSizer == null
                            ? configuredBatchSize
                            : readBatchSizer.batchSize().orElse(configuredBatchSize);
            reader.setRequestedSchema(requestedSchema.messageType);
            WritableColumnVector[] writableVectors =
                    createWritableVectors(initialBatchSize, physicalReadFields);
            IntFunction<WritableColumnVector[]> vectorFactory =
                    size -> createWritableVectors(size, physicalReadFields);

            VectorizedParquetRecordReader parquetReader =
                    new VectorizedParquetRecordReader(
                            context.filePath(),
                            reader,
                            fileSchema,
                            requestedSchema.fields,
                            writableVectors,
                            initialBatchSize,
                            configuredBatchSize,
                            context.fileIO(),
                            readBatchSizer,
                            vectorFactory);
            return readPlan.isIdentity()
                    ? parquetReader
                    : new ShreddingFormatReader(parquetReader, readPlan);
        } catch (Throwable t) {
            try {
                reader.close();
            } catch (Throwable closeFailure) {
                t.addSuppressed(closeFailure);
            }
            throw t;
        }
    }

    private RequestedSchema getOrCreateRequestedSchema(MessageType fileSchema) {
        // clipParquetSchema and buildFieldsList are pure functions of (readFields, fileSchema).
        // Cache the result keyed by fileSchema so that files sharing the same on-disk schema
        // within this factory instance avoid redundant computation. Keying by fileSchema (rather
        // than a simple "compute once" flag) correctly handles edge cases where different files
        // read by the same factory instance may have different on-disk schemas, e.g. externally
        // migrated Parquet files.
        return requestedSchemaCache.computeIfAbsent(fileSchema, this::createRequestedSchema);
    }

    private ShreddingReadPlan createShreddingReadPlan(
            ParquetFileReader reader, MessageType fileSchema) {
        if (!mayNeedMapShredding && !hasVariantFields) {
            return identityReadPlan;
        }
        Map<String, Map<String, String>> fieldMetadata =
                mayNeedMapShredding
                        ? readFieldMetadataForShredding(reader)
                        : Collections.emptyMap();
        return ShreddingReadPlanFactories.createReadPlan(
                readType, fieldMetadata, fileSchema, shreddingReadPlanFactories);
    }

    private static List<ShreddingReadPlanFactory> createShreddingReadPlanFactories(
            RowType readType,
            boolean caseSensitive,
            boolean mayNeedMapShredding,
            boolean hasVariantFields) {
        if (!mayNeedMapShredding && !hasVariantFields) {
            return Collections.emptyList();
        }
        List<ShreddingReadPlanFactory> factories = new ArrayList<>(2);
        if (mayNeedMapShredding) {
            factories.add(new MapSharedShreddingReadPlanFactory(readType));
        }
        if (hasVariantFields) {
            factories.add(new VariantShreddingReadPlanFactory(readType, caseSensitive, true));
        }
        return Collections.unmodifiableList(factories);
    }

    private static boolean mayNeedMapShredding(DataType dataType) {
        if (dataType instanceof MapType) {
            return true;
        }
        if (dataType instanceof RowType) {
            for (DataField field : ((RowType) dataType).getFields()) {
                if (MapSelectedKeysMetadataUtils.isMapSelectedKeysField(field)
                        || mayNeedMapShredding(field.type())) {
                    return true;
                }
            }
            return false;
        }
        if (dataType instanceof ArrayType) {
            return mayNeedMapShredding(((ArrayType) dataType).getElementType());
        }
        if (dataType instanceof VectorType) {
            return mayNeedMapShredding(((VectorType) dataType).getElementType());
        }
        if (dataType instanceof MultisetType) {
            return mayNeedMapShredding(((MultisetType) dataType).getElementType());
        }
        return false;
    }

    private RequestedSchema createRequestedSchema(MessageType fileSchema) {
        return createRequestedSchema(fileSchema, readFields);
    }

    private static DataField[] readFields(RowType readType) {
        return readType.getFields().toArray(new DataField[0]);
    }

    private RequestedSchema createRequestedSchema(MessageType fileSchema, DataField[] readFields) {
        LayoutContext listLayout = LayoutContext.fromFileSchema(fileSchema);
        List<String> missingFields = new ArrayList<>();
        MessageType rs = clipParquetSchema(fileSchema, readFields, missingFields);
        MessageColumnIO columnIO = new ColumnIOFactory().getColumnIO(rs);
        List<ParquetField> f = buildFieldsList(readFields, columnIO, rs, listLayout);
        return new RequestedSchema(rs, f, missingFields);
    }

    /** Clips `parquetSchema` according to `fieldNames`. */
    private MessageType clipParquetSchema(
            GroupType parquetSchema, DataField[] readFields, List<String> missingFields) {
        Type[] types = new Type[readFields.length];
        for (int i = 0; i < readFields.length; ++i) {
            String fieldName = readFields[i].name();
            Type matched = matchParquetField(parquetSchema, fieldName);
            if (matched != null) {
                types[i] = clipParquetType(readFields[i].type(), matched);
            } else {
                missingFields.add(fieldName);
                types[i] = ParquetSchemaConverter.convertToParquetType(readFields[i]);
            }
        }

        return Types.buildMessage().addFields(types).named(PAIMON_SCHEMA);
    }

    /**
     * Resolves a field of {@code group} by {@code fieldName}, returning {@code null} when no field
     * matches. In case-sensitive mode only an exact-name match is accepted. In case-insensitive
     * mode a name that matches more than one parquet field (differing only by case) is ambiguous
     * and fails, mirroring Spark's case-insensitive Parquet resolution.
     */
    @Nullable
    private Type matchParquetField(GroupType group, String fieldName) {
        if (caseSensitive) {
            return group.containsField(fieldName) ? group.getType(fieldName) : null;
        }
        Type matched = null;
        for (Type field : group.getFields()) {
            if (field.getName().equalsIgnoreCase(fieldName)) {
                if (matched != null) {
                    throw new RuntimeException(
                            String.format(
                                    "Found duplicate field(s) \"%s\": [%s, %s] in case-insensitive mode",
                                    fieldName, matched.getName(), field.getName()));
                }
                matched = field;
            }
        }
        return matched;
    }

    /** Clips `parquetType` by `readType`. */
    private Type clipParquetType(DataType readType, Type parquetType) {
        Type variantType = VariantShreddingReadPlanFactory.clipParquetType(readType, parquetType);
        if (variantType != null) {
            return variantType;
        }

        switch (readType.getTypeRoot()) {
            case ROW:
                RowType rowType = (RowType) readType;
                GroupType rowGroup = (GroupType) parquetType;
                List<Type> rowGroupFields = new ArrayList<>();
                boolean allFieldsMissing = true;
                for (DataField field : rowType.getFields()) {
                    String fieldName = field.name();
                    Type type = matchParquetField(rowGroup, fieldName);
                    if (type != null) {
                        allFieldsMissing = false;
                        rowGroupFields.add(clipParquetType(field.type(), type));
                    } else {
                        rowGroupFields.add(ParquetSchemaConverter.convertToParquetType(field));
                    }
                }
                if (allFieldsMissing && rowGroup.getFieldCount() > 0) {
                    rowGroupFields.add(findCheapestGroupField(rowGroup));
                }
                return rowGroup.withNewFields(rowGroupFields);
            case MAP:
                MapType mapType = (MapType) readType;
                GroupType mapGroup = (GroupType) parquetType;
                int mapSubFields = mapGroup.getFieldCount();
                Preconditions.checkArgument(
                        mapSubFields == 1,
                        "Parquet map group type should only have one middle level REPEATED field.");
                Pair<Type, Type> keyValueType = parquetMapKeyValueType(mapGroup);
                return ConversionPatterns.mapType(
                        mapGroup.getRepetition(),
                        mapGroup.getName(),
                        mapGroup.getType(0).getName(),
                        clipParquetType(mapType.getKeyType(), keyValueType.getLeft()),
                        clipParquetType(mapType.getValueType(), keyValueType.getRight()));
            case ARRAY:
            case VECTOR:
                DataType elementReadType =
                        readType instanceof ArrayType
                                ? ((ArrayType) readType).getElementType()
                                : ((VectorType) readType).getElementType();
                GroupType arrayGroup = (GroupType) parquetType;
                int listSubFields = arrayGroup.getFieldCount();
                Preconditions.checkArgument(
                        listSubFields == 1,
                        "Parquet list group type should only have one middle level REPEATED field.");
                if (isList(arrayGroup)) {
                    boolean threeLevel = isThreeLevelList(arrayGroup);
                    Type originalElement = resolveElementType(arrayGroup);
                    Type elementType = clipParquetType(elementReadType, originalElement);
                    if (threeLevel) {
                        Type clippedMiddle =
                                arrayGroup
                                        .getType(0)
                                        .asGroupType()
                                        .withNewFields(Collections.singletonList(elementType));
                        return arrayGroup.withNewFields(Collections.singletonList(clippedMiddle));
                    } else {
                        // Rules 1-4: the repeated field itself is the element. Keep it (clipped)
                        // in place so that reader construction unwraps by path against the file
                        // schema instead of guessing from this reshaped requested shape.
                        return arrayGroup.withNewFields(Collections.singletonList(elementType));
                    }
                } else if (isLegacyNestedList(arrayGroup)) {
                    // Rule 3: an unannotated repeated group is itself the element of the annotated
                    // outer list, and its single repeated child is the element of the nested inner
                    // list.
                    Type originalElement = arrayGroup.getType(0);
                    Type elementType = clipParquetType(elementReadType, originalElement);
                    return arrayGroup.withNewFields(Collections.singletonList(elementType));
                } else {
                    throw new IllegalArgumentException(
                            String.format(
                                    "Cannot read Parquet group '%s' as an ARRAY: it is neither "
                                            + "LIST-annotated nor a legacy nested list. Parquet type: %s, "
                                            + "read type: %s",
                                    arrayGroup.getName(), arrayGroup, readType));
                }
            default:
                return parquetType;
        }
    }

    private Type findCheapestGroupField(GroupType groupType) {
        return findCheapestField(groupType, 0).type.asGroupType().getType(0);
    }

    private CheapestField findCheapestField(Type type, int repetitionLevel) {
        if (type.isPrimitive()) {
            PrimitiveType.PrimitiveTypeName typeName =
                    type.asPrimitiveType().getPrimitiveTypeName();
            int cost;
            switch (typeName) {
                case BOOLEAN:
                    cost = 1;
                    break;
                case INT32:
                case FLOAT:
                    cost = 4;
                    break;
                case INT64:
                case DOUBLE:
                    cost = 8;
                    break;
                case INT96:
                    cost = 12;
                    break;
                default:
                    cost = 32;
            }
            return new CheapestField(type, repetitionLevel, cost);
        }

        GroupType groupType = type.asGroupType();
        LogicalTypeAnnotation annotation = groupType.getLogicalTypeAnnotation();
        if (annotation instanceof LogicalTypeAnnotation.MapLogicalTypeAnnotation
                || annotation instanceof LogicalTypeAnnotation.MapKeyValueTypeAnnotation) {
            Preconditions.checkArgument(
                    groupType.getFieldCount() == 1 && !groupType.getType(0).isPrimitive(),
                    "Invalid map type: %s",
                    groupType);
            GroupType keyValueType = groupType.getType(0).asGroupType();
            Preconditions.checkArgument(
                    keyValueType.getRepetition() == Type.Repetition.REPEATED
                            && keyValueType.getFieldCount() == 2,
                    "Invalid map type: %s",
                    groupType);
            CheapestField key = findCheapestField(keyValueType.getType(0), repetitionLevel + 1);
            CheapestField value = findCheapestField(keyValueType.getType(1), repetitionLevel + 1);
            GroupType clippedKeyValue =
                    keyValueType.withNewFields(Arrays.asList(key.type, value.type));
            return new CheapestField(
                    groupType.withNewFields(Collections.singletonList(clippedKeyValue)),
                    Math.max(key.repetitionLevel, value.repetitionLevel),
                    key.cost + value.cost);
        }

        CheapestField cheapest = null;
        for (Type child : groupType.getFields()) {
            int childRepetitionLevel =
                    repetitionLevel + (child.getRepetition() == Type.Repetition.REPEATED ? 1 : 0);
            if (cheapest == null || childRepetitionLevel <= cheapest.repetitionLevel) {
                CheapestField candidate = findCheapestField(child, childRepetitionLevel);
                if (cheapest == null
                        || candidate.repetitionLevel < cheapest.repetitionLevel
                        || (candidate.repetitionLevel == cheapest.repetitionLevel
                                && candidate.cost < cheapest.cost)) {
                    cheapest = candidate;
                }
            }
        }
        Preconditions.checkNotNull(cheapest, "Parquet group must contain at least one field.");
        return new CheapestField(
                groupType.withNewFields(Collections.singletonList(cheapest.type)),
                cheapest.repetitionLevel,
                cheapest.cost);
    }

    private static class CheapestField {

        private final Type type;
        private final int repetitionLevel;
        private final int cost;

        private CheapestField(Type type, int repetitionLevel, int cost) {
            this.type = type;
            this.repetitionLevel = repetitionLevel;
            this.cost = cost;
        }
    }

    /**
     * Compute the batch size to use for the given file. Subclasses can override this to implement
     * dynamic per-file batch sizing based on footer metadata. The default implementation returns
     * the static {@code batchSize} passed to the constructor.
     */
    protected int computeBatchSize(ParquetFileReader reader, MessageType requestedSchema) {
        return batchSize;
    }

    private WritableColumnVector[] createWritableVectors(int batchSize, DataField[] readFields) {
        WritableColumnVector[] columns = new WritableColumnVector[readFields.length];
        for (int i = 0; i < readFields.length; i++) {
            columns[i] = createParquetWritableColumnVector(batchSize, readFields[i].type());
        }
        return columns;
    }

    @VisibleForTesting
    Map<String, Map<String, String>> readFieldMetadataForShredding(ParquetFileReader reader) {
        return readFieldMetadata(reader);
    }

    public static Map<String, Map<String, String>> readFieldMetadata(ParquetFileReader reader) {
        String encodedSchema =
                reader.getFooter()
                        .getFileMetaData()
                        .getKeyValueMetaData()
                        .get(FormatMetadataUtils.ARROW_SCHEMA_METADATA_KEY);
        byte[] schemaMetadata =
                encodedSchema == null
                        ? null
                        : FormatMetadataUtils.decodeMetadata(
                                        Collections.singletonMap(
                                                FormatMetadataUtils.ARROW_SCHEMA_METADATA_KEY,
                                                encodedSchema))
                                .get(FormatMetadataUtils.ARROW_SCHEMA_METADATA_KEY);
        return FormatMetadataUtils.readFieldMetadata(schemaMetadata);
    }

    private static class RequestedSchema {

        private final MessageType messageType;
        private final List<ParquetField> fields;
        private final List<String> missingFields;
        private final Set<String> warnedMissingFields = ConcurrentHashMap.newKeySet();

        private RequestedSchema(
                MessageType messageType, List<ParquetField> fields, List<String> missingFields) {
            this.messageType = messageType;
            this.fields = fields;
            this.missingFields = missingFields;
        }

        private void warnAboutMissingFields(MessageType fileSchema, Set<String> fallbackFields) {
            for (String fieldName : missingFields) {
                // A later read of this cached schema may have no fallback for the same field.
                if (!fallbackFields.contains(fieldName) && warnedMissingFields.add(fieldName)) {
                    LOG.warn(
                            "{} does not exist in {}, will fill the field with null.",
                            fieldName,
                            fileSchema);
                }
            }
        }

        @Override
        public boolean equals(Object o) {
            if (o == null || getClass() != o.getClass()) {
                return false;
            }
            RequestedSchema that = (RequestedSchema) o;
            return Objects.equals(messageType, that.messageType)
                    && Objects.equals(fields, that.fields);
        }

        @Override
        public int hashCode() {
            return Objects.hash(messageType, fields);
        }
    }
}
